package qwr

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// This file holds the deterministic concurrency matrix (refactor §4). Each test
// runs inside a testing/synctest bubble so the actor, failure router, retry
// scheduler, and batcher goroutines are stepped on a fake clock with no flaky
// sleeps: synctest.Wait advances time only once every goroutine is durably
// blocked, which makes the races below reproducible.
//
// The reader-pool-swap and DLQ-overflow-plus-persistence races are covered by
// the real-time tests in attach_test.go and queue_persist_test.go: they are
// I/O-bound rather than goroutine-timing races, so synctest adds little there.

func countType(events []Event, t EventType) int {
	n := 0
	for _, e := range events {
		if e.Type == t {
			n++
		}
	}
	return n
}

// TestSyncSubmitDuringClose races queued submissions against Close. With the
// actor held mid-job, Close blocks draining; once released the queue drains
// cleanly, so every queued job runs and none is orphaned to the dead-letter
// queue (refactor §2.3).
func TestSyncSubmitDuringClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Abort() // ensure goroutines exit even on an early failure
		setupTable(t, mgr)
		getEvents := collectEvents(mgr) // after setupTable, so only the work below counts

		release := occupyActor(t, mgr) // the actor is now blocked mid-op

		const n = 6
		for i := range n {
			if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
				t.Fatalf("Async %d: %v", i, err)
			}
		}

		// Close races the queued work; it blocks on the drain until the actor is
		// released.
		done := make(chan error, 1)
		go func() { done <- mgr.Close() }()

		// Everything is durably blocked now: the actor on release, Close on the
		// drain wait. Release the actor so the queue drains.
		synctest.Wait()
		close(release)

		if err := <-done; err != nil {
			t.Fatalf("Close: %v", err)
		}

		events := getEvents()
		if got := countType(events, EventJobCompleted); got != n {
			t.Errorf("EventJobCompleted = %d, want %d (a clean drain runs every queued job)", got, n)
		}
		if got := countType(events, EventJobFailed); got != 0 {
			t.Errorf("EventJobFailed = %d, want 0 (nothing should be orphaned)", got)
		}
	})
}

// TestSyncActorCtxCancelDecoupled confirms the actor's lifecycle is tied to quit
// alone: cancelling the manager-level context does not stop the actor, and work
// submitted afterwards still runs. This is the structural guard against the
// motivating shutdown bug (refactor §2.3).
func TestSyncActorCtxCancelDecoupled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		mgr, err := New(memDSN(t), Options{}).WithContext(ctx).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()
		setupTable(t, mgr)

		cancel() // cancel the manager-level context
		synctest.Wait()

		if !mgr.actor.running() {
			t.Fatal("actor stopped on manager-ctx cancel (it must be quit-only)")
		}

		// A submission with its own context (overriding the cancelled manager
		// default) still runs to success: the actor is alive and processing.
		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "ok").
			WithContext(context.Background()).Exec(); err != nil {
			t.Fatalf("submission after manager-ctx cancel failed: %v", err)
		}

		// WaitForIdle returns rather than hanging (the bug symptom).
		if err := mgr.WaitForIdle(context.Background()); err != nil {
			t.Fatalf("WaitForIdle: %v", err)
		}
	})
}

// TestSyncCtxJobCancelledDuringDequeue cancels a ctx-tier job's context while it
// is queued behind a blocked actor. When the actor reaches it, the job still
// runs but returns immediately with context.Canceled, and the handle resolves
// with that error (refactor §2.2).
func TestSyncCtxJobCancelledDuringDequeue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Abort()
		setupTable(t, mgr)

		release := occupyActor(t, mgr)

		ctx, cancel := context.WithCancel(context.Background())
		ar := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "x").
			WithContext(ctx).Submit()

		cancel() // cancel while the job is still queued behind the blocker
		synctest.Wait()
		close(release) // the actor proceeds and dequeues the cancelled job

		_, err := ar.Wait()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handle resolved with %v, want context.Canceled", err)
		}
	})
}

// TestSyncRetrySchedulerClose schedules a retriable failure an hour out, then
// closes before its timer fires. The pending heap entry must route to the
// dead-letter queue rather than be lost (refactor §2.3 / §2.12).
func TestSyncRetrySchedulerClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr, err := New(memDSN(t), Options{}).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			ErrorQueue(QueueConfig{MaxSize: 100}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Abort()
		setupTable(t, mgr)

		// A retriable async failure schedules a retry an hour out.
		injectFailure(mgr, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
		synctest.Wait()

		if _, found := mgr.RetryByID("1"); !found {
			t.Fatal("retriable failure was not scheduled")
		}

		// Close before the timer fires: the pending entry routes to the DLQ.
		if err := mgr.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		if _, found := mgr.errorQueue.Get("1"); !found {
			t.Error("pending retry was not routed to the dead-letter queue at Close")
		}
	})
}

// TestSyncBatcherFlushClose verifies Close flushes a pending auto-batcher buffer
// one final time, so batched writes are not lost when neither the size nor the
// timeout trigger has fired (refactor §2.3).
func TestSyncBatcherFlushClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 100          // large: never size-flushes
		opts.BatchTimeout = time.Hour // long: never time-flushes
		mgr := newTestMgr(t, opts)
		defer mgr.Abort()
		setupTable(t, mgr)
		getEvents := collectEvents(mgr) // after setupTable, so only the flush below counts

		const n = 3
		for i := range n {
			if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
				t.Fatalf("batch %d: %v", i, err)
			}
		}
		synctest.Wait()

		if err := mgr.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		events := getEvents()
		// The final flush ran as one batch job, with the close reason recorded.
		if got := countType(events, EventJobCompleted); got != 1 {
			t.Errorf("EventJobCompleted = %d, want 1 (the close flush)", got)
		}
		if !hasEventType(events, EventBatchFlushed) {
			t.Error("expected EventBatchFlushed on the close-time flush")
		}
		if got := countType(events, EventJobFailed); got != 0 {
			t.Errorf("EventJobFailed = %d, want 0", got)
		}
	})
}

// TestSyncDiscardBatchMidArm drops the pending buffer while the flush timer is
// armed (but not yet fired). The queries never execute, and each surfaces as
// ErrDiscarded in the dead-letter queue (refactor §2.7).
func TestSyncDiscardBatchMidArm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 100
		opts.BatchTimeout = time.Hour // the timer is armed for the whole test
		mgr, err := New(memDSN(t), opts).ErrorQueue(QueueConfig{MaxSize: 100}).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Abort()
		setupTable(t, mgr)

		const n = 3
		for i := range n {
			if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
				t.Fatalf("batch %d: %v", i, err)
			}
		}
		synctest.Wait()

		if got := mgr.DiscardBatch(); got != n {
			t.Errorf("DiscardBatch = %d, want %d", got, n)
		}
		synctest.Wait()

		// Nothing executed.
		if err := mgr.WaitForIdle(context.Background()); err != nil {
			t.Fatalf("WaitForIdle: %v", err)
		}
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			t.Fatalf("count: %v", err)
		}
		var count int
		if err := row.Scan(&count); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if count != 0 {
			t.Errorf("discarded queries executed: found %d rows", count)
		}

		// Each discarded query is in the DLQ as ErrDiscarded.
		errs := mgr.Errors()
		if len(errs) != n {
			t.Fatalf("dead-letter entries = %d, want %d", len(errs), n)
		}
		for _, je := range errs {
			if !errors.Is(je.Err, ErrDiscarded) {
				t.Errorf("dead-letter err = %v, want ErrDiscarded", je.Err)
			}
		}
	})
}
