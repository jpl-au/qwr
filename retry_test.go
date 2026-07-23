package qwr

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestSchedulerStallRoutesToDLQ verifies that when the retry scheduler cannot
// get a resubmission onto a saturated queue for longer than
// MaxSubmitStallDuration, it routes the entry to the dead-letter queue with
// ErrSubmitStalled instead of re-arming forever (refactor §2.12).
func TestSchedulerStallRoutesToDLQ(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	errorQueue := NewErrorQueue(events, "error", 100, "")

	// An actor whose queue has no capacity and no running loop: every submit
	// times out, simulating sustained saturation.
	opts := Options{QueueSubmitTimeout: time.Millisecond, MaxSubmitStallDuration: 10 * time.Millisecond}
	a := newActor(nil, 0, events, nil, opts)

	s := newScheduler(a, events, nil, errorQueue,
		RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Millisecond}, opts)
	s.start()
	defer s.stop()

	s.schedule(&retryEntry{
		job:         bareQuery{Query: Query{id: "1"}},
		jobErr:      JobError{JobID: "1"},
		nextRetryAt: time.Now(),
	})

	if !eventually(func() bool {
		je, found := errorQueue.Get("1")
		return found && errors.Is(je.Err, ErrSubmitStalled)
	}) {
		t.Fatal("stalled retry was not routed to the dead-letter queue with ErrSubmitStalled")
	}
}

// TestCloseCancelsPendingRetry verifies that Close returns promptly when a
// retry is still pending on the scheduler. Close must stop the scheduler and
// route the pending heap entry to the DLQ rather than block.
func TestCloseCancelsPendingRetry(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		// A long BaseDelay guarantees the retry is still pending (not yet
		// resubmitted) at Close.
		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		// A retriable async failure within the retry budget schedules a retry.
		injectFailure(mgr, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
		if !eventually(func() bool { _, found := mgr.RetryByID("1"); return found }) {
			t.Fatal("retriable failure was not captured/scheduled")
		}

		done := make(chan error, 1)
		go func() { done <- mgr.Close() }()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("close returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close hung with a pending retry (deadlock)")
		}
	})
}

// TestCalculateNextRetryCaps verifies the backoff is capped and neither
// overflows nor panics at a high retry count.
func TestCalculateNextRetryCaps(t *testing.T) {
	je := JobError{Attempt: 100}

	je.CalculateNextRetry(30 * time.Second) // must not panic

	delay := time.Until(je.nextRetryAt)
	if delay <= 0 {
		t.Fatalf("delay overflowed to non-positive: %v", delay)
	}
	if delay > 2*maxRetryDelay {
		t.Fatalf("delay not capped: %v (cap ~%v)", delay, maxRetryDelay)
	}
}

// TestSchedulerCloseRemovesBacklogEntry verifies a retriable failure still
// pending on the scheduler heap at Close is routed to the dead-letter queue
// and removed from the retry backlog. Regression test: shutdown used to
// dead-letter the heap entry while leaving the backlog entry in place, so the
// same failure was recorded in both queues (and, with persistence on both,
// twice on disk).
func TestSchedulerCloseRemovesBacklogEntry(t *testing.T) {
	// A long BaseDelay guarantees the retry is still pending on the heap at
	// Close.
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	injectFailure(mgr, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
	if !eventually(func() bool { _, found := mgr.RetryByID("1"); return found }) {
		t.Fatal("retriable failure was not captured in the retry backlog")
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, found := mgr.ErrorByID("1"); !found {
		t.Error("pending retry was not routed to the dead-letter queue at Close")
	}
	if _, found := mgr.RetryByID("1"); found {
		t.Error("backlog entry still present after Close; the failure is recorded in both queues")
	}
}

// TestRetryJobReplaysWholeTransaction verifies a manual retry of a failed
// declarative transaction resubmits every statement as one transaction.
// Regression test: RetryJob rebuilt only Statements[0] as a standalone query,
// silently dropping the rest and breaking the transaction's atomicity.
func TestRetryJobReplaysWholeTransaction(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	const jobID = "424242"
	mgr.retryQueue.Store(JobError{
		JobID:   jobID,
		JobType: JobTypeTransaction,
		Statements: []Statement{
			{SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"first"}},
			{SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"second"}},
		},
		Err: errors.New("database is locked"),
	})

	if err := mgr.RetryJob(jobID); err != nil {
		t.Fatalf("RetryJob: %v", err)
	}

	if !eventually(func() bool {
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			return false
		}
		var n int
		if err := row.Scan(&n); err != nil {
			return false
		}
		return n == 2
	}) {
		t.Fatal("transaction retry did not execute all statements (want 2 rows)")
	}
	if _, found := mgr.RetryByID(jobID); found {
		t.Error("backlog entry still present after successful manual retry")
	}
}

// TestManualRetryNeverDoublesWithScheduler verifies a manual RetryJob and the
// auto-retry scheduler cannot both execute the same job: removing the backlog
// entry is the claim, and only the claimant resubmits. Regression test: the
// scheduler's heap entry fired regardless of the manual retry, so the write
// ran twice.
func TestManualRetryNeverDoublesWithScheduler(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: 50 * time.Millisecond}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	// A retriable failure carrying a real statement, so both retry paths
	// would insert a row if allowed to run.
	const jobID = "7"
	q := Query{id: jobID, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"once"}, async: true}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{Query: q},
		result:   jobResult{id: jobID, err: codedError{code: 5, msg: "database is locked"}},
		dispatch: DispatchAsync,
	}

	if !eventually(func() bool { _, found := mgr.RetryByID(jobID); return found }) {
		t.Fatal("retriable failure was not captured")
	}

	// Manual retry races the scheduler's 50ms heap entry; whichever claims the
	// backlog entry owns the resubmission, so ErrJobNotFound just means the
	// scheduler won.
	if err := mgr.RetryJob(jobID); err != nil && !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("RetryJob: %v", err)
	}

	// Give the scheduler's heap entry ample time to fire (and be skipped),
	// then confirm the write ran exactly once.
	time.Sleep(300 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	var n int
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Errorf("row count = %d, want 1 (job must execute exactly once)", n)
	}
}

// TestAutoRetrySucceeds verifies the happy path: a retriable failure is
// auto-resubmitted by the scheduler, the resubmission executes the real
// statement and succeeds, and the backlog entry is cleared.
func TestAutoRetrySucceeds(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: 20 * time.Millisecond}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	var scheduled, started atomic.Int64
	mgr.SubscribeFiltered(func(e Event) {
		switch e.Type {
		case EventRetryScheduled:
			scheduled.Add(1)
		case EventRetryStarted:
			started.Add(1)
		}
	}, RetryEvents())

	// Inject a retriable (SQLITE_BUSY) failure carrying a real INSERT. The
	// scheduler resubmits it; the resubmission runs the INSERT and succeeds.
	id := nextJobID()
	q := Query{id: id, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"retry-me"}, async: true}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{Query: q},
		result:   jobResult{id: id, err: codedError{code: 5, msg: "database is locked"}},
		dispatch: DispatchAsync,
	}

	if !eventually(func() bool {
		return readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE name = ?", "retry-me") == 1
	}) {
		t.Fatal("auto-retry did not resubmit and insert the row")
	}
	if !eventually(func() bool { _, found := mgr.RetryByID(id); return !found }) {
		t.Error("backlog entry still present after a successful auto-retry")
	}
	if scheduled.Load() == 0 {
		t.Error("EventRetryScheduled not emitted")
	}
	if started.Load() == 0 {
		t.Error("EventRetryStarted not emitted")
	}
}

// TestRetryExhaustionToDLQ verifies a retriable failure that has used up
// MaxRetries is moved from the backlog to the dead-letter queue and emits
// EventRetryExhausted rather than being rescheduled forever.
func TestRetryExhaustionToDLQ(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	var exhausted atomic.Int64
	mgr.SubscribeFiltered(func(e Event) { exhausted.Add(1) },
		func(et EventType) bool { return et == EventRetryExhausted })

	// A retriable failure already at MaxRetries (retries=3).
	id := nextJobID()
	q := Query{id: id, SQL: "INSERT INTO t VALUES (1)", async: true, retries: 3}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{Query: q},
		result:   jobResult{id: id, err: codedError{code: 5, msg: "database is locked"}},
		dispatch: DispatchAsync,
	}

	if !eventually(func() bool { _, found := mgr.ErrorByID(id); return found }) {
		t.Error("exhausted retry was not moved to the dead-letter queue")
	}
	if _, found := mgr.RetryByID(id); found {
		t.Error("exhausted entry is still in the retry backlog")
	}
	if exhausted.Load() == 0 {
		t.Error("EventRetryExhausted not emitted")
	}
}
