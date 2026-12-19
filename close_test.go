package qwr

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
	"github.com/jpl-au/qwr/checkpoint"
)

// occupyActor submits a blocking operation that holds the actor until release
// is closed, so a test can queue jobs behind it and control when the drain
// runs. It returns once the operation is actually executing.
func occupyActor(t *testing.T, mgr *Manager) (release chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	release = make(chan struct{})
	op := &opJob{
		jobID:  nextJobID(),
		events: mgr.events,
		exec: func(execEnv) error {
			close(started)
			<-release
			return nil
		},
	}
	if _, err := mgr.actor.submit(nil, op, DispatchAsync); err != nil {
		t.Fatalf("submit blocking op: %v", err)
	}
	<-started
	return release
}

// routedCount returns the RoutedCount carried by the EventShutdownItemsRouted
// event, or -1 if no such event was emitted.
func routedCount(events []Event) int {
	for _, e := range events {
		if e.Type == EventShutdownItemsRouted {
			return e.RoutedCount
		}
	}
	return -1
}

func TestAbortRoutesQueuedToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 5
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()

	// Wait until Abort has signalled abandon before releasing the actor, so
	// the queued queries are abandoned rather than drained.
	waitForAbandon(t, mgr)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	if got := mgr.errorQueue.count(); got != n {
		t.Errorf("dead-letter count = %d, want %d", got, n)
	}
	for _, je := range mgr.errorQueue.all() {
		if !errors.Is(je.Err, ErrManagerClosed) {
			t.Errorf("dead-letter entry err = %v, want ErrManagerClosed", je.Err)
		}
	}

	events := getEvents()
	if !hasEventType(events, EventShutdownAborted) {
		t.Error("expected EventShutdownAborted")
	}
	if hasEventType(events, EventShutdownComplete) {
		t.Error("Abort must not emit EventShutdownComplete")
	}
	if got := routedCount(events); got != n {
		t.Errorf("EventShutdownItemsRouted RoutedCount = %d, want %d", got, n)
	}
}

func TestCloseContextDeadlineRoutesToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 3
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	// An already-cancelled context makes the drain wait expire immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() { done <- mgr.CloseContext(ctx) }()

	waitForAbandon(t, mgr)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("CloseContext: %v", err)
	}

	if got := mgr.errorQueue.count(); got != n {
		t.Errorf("dead-letter count = %d, want %d", got, n)
	}

	events := getEvents()
	// The deadline path is a clean close, not an abort.
	if !hasEventType(events, EventShutdownComplete) {
		t.Error("expected EventShutdownComplete")
	}
	if hasEventType(events, EventShutdownAborted) {
		t.Error("deadline path must not emit EventShutdownAborted")
	}
	if got := routedCount(events); got != n {
		t.Errorf("EventShutdownItemsRouted RoutedCount = %d, want %d", got, n)
	}
}

func TestCloseDrainsCleanly(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Abort() // no-op after a successful Close; guards an early failure
	setupTable(t, mgr)

	const n = 4
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A clean drain runs every queued job, so nothing lands in the DLQ.
	if got := mgr.errorQueue.count(); got != 0 {
		t.Errorf("dead-letter count = %d, want 0 after a clean drain", got)
	}
}

func TestCloseIdempotentAcrossShapes(t *testing.T) {
	mgr := newTestMgr(t, Options{})

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Subsequent calls (any shape) return the same cached result and do nothing.
	if err := mgr.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if err := mgr.Abort(); err != nil {
		t.Errorf("Abort after Close: %v", err)
	}
	if err := mgr.CloseContext(context.Background()); err != nil {
		t.Errorf("CloseContext after Close: %v", err)
	}
}

// TestAbortReleasesInFlight verifies abandoned jobs release their in-flight
// accounting so WaitForIdle cannot hang after an abort. Regression test:
// routeAbandoned used to leak one acquisition per abandoned job.
func TestAbortReleasesInFlight(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	for i := range 3 {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()

	waitForAbandon(t, mgr)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	if got := mgr.actor.inFlight.Load(); got != 0 {
		t.Errorf("inFlight = %d after Abort, want 0", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Errorf("WaitForIdle after Abort: %v", err)
	}
}

// TestAbortRoutesPendingBatchToDLQ verifies the pending auto-batch buffer is
// flushed onto the queue at shutdown and, under Abort, routed to the
// dead-letter queue. Regression test: Close used to clear the buffer before a
// non-blocking submit (dropping it silently on failure) and otherwise waited
// unboundedly for the batch to execute, defeating Abort's no-drain contract.
func TestAbortRoutesPendingBatchToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 100, BatchTimeout: time.Hour})
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 3
	ids := make([]JobID, 0, n)
	for i := range n {
		id, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Batch()
		if err != nil {
			t.Fatalf("Batch %d: %v", i, err)
		}
		ids = append(ids, id)
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()

	waitForAbandon(t, mgr)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	for _, id := range ids {
		je, found := mgr.ErrorByID(id)
		if !found {
			t.Errorf("batched query %s missing from dead-letter queue", id)
			continue
		}
		if !errors.Is(je.Err, ErrManagerClosed) {
			t.Errorf("batched query %s err = %v, want ErrManagerClosed", id, je.Err)
		}
	}
}

// TestCloseRunsPendingBatch verifies a clean Close executes the pending batch
// buffer (flushed onto the queue and drained) so no batched write is lost.
func TestCloseRunsPendingBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "close_batch.db")
	mgr, err := New(path, Options{BatchSize: 100, BatchTimeout: time.Hour}).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	setupTable(t, mgr)

	for i := range 2 {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Batch(); err != nil {
			t.Fatalf("Batch %d: %v", i, err)
		}
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	defer db.Close()
	var got int
	if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&got); err != nil {
		t.Fatalf("count: %v", err)
	}
	if got != 2 {
		t.Errorf("row count = %d after Close, want 2 (final batch must run)", got)
	}
}

// TestSubmitDuringCloseNeverStrandsJob hammers Async submissions while the
// manager closes and verifies every accepted job is accounted for: executed
// (a completion event) or dead-lettered. Regression test: a submit racing
// shutdown could land its job on the queue after the drain had collected the
// leftovers, stranding it forever.
func TestSubmitDuringCloseNeverStrandsJob(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	var mu sync.Mutex
	var accepted []JobID

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				id, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "x").Async()
				if err != nil {
					return // shutdown reached this goroutine
				}
				mu.Lock()
				accepted = append(accepted, id)
				mu.Unlock()
			}
		})
	}

	time.Sleep(10 * time.Millisecond)
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	completed := make(map[JobID]bool)
	for _, e := range getEvents() {
		if e.Type == EventJobCompleted || e.Type == EventJobFailed {
			completed[e.JobID] = true
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range accepted {
		if completed[id] {
			continue
		}
		if _, found := mgr.ErrorByID(id); !found {
			t.Errorf("job %s accepted but neither executed nor dead-lettered (stranded)", id)
		}
	}
}

// TestAbortRoutesDeclarativeTransactionToDLQ verifies an abandoned declarative
// transaction Submit is dead-lettered as one grouped entry, not only resolved
// on its handle with ErrManagerClosed.
func TestAbortRoutesDeclarativeTransactionToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	tx := mgr.Transaction().
		Add("INSERT INTO users (name) VALUES (?)", "a").
		Add("INSERT INTO users (name) VALUES (?)", "b")
	txID := tx.ID()
	tx.Submit()

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()
	waitForAbandon(t, mgr)
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	je, found := mgr.ErrorByID(txID)
	if !found {
		t.Fatalf("abandoned transaction %s missing from dead-letter queue", txID)
	}
	if je.JobType != JobTypeTransaction {
		t.Errorf("JobType = %v, want JobTypeTransaction", je.JobType)
	}
	if len(je.Statements) != 2 {
		t.Errorf("grouped entry has %d statements, want 2", len(je.Statements))
	}
	if !errors.Is(je.Err, ErrManagerClosed) {
		t.Errorf("err = %v, want ErrManagerClosed", je.Err)
	}
}

// TestAbandonedSyncExecNotDeadLettered verifies a queued sync Exec abandoned
// at shutdown resolves its caller with ErrManagerClosed but is NOT recorded in
// the dead-letter queue: sync failures are owned by the caller, matching
// route()'s async-only routing. An async job abandoned alongside it is still
// dead-lettered. Regression test: routeAbandoned used to dead-letter every
// abandoned job regardless of dispatch, so an Exec failure was double-reported.
func TestAbandonedSyncExecNotDeadLettered(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	// A queued async job: must still be dead-lettered on abort.
	asyncID, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "async").Async()
	if err != nil {
		t.Fatalf("Async: %v", err)
	}

	// A queued sync Exec: blocks until shutdown resolves its sink.
	execErr := make(chan error, 1)
	go func() {
		_, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "sync").Exec()
		execErr <- err
	}()

	// Wait until both jobs are on the queue behind the blocking op, so the
	// abort abandons them rather than racing the Exec goroutine's submit.
	if !eventually(func() bool { return len(mgr.actor.queue) == 2 }) {
		t.Fatal("queued jobs did not land on the actor queue")
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()
	waitForAbandon(t, mgr)
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	select {
	case err := <-execErr:
		if !errors.Is(err, ErrManagerClosed) {
			t.Errorf("abandoned Exec err = %v, want ErrManagerClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("abandoned Exec never returned; its sink was not resolved")
	}

	if _, found := mgr.ErrorByID(asyncID); !found {
		t.Error("abandoned async job missing from the dead-letter queue")
	}
	if got := mgr.errorQueue.count(); got != 1 {
		t.Errorf("dead-letter count = %d, want 1 (async only; the sync Exec must not be recorded)", got)
	}
}

// TestCloseDeadlineExpiryRoutesToDLQ verifies that Close's drain is bounded by
// Options.CloseDeadline: when the deadline expires with jobs still queued,
// those jobs route to the dead-letter queue. This is the Options.CloseDeadline
// counterpart to TestCloseContextDeadlineRoutesToDLQ (which uses CloseContext).
func TestCloseDeadlineExpiryRoutesToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{CloseDeadline: 50 * time.Millisecond})
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 3
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Close() }()

	// The blocking op holds the actor past the 50ms deadline, so the deadline
	// expiry closes abandon; wait for that rather than a fixed sleep.
	waitForAbandon(t, mgr)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := mgr.errorQueue.count(); got != n {
		t.Errorf("dead-letter count = %d, want %d after CloseDeadline expiry", got, n)
	}
}

// TestCloseCheckpointHonoursCloseDeadline asserts the two shutdown guarantees
// together, one per tier. Queued work: jobs still queued when CloseDeadline
// expires are dead-lettered, not run, even when a close-time checkpoint is
// configured (the checkpoint's wait shares the drain deadline; it must not
// hold Close behind the whole queue). In-flight work: the job occupying the
// worker is a bare (non-context) op, which is uninterruptible by design, so
// Close rightly waits for it to finish and the test only expects Close to
// return promptly after it releases.
func TestCloseCheckpointHonoursCloseDeadline(t *testing.T) {
	mgr, err := New(testDSN(t), Options{CloseDeadline: 300 * time.Millisecond}).
		Checkpoint(checkpoint.Truncate).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	const queued = 3
	ids := make(map[JobID]bool, queued)
	for i := range queued {
		id, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i+100, "x").Async()
		if err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
		ids[id] = true
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Close() }()

	// Let the 300ms deadline expire while the bare op still holds the worker,
	// then release it. Close must then return promptly: the in-flight job ran
	// to completion, and everything queued behind the deadline was abandoned.
	time.Sleep(600 * time.Millisecond)
	releaseOnce()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("Close did not return promptly once the in-flight job finished: the close-time checkpoint waited on the whole queue instead of sharing the drain deadline")
		<-done
	}

	// The queued inserts were behind the expired deadline: dead-lettered, never
	// executed.
	events := getEvents()
	if rc := routedCount(events); rc < queued {
		t.Errorf("expected the %d jobs still queued at the deadline to route to the dead-letter queue, got RoutedCount=%d", queued, rc)
	}
	for _, e := range events {
		if e.Type == EventJobCompleted && ids[e.JobID] {
			t.Errorf("job %s queued at the deadline was executed during Close instead of dead-lettered", e.JobID)
		}
	}
}

func TestVerbsAfterClose(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	const insert = "INSERT INTO t (v) VALUES (1)"
	noop := func(*sql.Tx) (any, error) { return nil, nil }
	dest := filepath.Join(t.TempDir(), "backup.db")

	verbs := []struct {
		name string
		call func() error
	}{
		{"Query.Write", func() error { _, err := mgr.Query(insert).Write(); return err }},
		{"Query.Exec", func() error { _, err := mgr.Query(insert).Exec(); return err }},
		{"Query.Async", func() error { _, err := mgr.Query(insert).Async(); return err }},
		{"Query.Submit", func() error { _, err := mgr.Query(insert).Submit().Wait(); return err }},
		{"Query.Batch", func() error { _, err := mgr.Query(insert).Batch(); return err }},
		{"Query.Read", func() error { _, err := mgr.Query("SELECT 1").Read(); return err }},
		{"Query.ReadRow", func() error { _, err := mgr.Query("SELECT 1").ReadRow(); return err }},
		{"Transaction.Write", func() error { _, err := mgr.Transaction().Add(insert).Write(); return err }},
		{"Transaction.Exec", func() error { _, err := mgr.Transaction().Add(insert).Exec(); return err }},
		{"Transaction.Submit", func() error { _, err := mgr.Transaction().Add(insert).Submit().Wait(); return err }},
		{"TransactionFunc.Write", func() error { _, err := mgr.TransactionFunc(noop).Write(); return err }},
		{"TransactionFunc.Exec", func() error { _, err := mgr.TransactionFunc(noop).Exec(); return err }},
		{"ReadTransaction.Run", func() error { return mgr.ReadTransaction(func(*sql.Tx) error { return nil }).Run() }},
		{"Vacuum.Exec", func() error { return mgr.Vacuum().Exec() }},
		{"Vacuum.Async", func() error { _, err := mgr.Vacuum().Async(); return err }},
		{"IncrementalVacuum.Exec", func() error { return mgr.IncrementalVacuum(0).Exec() }},
		{"Checkpoint.Exec", func() error { return mgr.Checkpoint(checkpoint.Passive).Exec() }},
		{"Checkpoint.Submit", func() error { _, err := mgr.Checkpoint(checkpoint.Passive).Submit().Wait(); return err }},
		{"Backup.Write", func() error { return mgr.Backup(dest, backup.Default).Write() }},
		{"Backup.Async", func() error { _, err := mgr.Backup(dest, backup.Default).Async(); return err }},
		{"Backup.Submit", func() error { _, err := mgr.Backup(dest, backup.Default).Submit().Wait(); return err }},
		{"SetSecureDelete", func() error { return mgr.SetSecureDelete(true) }},
		{"Attach", func() error { return mgr.Attach("extra", "extra.db") }},
		{"ResetReaderPool", func() error { return mgr.ResetReaderPool() }},
		{"RetryJob", func() error { return mgr.RetryJob("missing") }},
	}

	for _, v := range verbs {
		if err := v.call(); !errors.Is(err, ErrManagerClosed) {
			t.Errorf("%s after Close = %v, want ErrManagerClosed", v.name, err)
		}
	}
}
