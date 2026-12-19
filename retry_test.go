package qwr

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestSchedulerStallRoutesToDLQ verifies that when the retry scheduler cannot
// get a resubmission onto a saturated queue for longer than
// MaxSubmitStallDuration, it routes the entry to the dead-letter queue with
// ErrSubmitStalled instead of re-arming forever.
func TestSchedulerStallRoutesToDLQ(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	errorQueue := newErrorQueue(events, nil, "error", 100, "")

	// An actor whose queue has no capacity and no running loop: every submit
	// times out, simulating sustained saturation.
	opts := Options{QueueSubmitTimeout: time.Millisecond, MaxSubmitStallDuration: 10 * time.Millisecond}
	a := newActor(nil, 0, events, nil, opts)

	s := newScheduler(a, events, nil, errorQueue,
		RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Millisecond}, opts)
	s.start()
	defer s.stop()

	s.schedule(&retryEntry{
		job:         bareQuery{query: query{id: "1"}},
		jobErr:      JobError{JobID: "1"},
		nextRetryAt: time.Now(),
	})

	if !eventually(func() bool {
		je, found := errorQueue.get("1")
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

	je.calculateNextRetry(30 * time.Second) // must not panic

	delay := time.Until(je.NextRetry())
	if delay <= 0 {
		t.Fatalf("delay overflowed to non-positive: %v", delay)
	}
	if delay > 2*maxRetryDelay {
		t.Fatalf("delay not capped: %v (cap ~%v)", delay, maxRetryDelay)
	}
}

// TestNextRetryReportsSchedule verifies a backlog entry carries the time the
// scheduler will resubmit it, and that an entry with no scheduled retry
// (auto-retry off, or dead-lettered) reports the zero time.
func TestNextRetryReportsSchedule(t *testing.T) {
	busy := codedError{code: 5, msg: "database is locked"}
	constraint := codedError{code: 19, msg: "constraint failed"}

	t.Run("scheduled", func(t *testing.T) {
		mgr, err := New(testDSN(t)).
			RetryQueue(RetryQueueConfig{MaxSize: 10, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		injectFailure(mgr, "1", DispatchAsync, busy)
		injectFailure(mgr, "2", DispatchAsync, constraint)

		var je JobError
		found := false
		if !eventually(func() bool { je, found = mgr.RetryByID("1"); return found }) {
			t.Fatal("retriable failure not captured in the backlog")
		}
		// An hour's base delay with 25% jitter puts the first retry at least
		// 45 minutes out.
		if until := time.Until(je.NextRetry()); until < 30*time.Minute {
			t.Errorf("NextRetry = %v from now, want at least 30m for a 1h base delay", until)
		}

		if !eventually(func() bool { je, found = mgr.ErrorByID("2"); return found }) {
			t.Fatal("terminal failure not captured in the dead-letter queue")
		}
		if !je.NextRetry().IsZero() {
			t.Errorf("dead-lettered NextRetry = %v, want zero", je.NextRetry())
		}
	})

	t.Run("auto-retry off", func(t *testing.T) {
		mgr := newTestMgr(t, DefaultOptions) // the default backlog captures without scheduling
		defer mgr.Close()

		injectFailure(mgr, "1", DispatchAsync, busy)

		var je JobError
		found := false
		if !eventually(func() bool { je, found = mgr.RetryByID("1"); return found }) {
			t.Fatal("retriable failure not captured in the backlog")
		}
		if !je.NextRetry().IsZero() {
			t.Errorf("NextRetry = %v with auto-retry off, want zero", je.NextRetry())
		}
	})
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
	mgr.retryQueue.store(JobError{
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
	q := query{id: jobID, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"once"}}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{query: q},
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
	q := query{id: id, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"retry-me"}}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{query: q},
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
	q := query{id: id, SQL: "INSERT INTO t VALUES (1)", retries: 3}
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{query: q},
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

// TestEvictedRetryIsNotSilentlyLost: the README promises that with AutoRetry
// every retriable failure schedules its own resubmission and that exhausted
// failures move to the dead-letter queue. Backlog eviction (overflow) must not
// silently cancel a scheduled retry: the scheduler treats a missing backlog
// entry as "claimed by a manual retry" and skips it, so an evicted failure
// currently vanishes from every queue with no event.
func TestEvictedRetryIsNotSilentlyLost(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 2, AutoRetry: true, MaxRetries: 3, BaseDelay: 200 * time.Millisecond}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	// Three retriable failures inside one backoff window; MaxSize 2 evicts the
	// oldest (job-a) while its resubmission is still on the retry heap.
	injectFailure(mgr, "job-a", DispatchAsync, codedError{code: 5, msg: "database is locked"})
	if !eventually(func() bool { _, found := mgr.RetryByID("job-a"); return found }) {
		t.Fatal("first failure was not captured in the retry backlog")
	}
	injectFailure(mgr, "job-b", DispatchAsync, codedError{code: 5, msg: "database is locked"})
	injectFailure(mgr, "job-c", DispatchAsync, codedError{code: 5, msg: "database is locked"})
	if !eventually(func() bool { _, found := mgr.RetryByID("job-a"); return !found }) {
		t.Fatal("job-a was not evicted by the backlog bound")
	}

	// The evicted failure must still surface somewhere: back in the backlog
	// (retried and failed again) or in the dead-letter queue.
	if !eventually(func() bool {
		_, retrying := mgr.RetryByID("job-a")
		_, dead := mgr.ErrorByID("job-a")
		return retrying || dead
	}) {
		t.Fatal("evicted retriable failure vanished: never retried, never dead-lettered, no longer inspectable anywhere")
	}
}

// TestExhaustedFailureBypassesRetryBacklog: routeClassified stores every
// retriable failure into the retry backlog before checking exhaustion, then
// removes it again. That transit opens a window for a concurrent RetryJob to
// claim and run the job past MaxRetries, and emits a spurious stored/removed
// event pair. An exhausted failure must go straight to the dead-letter queue.
func TestExhaustedFailureBypassesRetryBacklog(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: time.Hour}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	getEvents := collectEvents(mgr)

	q := query{id: "exhausted-1", SQL: "INSERT INTO users (id) VALUES (1)", retries: 2}
	mgr.routeClassified(queryJobError(q, codedError{code: 5, msg: "database is locked"}, 0), bareQuery{query: q})

	if _, found := mgr.ErrorByID("exhausted-1"); !found {
		t.Fatal("exhausted failure was not dead-lettered")
	}
	var stored, removed int
	for _, e := range getEvents() {
		if e.JobID != JobID("exhausted-1") {
			continue
		}
		switch e.Type {
		case EventErrorStored:
			stored++
		case EventErrorRemoved:
			removed++
		}
	}
	if stored != 1 || removed != 0 {
		t.Errorf("exhausted failure transited the retry backlog (EventErrorStored=%d, EventErrorRemoved=%d); want a single store into the dead-letter queue", stored, removed)
	}
}

// TestRetryJobDoesNotAliasInspectedArgs: copyArgs documents the invariant that
// a JobError handed to the caller never shares backing storage with a pending
// resubmission, but RetryJob's rebuild path reuses the stored Args slice
// directly, so mutating an inspected JobError changes what the queued retry
// writes.
func TestRetryJobDoesNotAliasInspectedArgs(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	t.Cleanup(func() { mgr.Close() })
	setupTable(t, mgr)

	q := query{id: "alias-1", SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{1, "alice"}}
	injectCompletion(mgr, bareQuery{query: q},
		jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
	if !eventually(func() bool { _, found := mgr.RetryByID("alias-1"); return found }) {
		t.Fatal("failure was not captured in the retry backlog")
	}
	held, _ := mgr.RetryByID("alias-1")

	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	if err := mgr.RetryJob("alias-1"); err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	// The caller mutates the record it was handed for inspection while the
	// resubmitted job is still queued.
	held.Statements[0].Args[1] = "EVIL"
	releaseOnce()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	row, err := mgr.Query("SELECT name FROM users WHERE id = 1").ReadRow()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var name string
	if err := row.Scan(&name); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if name != "alice" {
		t.Fatalf("retried write used caller-mutated args (name=%q): the queued retry aliases the inspected JobError's Args", name)
	}
}

// TestManualRetryOfInlinedGroupKeepsPerRowFallback: the README promises that
// on a terminal failure of a combined INSERT group "only the offending row is
// dead-lettered while the good rows commit". RetryJob's rebuild drops the
// group's original statements, so a manual retry that then fails terminally
// dead-letters the whole group and the good rows never commit.
func TestManualRetryOfInlinedGroupKeepsPerRowFallback(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)
	// Row id=2 already exists, so the combined INSERT can only fail on its
	// second tuple (primary-key violation: terminal).
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (2, 'existing')").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	row1 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{1, "a"}}
	row2 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{2, "b"}}
	combined := query{
		id:      nextJobID(),
		SQL:     "INSERT INTO users (id, name) VALUES (?, ?), (?, ?)",
		Args:    []any{1, "a", 2, "b"},
		inlined: []query{row1, row2},
	}

	// A retriable failure parks the combined group in the retry backlog
	// (BaseDelay 1h keeps the auto-retry from claiming it first).
	injectCompletion(mgr, bareQuery{query: combined},
		jobResult{id: combined.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
	if !eventually(func() bool { _, found := mgr.RetryByID(combined.id); return found }) {
		t.Fatal("combined-group failure was not captured in the retry backlog")
	}

	if err := mgr.RetryJob(combined.id); err != nil {
		t.Fatalf("RetryJob: %v", err)
	}

	if !eventually(func() bool { return readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE id = 1") == 1 }) {
		t.Error("row 1 of the combined group never committed: the manual retry lost the group's originals and dead-lettered everything together")
	}
	if !eventually(func() bool { _, found := mgr.ErrorByID(row2.id); return found }) {
		t.Error("failing row not dead-lettered under its own job ID after the per-row fallback")
	}
}

// TestCtxTierRetryProducesRealAttempt: the README promises each retriable
// failure schedules its own resubmission. A retry of a ctx-tier job reuses the
// caller's original context; once that request context is cancelled every
// scheduled retry fails instantly with context.Canceled, which classifies as
// terminal and masks the original busy error. The retry budget must produce a
// real attempt (or at minimum a dead-letter record that preserves the original
// failure).
func TestCtxTierRetryProducesRealAttempt(t *testing.T) {
	mgr, err := New(testDSN(t), Options{UseContexts: true}).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: 50 * time.Millisecond}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	ctx, cancel := context.WithCancel(context.Background())
	q := query{id: "ctx-1", SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{9, "z"}}
	injectCompletion(mgr, ctxQuery{query: q, ctx: ctx, timeout: 30 * time.Second},
		jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
	cancel() // the request that submitted the job has finished

	if !eventually(func() bool {
		if readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE id = 9") == 1 {
			return true
		}
		if je, found := mgr.ErrorByID("ctx-1"); found {
			return !errors.Is(je.Err, context.Canceled)
		}
		return false
	}) {
		je, found := mgr.ErrorByID("ctx-1")
		t.Fatalf("retry of a ctx-tier job never re-executed: dead-lettered=%v err=%v (original busy error masked by the dead request context)", found, je.Err)
	}
}

// TestCtxRetryKeepsJobTimeout proves a scheduled retry of a ctx-tier job
// stays on the context path: it detaches from the submitting request's
// context (TestCtxTierRetryProducesRealAttempt) but keeps the JobTimeout the
// caller opted into. The retried statement is slow but bounded: if the retry
// had dropped to the bare tier it would complete and leave no failure record,
// while on the context path the 1ms timeout interrupts it and the terminal
// timeout dead-letters (timeouts are never auto-retried). The bare-path
// counterpart (bare retries re-execute with no timeout) is covered by the
// existing auto-retry tests.
func TestCtxRetryKeepsJobTimeout(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: 50 * time.Millisecond}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
	q := query{id: "tier-1", SQL: slow}
	injectCompletion(mgr, ctxQuery{query: q, ctx: context.Background(), timeout: time.Millisecond},
		jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

	if !eventually(func() bool { _, found := mgr.ErrorByID("tier-1"); return found }) {
		t.Fatal("retried ctx-tier job left no failure record: the retry lost its JobTimeout (ran unbounded on the bare tier) and completed")
	}
	if je, _ := mgr.ErrorByID("tier-1"); je.Retriable() {
		t.Errorf("timeout failure classified retriable (err=%v); timeouts must be terminal", je.Err)
	}
}

// TestManualRetryKeepsCtxTier is the manual counterpart of
// TestCtxRetryKeepsJobTimeout: RetryJob must rebuild a ctx-tier backlog entry
// on the context path, detached from the original request context but keeping
// the JobTimeout it carried. The replayed statement is slow but bounded: a
// replay demoted to the bare tier would run unbounded, complete, and leave no
// failure record, while on the context path the 1ms timeout interrupts it and
// the terminal timeout dead-letters it under the same job ID.
func TestManualRetryKeepsCtxTier(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
	q := query{id: "manual-ctx-1", SQL: slow}
	injectCompletion(mgr, ctxQuery{query: q, ctx: context.Background(), timeout: time.Millisecond},
		jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

	if !eventually(func() bool { _, found := mgr.RetryByID("manual-ctx-1"); return found }) {
		t.Fatal("injected failure never reached the retry backlog")
	}
	if err := mgr.RetryJob("manual-ctx-1"); err != nil {
		t.Fatalf("RetryJob: %v", err)
	}

	if !eventually(func() bool { _, found := mgr.ErrorByID("manual-ctx-1"); return found }) {
		t.Fatal("manually replayed ctx-tier job left no failure record: the replay lost its JobTimeout (ran unbounded on the bare tier) and completed")
	}
	if je, _ := mgr.ErrorByID("manual-ctx-1"); je.Retriable() {
		t.Errorf("timeout failure classified retriable (err=%v); timeouts must be terminal", je.Err)
	}
}

// TestManualRetryKeepsTxCtxTier proves RetryJob preserves the context tier for
// transaction entries: the replayed transaction re-runs with the
// TransactionTimeout the caller opted into. A replay demoted to the bare tier
// would run the slow statement unbounded, commit, and leave no failure record;
// on the context path the 1ms timeout fails the transaction and the terminal
// timeout dead-letters it. The bare counterpart (bare transaction entries
// replay bare) is covered by TestRetryJobReplaysWholeTransaction.
func TestManualRetryKeepsTxCtxTier(t *testing.T) {
	opts := DefaultOptions
	opts.TransactionTimeout = time.Millisecond
	mgr := newTestMgr(t, opts)
	defer mgr.Close()

	slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
	tx := &Transaction{queries: []query{{SQL: slow}}, id: "manual-tx-1", manager: mgr}
	injectCompletion(mgr, ctxTx{tx: tx, ctx: context.Background()},
		jobResult{id: "manual-tx-1", err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

	if !eventually(func() bool { _, found := mgr.RetryByID("manual-tx-1"); return found }) {
		t.Fatal("injected transaction failure never reached the retry backlog")
	}
	if err := mgr.RetryJob("manual-tx-1"); err != nil {
		t.Fatalf("RetryJob: %v", err)
	}

	if !eventually(func() bool { _, found := mgr.ErrorByID("manual-tx-1"); return found }) {
		t.Fatal("manually replayed ctx-tier transaction left no failure record: the replay lost its TransactionTimeout (ran unbounded on the bare tier) and committed")
	}
}

func TestRetryBackoffStrategies(t *testing.T) {
	base := 10 * time.Second

	t.Run("immediate", func(t *testing.T) {
		je := JobError{strategy: RetryStrategyImmediate, Attempt: 3}
		before := time.Now()
		je.calculateNextRetry(base)
		if got := je.NextRetry().Sub(before); got > 50*time.Millisecond {
			t.Errorf("immediate delay = %v, want ~0", got)
		}
	})

	t.Run("linear", func(t *testing.T) {
		je := JobError{strategy: RetryStrategyLinear, Attempt: 2} // factor = 3 -> 30s ±25% (22.5s..37.5s)
		before := time.Now()
		je.calculateNextRetry(base)
		got := je.NextRetry().Sub(before)
		if got < 22*time.Second || got > 38*time.Second {
			t.Errorf("linear delay at attempt 2 = %v, want within [22s, 38s]", got)
		}
	})

	t.Run("exponential", func(t *testing.T) {
		je := JobError{strategy: RetryStrategyExponential, Attempt: 2} // 10s * 4 = 40s ±25% (30s..50s)
		before := time.Now()
		je.calculateNextRetry(base)
		got := je.NextRetry().Sub(before)
		if got < 29*time.Second || got > 51*time.Second {
			t.Errorf("exponential delay at attempt 2 = %v, want within [29s, 51s]", got)
		}
	})
}

func TestRetryQueueDisabledSkipsScheduler(t *testing.T) {
	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 0, AutoRetry: true}).
		Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer mgr.Close()

	if mgr.retryQueue != nil {
		t.Error("expected nil retryQueue when MaxSize is 0")
	}
	if mgr.scheduler != nil {
		t.Error("expected nil scheduler when retryQueue is disabled")
	}
}

func TestSchedulerStaleClaim(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	backlog := newErrorQueue(events, nil, "retry", 10, "")
	a := newActor(nil, 4, events, nil, Options{})
	s := newScheduler(a, events, backlog, nil, RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Second}, Options{})

	q := query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
	jobErr := queryJobError(q, errors.New("database is locked"), 0)
	stale := &retryEntry{job: bareQuery{query: q}, jobErr: jobErr, nextRetryAt: time.Now()}

	backlog.store(jobErr)
	backlog.remove(jobErr.JobID)
	restored := jobErr
	restored.Attempt++
	backlog.store(restored)

	s.resubmit(stale)

	if got := len(a.queue); got != 0 {
		t.Errorf("stale heap entry submitted job (queue len %d)", got)
	}
	if entries := backlog.all(); len(entries) != 1 || entries[0].Attempt != restored.Attempt {
		t.Errorf("backlog = %+v, want attempt %d entry intact", entries, restored.Attempt)
	}
}
