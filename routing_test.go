package qwr

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// codedError exposes a SQLite result code so ClassifyError classifies it
// deterministically. Code 5 is SQLITE_BUSY; code 19 is SQLITE_CONSTRAINT.
type codedError struct {
	code int
	msg  string
}

func (e codedError) Error() string { return e.msg }
func (e codedError) Code() int     { return e.code }

// This file pins Manager.route: for each job shape and each kind of failure,
// which queue the failure lands in, under which job ID, and carrying which
// statements. It is written before the routing refactor, not after, so the
// behaviour being preserved is stated up front and every row can be shown to
// fail when the branch it covers is broken.
//
// route is called directly rather than driven through the actor. The shape
// dispatch is what these cases are about, and calling it directly removes the
// queue, the worker and the router goroutine from the assertions entirely.

// routingCase is one row of the routing matrix: a completed job, and what must
// be recorded as a result.
type routingCase struct {
	name string
	// setup builds the job and the result the actor would have produced for it.
	setup func(t *testing.T, m *Manager) (job, jobResult, DispatchMode)
	check func(t *testing.T, m *Manager, j job)
}

func routingCases() []routingCase {
	// terminal is a constraint violation: never retriable, so it must always
	// dead-letter. retriable is SQLITE_BUSY, which must reach the backlog.
	terminal := codedError{code: 19, msg: "UNIQUE constraint failed"}
	retriable := codedError{code: 5, msg: "database is locked"}

	return []routingCase{
		{
			name: "query/terminal_dead_letters_under_its_own_id",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "q-terminal", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{1}}
				return bareQuery{query: q}, jobResult{id: q.id, err: terminal}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				je := mustDeadLetter(t, m, "q-terminal")
				if je.JobType != JobTypeQuery {
					t.Errorf("JobType = %v, want JobTypeQuery", je.JobType)
				}
				if len(je.Statements) != 1 || je.Statements[0].Args[0] != 1 {
					t.Errorf("statements = %v, want the one submitted statement", je.Statements)
				}
				mustNotBeInRetry(t, m, "q-terminal")
			},
		},
		{
			name: "query/retriable_reaches_the_backlog_not_the_dead_letter_queue",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "q-retriable", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{2}}
				return bareQuery{query: q}, jobResult{id: q.id, err: retriable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				if _, found := m.RetryByID("q-retriable"); !found {
					t.Error("retriable query failure missing from the retry backlog")
				}
				if _, found := m.ErrorByID("q-retriable"); found {
					t.Error("retriable query failure also dead-lettered; it must be in one queue only")
				}
			},
		},
		{
			name: "query/context_tier_is_recorded_for_replay",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "q-ctx", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{3}}
				j := ctxQuery{query: q, ctx: context.Background(), timeout: 7 * time.Second}
				return j, jobResult{id: q.id, err: terminal}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				je := mustDeadLetter(t, m, "q-ctx")
				if !je.ctxTier {
					t.Error("ctxTier not recorded; a manual replay would silently demote the job to the bare path")
				}
				if je.ctxTimeout != 7*time.Second {
					t.Errorf("ctxTimeout = %v, want the timeout the caller opted into", je.ctxTimeout)
				}
			},
		},
		{
			name: "transaction/records_one_grouped_entry_with_every_statement",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				tx := &Transaction{
					id:      "tx-1",
					manager: m,
					queries: []query{
						{SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{10}},
						{SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{11}},
					},
				}
				return bareTx{tx: tx}, jobResult{id: tx.id, err: terminal}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				je := mustDeadLetter(t, m, "tx-1")
				if je.JobType != JobTypeTransaction {
					t.Errorf("JobType = %v, want JobTypeTransaction", je.JobType)
				}
				if len(je.Statements) != 2 {
					t.Errorf("statements = %d, want 2: a transaction fails as one unit and records all of them", len(je.Statements))
				}
				if n := len(m.Errors()); n != 1 {
					t.Errorf("dead-letter entries = %d, want 1 grouped entry rather than one per statement", n)
				}
			},
		},
		{
			name: "operation/dead_letters_with_no_statements_and_never_retries",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				op := &opJob{jobID: "op-1", events: m.events}
				return op, jobResult{id: "op-1", err: retriable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				je := mustDeadLetter(t, m, "op-1")
				if je.JobType != JobTypeOperation {
					t.Errorf("JobType = %v, want JobTypeOperation", je.JobType)
				}
				if len(je.Statements) != 0 {
					t.Errorf("statements = %d, want 0: an operation carries none", len(je.Statements))
				}
				// Retriable by classification, but operations are heavyweight
				// one-shots that are never resubmitted automatically.
				mustNotBeInRetry(t, m, "op-1")
			},
		},
		{
			name: "batch/routes_only_the_failed_member",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				good := query{id: "b-good", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{20}}
				bad := query{id: "b-bad", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{21}}
				bj := batchJob{id: "batch-1", Queries: []query{good, bad}}
				res := &batchResult{
					id: bj.id,
					Results: []*QueryResult{
						{id: good.id},
						{id: bad.id, err: terminal},
					},
					err: terminal,
				}
				return bareBatch{batch: bj}, jobResult{id: bj.id, err: terminal, value: res}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				mustDeadLetter(t, m, "b-bad")
				if _, found := m.ErrorByID("b-good"); found {
					t.Error("a committed batch member was routed; resubmitting it would re-apply a write already in the file")
				}
				if _, found := m.ErrorByID("batch-1"); found {
					t.Error("the batch was recorded under its own ID; members must surface under the IDs their callers were given")
				}
			},
		},
		{
			name: "batch/panicked_member_with_no_result_is_recorded",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				ran := query{id: "p-ran", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{30}}
				never := query{id: "p-never", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{31}}
				bj := batchJob{id: "batch-panic", Queries: []query{ran, never}}
				// A panic leaves the later members without a result at all.
				res := &batchResult{id: bj.id, Results: []*QueryResult{{id: ran.id}}, err: ErrJobPanicked}
				return bareBatch{batch: bj}, jobResult{id: bj.id, err: ErrJobPanicked, value: res}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				mustDeadLetter(t, m, "p-never")
				if _, found := m.ErrorByID("p-ran"); found {
					t.Error("a member that committed before the panic was routed; its write is already in the file")
				}
				mustNotBeInRetry(t, m, "p-never")
			},
		},
		{
			// The backstop path: a batch that produced no typed result at all.
			// Every member's fate is unknown, so none may be resubmitted, even
			// though the error on its own classifies as retriable.
			name: "batch/members_with_no_result_are_never_resubmitted",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				a := query{id: "nr-a", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{60}}
				b := query{id: "nr-b", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{61}}
				bj := batchJob{id: "batch-noresult", Queries: []query{a, b}}
				return bareBatch{batch: bj}, jobResult{id: bj.id, err: retriable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				mustDeadLetter(t, m, "nr-a")
				mustDeadLetter(t, m, "nr-b")
				mustNotBeInRetry(t, m, "nr-a")
				mustNotBeInRetry(t, m, "nr-b")
			},
		},
		{
			name: "sync_failures_are_never_routed",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "sync-1", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{40}}
				return bareQuery{query: q}, jobResult{id: q.id, err: terminal}, DispatchSync
			},
			check: func(t *testing.T, m *Manager, j job) {
				mustNotBeInRetry(t, m, "sync-1")
				if _, found := m.ErrorByID("sync-1"); found {
					t.Error("a sync failure was queued; its caller already received the error and owns it")
				}
			},
		},
		{
			name: "successful_jobs_are_never_routed",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "ok-1", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{50}}
				return bareQuery{query: q}, jobResult{id: q.id}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				if n := len(m.Errors()) + len(m.Retryable()); n != 0 {
					t.Errorf("a successful job produced %d queue entries, want 0", n)
				}
			},
		},
	}
}

// TestRoutingMatrix runs every row of the routing matrix.
func TestRoutingMatrix(t *testing.T) {
	for _, tc := range routingCases() {
		t.Run(tc.name, func(t *testing.T) {
			m := routingManager(t)
			defer m.Close()

			j, res, dispatch := tc.setup(t, m)
			m.route(completion{job: j, result: res, dispatch: dispatch})
			tc.check(t, m, j)
		})
	}
}

// TestRoutingInlinedGroupSurfacesOriginalIDs covers the branch the routing
// refactor most affects. A combined multi-row INSERT is an internal artefact
// with a synthetic ID that no caller has ever seen, so a terminal failure must
// surface under the per-row IDs Batch() handed out instead. This is driven
// through the manager rather than route alone, because the per-row fallback
// resubmits through the actor.
func TestRoutingInlinedGroupSurfacesOriginalIDs(t *testing.T) {
	m := routingManager(t)
	defer m.Close()
	setupTable(t, m)

	if _, err := m.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "seed").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	const sql = "INSERT INTO users (id, name) VALUES (?, ?)"
	rowA := query{id: "row-a", SQL: sql, Args: []any{1, "a"}} // conflicts with the seed
	rowB := query{id: "row-b", SQL: sql, Args: []any{2, "b"}}
	combined := query{
		id:      "combined-synthetic",
		SQL:     sql,
		Args:    []any{1, "a", 2, "b"},
		inlined: []query{rowA, rowB},
	}

	m.route(completion{
		job:    bareQuery{query: combined},
		result: jobResult{id: combined.id, err: codedError{code: 19, msg: "UNIQUE constraint failed"}},

		dispatch: DispatchAsync,
	})

	waitIdle(t, m)

	if _, found := m.ErrorByID("combined-synthetic"); found {
		t.Error("the combined group's synthetic ID reached the dead-letter queue; no caller holds that ID")
	}
	if _, found := m.ErrorByID("row-a"); !found {
		t.Error("the conflicting row is not recorded under the ID its caller was given")
	}
	if _, found := m.ErrorByID("row-b"); found {
		t.Error("the non-conflicting row was dead-lettered; the fallback resubmits it and it commits")
	}
}

// TestAbandonedInlinedGroupSurfacesOriginalIDs is the shutdown counterpart of
// TestRoutingInlinedGroupSurfacesOriginalIDs. A batch abandoned at shutdown may
// still hold a combined multi-row INSERT, and its synthetic ID is no use to a
// caller looking up the row it submitted. Nothing ran, so every row is recorded.
func TestAbandonedInlinedGroupSurfacesOriginalIDs(t *testing.T) {
	m := routingManager(t)
	defer m.Close()

	const sql = "INSERT INTO users (id, name) VALUES (?, ?)"
	rowA := query{id: "ab-a", SQL: sql, Args: []any{1, "a"}}
	rowB := query{id: "ab-b", SQL: sql, Args: []any{2, "b"}}
	combined := query{
		id:      "ab-combined",
		SQL:     sql,
		Args:    []any{1, "a", 2, "b"},
		inlined: []query{rowA, rowB},
	}
	bj := batchJob{id: "ab-batch", Queries: []query{combined}}

	// routeAbandoned releases the in-flight hold each item took at submit time.
	m.actor.acquire()
	m.routeAbandoned([]workItem{{job: bareBatch{batch: bj}, dispatch: DispatchAsync}})

	for _, id := range []JobID{"ab-a", "ab-b"} {
		if _, found := m.ErrorByID(id); !found {
			t.Errorf("row %s not recorded; nothing ran, so every row must be recoverable", id)
		}
	}
	if _, found := m.ErrorByID("ab-combined"); found {
		t.Error("the combined group's synthetic ID was recorded; no caller holds that ID")
	}
	if n := m.actor.inFlight.Load(); n != 0 {
		t.Errorf("in-flight count = %d after routing an abandoned item, want 0", n)
	}
}

// routingManager opens a manager with both failure queues enabled and auto-retry
// off, so a retriable failure is captured in the backlog and left there rather
// than being scheduled and resubmitted mid-assertion.
func routingManager(t *testing.T) *Manager {
	t.Helper()

	mgr, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100}).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return mgr
}

// mustDeadLetter fetches a dead-letter entry, failing the test when it is absent.
func mustDeadLetter(t *testing.T, m *Manager, id JobID) JobError {
	t.Helper()

	je, found := m.ErrorByID(id)
	if !found {
		t.Fatalf("no dead-letter entry for %s; recorded instead: %s", id, recordedIDs(m))
	}
	return je
}

// mustNotBeInRetry asserts an ID is absent from the retry backlog.
func mustNotBeInRetry(t *testing.T, m *Manager, id JobID) {
	t.Helper()

	if _, found := m.RetryByID(id); found {
		t.Errorf("%s reached the retry backlog; it must not be resubmitted", id)
	}
}

// recordedIDs summarises both queues for a failure message, so a miss says what
// was recorded rather than only what was not.
func recordedIDs(m *Manager) string {
	var out strings.Builder
	out.WriteString("dead-letter[")
	for i, je := range m.Errors() {
		if i > 0 {
			out.WriteString(" ")
		}
		out.WriteString(string(je.JobID))
	}
	out.WriteString("] retry[")
	for i, je := range m.Retryable() {
		if i > 0 {
			out.WriteString(" ")
		}
		out.WriteString(string(je.JobID))
	}
	return out.String() + "]"
}

func TestDispatchBoundary(t *testing.T) {
	t.Run("sync ignored async captured", func(t *testing.T) {
		eachBackend(t, func(t *testing.T, dsn string) {
			mgr, err := New(dsn).
				RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
				Open()
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer mgr.Close()

			busy := codedError{code: 5, msg: "database is locked"}
			injectFailure(mgr, "1", DispatchSync, busy)
			injectFailure(mgr, "2", DispatchAsync, busy)

			if !eventually(func() bool { _, found := mgr.RetryByID("2"); return found }) {
				t.Error("async retriable failure not captured in retry queue")
			}
			if _, found := mgr.RetryByID("1"); found {
				t.Error("sync failure entered retry queue")
			}
			if _, found := mgr.ErrorByID("1"); found {
				t.Error("sync failure entered dead-letter queue")
			}
		})
	})

	t.Run("terminal routed to dead-letter", func(t *testing.T) {
		eachBackend(t, func(t *testing.T, dsn string) {
			mgr, err := New(dsn).
				RetryQueue(RetryQueueConfig{MaxSize: 100}).
				ErrorQueue(QueueConfig{MaxSize: 100}).
				Open()
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer mgr.Close()

			constraint := codedError{code: 19, msg: "UNIQUE constraint failed"}
			injectFailure(mgr, "7", DispatchAsync, constraint)

			if !eventually(func() bool { _, found := mgr.ErrorByID("7"); return found }) {
				t.Error("terminal failure not captured in dead-letter queue")
			}
			if _, found := mgr.RetryByID("7"); found {
				t.Error("terminal failure entered retry queue")
			}
		})
	})
}

func TestDeadLetterCapture(t *testing.T) {
	t.Run("query statement", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		setupTable(t, mgr)

		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
			t.Fatalf("seed: %v", err)
		}
		id, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "bob").Async()
		if err != nil {
			t.Fatalf("async: %v", err)
		}

		var je JobError
		if !eventually(func() bool {
			var ok bool
			je, ok = mgr.ErrorByID(id)
			return ok
		}) {
			t.Fatal("constraint failure not captured in dead-letter queue")
		}

		if je.JobID != id {
			t.Errorf("JobID = %s, want %s", je.JobID, id)
		}
		if je.JobType != JobTypeQuery {
			t.Errorf("JobType = %v, want JobTypeQuery", je.JobType)
		}
		if len(je.Statements) != 1 {
			t.Fatalf("Statements len = %d, want 1", len(je.Statements))
		}
		if want := "INSERT INTO users (id, name) VALUES (?, ?)"; je.Statements[0].SQL != want {
			t.Errorf("Statements[0].SQL = %q, want %q", je.Statements[0].SQL, want)
		}
		if args := je.Statements[0].Args; len(args) != 2 || args[0] != 1 || args[1] != "bob" {
			t.Errorf("Statements[0].Args = %v, want [1 bob]", je.Statements[0].Args)
		}
		if je.Category != ErrorCategoryConstraint {
			t.Errorf("Category = %v, want ErrorCategoryConstraint", je.Category)
		}
		if je.Attempt != 0 {
			t.Errorf("Attempt = %d, want 0", je.Attempt)
		}
		if je.Retriable() {
			t.Error("constraint failure should not be retriable")
		}
	})

	t.Run("transaction group", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		setupTable(t, mgr)

		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
			t.Fatalf("seed: %v", err)
		}

		tx := mgr.Transaction().
			Add("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").
			Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "carol")
		id := tx.ID()
		tx.Submit()

		var je JobError
		if !eventually(func() bool {
			var ok bool
			je, ok = mgr.ErrorByID(id)
			return ok
		}) {
			t.Fatal("failed transaction not captured in dead-letter queue")
		}

		if je.JobType != JobTypeTransaction {
			t.Errorf("JobType = %v, want JobTypeTransaction", je.JobType)
		}
		if len(je.Statements) != 2 {
			t.Fatalf("Statements len = %d, want 2", len(je.Statements))
		}
		if je.Statements[1].Args[0] != 1 {
			t.Errorf("second statement args = %v, want conflicting row", je.Statements[1].Args)
		}
	})

	t.Run("operation failure", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()

		op := &opJob{jobID: "4242", events: mgr.events}
		mgr.route(completion{
			job:      op,
			result:   jobResult{id: "4242", err: errors.New("vacuum failed")},
			dispatch: DispatchAsync,
		})

		je, found := mgr.ErrorByID("4242")
		if !found {
			t.Fatal("operation failure not captured in dead-letter queue")
		}
		if je.JobType != JobTypeOperation {
			t.Errorf("JobType = %v, want JobTypeOperation", je.JobType)
		}
		if len(je.Statements) != 0 {
			t.Errorf("operation entry should have no statements, got %d", len(je.Statements))
		}
	})

	t.Run("abandoned operation", func(t *testing.T) {
		events := newEventBus(nil)
		defer events.close()

		m := &Manager{
			events:     events,
			actor:      newActor(nil, 1, events, nil, Options{}),
			errorQueue: newErrorQueue(events, nil, "dead_letter", 10, ""),
		}
		m.actor.acquire()

		j := &opJob{jobID: nextJobID(), events: events}
		m.routeAbandoned([]workItem{{job: j, dispatch: DispatchAsync}})

		entries := m.errorQueue.all()
		if len(entries) != 1 {
			t.Fatalf("DLQ has %d entries, want 1", len(entries))
		}
		if entries[0].JobType != JobTypeOperation || !errors.Is(entries[0].Err, ErrManagerClosed) {
			t.Errorf("entry = {type %v, err %v}, want JobTypeOperation + ErrManagerClosed", entries[0].JobType, entries[0].Err)
		}
	})
}

func TestRouteFullQueue(t *testing.T) {
	t.Run("fan-out inlined non-blocking", func(t *testing.T) {
		events := newEventBus(nil)
		defer events.close()

		opts := Options{QueueSubmitTimeout: time.Second}
		m := &Manager{
			actor:      newActor(nil, 0, events, nil, opts),
			events:     events,
			errorQueue: newErrorQueue(events, nil, "dead_letter", 100, ""),
			options:    opts,
		}

		combined := query{
			SQL: "INSERT INTO t (v) VALUES (?), (?)",
			inlined: []query{
				{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()},
				{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r2"}, id: nextJobID()},
			},
			id: nextJobID(),
		}

		start := time.Now()
		m.fanOutInlined(queryDisposition(combined, errors.New("terminal failure"), 0, nil))
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Errorf("fanOutInlined blocked for %v on a full queue", elapsed)
		}
		if got := len(m.errorQueue.all()); got != 2 {
			t.Errorf("DLQ has %d entries, want 2", got)
		}
	})

	t.Run("scheduler resubmit non-blocking", func(t *testing.T) {
		events := newEventBus(nil)
		defer events.close()

		backlog := newErrorQueue(events, nil, "retry", 100, "")
		dlq := newErrorQueue(events, nil, "dead_letter", 100, "")
		opts := Options{QueueSubmitTimeout: 5 * time.Second}
		config := RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: 10 * time.Millisecond}

		s := newScheduler(newActor(nil, 0, events, nil, opts), events, backlog, dlq, config, opts)
		s.start()
		defer s.stop()

		var mu sync.Mutex
		var sawSubmitFailed bool
		events.subscribe(func(e Event) {
			if e.Type == EventRetrySubmitFailed {
				mu.Lock()
				sawSubmitFailed = true
				mu.Unlock()
			}
		})

		q := query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
		jobErr := queryJobError(q, errors.New("database is locked"), 0)
		backlog.store(jobErr)
		s.schedule(&retryEntry{
			job:         bareQuery{query: q},
			jobErr:      jobErr,
			nextRetryAt: time.Now(),
		})

		if !eventually(func() bool { mu.Lock(); defer mu.Unlock(); return sawSubmitFailed }) {
			t.Fatal("expected EventRetrySubmitFailed immediately on saturated queue")
		}
		if !eventually(func() bool { return len(backlog.all()) == 1 }) {
			t.Fatal("backlog entry not restored after failed placement")
		}
	})
}
