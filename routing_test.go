package qwr

import (
	"context"
	"errors"
	"strings"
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

// routingCase is one row of the routing matrix: a completed job, and what must
// be recorded as a result.
type routingCase struct {
	name  string
	setup func(t *testing.T, m *Manager) (job, jobResult, DispatchMode)
	check func(t *testing.T, m *Manager, j job)
}

func routingCases() []routingCase {
	terminal := codedError{code: 19, msg: "UNIQUE constraint failed"}
	retryable := codedError{code: 5, msg: "database is locked"}

	return []routingCase{
		{
			name: "query/terminal dead-letters under its own ID",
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
			name: "query/retryable reaches backlog only",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				q := query{id: "q-retryable", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{2}}
				return bareQuery{query: q}, jobResult{id: q.id, err: retryable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				if _, found := m.RetryByID("q-retryable"); !found {
					t.Error("retryable query failure missing from the retry backlog")
				}
				if _, found := m.ErrorByID("q-retryable"); found {
					t.Error("retryable query failure also dead-lettered; it must be in one queue only")
				}
			},
		},
		{
			name: "query/context tier recorded for replay",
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
			name: "transaction/records one grouped entry with every statement",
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
			name: "operation/dead-letters with no statements and never retries",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				op := &opJob{jobID: "op-1", events: m.events}
				return op, jobResult{id: "op-1", err: retryable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				je := mustDeadLetter(t, m, "op-1")
				if je.JobType != JobTypeOperation {
					t.Errorf("JobType = %v, want JobTypeOperation", je.JobType)
				}
				if len(je.Statements) != 0 {
					t.Errorf("statements = %d, want 0: an operation carries none", len(je.Statements))
				}
				mustNotBeInRetry(t, m, "op-1")
			},
		},
		{
			name: "batch/routes only the failed member",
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
			name: "batch/panicked member with no result is recorded",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				ran := query{id: "p-ran", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{30}}
				never := query{id: "p-never", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{31}}
				bj := batchJob{id: "batch-panic", Queries: []query{ran, never}}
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
			name: "batch/members with no result are never resubmitted",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				a := query{id: "nr-a", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{60}}
				b := query{id: "nr-b", SQL: "INSERT INTO users (id) VALUES (?)", Args: []any{61}}
				bj := batchJob{id: "batch-noresult", Queries: []query{a, b}}
				return bareBatch{batch: bj}, jobResult{id: bj.id, err: retryable}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				mustDeadLetter(t, m, "nr-a")
				mustDeadLetter(t, m, "nr-b")
				mustNotBeInRetry(t, m, "nr-a")
				mustNotBeInRetry(t, m, "nr-b")
			},
		},
		{
			name: "sync failures are never routed",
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
			name: "txFunc/bare produces no failure queue entry",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				tf := &TransactionFunc{id: "tf-bare-1", manager: m}
				return bareTxFunc{tf: tf}, jobResult{id: tf.id, err: ErrManagerClosed}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				if n := len(m.Errors()) + len(m.Retryable()); n != 0 {
					t.Errorf("bareTxFunc produced %d failure entries, want 0", n)
				}
			},
		},
		{
			name: "txFunc/ctx produces no failure queue entry",
			setup: func(t *testing.T, m *Manager) (job, jobResult, DispatchMode) {
				tf := &TransactionFunc{id: "tf-ctx-1", manager: m}
				return ctxTxFunc{tf: tf, ctx: t.Context()}, jobResult{id: tf.id, err: ErrManagerClosed}, DispatchAsync
			},
			check: func(t *testing.T, m *Manager, j job) {
				if n := len(m.Errors()) + len(m.Retryable()); n != 0 {
					t.Errorf("ctxTxFunc produced %d failure entries, want 0", n)
				}
			},
		},
		{
			name: "successful jobs are never routed",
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

func TestRoute(t *testing.T) {
	for _, tc := range routingCases() {
		t.Run(tc.name, func(t *testing.T) {
			m := routingManager(t)
			defer closeResource(t, m)

			j, res, dispatch := tc.setup(t, m)
			m.route(completion{job: j, result: res, dispatch: dispatch})
			tc.check(t, m, j)
		})
	}

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "inlined group terminal failure surfaces per-row IDs",
			run: func(t *testing.T) {
				m := routingManager(t)
				defer closeResource(t, m)
				setupTable(t, m)

				if _, err := m.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "seed").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				const q = "INSERT INTO users (id, name) VALUES (?, ?)"
				rowA := query{id: "row-a", SQL: q, Args: []any{1, "a"}}
				rowB := query{id: "row-b", SQL: q, Args: []any{2, "b"}}
				combined := query{
					id:      "combined-synthetic",
					SQL:     q,
					Args:    []any{1, "a", 2, "b"},
					inlined: []query{rowA, rowB},
				}

				m.route(completion{
					job:      bareQuery{query: combined},
					result:   jobResult{id: combined.id, err: codedError{code: 19, msg: "UNIQUE constraint failed"}},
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
			},
		},
		{
			name: "sync ignored and async retryable captured across backends",
			run: func(t *testing.T) {
				eachBackend(t, func(t *testing.T, dsn string) {
					manager, err := New(dsn).
						RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
						Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer closeResource(t, manager)

					busy := codedError{code: 5, msg: "database is locked"}
					injectFailure(manager, "1", DispatchSync, busy)
					injectFailure(manager, "2", DispatchAsync, busy)

					if !eventually(func() bool { _, found := manager.RetryByID("2"); return found }) {
						t.Error("async retryable failure not captured in retry queue")
					}
					if _, found := manager.RetryByID("1"); found {
						t.Error("sync failure entered retry queue")
					}
					if _, found := manager.ErrorByID("1"); found {
						t.Error("sync failure entered dead-letter queue")
					}
				})
			},
		},
		{
			name: "terminal failure routed to dead-letter across backends",
			run: func(t *testing.T) {
				eachBackend(t, func(t *testing.T, dsn string) {
					manager, err := New(dsn).
						RetryQueue(RetryQueueConfig{MaxSize: 100}).
						ErrorQueue(QueueConfig{MaxSize: 100}).
						Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer closeResource(t, manager)

					constraint := codedError{code: 19, msg: "UNIQUE constraint failed"}
					injectFailure(manager, "7", DispatchAsync, constraint)

					if !eventually(func() bool { _, found := manager.ErrorByID("7"); return found }) {
						t.Error("terminal failure not captured in dead-letter queue")
					}
					if _, found := manager.RetryByID("7"); found {
						t.Error("terminal failure entered retry queue")
					}
				})
			},
		},
		{
			name: "captures query statement details in dead-letter queue",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}
				id, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "bob").Async()
				if err != nil {
					t.Fatalf("async: %v", err)
				}

				var je JobError
				if !eventually(func() bool {
					var ok bool
					je, ok = manager.ErrorByID(id)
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
				if je.Retryable() {
					t.Error("constraint failure should not be retryable")
				}
			},
		},
		{
			name: "captures transaction statements as one dead-letter entry",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				tx := manager.Transaction().
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "carol")
				id := tx.ID()
				tx.Submit()

				var je JobError
				if !eventually(func() bool {
					var ok bool
					je, ok = manager.ErrorByID(id)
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
			},
		},
		{
			name: "captures operation failure without statements",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				op := &opJob{jobID: "4242", events: manager.events}
				manager.route(completion{
					job:      op,
					result:   jobResult{id: "4242", err: errors.New("vacuum failed")},
					dispatch: DispatchAsync,
				})

				je, found := manager.ErrorByID("4242")
				if !found {
					t.Fatal("operation failure not captured in dead-letter queue")
				}
				if je.JobType != JobTypeOperation {
					t.Errorf("JobType = %v, want JobTypeOperation", je.JobType)
				}
				if len(je.Statements) != 0 {
					t.Errorf("operation entry should have no statements, got %d", len(je.Statements))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestRouteAbandoned(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "expands inlined group to caller IDs",
			run: func(t *testing.T) {
				m := routingManager(t)
				defer closeResource(t, m)

				const q = "INSERT INTO users (id, name) VALUES (?, ?)"
				rowA := query{id: "ab-a", SQL: q, Args: []any{1, "a"}}
				rowB := query{id: "ab-b", SQL: q, Args: []any{2, "b"}}
				combined := query{
					id:      "ab-combined",
					SQL:     q,
					Args:    []any{1, "a", 2, "b"},
					inlined: []query{rowA, rowB},
				}
				bj := batchJob{id: "ab-batch", Queries: []query{combined}}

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
			},
		},
		{
			name: "dead-letters abandoned operation",
			run: func(t *testing.T) {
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestFanOutInlined(t *testing.T) {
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
}

// routingManager opens a manager with both failure queues enabled and auto-retry
// off, so a retryable failure is captured in the backlog and left there rather
// than being scheduled and resubmitted mid-assertion.
func routingManager(t *testing.T) *Manager {
	t.Helper()

	manager, err := New(testDSN(t)).
		RetryQueue(RetryQueueConfig{MaxSize: 100}).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return manager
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
