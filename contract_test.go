package qwr

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

// The contract suite states qwr's delivery guarantees once, for every execution
// shape, rather than leaving them implicit across the per-incident regression
// tests. Those tests stay: they pin down how a specific bug was fixed. This file
// pins down what must be true of any shape at all, so a new one is wired in here
// before it is wired into the manager.
//
// The axis is the execution shape (query, transaction, batch), not just the
// delivery mode (Exec, Async, Submit). Shape is where behaviour has actually
// drifted: ReadTransaction ran without a context long after every other shape
// honoured one, and maintenance and backup still resolve their context tier
// differently from queries and transactions.
//
// One invariant from the same list is not covered here, deliberately: work is
// not applied twice. That is covered per shape by the existing targeted tests
// (batch_panic_test.go, retry_claim_test.go, inline_fallback_test.go), which
// have the machinery to force the ambiguous cases.

// writeShape is one way to submit work through the public API. submitFailing
// runs a statement guaranteed to fail terminally and returns the job ID the
// caller was handed, which is the ID the failure must later be findable under.
type writeShape struct {
	name          string
	submitFailing func(t *testing.T, m *Manager) JobID

	// callerOwns marks a shape that hands the failure straight back to its
	// caller. Those failures must never enter the failure queues: the caller
	// already has the error and recording it again would double-report it.
	callerOwns bool
}

// writeShapes returns every shape that can carry a write to the database. Each
// collides with the row seeded by seedConflict, so all of them fail on a
// duplicate primary key: terminal, deterministic, and reached through the public
// API rather than an injected error.
func writeShapes() []writeShape {
	const dupSQL = "INSERT INTO users (id, name) VALUES (?, ?)"

	return []writeShape{
		{
			name: "query/async",
			submitFailing: func(t *testing.T, m *Manager) JobID {
				id, err := m.Query(dupSQL, 1, "dup").Async()
				if err != nil {
					t.Fatalf("Async: %v", err)
				}
				return id
			},
		},
		{
			name: "query/submit",
			submitFailing: func(t *testing.T, m *Manager) JobID {
				qb := m.Query(dupSQL, 1, "dup").GenID()
				id := qb.ID()
				// The handle is deliberately dropped. It is optional, so it must
				// not be the only record of the failure.
				qb.Submit()
				return id
			},
		},
		{
			name: "query/batch",
			submitFailing: func(t *testing.T, m *Manager) JobID {
				id, err := m.Query(dupSQL, 1, "dup").Batch()
				if err != nil {
					t.Fatalf("Batch: %v", err)
				}
				return id
			},
		},
		{
			name: "transaction/submit",
			submitFailing: func(t *testing.T, m *Manager) JobID {
				tx := m.Transaction().Add(dupSQL, 1, "dup")
				id := tx.ID()
				tx.Submit()
				return id
			},
		},
		{
			name:       "query/exec",
			callerOwns: true,
			submitFailing: func(t *testing.T, m *Manager) JobID {
				qb := m.Query(dupSQL, 1, "dup").GenID()
				id := qb.ID()
				if _, err := qb.Exec(); err == nil {
					t.Fatal("Exec: want a constraint failure, got nil")
				}
				return id
			},
		},
		{
			name:       "query/write",
			callerOwns: true,
			submitFailing: func(t *testing.T, m *Manager) JobID {
				qb := m.Query(dupSQL, 1, "dup").GenID()
				id := qb.ID()
				if _, err := qb.Write(); err == nil {
					t.Fatal("Write: want a constraint failure, got nil")
				}
				return id
			},
		},
		{
			name:       "transaction/exec",
			callerOwns: true,
			submitFailing: func(t *testing.T, m *Manager) JobID {
				tx := m.Transaction().Add(dupSQL, 1, "dup")
				id := tx.ID()
				if _, err := tx.Exec(); err == nil {
					t.Fatal("Transaction.Exec: want a constraint failure, got nil")
				}
				return id
			},
		},
	}
}

// TestContractTerminalOutcome asserts that an accepted write reaches exactly one
// terminal state. An async failure is recorded in exactly one failure queue,
// under the ID its caller was given; a failure the caller owns is recorded in
// neither. "Exactly one" is the point: a failure in both queues can be retried
// after it was declared terminal, and a failure in neither has vanished.
func TestContractTerminalOutcome(t *testing.T) {
	for _, s := range writeShapes() {
		t.Run(s.name, func(t *testing.T) {
			mgr := contractManager(t)
			defer mgr.Close()
			seedConflict(t, mgr)

			id := s.submitFailing(t, mgr)
			waitIdle(t, mgr)

			_, inDeadLetter := mgr.ErrorByID(id)
			_, inRetry := mgr.RetryByID(id)

			if s.callerOwns {
				if inDeadLetter || inRetry {
					t.Errorf("failure returned to the caller was also queued: dead-letter=%v retry=%v", inDeadLetter, inRetry)
				}
				return
			}

			if inDeadLetter == inRetry {
				t.Fatalf("async failure must be in exactly one queue under %s: dead-letter=%v retry=%v", id, inDeadLetter, inRetry)
			}
			if !inDeadLetter {
				t.Errorf("a constraint violation is terminal and must dead-letter, but %s went to the retry backlog", id)
			}
		})
	}
}

// TestContractReturnsToIdle asserts that every accepted write releases its
// in-flight hold. The count is incremented and decremented in four places (the
// actor's enqueue and processJob, the failure router, shutdown routing, and the
// batcher's flush handoff), so a shape that acquires without releasing leaves
// WaitForIdle blocked forever and one that releases twice lets it return early.
// Neither shows up in a test that only checks the failure queues.
func TestContractReturnsToIdle(t *testing.T) {
	for _, s := range writeShapes() {
		t.Run(s.name, func(t *testing.T) {
			mgr := contractManager(t)
			defer mgr.Close()
			seedConflict(t, mgr)

			s.submitFailing(t, mgr)
			waitIdle(t, mgr)

			if n := mgr.actor.inFlight.Load(); n != 0 {
				t.Errorf("in-flight count = %d after WaitForIdle returned, want 0", n)
			}
		})
	}
}

// ctxShape is a shape that resolves an execution context. Every shape resolves
// through Manager.resolveCtx, so the tier it lands on is decided in one place;
// this table is what stops a new shape from quietly reintroducing its own copy
// of the decision, which is how ReadTransaction came to run unbounded.
type ctxShape struct {
	name string
	// resolve returns the context the shape would run under, as its terminal
	// verb would resolve it, with no per-call context supplied.
	resolve func(t *testing.T, m *Manager) context.Context
}

// ctxShapes covers every shape with a context to resolve. Attach and
// SetSecureDelete are absent because they take no builder and resolve inline;
// TestResolveCtx covers the helper they call directly.
func ctxShapes() []ctxShape {
	return []ctxShape{
		{"query", func(t *testing.T, m *Manager) context.Context {
			qb := m.Query("SELECT 1")
			defer qb.Release()
			return qb.effectiveCtx()
		}},
		{"transaction", func(t *testing.T, m *Manager) context.Context {
			return m.Transaction().effectiveCtx()
		}},
		{"transactionFunc", func(t *testing.T, m *Manager) context.Context {
			return m.TransactionFunc(nil).effectiveCtx()
		}},
		{"readTransaction", func(t *testing.T, m *Manager) context.Context {
			return m.ReadTransaction(nil).effectiveCtx()
		}},
		{"maintenance", func(t *testing.T, m *Manager) context.Context {
			return m.Vacuum().effectiveCtx()
		}},
		{"backup", func(t *testing.T, m *Manager) context.Context {
			return m.Backup(testDSN(t), backup.Default).effectiveCtx()
		}},
	}
}

// TestContractContextTier asserts that UseContexts is a blanket opt-in: with it
// set, every shape takes the context path, and with it clear every shape stays
// bare. The assertion is white-box because it has to be. Opting in makes a shape
// cancellable, not time-bounded, and the shapes that impose no deadline of their
// own (maintenance, backup) receive context.Background(), which never cancels
// and is byte-for-byte what the bare path already passed. There is no
// black-box-observable difference for those shapes, so a public-API test could
// not tell the tiers apart, and this drift would go on being invisible.
func TestContractContextTier(t *testing.T) {
	for _, s := range ctxShapes() {
		t.Run(s.name, func(t *testing.T) {
			on := newTestMgr(t, contractOptions(true))
			defer on.Close()
			if s.resolve(t, on) == nil {
				t.Error("UseContexts is set but the shape resolved no context; it would run on the bare path")
			}

			off := newTestMgr(t, contractOptions(false))
			defer off.Close()
			if ctx := s.resolve(t, off); ctx != nil {
				t.Errorf("UseContexts is clear but the shape resolved %v; contexts are opt-in", ctx)
			}
		})
	}
}

// TestResolveCtx pins the four cells of the tier decision itself, including the
// two shapes that resolve inline (Attach, SetSecureDelete) and therefore have no
// entry in ctxShapes. An explicit per-call context always wins: passing one to a
// specific call is a stronger signal than the manager-wide default it overrides.
func TestResolveCtx(t *testing.T) {
	callCtx := context.WithValue(context.Background(), ctxTestKey{}, "per-call")

	t.Run("opted_out_stays_bare", func(t *testing.T) {
		m := newTestMgr(t, contractOptions(false))
		defer m.Close()
		if ctx := m.resolveCtx(nil); ctx != nil {
			t.Errorf("resolveCtx(nil) = %v, want nil when UseContexts is clear", ctx)
		}
	})

	t.Run("opted_out_honours_explicit_call_context", func(t *testing.T) {
		m := newTestMgr(t, contractOptions(false))
		defer m.Close()
		if ctx := m.resolveCtx(callCtx); ctx != callCtx {
			t.Errorf("resolveCtx(callCtx) = %v, want the caller's own context", ctx)
		}
	})

	t.Run("opted_in_falls_back_to_background", func(t *testing.T) {
		m := newTestMgr(t, contractOptions(true))
		defer m.Close()
		if ctx := m.resolveCtx(nil); ctx == nil {
			t.Error("resolveCtx(nil) = nil, want a context when UseContexts is set")
		}
	})

	t.Run("opted_in_honours_explicit_call_context", func(t *testing.T) {
		m := newTestMgr(t, contractOptions(true))
		defer m.Close()
		if ctx := m.resolveCtx(callCtx); ctx != callCtx {
			t.Errorf("resolveCtx(callCtx) = %v, want the caller's own context", ctx)
		}
	})
}

// ctxTestKey is a private context key, so the value carried by the test context
// cannot collide with anything else.
type ctxTestKey struct{}

// TestSuppliedContextIsIndependentOfTheFlag pins the split between the two
// settings. Supplying a context and enabling the option are separate decisions:
// a context that was handed to qwr is used, and UseContexts only chooses the
// default for calls where no context was supplied at all. Kept apart this way
// the two cannot contradict each other, so there is no tie-break to get wrong
// and no invalid combination for the builder to reject.
func TestSuppliedContextIsIndependentOfTheFlag(t *testing.T) {
	// Supplying a context must not flip the option behind the caller's back.
	// This is the case that proves the two are separate: nothing here mentions
	// UseContexts, so if it comes back on, WithContext set it.
	t.Run("with_context_alone_leaves_the_flag_off", func(t *testing.T) {
		mgr, err := New(testDSN(t)).WithContext(context.Background()).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.UseContexts {
			t.Error("WithContext turned UseContexts on as a side effect; the two settings must stay independent")
		}
		for _, s := range ctxShapes() {
			if s.resolve(t, mgr) == nil {
				t.Errorf("%s ignored the supplied manager context", s.name)
			}
		}
	})

	// And with the option explicitly off, a supplied context is still used: the
	// flag only chooses the default for calls that supply none.
	t.Run("flag_off_still_uses_a_supplied_context", func(t *testing.T) {
		mgr, err := New(testDSN(t)).
			WithContext(context.Background()).
			UseContexts(false).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		for _, s := range ctxShapes() {
			if s.resolve(t, mgr) == nil {
				t.Errorf("%s ignored the supplied manager context; a context handed to qwr is meant to be used", s.name)
			}
		}
	})
}

// TestAttachUnderManagerContext covers Attach on the context path. Attach used
// to hard-code a background context throughout; it now threads the resolved one
// into the connection acquisition, the ATTACH, and the per-schema PRAGMAs, and
// no existing attach test sets a manager context at all. This is the plain
// success case: threading the context must not break the ordinary attachment.
func TestAttachUnderManagerContext(t *testing.T) {
	dir := t.TempDir()
	attachPath := filepath.Join(dir, "analytics.db")
	setupAttachDB(t, attachPath)

	mgr, err := New(filepath.Join(dir, "main.db")).
		WithContext(context.Background()).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	if err := mgr.Attach("analytics", attachPath); err != nil {
		t.Fatalf("Attach under a manager context: %v", err)
	}
	if err := mgr.ResetReaderPool(); err != nil {
		t.Fatalf("reset reader pool: %v", err)
	}
	if n := readCount(t, mgr, "SELECT count(*) FROM analytics.events"); n != 0 {
		t.Errorf("attached schema row count = %d, want 0", n)
	}
}

// TestAttachOutcomeMatchesReality asserts the invariant that makes Attach
// different from every other shape: what it reports must match what actually
// happened. Attach is the only operation that records its own outcome in manager
// state, so an error must mean nothing was attached and nothing recorded, and a
// success must mean the schema is live. A disagreement is a phantom attachment,
// which the DETACH rollback inside attachOnWriter exists to prevent.
//
// The cases below cancel at each point a caller can actually reach: before the
// job is submitted, and while it waits behind a busy actor. They assert the
// invariant rather than a specific outcome, so neither can be flaky.
func TestAttachOutcomeMatchesReality(t *testing.T) {
	// slowSQL keeps the actor busy long enough for the attach job to queue
	// behind it, so the cancellation lands while Attach is waiting.
	const slowSQL = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"

	cases := []struct {
		name        string
		occupyFirst bool // queue a slow job so Attach waits rather than running at once
	}{
		{"cancelled_before_submit", false},
		{"cancelled_while_waiting", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			attachPath := filepath.Join(dir, "analytics.db")
			setupAttachDB(t, attachPath)

			ctx, cancel := context.WithCancel(context.Background())
			mgr, err := New(filepath.Join(dir, "main.db")).WithContext(ctx).Open()
			if err != nil {
				cancel()
				t.Fatalf("open: %v", err)
			}
			defer mgr.Close()

			if tc.occupyFirst {
				if _, err := mgr.Query(slowSQL).Async(); err != nil {
					t.Fatalf("occupy actor: %v", err)
				}
				go cancel()
			} else {
				cancel()
			}

			attachErr := mgr.Attach("analytics", attachPath)

			// Drain before checking reality. If Attach ever returned while its
			// job was still queued, the ATTACH could land after the caller was
			// told it had failed, and checking too early would miss exactly the
			// disagreement this test is for.
			waitIdle(t, mgr)

			mgr.attachMu.Lock()
			recorded := len(mgr.attachments)
			mgr.attachMu.Unlock()

			// The probe must carry its own live context. Reusing the cancelled
			// manager context would fail the query outright, making this check
			// report "not attached" whatever the writer connection actually
			// holds, which is the one answer that cannot detect a phantom.
			_, queryErr := mgr.Query("SELECT count(*) FROM analytics.events").
				WithContext(context.Background()).
				Write()
			live := queryErr == nil

			switch {
			case attachErr == nil && !live:
				t.Error("Attach reported success but the schema is not queryable")
			case attachErr != nil && live:
				t.Errorf("Attach reported %v but the schema is attached anyway: phantom attachment", attachErr)
			}
			if (attachErr == nil) != (recorded == 1) {
				t.Errorf("Attach err=%v but recorded %d attachment(s); the record must match the outcome", attachErr, recorded)
			}
		})
	}
}

// TestSetSecureDeleteUnderManagerContext covers the other operation that used to
// hard-code its context. It has no manager-side bookkeeping to desynchronise, so
// unlike Attach it bounds its wait by the context, matching the maintenance
// operations it sits beside.
func TestSetSecureDeleteUnderManagerContext(t *testing.T) {
	mgr, err := New(testDSN(t)).WithContext(context.Background()).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	if err := mgr.SetSecureDelete(true); err != nil {
		t.Errorf("SetSecureDelete(true) under a manager context: %v", err)
	}
	if err := mgr.SetSecureDelete(false); err != nil {
		t.Errorf("SetSecureDelete(false) under a manager context: %v", err)
	}
}

// contractOptions returns the default options with the context opt-in set as
// given, leaving every other default in place.
func contractOptions(useContexts bool) Options {
	opts := DefaultOptions
	opts.UseContexts = useContexts
	return opts
}

// contractManager opens a manager with both failure queues enabled so either
// destination is observable, and a batch size of one so a batched statement
// flushes on the Add that queues it. Nothing in the suite waits on the flush
// timer.
func contractManager(t *testing.T) *Manager {
	t.Helper()

	opts := DefaultOptions
	opts.BatchSize = 1

	mgr, err := New(testDSN(t), opts).
		RetryQueue(RetryQueueConfig{MaxSize: 100}).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return mgr
}

// seedConflict creates the table and inserts the row every shape collides with.
func seedConflict(t *testing.T, mgr *Manager) {
	t.Helper()

	setupTable(t, mgr)
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "seed").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

// waitIdle blocks until no write work is queued, executing, or being routed. It
// is the suite's only synchronisation point, and it is exact rather than a poll:
// the failure router releases its in-flight hold only after route has recorded
// the failure, so a queue assertion placed after WaitForIdle cannot race the
// record it is asserting on. A test here that needs eventually() is reporting a
// broken ordering, not a slow one.
func waitIdle(t *testing.T, mgr *Manager) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}
}
