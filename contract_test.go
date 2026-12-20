package qwr

import (
	"context"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

// writeCase is one way to submit work through the public API. submitFailing
// runs a statement guaranteed to fail terminally and returns the job ID the
// caller was handed, which is the ID the failure must later be findable under.
type writeCase struct {
	name          string
	submitFailing func(t *testing.T, m *Manager) JobID
	callerOwns    bool
}

func writeCases() []writeCase {
	const dupSQL = "INSERT INTO users (id, name) VALUES (?, ?)"

	return []writeCase{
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

func TestErrorByID(t *testing.T) {
	for _, s := range writeCases() {
		t.Run(s.name, func(t *testing.T) {
			manager := contractManager(t)
			defer closeResource(t, manager)
			seedConflict(t, manager)

			id := s.submitFailing(t, manager)
			waitIdle(t, manager)

			_, inDeadLetter := manager.ErrorByID(id)
			_, inRetry := manager.RetryByID(id)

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

func TestWaitForIdle(t *testing.T) {
	for _, s := range writeCases() {
		t.Run(s.name, func(t *testing.T) {
			manager := contractManager(t)
			defer closeResource(t, manager)
			seedConflict(t, manager)

			s.submitFailing(t, manager)
			waitIdle(t, manager)

			if n := manager.actor.inFlight.Load(); n != 0 {
				t.Errorf("in-flight count = %d after WaitForIdle returned, want 0", n)
			}
		})
	}
}

type contextCase struct {
	name    string
	resolve func(t *testing.T, m *Manager) context.Context
}

func contextCases() []contextCase {
	return []contextCase{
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

type ctxTestKey struct{}

func TestResolveCtx(t *testing.T) {
	callCtx := context.WithValue(t.Context(), ctxTestKey{}, "per-call")

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "opted out stays without a context",
			run: func(t *testing.T) {
				m := newTestManager(t, contractOptions(false))
				defer closeResource(t, m)
				if ctx := m.resolveCtx(nil); ctx != nil {
					t.Errorf("resolveCtx(nil) = %v, want nil when UseContexts is clear", ctx)
				}
			},
		},
		{
			name: "opted out honours explicit call context",
			run: func(t *testing.T) {
				m := newTestManager(t, contractOptions(false))
				defer closeResource(t, m)
				if ctx := m.resolveCtx(callCtx); ctx != callCtx {
					t.Errorf("resolveCtx(callCtx) = %v, want the caller's own context", ctx)
				}
			},
		},
		{
			name: "opted in falls back to background",
			run: func(t *testing.T) {
				m := newTestManager(t, contractOptions(true))
				defer closeResource(t, m)
				if ctx := m.resolveCtx(nil); ctx == nil {
					t.Error("resolveCtx(nil) = nil, want a context when UseContexts is set")
				}
			},
		},
		{
			name: "opted in honours explicit call context",
			run: func(t *testing.T) {
				m := newTestManager(t, contractOptions(true))
				defer closeResource(t, m)
				if ctx := m.resolveCtx(callCtx); ctx != callCtx {
					t.Errorf("resolveCtx(callCtx) = %v, want the caller's own context", ctx)
				}
			},
		},
		{
			name: "WithContext alone leaves UseContexts flag off",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).WithContext(context.Background()).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.options.UseContexts {
					t.Error("WithContext turned UseContexts on as a side effect; the two settings must stay independent")
				}
				for _, s := range contextCases() {
					if s.resolve(t, manager) == nil {
						t.Errorf("%s ignored the supplied manager context", s.name)
					}
				}
			},
		},
		{
			name: "UseContexts false still uses supplied manager context",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					WithContext(context.Background()).
					UseContexts(false).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				for _, s := range contextCases() {
					if s.resolve(t, manager) == nil {
						t.Errorf("%s ignored the supplied manager context", s.name)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}

	for _, s := range contextCases() {
		t.Run("jobType/"+s.name, func(t *testing.T) {
			on := newTestManager(t, contractOptions(true))
			defer closeResource(t, on)
			if s.resolve(t, on) == nil {
				t.Error("UseContexts is set but the job type resolved no context; it would run on the default path")
			}

			off := newTestManager(t, contractOptions(false))
			defer closeResource(t, off)
			if ctx := s.resolve(t, off); ctx != nil {
				t.Errorf("UseContexts is clear but the job type resolved %v; contexts are opt-in", ctx)
			}
		})
	}
}

func TestSetSecureDelete(t *testing.T) {
	manager, err := New(testDSN(t)).WithContext(context.Background()).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeResource(t, manager)

	if err := manager.SetSecureDelete(true); err != nil {
		t.Errorf("SetSecureDelete(true) under a manager context: %v", err)
	}
	if err := manager.SetSecureDelete(false); err != nil {
		t.Errorf("SetSecureDelete(false) under a manager context: %v", err)
	}
}

func contractOptions(useContexts bool) Options {
	opts := DefaultOptions
	opts.UseContexts = useContexts
	return opts
}

func contractManager(t *testing.T) *Manager {
	t.Helper()

	opts := DefaultOptions
	opts.BatchSize = 1

	manager, err := New(testDSN(t), opts).
		RetryQueue(RetryQueueConfig{MaxSize: 100}).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return manager
}

func seedConflict(t *testing.T, manager *Manager) {
	t.Helper()

	setupTable(t, manager)
	if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "seed").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

func waitIdle(t *testing.T, manager *Manager) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := manager.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}
}
