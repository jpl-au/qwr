package qwr

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestTransaction(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "commit",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				tx := manager.Transaction()
				tx.Add("INSERT INTO users (name) VALUES (?)", "Alice")
				res, err := tx.Exec()
				if err != nil {
					t.Fatalf("exec failed: %v", err)
				}
				if res.ID() == "" {
					t.Error("expected non-empty TransactionResult.ID")
				}
				if res.Error() != nil {
					t.Errorf("TransactionResult.Error() = %v, want nil", res.Error())
				}
				if res.Duration() <= 0 {
					t.Errorf("TransactionResult.Duration() = %v, want positive", res.Duration())
				}
				if len(res.Results) != 1 || res.Results[0].Duration() <= 0 {
					t.Errorf("expected positive QueryResult.Duration(), got %+v", res.Results)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 1 {
					t.Errorf("got %d rows after commit, want 1", count)
				}
			},
		},
		{
			name: "AddPrepared default and with context",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				var hits, misses atomic.Int64
				manager.SubscribeFiltered(func(e Event) {
					switch e.Type {
					case EventCacheHit:
						hits.Add(1)
					case EventCacheMiss:
						misses.Add(1)
					}
				}, CacheEvents())

				const insertSQL = "INSERT INTO users (name) VALUES (?)"
				if _, err := manager.Transaction().
					AddPrepared(insertSQL, "Alice").
					AddPrepared(insertSQL, "Bob").
					Exec(); err != nil {
					t.Fatalf("default AddPrepared tx: %v", err)
				}

				if _, err := manager.Transaction().
					WithContext(t.Context()).
					AddPrepared(insertSQL, "Charlie").
					AddPrepared(insertSQL, "Diana").
					Exec(); err != nil {
					t.Fatalf("ctx AddPrepared tx: %v", err)
				}

				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 4 {
					t.Errorf("got %d rows, want 4", count)
				}
				if misses.Load() < 1 || hits.Load() < 1 {
					t.Errorf("expected cache miss and hit across AddPrepared transactions, got misses=%d hits=%d", misses.Load(), hits.Load())
				}
			},
		},
		{
			name: "WithContext cancels execution",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				_, err := manager.Transaction().
					WithContext(ctx).
					Add("INSERT INTO users (name) VALUES (?)", "cancelled").
					Exec()
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
					t.Errorf("got %d rows after cancelled tx, want 0", count)
				}
			},
		},
		{
			name: "rollback on constraint error",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				tx := manager.Transaction().
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Alice").
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Bob")
				if _, err := tx.Exec(); err == nil {
					t.Fatal("expected constraint-violating transaction to fail")
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
					t.Errorf("got %d rows after rollback, want 0", count)
				}
			},
		},
		{
			name: "partial failure returns no nil result holes",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				res, err := manager.Transaction().
					Add("INSERT INTO users (id, name) VALUES (1, 'a')").
					Add("INSERT INTO nope (id) VALUES (1)").
					Add("INSERT INTO users (id, name) VALUES (2, 'b')").
					Write()
				if err == nil {
					t.Fatal("expected failing transaction to return an error")
				}
				if got := len(res.Results); got != 2 {
					t.Fatalf("Results len = %d, want 2", got)
				}
				for i, qr := range res.Results {
					if qr == nil {
						t.Fatalf("Results[%d] is nil", i)
					}
				}
				if res.Results[1].Error() == nil {
					t.Error("failed statement entry carries nil error")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
