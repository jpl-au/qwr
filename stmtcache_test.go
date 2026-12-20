package qwr

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestStmtCache(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "prepare failure wraps driver error",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				const missing = "INSERT INTO no_such_table (v) VALUES (?)"

				_, err := manager.Query(missing, 1).Prepared().Exec()
				if !errors.Is(err, ErrFailedToPrepareStatement) {
					t.Errorf("prepared Exec on a missing table = %v, want ErrFailedToPrepareStatement", err)
				}
				if got := ClassifyError(err, "test").Category; got != ErrorCategorySchema {
					t.Errorf("category = %s, want schema (the driver error must stay wrapped)", got)
				}

				_, err = manager.Query("SELECT v FROM no_such_table").Prepared().Read()
				if !errors.Is(err, ErrFailedToPrepareStatement) {
					t.Errorf("prepared Read on a missing table = %v, want ErrFailedToPrepareStatement", err)
				}
			},
		},
		{
			name: "negative size disables cache and falls back to direct execution",
			run: func(t *testing.T) {
				on := newTestManager(t, DefaultOptions)
				defer closeResource(t, on)
				if on.writeStmtCache == nil || on.readStmtCache == nil {
					t.Error("default config should have the statement cache enabled")
				}

				partial := newTestManager(t, Options{BatchSize: 50})
				defer closeResource(t, partial)
				if partial.writeStmtCache == nil || partial.readStmtCache == nil {
					t.Error("omitted StmtCacheMaxSize should default to enabled cache")
				}

				off, err := New(testDSN(t), Options{StmtCacheMaxSize: -1}).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, off)
				if off.writeStmtCache != nil || off.readStmtCache != nil {
					t.Fatal("negative StmtCacheMaxSize should disable the statement cache (nil)")
				}

				setupTable(t, off)

				if _, err := off.Query("INSERT INTO users (name) VALUES (?)", "alice").Prepared().Exec(); err != nil {
					t.Fatalf("prepared write with cache disabled failed: %v", err)
				}

				if n := readCount(t, off, "SELECT COUNT(*) FROM users"); n != 1 {
					t.Errorf("got %d rows, want 1", n)
				}
				row, err := off.Query("SELECT COUNT(*) FROM users").Prepared().ReadRow()
				if err != nil {
					t.Fatalf("prepared read with cache disabled failed: %v", err)
				}
				var n int
				if err := row.Scan(&n); err != nil {
					t.Fatalf("scan: %v", err)
				}
				if n != 1 {
					t.Errorf("got %d rows, want 1", n)
				}
			},
		},
		{
			name: "ResetCaches evicts cached statements",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				var evicted atomic.Int64
				manager.SubscribeFiltered(
					func(e Event) { evicted.Add(1) },
					func(et EventType) bool { return et == EventCacheEvicted },
				)

				for _, name := range []string{"a", "b", "c", "d", "e"} {
					if _, err := manager.Query("INSERT INTO users (name) VALUES (?) -- "+name, name).Prepared().Exec(); err != nil {
						t.Fatalf("prepared insert %q: %v", name, err)
					}
				}

				manager.ResetCaches()

				if evicted.Load() == 0 {
					t.Error("ResetCaches evicted 0 statements; Clear did not evict (would leak *sql.Stmt)")
				}
			},
		},
		{
			name: "re-prepares safely under capacity pressure",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{StmtCacheMaxSize: 2})
				defer closeResource(t, manager)
				setupTable(t, manager)

				for round := range 2 {
					for i := range 20 {
						q := fmt.Sprintf("INSERT INTO users (name) VALUES (?) -- v%d", i)
						if _, err := manager.Query(q, "n").Prepared().Exec(); err != nil {
							t.Fatalf("round %d statement %d: %v", round, i, err)
						}
					}
				}

				if n := readCount(t, manager, "SELECT COUNT(*) FROM users"); n != 40 {
					t.Errorf("got %d rows, want 40", n)
				}
			},
		},
		{
			name: "evicted statement stays usable while leased",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{StmtCacheMaxSize: 1})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var evicted atomic.Int64
				manager.SubscribeFiltered(
					func(e Event) { evicted.Add(1) },
					func(et EventType) bool { return et == EventCacheEvicted },
				)

				cache, db := manager.writeStmtCache, manager.writer

				leaseA, err := cache.Get(db, "INSERT INTO users (name) VALUES (?) -- a")
				if err != nil {
					t.Fatalf("get a: %v", err)
				}

				leaseB, err := cache.Get(db, "INSERT INTO users (name) VALUES (?) -- b")
				if err != nil {
					t.Fatalf("get b: %v", err)
				}
				leaseB.Release()

				if got := evicted.Load(); got != 1 {
					t.Fatalf("got %d eviction events, want 1", got)
				}

				if _, err := leaseA.Stmt().Exec("alice"); err != nil {
					t.Errorf("exec on leased evicted statement: %v", err)
				}

				leaseA.Release()
				if _, err := leaseA.Stmt().Exec("bob"); err == nil {
					t.Error("statement usable after eviction and final release; want closed")
				}
			},
		},
		{
			name: "concurrent churn under race detector",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{StmtCacheMaxSize: 2})
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				var wg sync.WaitGroup
				errCh := make(chan error, 8)
				for range 8 {
					wg.Go(func() {
						for i := range 25 {
							q := fmt.Sprintf("SELECT COUNT(*) FROM users -- v%d", i%10)
							row, err := manager.Query(q).Prepared().ReadRow()
							if err != nil {
								errCh <- err
								return
							}
							var n int
							if err := row.Scan(&n); err != nil {
								errCh <- err
								return
							}
						}
					})
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Errorf("concurrent prepared read: %v", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
