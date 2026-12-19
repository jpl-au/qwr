package qwr

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// TestStmtCachePrepareFailure verifies a statement that cannot be compiled
// surfaces ErrFailedToPrepareStatement from both caches, with the driver's
// error still underneath so classification sees the SQLite code.
func TestStmtCachePrepareFailure(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	const missing = "INSERT INTO no_such_table (v) VALUES (?)"

	_, err := mgr.Query(missing, 1).Prepared().Exec()
	if !errors.Is(err, ErrFailedToPrepareStatement) {
		t.Errorf("prepared Exec on a missing table = %v, want ErrFailedToPrepareStatement", err)
	}
	if got := ClassifyError(err, "test").Category; got != ErrorCategorySchema {
		t.Errorf("category = %s, want schema (the driver error must stay wrapped)", got)
	}

	_, err = mgr.Query("SELECT v FROM no_such_table").Prepared().Read()
	if !errors.Is(err, ErrFailedToPrepareStatement) {
		t.Errorf("prepared Read on a missing table = %v, want ErrFailedToPrepareStatement", err)
	}
}

// TestStmtCacheOptOut verifies the statement cache can be completely disabled
// via StmtCacheMaxSize < 0, and that .Prepared() queries still work in that
// case by falling back to direct execution.
func TestStmtCacheOptOut(t *testing.T) {
	// Default config keeps the cache enabled.
	on := newTestMgr(t, DefaultOptions)
	defer on.Close()
	if on.writeStmtCache == nil || on.readStmtCache == nil {
		t.Error("default config should have the statement cache enabled")
	}

	// Partial Options struct (StmtCacheMaxSize omitted / 0) keeps default cache.
	partial := newTestMgr(t, Options{BatchSize: 50})
	defer partial.Close()
	if partial.writeStmtCache == nil || partial.readStmtCache == nil {
		t.Error("omitted StmtCacheMaxSize should default to enabled cache")
	}

	// Opt out: a negative size disables the cache entirely.
	off, err := New(testDSN(t), Options{StmtCacheMaxSize: -1}).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer off.Close()
	if off.writeStmtCache != nil || off.readStmtCache != nil {
		t.Fatal("negative StmtCacheMaxSize should disable the statement cache (nil)")
	}

	setupTable(t, off)

	// .Prepared() must still work with the cache disabled (direct execution).
	if _, err := off.Query("INSERT INTO users (name) VALUES (?)", "alice").Prepared().Exec(); err != nil {
		t.Fatalf("prepared write with cache disabled failed: %v", err)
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
}

// TestStmtCacheClearClosesStatements confirms that ResetCaches/Clear evicts
// every cached statement (closing the *sql.Stmt once no lease holds it), so
// the cache does not leak database-side statement handles when cleared.
func TestStmtCacheClearClosesStatements(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions) // cache enabled
	defer mgr.Close()
	setupTable(t, mgr)

	var evicted atomic.Int64
	mgr.SubscribeFiltered(
		func(e Event) { evicted.Add(1) },
		func(et EventType) bool { return et == EventCacheEvicted },
	)

	// Populate the write cache with distinct prepared statements.
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?) -- "+name, name).Prepared().Exec(); err != nil {
			t.Fatalf("prepared insert %q: %v", name, err)
		}
	}

	mgr.ResetCaches()

	if evicted.Load() == 0 {
		t.Error("ResetCaches evicted 0 statements; Clear did not evict (would leak *sql.Stmt)")
	}
}

// TestStmtCacheCapacityPressure fills the cache well past StmtCacheMaxSize and
// re-executes every statement. Before the refcounted LRU rewrite this failed
// with "sql: statement is closed": eviction closed statements that had just
// been handed to callers.
func TestStmtCacheCapacityPressure(t *testing.T) {
	mgr := newTestMgr(t, Options{StmtCacheMaxSize: 2})
	defer mgr.Close()
	setupTable(t, mgr)

	for round := range 2 {
		for i := range 20 {
			sql := fmt.Sprintf("INSERT INTO users (name) VALUES (?) -- v%d", i)
			if _, err := mgr.Query(sql, "n").Prepared().Exec(); err != nil {
				t.Fatalf("round %d statement %d: %v", round, i, err)
			}
		}
	}

	row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	var n int
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 40 {
		t.Errorf("got %d rows, want 40", n)
	}
}

// TestStmtCacheEvictionWhileLeased verifies that an evicted statement stays
// usable until its last lease is released, and is closed after.
func TestStmtCacheEvictionWhileLeased(t *testing.T) {
	mgr := newTestMgr(t, Options{StmtCacheMaxSize: 1})
	defer mgr.Close()
	setupTable(t, mgr)

	var evicted atomic.Int64
	mgr.SubscribeFiltered(
		func(e Event) { evicted.Add(1) },
		func(et EventType) bool { return et == EventCacheEvicted },
	)

	cache, db := mgr.writeStmtCache, mgr.writer

	leaseA, err := cache.Get(db, "INSERT INTO users (name) VALUES (?) -- a")
	if err != nil {
		t.Fatalf("get a: %v", err)
	}

	// A second distinct statement evicts the first, which is still leased.
	leaseB, err := cache.Get(db, "INSERT INTO users (name) VALUES (?) -- b")
	if err != nil {
		t.Fatalf("get b: %v", err)
	}
	leaseB.Release()

	if got := evicted.Load(); got != 1 {
		t.Fatalf("got %d eviction events, want 1", got)
	}

	// The evicted statement must stay usable while its lease is held.
	if _, err := leaseA.Stmt().Exec("alice"); err != nil {
		t.Errorf("exec on leased evicted statement: %v", err)
	}

	// Releasing the last lease closes it.
	leaseA.Release()
	if _, err := leaseA.Stmt().Exec("bob"); err == nil {
		t.Error("statement usable after eviction and final release; want closed")
	}
}

// TestStmtCacheConcurrentChurn hammers a tiny cache from concurrent readers so
// lease acquisition, eviction, and release overlap under the race detector.
func TestStmtCacheConcurrentChurn(t *testing.T) {
	mgr := newTestMgr(t, Options{StmtCacheMaxSize: 2})
	defer mgr.Close()
	setupTable(t, mgr)

	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			for i := range 25 {
				sql := fmt.Sprintf("SELECT COUNT(*) FROM users -- v%d", i%10)
				row, err := mgr.Query(sql).Prepared().ReadRow()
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
}
