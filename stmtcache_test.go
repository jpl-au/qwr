package qwr

import (
	"sync/atomic"
	"testing"
)

// TestStmtCacheOptOut verifies the statement cache can be completely disabled
// via StmtCacheMaxSize <= 0, and that .Prepared() queries still work in that
// case by falling back to direct execution.
func TestStmtCacheOptOut(t *testing.T) {
	// Default config keeps the cache enabled.
	on := newTestMgr(t, DefaultOptions)
	defer on.Close()
	if on.writeStmtCache == nil || on.readStmtCache == nil {
		t.Error("default config should have the statement cache enabled")
	}

	// Opt out: a non-positive size disables the cache entirely.
	off, err := New(testDSN(t), Options{StmtCacheMaxSize: 0}).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer off.Close()
	if off.writeStmtCache != nil || off.readStmtCache != nil {
		t.Fatal("StmtCacheMaxSize 0 should disable the statement cache (nil)")
	}

	setupTable(t, off)

	// .Prepared() must still work with the cache disabled (direct execution).
	if _, err := off.Query("INSERT INTO users (name) VALUES (?)", "alice").Prepared().Execute(); err != nil {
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

// TestStmtCacheClearClosesStatements confirms that ResetCaches/Clear fires the
// eviction callback for cached statements (which closes the *sql.Stmt), so the
// cache does not leak database-side statement handles when cleared.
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
		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?) -- "+name, name).Prepared().Execute(); err != nil {
			t.Fatalf("prepared insert %q: %v", name, err)
		}
	}

	mgr.ResetCaches()

	if evicted.Load() == 0 {
		t.Error("ResetCaches evicted 0 statements; OnEvict did not fire on Clear (would leak *sql.Stmt)")
	}
}
