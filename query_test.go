package qwr

import (
	"database/sql"
	"testing"
	"time"
)

// TestBasicWrite verifies simple write operations.
func TestBasicWrite(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	setupTable(t, mgr)

	// Insert a row
	_, err := mgr.Query(
		"INSERT INTO users (name) VALUES (?)",
		"Alice",
	).Exec()
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	// Verify the row exists
	row, err := mgr.Query("SELECT name FROM users WHERE id = ?", 1).ReadRow()
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}

	var name string
	if err := row.Scan(&name); err != nil {
		t.Fatalf("scan failed: %v", err)
	}

	if name != "Alice" {
		t.Errorf("got name %q, want %q", name, "Alice")
	}
}

// TestBasicRead verifies simple read operations.
func TestBasicRead(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	setupTable(t, mgr)

	// Insert test data
	_, err := mgr.Query(
		"INSERT INTO users (name) VALUES (?), (?)",
		"Alice", "Bob",
	).Exec()
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	// Read via manager
	rows, err := mgr.Query("SELECT name FROM users ORDER BY id").Read()
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	defer rows.Close()

	names := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan failed: %v", err)
		}
		names = append(names, name)
	}

	if len(names) != 2 {
		t.Fatalf("got %d rows, want 2", len(names))
	}
	if names[0] != "Alice" || names[1] != "Bob" {
		t.Errorf("got names %v, want [Alice Bob]", names)
	}
}

// TestReadClose verifies ReadClose automatically handles row cleanup.
func TestReadClose(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	setupTable(t, mgr)

	// Insert test data
	_, err := mgr.Query(
		"INSERT INTO users (name) VALUES (?), (?), (?)",
		"Alice", "Bob", "Charlie",
	).Exec()
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	// Test ReadClose with automatic cleanup
	var names []string
	err = mgr.Query("SELECT name FROM users ORDER BY id").ReadClose(func(rows *sql.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadClose failed: %v", err)
	}

	if len(names) != 3 {
		t.Fatalf("got %d rows, want 3", len(names))
	}
	if names[0] != "Alice" || names[1] != "Bob" || names[2] != "Charlie" {
		t.Errorf("got names %v, want [Alice Bob Charlie]", names)
	}
}

// TestUsePreparedStatements verifies the UsePreparedStatements option.
func TestUsePreparedStatements(t *testing.T) {
	opts := DefaultOptions
	opts.UsePreparedStatements = true

	mgr := newTestMgr(t, opts)
	defer mgr.Close()

	setupTable(t, mgr)

	// Query should automatically use prepared statements
	qb := mgr.Query("INSERT INTO users (name) VALUES (?)", "Alice")

	// Check that prepared flag is set from options
	if !qb.query.prepared {
		t.Error("expected query to use prepared statements when UsePreparedStatements=true")
	}

	// Execute the query
	_, err := qb.Exec()
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	// Verify data was written
	row, _ := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	var count int
	row.Scan(&count)
	if count != 1 {
		t.Errorf("got %d rows, want 1", count)
	}
}

// TestQueryBuilderDoubleRelease verifies releasing a builder twice is a no-op.
// Regression test: a double release used to put the builder in the pool twice,
// handing the same instance to two live queries (one caller's SQL executing
// with the other's args under concurrency).
func TestQueryBuilderDoubleRelease(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	qb := mgr.Query("SELECT 1")
	releaseQueryBuilder(qb)
	releaseQueryBuilder(qb) // must be a no-op, not a second pool Put

	a := mgr.Query("SELECT 1")
	b := mgr.Query("SELECT 2")
	if a == b {
		t.Fatal("pool handed the same builder to two live queries after a double release")
	}
	a.Release()
	b.Release()
}

// TestUseContextsWithoutContext verifies Options{UseContexts: true} selects
// the ctx-aware path even when no per-call or manager-level context was
// supplied. Regression test: effectiveCtx resolved to nil, so the documented
// JobTimeout/TransactionTimeout machinery silently did not apply.
func TestUseContextsWithoutContext(t *testing.T) {
	opts := DefaultOptions
	opts.UseContexts = true
	mgr := newTestMgr(t, opts)
	defer mgr.Close()

	qb := mgr.Query("SELECT 1")
	if qb.effectiveCtx() == nil {
		t.Error("query effectiveCtx = nil with UseContexts on")
	}
	qb.Release()

	if mgr.Transaction().effectiveCtx() == nil {
		t.Error("transaction effectiveCtx = nil with UseContexts on")
	}
	if mgr.TransactionFunc(func(tx *sql.Tx) (any, error) { return nil, nil }).effectiveCtx() == nil {
		t.Error("transaction-func effectiveCtx = nil with UseContexts on")
	}
}

// TestJobTimeoutBoundsRunawayQuery verifies JobTimeout actually interrupts a
// runaway statement when UseContexts is on with no context supplied. Before
// the effectiveCtx fix this test would hang: the job ran on the bare
// (uncancellable) path and the recursive CTE never terminated.
func TestJobTimeoutBoundsRunawayQuery(t *testing.T) {
	opts := DefaultOptions
	opts.UseContexts = true
	opts.JobTimeout = 100 * time.Millisecond
	mgr := newTestMgr(t, opts)
	defer mgr.Close()

	start := time.Now()
	_, err := mgr.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c").Exec()
	if err == nil {
		t.Fatal("runaway query returned nil error; JobTimeout did not apply")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("runaway query ran %v before failing; JobTimeout (100ms) did not bound it", elapsed)
	}
}
