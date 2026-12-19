package qwr

import (
	"context"
	"database/sql"
	"errors"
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
	if count := readCount(t, mgr, "SELECT COUNT(*) FROM users"); count != 1 {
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

// TestGenIDPreassignsJobID verifies GenID fixes the job ID a terminal verb runs
// under, exposed via QueryBuilder.ID(), and that a verb still auto-assigns an ID
// when the caller did not call GenID. Regression test: verbs used to regenerate
// the ID unconditionally, discarding a caller's GenID.
func TestGenIDPreassignsJobID(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	// Async runs under the pre-generated ID.
	qa := mgr.Query("INSERT INTO users (name) VALUES (?)", "a").GenID()
	want := qa.ID()
	if want == "" {
		t.Fatal("GenID assigned no id")
	}
	got, err := qa.Async()
	if err != nil {
		t.Fatalf("Async: %v", err)
	}
	if got != want {
		t.Errorf("Async ran under id %s, want the pre-set %s", got, want)
	}

	// Write reports the pre-generated ID in its result.
	qw := mgr.Query("INSERT INTO users (name) VALUES (?)", "b").GenID()
	wid := qw.ID()
	res, err := qw.Write()
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if res.ID() != wid {
		t.Errorf("Write result id = %s, want the pre-set %s", res.ID(), wid)
	}

	// Without GenID, an ID is still assigned automatically.
	if auto, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "c").Async(); err != nil {
		t.Fatalf("Async auto: %v", err)
	} else if auto == "" {
		t.Error("auto-assigned id is empty")
	}
}

// TestGenIDCorrelatesWithErrorQueue verifies the original purpose of a
// pre-generated ID: a failed async job is findable in the failure queue under
// the ID the caller learned before submitting.
func TestGenIDCorrelatesWithErrorQueue(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	qb := mgr.Query("INSERT INTO missing_table (x) VALUES (?)", 1).GenID()
	id := qb.ID()
	if _, err := qb.Async(); err != nil {
		t.Fatalf("Async: %v", err)
	}
	if !eventually(func() bool { _, found := mgr.ErrorByID(id); return found }) {
		t.Errorf("failed async job not findable via ErrorByID(%s) under the pre-set id", id)
	}
}

// TestBareJobIgnoresJobTimeout is the bare-path counterpart of
// TestJobTimeoutBoundsRunawayQuery: with UseContexts off (the default), a job
// runs on the non-context path where JobTimeout deliberately does not apply
// (see the Two Execution Paths section of the package docs). A statement that
// takes far longer than JobTimeout must still complete successfully.
func TestBareJobIgnoresJobTimeout(t *testing.T) {
	opts := DefaultOptions
	opts.JobTimeout = time.Millisecond // would trip instantly on the ctx path
	mgr := newTestMgr(t, opts)
	defer mgr.Close()

	// Bounded recursive CTE: slow enough to exceed JobTimeout many times
	// over, but terminating on its own (a bare job cannot be interrupted, so
	// an unbounded statement would hang the test by design).
	_, err := mgr.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c").Exec()
	if err != nil {
		t.Fatalf("bare job failed: %v (JobTimeout must not apply on the non-context path)", err)
	}
}

func TestDirectWriteContextTimeoutAndDispatch(t *testing.T) {
	t.Run("honours JobTimeout on context path", func(t *testing.T) {
		opts := DefaultOptions
		opts.UseContexts = true
		opts.JobTimeout = time.Millisecond
		mgr := newTestMgr(t, opts)
		defer mgr.Close()

		_, err := mgr.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c").Write()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Write() = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("emits DispatchDirect", func(t *testing.T) {
		mgr := newTestMgr(t, DefaultOptions)
		defer mgr.Close()
		setupTable(t, mgr)

		var got DispatchMode = -1
		mgr.Subscribe(func(e Event) {
			if e.Type == EventDirectWriteCompleted {
				got = e.Dispatch
			}
		})

		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if got != DispatchDirect {
			t.Errorf("Event.Dispatch = %v, want DispatchDirect", got)
		}
	})

	t.Run("Read validates SQL before reader enabled check", func(t *testing.T) {
		mgr, err := New(testDSN(t), Options{EnableReader: false, EnableWriter: true}).Open()
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer mgr.Close()

		if _, err := mgr.Query("").Read(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("Read(\"\") = %v, want ErrInvalidQuery", err)
		}
		if _, err := mgr.Query("").ReadRow(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("ReadRow(\"\") = %v, want ErrInvalidQuery", err)
		}
	})
}

func TestQueryVerbPreconditions(t *testing.T) {
	t.Run("validation wins over writer disabled", func(t *testing.T) {
		mgr, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if _, err := mgr.Query("").Exec(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("Exec = %v, want ErrInvalidQuery", err)
		}
		if _, err := mgr.Query("").Async(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("Async = %v, want ErrInvalidQuery", err)
		}
		if _, err := mgr.Query("").Submit().Wait(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("Submit = %v, want ErrInvalidQuery", err)
		}
		if _, err := mgr.Query("").Batch(); !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("Batch = %v, want ErrInvalidQuery", err)
		}
	})

	t.Run("writer disabled across verbs", func(t *testing.T) {
		mgr, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if _, err := mgr.Query("INSERT INTO t VALUES (1)").Write(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Write = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Query("INSERT INTO t VALUES (1)").Exec(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Exec = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Query("INSERT INTO t VALUES (1)").Async(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Async = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Query("INSERT INTO t VALUES (1)").Batch(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Batch = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Query("INSERT INTO t VALUES (1)").Submit().Wait(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Submit = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Transaction().Add("INSERT INTO t VALUES (1)").Exec(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Transaction.Exec = %v, want ErrWriterDisabled", err)
		}
		if _, err := mgr.Transaction().Add("INSERT INTO t VALUES (1)").Write(); !errors.Is(err, ErrWriterDisabled) {
			t.Errorf("Transaction.Write = %v, want ErrWriterDisabled", err)
		}
	})
}
