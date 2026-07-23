package qwr

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
)

// A minimal database/sql driver whose connection panics on a sentinel query and
// behaves benignly otherwise (so profile PRAGMA application during Open still
// succeeds). This injects a panic at exactly the point we choose, the way a real
// driver bug or an internal panic would surface during write execution.

const panicSentinel = "__PANIC__"

func init() {
	sql.Register("qwrpanic", panicDriver{})
}

type panicDriver struct{}

func (panicDriver) Open(string) (driver.Conn, error) { return panicConn{}, nil }

type panicConn struct{}

func (panicConn) Prepare(string) (driver.Stmt, error) { return panicStmt{}, nil }
func (panicConn) Close() error                        { return nil }
func (panicConn) Begin() (driver.Tx, error)           { return panicTx{}, nil }

func (panicConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(q, panicSentinel) {
		panic("simulated driver panic")
	}
	return panicResult{}, nil
}

func (panicConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, panicSentinel) {
		panic("simulated driver panic")
	}
	return emptyRows{}, nil
}

type panicStmt struct{}

func (panicStmt) Close() error                               { return nil }
func (panicStmt) NumInput() int                              { return -1 }
func (panicStmt) Exec([]driver.Value) (driver.Result, error) { return panicResult{}, nil }
func (panicStmt) Query([]driver.Value) (driver.Rows, error)  { return emptyRows{}, nil }

type panicTx struct{}

func (panicTx) Commit() error   { return nil }
func (panicTx) Rollback() error { return nil }

type panicResult struct{}

func (panicResult) LastInsertId() (int64, error) { return 0, nil }
func (panicResult) RowsAffected() (int64, error) { return 0, nil }

type emptyRows struct{}

func (emptyRows) Columns() []string         { return nil }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

// TestWorkerSurvivesPanic verifies that a panic during write execution is
// recovered: it fails just that job (with ErrJobPanicked) and the worker keeps
// running, rather than escaping the worker goroutine and crashing the process.
func TestWorkerSurvivesPanic(t *testing.T) {
	writer, err := sql.Open("qwrpanic", "")
	if err != nil {
		t.Fatalf("open writer: %v", err)
	}
	mgr, err := NewSQL(nil, writer).Open()
	if err != nil {
		t.Fatalf("manager open: %v", err)
	}
	defer mgr.Close()

	// A write that panics inside the driver must come back as a failed job, not
	// crash the process.
	_, err = mgr.Query("INSERT INTO t (a) VALUES (?) /* "+panicSentinel+" */", 1).Exec()
	if err == nil {
		t.Fatal("expected the panicking job to return an error")
	}
	if !errors.Is(err, ErrJobPanicked) {
		t.Fatalf("expected ErrJobPanicked, got: %v", err)
	}

	// The worker must still be alive: a subsequent benign write succeeds.
	if _, err := mgr.Query("INSERT INTO t (a) VALUES (?)", 2).Exec(); err != nil {
		t.Fatalf("worker did not survive the panic; follow-up job failed: %v", err)
	}
}

// TestPanickedBatchRoutesMembersToFailureQueues: a panic recovered by runJob
// produces a completion whose value is nil, and route's batchOp case silently
// returns when the *batchResult assertion fails. AGENTS.md's backstop says
// async failures are always captured; the members must be findable under the
// job IDs the caller was given, as the shutdown abandonment path already
// guarantees.
func TestPanickedBatchRoutesMembersToFailureQueues(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	q1 := Query{id: nextJobID(), SQL: "INSERT INTO users (id) VALUES (1)", async: true}
	q2 := Query{id: nextJobID(), SQL: "INSERT INTO users (id) VALUES (2)", async: true}
	injectCompletion(mgr,
		bareBatch{batch: batchJob{Queries: []Query{q1, q2}, id: nextJobID()}},
		jobResult{err: ErrJobPanicked}, DispatchAsync)

	if !eventually(func() bool {
		_, f1 := mgr.ErrorByID(q1.id)
		_, f2 := mgr.ErrorByID(q2.id)
		return f1 && f2
	}) {
		t.Fatal("panicked batch left no member statements in the failure queues; the writes vanished without a trace")
	}
}
