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

func TestRunJob(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "recovers driver panic and keeps worker alive",
			run: func(t *testing.T) {
				writer, err := sql.Open("qwrpanic", "")
				if err != nil {
					t.Fatalf("open writer: %v", err)
				}
				manager, err := NewSQL(nil, writer).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				_, err = manager.Query("INSERT INTO t (a) VALUES (?) /* "+panicSentinel+" */", 1).Exec()
				if !errors.Is(err, ErrJobPanicked) {
					t.Fatalf("got %v, want ErrJobPanicked", err)
				}
				if _, err := manager.Query("INSERT INTO t (a) VALUES (?)", 2).Exec(); err != nil {
					t.Fatalf("follow-up job after panic failed: %v", err)
				}
			},
		},
		{
			name: "panicked batch routes member statements to dead-letter queue",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				q1 := query{id: nextJobID(), SQL: "INSERT INTO users (id) VALUES (1)"}
				q2 := query{id: nextJobID(), SQL: "INSERT INTO users (id) VALUES (2)"}
				injectCompletion(manager,
					bareBatch{batch: batchJob{Queries: []query{q1, q2}, id: nextJobID()}},
					jobResult{err: ErrJobPanicked}, DispatchAsync)

				if !eventually(func() bool {
					_, f1 := manager.ErrorByID(q1.id)
					_, f2 := manager.ErrorByID(q2.id)
					return f1 && f2
				}) {
					t.Fatal("panicked batch members not captured in failure queue")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
