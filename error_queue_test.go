package qwr

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestErrorQueue(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "retry queue flushes on close",
			run: func(t *testing.T) {
				eachBackend(t, func(t *testing.T, dsn string) {
					queueDB := filepath.Join(t.TempDir(), "retry.db")

					manager, err := New(dsn).
						RetryQueue(RetryQueueConfig{MaxSize: 100, DBPath: queueDB}).
						Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}

					busy := codedError{code: 5, msg: "database is locked"}
					injectFailure(manager, "1", DispatchAsync, busy)
					injectFailure(manager, "2", DispatchAsync, busy)

					if err := manager.Close(); err != nil {
						t.Fatalf("close: %v", err)
					}

					if got := countErrorLog(t, queueDB); got != 2 {
						t.Errorf("retry DB has %d rows after close, want 2", got)
					}
				})
			},
		},
		{
			name: "overflow persists evicted entries",
			run: func(t *testing.T) {
				eachBackend(t, func(t *testing.T, dsn string) {
					queueDB := filepath.Join(t.TempDir(), "errors.db")

					manager, err := New(dsn).
						ErrorQueue(QueueConfig{MaxSize: 2, DBPath: queueDB}).
						Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer closeResource(t, manager)

					constraint := codedError{code: 19, msg: "constraint failed"}
					for i := 1; i <= 5; i++ {
						injectFailure(manager, JobID(fmt.Sprintf("%d", i)), DispatchAsync, constraint)
					}

					if !eventually(func() bool { return countErrorLog(t, queueDB) == 3 }) {
						t.Errorf("error DB has %d rows after overflow, want 3", countErrorLog(t, queueDB))
					}
				})
			},
		},
		{
			name: "audit log applies profile and sqlite timestamps",
			run: func(t *testing.T) {
				queueDB := filepath.Join(t.TempDir(), "nested", "errors.db")

				manager, err := New(testDSN(t)).
					ErrorQueue(QueueConfig{MaxSize: 10, DBPath: queueDB}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				injectFailure(manager, "1", DispatchAsync, codedError{code: 19, msg: "constraint failed"})
				if err := manager.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}

				db, err := sql.Open("sqlite", queueDB)
				if err != nil {
					t.Fatalf("open queue db: %v", err)
				}
				defer closeResource(t, db)

				var pageSize int
				if err := db.QueryRow("PRAGMA page_size").Scan(&pageSize); err != nil {
					t.Fatalf("page_size: %v", err)
				}
				if pageSize != 8192 {
					t.Errorf("page_size = %d, want 8192", pageSize)
				}

				var readable int
				if err := db.QueryRow("SELECT COUNT(*) FROM error_log WHERE datetime(first_error_at) IS NOT NULL AND datetime(last_error_at) IS NOT NULL").Scan(&readable); err != nil {
					t.Fatalf("count readable timestamps: %v", err)
				}
				if readable != 1 {
					t.Errorf("rows with datetime()-readable timestamps = %d, want 1", readable)
				}
			},
		},
		{
			name: "unwritable path degrades to in-memory",
			run: func(t *testing.T) {
				roDir := filepath.Join(t.TempDir(), "ro")
				if err := os.Mkdir(roDir, 0o500); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
				badPath := filepath.Join(roDir, "errors.db")

				manager, err := New(testDSN(t)).
					ErrorQueue(QueueConfig{MaxSize: 10, DBPath: badPath}).
					Open()
				if err != nil {
					t.Fatalf("manager should open despite unwritable queue DB: %v", err)
				}

				injectFailure(manager, "1", DispatchAsync, codedError{code: 19, msg: "constraint"})

				if !eventually(func() bool { _, found := manager.ErrorByID("1"); return found }) {
					t.Error("failure not captured in memory when queue DB is unwritable")
				}
				if err := manager.Close(); err != nil {
					t.Errorf("close returned error: %v", err)
				}
			},
		},
		{
			name: "RemoveError deletes stored entry",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				id := nextJobID()
				manager.errorQueue.store(JobError{JobID: id, Err: errors.New("boom")})
				if _, found := manager.ErrorByID(id); !found {
					t.Fatal("precondition: error not stored")
				}
				if !manager.RemoveError(id) {
					t.Error("RemoveError returned false for existing entry")
				}
				if _, found := manager.ErrorByID(id); found {
					t.Error("error still present after RemoveError")
				}
				if manager.RemoveError(id) {
					t.Error("RemoveError returned true for absent entry")
				}
			},
		},
		{
			name: "refresh emits EventErrorStored",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				var mu sync.Mutex
				stored := 0
				events.subscribe(func(e Event) {
					if e.Type == EventErrorStored {
						mu.Lock()
						stored++
						mu.Unlock()
					}
				})

				eq := newErrorQueue(events, nil, "retry", 10, "")
				je := queryJobError(query{SQL: "INSERT INTO t (v) VALUES (1)", id: nextJobID()}, errors.New("database is locked"), 0)
				eq.store(je)
				je.Attempt++
				eq.store(je)

				mu.Lock()
				defer mu.Unlock()
				if stored != 2 {
					t.Errorf("EventErrorStored emitted %d times, want 2", stored)
				}
			},
		},
		{
			name: "audit log write failure emits EventErrorPersistFailed",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				var mu sync.Mutex
				var persistFailed []Event
				events.subscribeFiltered(func(e Event) {
					if e.Type == EventErrorPersistFailed {
						mu.Lock()
						persistFailed = append(persistFailed, e)
						mu.Unlock()
					}
				}, ErrorEvents())

				dbPath := filepath.Join(t.TempDir(), "audit.db")
				eq := newErrorQueue(events, nil, "errors", 10, dbPath)
				// Drop the error_log table so persisting on close fails cleanly.
				if _, err := eq.db.Exec("DROP TABLE error_log"); err != nil {
					t.Fatalf("drop error_log: %v", err)
				}

				id := nextJobID()
				eq.store(queryJobError(query{SQL: "INSERT INTO t VALUES (1)", id: id}, errors.New("boom"), 0))

				if err := eq.close(); err == nil {
					t.Fatal("expected eq.close() to return persist error")
				}

				mu.Lock()
				defer mu.Unlock()
				if len(persistFailed) != 1 {
					t.Fatalf("EventErrorPersistFailed count = %d, want 1", len(persistFailed))
				}
				if persistFailed[0].JobID != id || persistFailed[0].Err == nil {
					t.Errorf("unexpected EventErrorPersistFailed payload: %+v", persistFailed[0])
				}
			},
		},
		{
			name: "ClearErrors and ClearRetryable empty their queues",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				manager.errorQueue.store(JobError{JobID: nextJobID(), Err: errors.New("terminal")})
				manager.retryQueue.store(JobError{JobID: nextJobID(), Err: errors.New("retryable")})

				if len(manager.Errors()) != 1 || len(manager.Retryable()) != 1 {
					t.Fatalf("precondition: errors=%d retryable=%d, want 1 each", len(manager.Errors()), len(manager.Retryable()))
				}

				manager.ClearErrors()
				if got := len(manager.Errors()); got != 0 {
					t.Errorf("Errors after ClearErrors = %d, want 0", got)
				}
				if got := len(manager.Retryable()); got != 1 {
					t.Errorf("Retryable affected by ClearErrors = %d, want 1", got)
				}

				manager.ClearRetryable()
				if got := len(manager.Retryable()); got != 0 {
					t.Errorf("Retryable after ClearRetryable = %d, want 0", got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestJobError(t *testing.T) {
	je := JobError{
		JobID:     "job-42",
		JobType:   JobTypeQuery,
		Err:       errors.New("database is locked"),
		Attempt:   2,
		timestamp: time.Now().Add(-50 * time.Millisecond),
		strategy:  RetryStrategyExponential,
	}

	got := je.String()
	for _, want := range []string{"job-42", "query", "database is locked", "Attempt:2"} {
		if !strings.Contains(got, want) {
			t.Errorf("JobError.String() = %q, missing %q", got, want)
		}
	}
	if age := je.Age(); age < 40*time.Millisecond {
		t.Errorf("JobError.Age() = %v, want >= 40ms", age)
	}
	if je.Strategy() != RetryStrategyExponential {
		t.Errorf("JobError.Strategy() = %v, want RetryStrategyExponential", je.Strategy())
	}
	if !je.Retryable() {
		t.Error("JobError.Retryable() = false, want true")
	}
}

func countErrorLog(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open queue db: %v", err)
	}
	defer closeResource(t, db)

	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM error_log").Scan(&n); err != nil {
		t.Fatalf("count error_log: %v", err)
	}
	return n
}
