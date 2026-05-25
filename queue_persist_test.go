package qwr

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

// These tests exercise the on-disk behaviour of the failure queues, which
// in-memory runs cannot cover: persistence on close, overflow-to-disk, and
// graceful degradation when the queue's DB path is unwritable.

// TestRetryQueueFlushOnClose verifies retry-backlog entries are written to the
// queue's DB on Close when persistence is configured.
func TestRetryQueueFlushOnClose(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		queueDB := filepath.Join(t.TempDir(), "retry.db")

		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100, DBPath: queueDB}). // auto-retry off: entries stay in the backlog
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		busy := codedError{code: 5, msg: "database is locked"}
		mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: 1, Err: busy})
		mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: 2, Err: busy})

		if err := mgr.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		if got := countErrorLog(t, queueDB); got != 2 {
			t.Errorf("retry DB has %d rows after close, want 2", got)
		}
	})
}

// TestErrorQueueOverflowPersists verifies entries evicted on overflow are
// written to the queue's DB.
func TestErrorQueueOverflowPersists(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		queueDB := filepath.Join(t.TempDir(), "errors.db")

		mgr, err := New(dsn).
			ErrorQueue(QueueConfig{MaxSize: 2, DBPath: queueDB}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		// Five terminal failures into a queue of size 2: three are evicted to
		// disk while two remain in memory (not yet flushed).
		constraint := codedError{code: 19, msg: "constraint failed"}
		for i := int64(1); i <= 5; i++ {
			mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: i, Err: constraint})
		}

		if got := countErrorLog(t, queueDB); got != 3 {
			t.Errorf("error DB has %d rows after overflow, want 3", got)
		}
	})
}

// TestQueueDBUnwritableDegrades verifies a queue whose DBPath is unwritable
// still opens and captures failures in memory, rather than failing the manager.
func TestQueueDBUnwritableDegrades(t *testing.T) {
	roDir := filepath.Join(t.TempDir(), "ro")
	if err := os.Mkdir(roDir, 0o500); err != nil { // read + execute, no write
		t.Fatalf("mkdir: %v", err)
	}
	badPath := filepath.Join(roDir, "errors.db")

	mgr, err := New(testDSN(t)).
		ErrorQueue(QueueConfig{MaxSize: 10, DBPath: badPath}).
		Open()
	if err != nil {
		t.Fatalf("manager should open despite an unwritable queue DB: %v", err)
	}

	mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: 1, Err: codedError{code: 19, msg: "constraint"}})

	if _, found := mgr.ErrorByID(1); !found {
		t.Error("failure not captured in memory when the queue DB is unwritable")
	}
	if err := mgr.Close(); err != nil {
		t.Errorf("close returned error: %v", err)
	}
}

// countErrorLog opens the queue DB file and counts error_log rows.
func countErrorLog(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open queue db: %v", err)
	}
	defer db.Close()

	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM error_log").Scan(&n); err != nil {
		t.Fatalf("count error_log: %v", err)
	}
	return n
}
