package qwr

import (
	"testing"
	"time"
)

// codedError is a test error that exposes a SQLite result code so ClassifyError
// classifies it deterministically. Code 5 is SQLITE_BUSY, a retriable lock error;
// code 19 is SQLITE_CONSTRAINT, a terminal one.
type codedError struct {
	code int
	msg  string
}

func (e codedError) Error() string { return e.msg }
func (e codedError) Code() int     { return e.code }

// TestDispatchBoundary verifies that only async failures are captured. Sync
// (Execute) and direct (Write) failures are returned to the caller and must
// never enter the retry or dead-letter queues.
func TestDispatchBoundary(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		busy := codedError{code: 5, msg: "database is locked"}

		// Sync failure: must not be captured in either queue.
		mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchSync, JobID: 1, Err: busy})
		if _, found := mgr.RetryByID(1); found {
			t.Error("sync failure entered the retry queue; it must not")
		}
		if _, found := mgr.ErrorByID(1); found {
			t.Error("sync failure entered the dead-letter queue; it must not")
		}

		// Async retriable failure: captured in the retry backlog. A long
		// BaseDelay keeps the scheduled retry pending (cancelled on Close).
		mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: 2, Err: busy})
		if _, found := mgr.RetryByID(2); !found {
			t.Error("async retriable failure was not captured in the retry queue")
		}
	})
}

// TestDeadLetterRouting verifies non-retriable async failures go to the
// dead-letter queue, not the retry backlog.
func TestDeadLetterRouting(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100}). // auto-retry off
			ErrorQueue(QueueConfig{MaxSize: 100}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		// Code 19 is SQLITE_CONSTRAINT: non-retriable, terminal.
		constraint := codedError{code: 19, msg: "UNIQUE constraint failed"}
		mgr.events.Emit(Event{Type: EventJobFailed, JobType: JobTypeQuery, Dispatch: DispatchAsync, JobID: 7, Err: constraint})

		if _, found := mgr.RetryByID(7); found {
			t.Error("non-retriable failure entered the retry queue; it must go to dead-letter")
		}
		if _, found := mgr.ErrorByID(7); !found {
			t.Error("non-retriable failure was not captured in the dead-letter queue")
		}
	})
}
