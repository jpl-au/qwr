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
// (Exec) and direct (Write) failures are returned to the caller and must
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

		// A sync failure followed by an async one. The router drains its channel
		// in order on a single goroutine, so once the async failure (id 2) is
		// captured the sync one (id 1) has already been processed and rejected.
		injectFailure(mgr, "1", DispatchSync, busy)
		injectFailure(mgr, "2", DispatchAsync, busy)

		// Async retriable failure: captured in the retry backlog. A long
		// BaseDelay keeps the scheduled retry pending (cancelled on Close).
		if !eventually(func() bool { _, found := mgr.RetryByID("2"); return found }) {
			t.Error("async retriable failure was not captured in the retry queue")
		}

		// Sync failure: must not be captured in either queue.
		if _, found := mgr.RetryByID("1"); found {
			t.Error("sync failure entered the retry queue; it must not")
		}
		if _, found := mgr.ErrorByID("1"); found {
			t.Error("sync failure entered the dead-letter queue; it must not")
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
		injectFailure(mgr, "7", DispatchAsync, constraint)

		if !eventually(func() bool { _, found := mgr.ErrorByID("7"); return found }) {
			t.Error("non-retriable failure was not captured in the dead-letter queue")
		}
		if _, found := mgr.RetryByID("7"); found {
			t.Error("non-retriable failure entered the retry queue; it must go to dead-letter")
		}
	})
}
