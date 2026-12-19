package qwr

import (
	"errors"
	"path/filepath"
	"testing"
)

// TestQueryVerbErrorPrecedence pins the order the queued verbs check their
// preconditions. Validation comes first: an empty statement is the caller's own
// mistake and is reported as such even when the writer is unavailable too, so
// fixing one problem does not just surface a different error. The three verbs
// must agree, since they are the same decision reached three ways.
func TestQueryVerbErrorPrecedence(t *testing.T) {
	mgr, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
	if err != nil {
		t.Fatalf("open reader-only: %v", err)
	}
	defer mgr.Close()

	// Both an empty statement and a disabled writer. Validation wins.
	if _, err := mgr.Query("").Exec(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Exec = %v, want ErrInvalidQuery to win over ErrWriterDisabled", err)
	}
	if _, err := mgr.Query("").Async(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Async = %v, want ErrInvalidQuery to win over ErrWriterDisabled", err)
	}
	if _, err := mgr.Query("").Submit().Wait(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Submit = %v, want ErrInvalidQuery to win over ErrWriterDisabled", err)
	}
	if _, err := mgr.Query("").Batch(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Batch = %v, want ErrInvalidQuery to win over ErrWriterDisabled", err)
	}
}

// TestWriterDisabled verifies every write verb reports ErrWriterDisabled on a
// reader-only manager (EnableWriter: false).
func TestWriterDisabled(t *testing.T) {
	mgr, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
	if err != nil {
		t.Fatalf("open reader-only: %v", err)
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
}

// TestDatabaseName verifies Database() returns the base filename of the path.
func TestDatabaseName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mydb.sqlite")
	mgr, err := New(path).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	if got := mgr.Database(); got != "mydb.sqlite" {
		t.Errorf("Database() = %q, want mydb.sqlite", got)
	}
}

// TestRemoveError verifies RemoveError drops a specific dead-letter entry and
// reports whether one was present.
func TestRemoveError(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	id := nextJobID()
	mgr.errorQueue.store(JobError{JobID: id, Err: errors.New("boom")})
	if _, found := mgr.ErrorByID(id); !found {
		t.Fatal("precondition: error not stored")
	}
	if !mgr.RemoveError(id) {
		t.Error("RemoveError returned false for an existing entry")
	}
	if _, found := mgr.ErrorByID(id); found {
		t.Error("error still present after RemoveError")
	}
	if mgr.RemoveError(id) {
		t.Error("RemoveError returned true for an absent entry")
	}
}

// TestSetSecureDelete verifies the secure_delete pragma toggle runs through the
// writer, and reports ErrWriterDisabled when there is no writer.
func TestSetSecureDelete(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	if err := mgr.SetSecureDelete(true); err != nil {
		t.Errorf("SetSecureDelete(true): %v", err)
	}
	if err := mgr.SetSecureDelete(false); err != nil {
		t.Errorf("SetSecureDelete(false): %v", err)
	}

	ro, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
	if err != nil {
		t.Fatalf("open reader-only: %v", err)
	}
	defer ro.Close()
	if err := ro.SetSecureDelete(true); !errors.Is(err, ErrWriterDisabled) {
		t.Errorf("SetSecureDelete on reader-only = %v, want ErrWriterDisabled", err)
	}
}
