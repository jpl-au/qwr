package qwr

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

// TestContextCancellation verifies context cancellation works.
func TestContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	opts := DefaultOptions
	opts.UseContexts = true

	mgr, err := New(testDSN(t), opts).WithContext(ctx).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	defer mgr.Close()

	setupTable(t, mgr)

	// Cancel context before query
	cancel()

	// The read must fail with the cancellation, not incidentally.
	_, err = mgr.Query("SELECT * FROM users").Read()
	if !errors.Is(err, context.Canceled) {
		t.Errorf("read after cancel err = %v, want context.Canceled", err)
	}
}

// TestEventsEmitted verifies events are emitted during manager lifecycle.
func TestEventsEmitted(t *testing.T) {
	var mu sync.Mutex
	var received []EventType

	handler := func(e Event) {
		mu.Lock()
		received = append(received, e.Type)
		mu.Unlock()
	}

	mgr, err := New("file::memory:?cache=shared", DefaultOptions).
		Subscribe(handler).
		Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	// Close to trigger closing/closed events
	if err := mgr.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	// Should have at least: EventWorkerStarted, EventManagerOpened,
	// EventShutdownStarted, EventWorkerStopped, EventShutdownComplete
	hasOpened := false
	hasClosing := false
	hasClosed := false
	for _, et := range received {
		switch et {
		case EventManagerOpened:
			hasOpened = true
		case EventShutdownStarted:
			hasClosing = true
		case EventShutdownComplete:
			hasClosed = true
		}
	}

	if !hasOpened {
		t.Error("expected EventManagerOpened to be emitted")
	}
	if !hasClosing {
		t.Error("expected EventShutdownStarted to be emitted")
	}
	if !hasClosed {
		t.Error("expected EventShutdownComplete to be emitted")
	}
}

// TestCheckpointOnClose verifies WAL checkpoint runs on close.
func TestCheckpointOnClose(t *testing.T) {
	// Create temp directory for test database
	tmpDir := t.TempDir()

	dbPath := filepath.Join(tmpDir, "test.db")
	walPath := dbPath + "-wal"

	// Create manager with checkpoint.Truncate
	mgr, err := New(dbPath).
		Checkpoint(checkpoint.Truncate).
		Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	// Create table and insert data to generate WAL activity
	_, err = mgr.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec()
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	for i := range 100 {
		_, err = mgr.Query("INSERT INTO users (name) VALUES (?)", "User").Exec()
		if err != nil {
			t.Fatalf("insert %d failed: %v", i, err)
		}
	}

	// Check WAL file exists and has content before close
	walInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("WAL file should exist before close: %v", err)
	}
	if walInfo.Size() == 0 {
		t.Fatal("WAL file should have content before close")
	}
	t.Attr("wal_size_bytes", strconv.FormatInt(walInfo.Size(), 10))

	// Close manager (should run checkpoint)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	// Check WAL file is truncated to zero
	walInfo, err = os.Stat(walPath)
	if err != nil {
		// WAL file might be completely removed, which is also acceptable
		if os.IsNotExist(err) {
			t.Log("WAL file removed after truncate checkpoint")
			return
		}
		t.Fatalf("failed to stat WAL after close: %v", err)
	}

	if walInfo.Size() != 0 {
		t.Errorf("WAL file should be truncated to 0 bytes, got %d", walInfo.Size())
	} else {
		t.Log("WAL file truncated to 0 bytes")
	}
}

// TestOpenRelativePath verifies that a relative path like
// .llmd/llmd.db opens correctly. Relative paths must be resolved
// to absolute before building the file: URI in the DSN.
func TestOpenRelativePath(t *testing.T) {
	dir := t.TempDir()
	orig, _ := os.Getwd()
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(orig)

	if err := os.MkdirAll(".llmd", 0755); err != nil {
		t.Fatal(err)
	}

	mgr, err := New(".llmd/test.db").Open()
	if err != nil {
		t.Fatalf("failed to open with relative path: %v", err)
	}
	defer mgr.Close()

	// Verify it actually works.
	if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Write(); err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	// Verify the file exists on disk.
	if _, err := os.Stat(filepath.Join(dir, ".llmd", "test.db")); err != nil {
		t.Fatalf("database file not created: %v", err)
	}
}

// TestCheckpointMode verifies checkpoint.Mode values.
func TestCheckpointMode(t *testing.T) {
	tests := []struct {
		mode checkpoint.Mode
		want string
	}{
		{checkpoint.None, ""},
		{checkpoint.Passive, "PASSIVE"},
		{checkpoint.Full, "FULL"},
		{checkpoint.Restart, "RESTART"},
		{checkpoint.Truncate, "TRUNCATE"},
	}

	for _, tt := range tests {
		if string(tt.mode) != tt.want {
			t.Errorf("checkpoint.Mode %q != %q", tt.mode, tt.want)
		}
	}
}

// TestFreshDatabaseUsesWriterPageSize verifies the writer profile's page_size
// takes effect when a fresh database file is created. Regression test: the
// reader pool used to open (and ping) first, and the modernc driver applies
// DSN _pragma parameters in sorted order (journal_mode before page_size), so
// a fresh file was always initialised at the 4096 default instead of
// WriteBalanced's 8192.
func TestFreshDatabaseUsesWriterPageSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fresh.db")
	mgr, err := New(path).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// First touch is a write, so the writer connection initialises the file.
	setupTable(t, mgr)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Inspect the file with a plain connection carrying no DSN pragmas, on a
	// single connection so the header read and the pragma query share it.
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&n); err != nil {
		t.Fatalf("read: %v", err)
	}
	var pageSize int
	if err := db.QueryRow("PRAGMA page_size").Scan(&pageSize); err != nil {
		t.Fatalf("page_size: %v", err)
	}
	if pageSize != 8192 {
		t.Errorf("fresh database page_size = %d, want 8192 (WriteBalanced)", pageSize)
	}
}

// TestContextCancelInterruptsRunningStatement verifies that cancelling a
// per-call context interrupts a statement that is already executing (the
// driver receives sqlite3_interrupt), not just one still queued. The proof
// that the statement was actually interrupted is that the writer is free
// afterwards: a follow-up write completes promptly instead of wedging behind
// a runaway statement.
func TestContextCancelInterruptsRunningStatement(t *testing.T) {
	opts := DefaultOptions
	opts.UseContexts = true
	opts.JobTimeout = time.Hour // don't let the timeout mask the cancellation
	mgr := newTestMgr(t, opts)
	defer mgr.Close()
	setupTable(t, mgr)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		// A recursive CTE that never terminates on its own.
		_, err := mgr.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c").
			WithContext(ctx).Exec()
		done <- err
	}()

	time.Sleep(150 * time.Millisecond) // let the statement start running
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Exec after cancel = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not return; the running statement was not interrupted")
	}

	// The writer must be free: if the runaway statement were still spinning
	// (not interrupted), this queued write would time out behind it.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "after").WithContext(ctx2).Exec(); err != nil {
		t.Fatalf("writer wedged after cancellation (statement not interrupted): %v", err)
	}
}

// TestBareStatementRunsToCompletion is the bare-path counterpart of
// TestContextCancelInterruptsRunningStatement: a bare job has no cancellation
// lever at all. Once accepted onto the queue it executes, full stop; the only
// way to observe it is to wait. This pins the non-context path's contract
// (see the Two Execution Paths section of the package docs).
func TestBareStatementRunsToCompletion(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	t.Cleanup(func() { mgr.Close() })
	setupTable(t, mgr)

	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	id, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'bare')").Async()
	if err != nil {
		t.Fatalf("Async: %v", err)
	}
	releaseOnce()

	if !eventually(func() bool { return readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE id = 1") == 1 }) {
		t.Fatal("accepted bare job did not execute")
	}
	if _, found := mgr.ErrorByID(id); found {
		t.Error("bare job landed in the failure queues despite succeeding")
	}
}

// TestManagerContextCancelSignalsUncancellableWork verifies the cancellation
// signal for the two-path design: cancelling a manager-level context while
// work is still queued or executing emits EventUncancellableWork once with the
// remaining depth, because that work continues rather than stopping (ctx-tier
// jobs cancel themselves; bare work, like the op occupying the worker here,
// has no cancellation lever at all). Companion case: cancelling an idle
// manager emits nothing.
func TestManagerContextCancelSignalsUncancellableWork(t *testing.T) {
	t.Run("work queued", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		mgr, err := New(testDSN(t)).WithContext(ctx).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { mgr.Close() })
		getEvents := collectEvents(mgr)
		setupTable(t, mgr)

		release := occupyActor(t, mgr)
		releaseOnce := sync.OnceFunc(func() { close(release) })
		t.Cleanup(releaseOnce)
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'queued')").Async(); err != nil {
			t.Fatalf("Async: %v", err)
		}

		cancel()
		if !eventually(func() bool {
			for _, e := range getEvents() {
				if e.Type == EventUncancellableWork {
					return e.Depth >= 1
				}
			}
			return false
		}) {
			t.Fatal("cancelling the manager context with work queued did not emit EventUncancellableWork")
		}
		releaseOnce()
	})

	t.Run("idle", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		mgr, err := New(testDSN(t)).WithContext(ctx).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()
		getEvents := collectEvents(mgr)

		cancel()
		time.Sleep(50 * time.Millisecond) // give the watcher a chance to (wrongly) fire
		for _, e := range getEvents() {
			if e.Type == EventUncancellableWork {
				t.Fatal("EventUncancellableWork emitted with no work queued or executing")
			}
		}
	})
}

func TestManagerMetadataAndSettings(t *testing.T) {
	t.Run("database name", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mydb.sqlite")
		mgr, err := New(path).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()
		if got := mgr.Database(); got != "mydb.sqlite" {
			t.Errorf("Database() = %q, want mydb.sqlite", got)
		}
	})

	t.Run("writer max open conns forced to 1", func(t *testing.T) {
		mgr, err := New(testDSN(t)).
			Writer(profile.WriteBalanced().WithMaxOpenConns(5)).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if got := mgr.writer.Stats().MaxOpenConnections; got != 1 {
			t.Errorf("writer MaxOpenConnections = %d, want 1", got)
		}
	})

	t.Run("profiles and inspection", func(t *testing.T) {
		mgr, err := New(testDSN(t)).
			Reader(profile.ReadBalanced()).
			Writer(profile.WriteBalanced()).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.ReaderProfile() == nil {
			t.Error("ReaderProfile() returned nil")
		}
		if mgr.WriterProfile() == nil {
			t.Error("WriterProfile() returned nil")
		}
		if errs := mgr.Errors(); len(errs) != 0 {
			t.Errorf("Errors() = %d entries, want 0", len(errs))
		}
		if _, found := mgr.ErrorByID("999"); found {
			t.Error("ErrorByID should not find absent ID")
		}
		status, err := mgr.JobStatus("999")
		if err != nil {
			t.Errorf("JobStatus: %v", err)
		}
		if status != JobStatusUnknown {
			t.Errorf("JobStatus = %q, want %q", status, JobStatusUnknown)
		}
	})

	t.Run("secure delete toggle", func(t *testing.T) {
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
	})
}
