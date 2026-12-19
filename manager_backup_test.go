package qwr

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

// TestBackup verifies database backup functionality.
func TestBackup(t *testing.T) {
	tests := []struct {
		name   string
		method backup.Method
	}{
		{"Default", backup.Default},
		{"API", backup.API},
		{"Vacuum", backup.Vacuum},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()

			src := filepath.Join(tmpDir, "source.db")
			dest := filepath.Join(tmpDir, "backup.db")

			// Create source database with data
			mgr, err := New(src).Open()
			if err != nil {
				t.Fatalf("failed to create manager: %v", err)
			}

			// Create table and insert data
			_, err = mgr.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec()
			if err != nil {
				t.Fatalf("failed to create table: %v", err)
			}

			for i := range 100 {
				_, err = mgr.Query("INSERT INTO users (name) VALUES (?)", fmt.Sprintf("User%d", i)).Exec()
				if err != nil {
					t.Fatalf("insert %d failed: %v", i, err)
				}
			}

			// Close source before backup to ensure all data is flushed
			mgr.Close()

			// Reopen for backup
			mgr, err = New(src).Open()
			if err != nil {
				t.Fatalf("failed to reopen manager: %v", err)
			}

			// Create backup
			err = mgr.Backup(dest, tt.method).Write()
			if err != nil {
				t.Fatalf("backup failed: %v", err)
			}

			// Close source
			mgr.Close()

			// Verify backup file exists
			info, err := os.Stat(dest)
			if err != nil {
				t.Fatalf("backup file not found: %v", err)
			}
			if info.Size() == 0 {
				t.Fatal("backup file is empty")
			}
			t.Attr("backup_size_bytes", strconv.FormatInt(info.Size(), 10))

			// Validate using sqlite3 CLI before opening with qwr
			validateBackupWithCLI(t, dest, 100)

			// Open backup and verify data with qwr
			backupMgr, err := New(dest).Open()
			if err != nil {
				t.Fatalf("failed to open backup: %v", err)
			}
			defer backupMgr.Close()

			row, err := backupMgr.Query("SELECT COUNT(*) FROM users").ReadRow()
			if err != nil {
				t.Fatalf("count query failed: %v", err)
			}

			var count int
			if err := row.Scan(&count); err != nil {
				t.Fatalf("scan failed: %v", err)
			}

			if count != 100 {
				t.Errorf("backup has %d rows, want 100", count)
			}
		})
	}
}

// TestBackupAsync verifies a queued backup runs through the actor and produces
// a valid file. WaitForIdle blocks until the actor's backup job completes.
func TestBackupAsync(t *testing.T) {
	tmpDir := t.TempDir()
	src := filepath.Join(tmpDir, "source.db")
	dest := filepath.Join(tmpDir, "backup.db")

	mgr, err := New(src).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if _, err := mgr.Query("CREATE TABLE t (id INTEGER PRIMARY KEY)").Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for range 10 {
		if _, err := mgr.Query("INSERT INTO t DEFAULT VALUES").Exec(); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	id, err := mgr.Backup(dest, backup.Vacuum).Async()
	if err != nil {
		t.Fatalf("async backup submit: %v", err)
	}
	if id == "" {
		t.Error("expected a non-empty job id")
	}

	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait for idle: %v", err)
	}
	mgr.Close()

	info, err := os.Stat(dest)
	if err != nil {
		t.Fatalf("backup file not found: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("backup file is empty")
	}
}

// validateBackupWithCLI uses sqlite3 CLI to validate backup contents.
func validateBackupWithCLI(t *testing.T, dbPath string, expectedRows int) {
	t.Helper()

	// Check if sqlite3 is available
	_, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Log("sqlite3 CLI not found, skipping CLI validation")
		return
	}

	// Get row count using sqlite3 CLI
	cmd := exec.Command("sqlite3", dbPath, "SELECT COUNT(*) FROM users;")
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("sqlite3 CLI failed: %v", err)
	}

	countStr := strings.TrimSpace(string(output))
	count, err := strconv.Atoi(countStr)
	if err != nil {
		t.Fatalf("failed to parse count from sqlite3: %v (output: %q)", err, countStr)
	}

	if count != expectedRows {
		t.Errorf("sqlite3 CLI reports %d rows, want %d", count, expectedRows)
	}
	t.Attr("validated_rows", strconv.Itoa(count))

	// Also get first and last row to verify data integrity
	cmd = exec.Command("sqlite3", "-json", dbPath, "SELECT * FROM users ORDER BY id LIMIT 2;")
	output, err = cmd.Output()
	if err != nil {
		t.Logf("sqlite3 JSON output failed: %v", err)
		return
	}
	t.Logf("First 2 rows (JSON): %s", strings.TrimSpace(string(output)))

	cmd = exec.Command("sqlite3", "-json", dbPath, "SELECT * FROM users ORDER BY id DESC LIMIT 2;")
	output, err = cmd.Output()
	if err != nil {
		t.Logf("sqlite3 JSON output failed: %v", err)
		return
	}
	t.Logf("Last 2 rows (JSON): %s", strings.TrimSpace(string(output)))
}

// TestBackupDestinationExists verifies backup fails if destination exists.
func TestBackupDestinationExists(t *testing.T) {
	tmpDir := t.TempDir()

	src := filepath.Join(tmpDir, "source.db")
	dest := filepath.Join(tmpDir, "backup.db")

	// Create source database
	mgr, err := New(src).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	defer mgr.Close()

	// Create existing non-empty backup file
	if err := os.WriteFile(dest, []byte("existing content"), 0644); err != nil {
		t.Fatalf("failed to create existing file: %v", err)
	}

	// Backup should fail
	err = mgr.Backup(dest, backup.Default).Write()
	if err == nil {
		t.Error("expected error when backup destination exists, got nil")
	}
}

// TestBackupPartialDestCleanup verifies cleanupPartialDest removes a file the
// backup created and truncates (never deletes) a pre-existing file, which
// validateDest only admits when empty.
func TestBackupPartialDestCleanup(t *testing.T) {
	dir := t.TempDir()

	created := filepath.Join(dir, "created.db")
	if err := os.WriteFile(created, []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	(&BackupOp{dest: created}).cleanupPartialDest(false)
	if _, err := os.Stat(created); !os.IsNotExist(err) {
		t.Errorf("created partial file not removed (stat err = %v)", err)
	}

	preexisting := filepath.Join(dir, "preexisting.db")
	if err := os.WriteFile(preexisting, []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	(&BackupOp{dest: preexisting}).cleanupPartialDest(true)
	info, err := os.Stat(preexisting)
	if err != nil {
		t.Fatalf("pre-existing file was deleted: %v", err)
	}
	if info.Size() != 0 {
		t.Errorf("pre-existing file size = %d after cleanup, want 0", info.Size())
	}
}

// TestBackupFailedRetrySucceeds verifies a failed (cancelled) backup does not
// block a retry. Regression test: a partial destination file used to survive
// the failure and every retry then failed with ErrBackupDestinationExists
// until the operator deleted it by hand.
func TestBackupFailedRetrySucceeds(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.db")
	dest := filepath.Join(dir, "backup.db")

	mgr, err := New(src).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
		t.Fatalf("create: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Backup(dest, backup.API).WithContext(ctx).Write(); err == nil {
		t.Fatal("cancelled backup returned nil error")
	}
	if info, err := os.Stat(dest); err == nil && info.Size() > 0 {
		t.Errorf("partial destination (size %d) left after failed backup", info.Size())
	}

	if err := mgr.Backup(dest, backup.API).Write(); err != nil {
		t.Fatalf("retry after failed backup: %v", err)
	}
	if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
		t.Errorf("retried backup produced no data (err = %v)", err)
	}
}

// TestBackupLargeMultiStep backs up a database larger than one Step chunk
// (pagesPerStep), exercising the bounded-step loop that keeps a running
// backup cancellable. Before the bounded loop, Step(-1) copied everything in
// one uninterruptible call.
func TestBackupLargeMultiStep(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.db")
	dest := filepath.Join(dir, "backup.db")

	mgr, err := New(src).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB)").Exec(); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Two 6MiB rows: ~12MiB total, more than one 8MiB step at the writer
	// profile's 8192-byte pages, so the loop must run at least twice.
	for range 2 {
		if _, err := mgr.Query("INSERT INTO blobs (data) VALUES (randomblob(6291456))").Exec(); err != nil {
			t.Fatalf("insert blob: %v", err)
		}
	}

	if err := mgr.Backup(dest, backup.API).Write(); err != nil {
		t.Fatalf("backup: %v", err)
	}
	info, err := os.Stat(dest)
	if err != nil {
		t.Fatalf("stat backup: %v", err)
	}
	if info.Size() < 12*1024*1024 {
		t.Errorf("backup size = %d, want >= 12MiB", info.Size())
	}
}

// noBackupConn wraps a driver.Conn but, because it embeds only the driver.Conn
// interface, does not expose the concrete driver's NewBackup method. So the
// online-backup API type assertion in backupAPI fails and the Default method
// must fall back to VACUUM INTO.
type noBackupConn struct{ driver.Conn }

type noBackupDriver struct{ real driver.Driver }

func (d noBackupDriver) Open(dsn string) (driver.Conn, error) {
	c, err := d.real.Open(dsn)
	if err != nil {
		return nil, err
	}
	return noBackupConn{c}, nil
}

func init() {
	if drv, err := sqliteDriver(nil); err == nil {
		sql.Register("qwr-nobackup", noBackupDriver{real: drv})
	}
}

// TestBackupDefaultFallback verifies backup.Default falls back to VACUUM INTO
// (emitting EventBackupFallback) when the driver does not support the online
// backup API.
func TestBackupDefaultFallback(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.db")
	dest := filepath.Join(dir, "backup.db")

	reader, err := sql.Open("qwr-nobackup", src)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	writer, err := sql.Open("qwr-nobackup", src)
	if err != nil {
		t.Fatalf("open writer: %v", err)
	}
	mgr, err := NewSQL(reader, writer).Open()
	if err != nil {
		t.Fatalf("open manager: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := mgr.Query("INSERT INTO t (id) VALUES (1)").Exec(); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var fallback atomic.Int64
	mgr.SubscribeFiltered(func(e Event) { fallback.Add(1) },
		func(et EventType) bool { return et == EventBackupFallback })

	if err := mgr.Backup(dest, backup.Default).Write(); err != nil {
		t.Fatalf("backup Default: %v", err)
	}
	if fallback.Load() == 0 {
		t.Error("EventBackupFallback not emitted; Default did not fall back to VACUUM INTO")
	}
	if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
		t.Errorf("fallback backup produced no output (err=%v)", err)
	}
}

// TestQueuedBackupPreservesExistingDestination: validateDest runs at submit
// time but a queued backup executes later, and the failure cleanup trusts that
// stale check ("anything in the file after a failure was written by this
// backup"). Two queued backups to the same destination both validate while it
// is empty; the second one's failure then truncates the completed backup the
// first one wrote.
func TestQueuedBackupPreservesExistingDestination(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	// Registered before the occupier's release cleanup so LIFO ordering frees
	// the actor first and Close does not stall on its drain deadline.
	t.Cleanup(func() { mgr.Close() })
	setupTable(t, mgr)
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "backup.db")
	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	if _, err := mgr.Backup(dest, backup.Vacuum).Async(); err != nil {
		t.Fatalf("first backup: %v", err)
	}
	if _, err := mgr.Backup(dest, backup.Vacuum).Async(); err != nil {
		t.Fatalf("second backup: %v", err)
	}
	releaseOnce()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	info, err := os.Stat(dest)
	if err != nil {
		t.Fatalf("backup destination missing after a successful backup: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("a later failed backup truncated the completed backup at the same destination to zero bytes")
	}
}

// TestBackupVacuumWorksWithoutWriter: VACUUM INTO only needs read access to
// the source database, so a reader-only manager can still take a direct
// backup on the reader pool. (The queued verbs still require the writer,
// since they order through the write actor.)
func TestBackupVacuumWorksWithoutWriter(t *testing.T) {
	path := testDSN(t)
	seed, err := New(path).Open()
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	setupTable(t, seed)
	if _, err := seed.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("seed close: %v", err)
	}

	mgr, err := New(path, Options{EnableReader: true}).Open()
	if err != nil {
		t.Fatalf("reader-only open: %v", err)
	}
	defer mgr.Close()

	dest := filepath.Join(t.TempDir(), "backup.db")
	if err := mgr.Backup(dest, backup.Vacuum).Write(); err != nil {
		t.Fatalf("Backup(backup.Vacuum).Write() on a reader-only manager: %v", err)
	}
	if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
		t.Errorf("reader-pool backup produced no output (err=%v)", err)
	}
}

// TestBackupAfterCloseReturnsErrManagerClosed: backup verbs skip the closed
// check that maintenance operations perform, so a backup on a closed manager
// surfaces a raw driver error instead of ErrManagerClosed.
func TestBackupAfterCloseReturnsErrManagerClosed(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	err := mgr.Backup(filepath.Join(t.TempDir(), "b.db"), backup.Vacuum).Write()
	if !errors.Is(err, ErrManagerClosed) {
		t.Errorf("Backup(...).Write() on a closed manager = %v; want ErrManagerClosed", err)
	}
}

func TestBackupConnErrorEmitsFailedEvent(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	var started, failed int
	mgr.SubscribeFiltered(func(e Event) {
		switch e.Type {
		case EventBackupStarted:
			started++
		case EventBackupFailed:
			failed++
		}
	}, BackupEvents())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := mgr.Backup(filepath.Join(t.TempDir(), "cancelled.db"), backup.API).WithContext(ctx).Write()
	if !errors.Is(err, ErrBackupConnection) {
		t.Errorf("Backup with cancelled ctx = %v, want ErrBackupConnection", err)
	}
	if started != 1 || failed != 1 {
		t.Errorf("events started=%d failed=%d, want 1 and 1", started, failed)
	}
}
