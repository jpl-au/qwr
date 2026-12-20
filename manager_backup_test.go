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

// verifyBackupFile uses the sqlite3 command-line tool (if installed) to
// independently verify backup contents.
func verifyBackupFile(t *testing.T, dbPath string, expectedRows int) {
	t.Helper()

	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Log("sqlite3 CLI not found, skipping CLI validation")
		return
	}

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

	cmd = exec.Command("sqlite3", "-json", dbPath, "SELECT * FROM users ORDER BY id LIMIT 2;")
	if output, err := cmd.Output(); err != nil {
		t.Logf("sqlite3 JSON output failed: %v", err)
		return
	} else {
		t.Logf("First 2 rows (JSON): %s", strings.TrimSpace(string(output)))
	}

	cmd = exec.Command("sqlite3", "-json", dbPath, "SELECT * FROM users ORDER BY id DESC LIMIT 2;")
	if output, err := cmd.Output(); err != nil {
		t.Logf("sqlite3 JSON output failed: %v", err)
		return
	} else {
		t.Logf("Last 2 rows (JSON): %s", strings.TrimSpace(string(output)))
	}
}

func TestBackup(t *testing.T) {
	runMethod := func(method backup.Method) func(t *testing.T) {
		return func(t *testing.T) {
			tmpDir := t.TempDir()
			src := filepath.Join(tmpDir, "source.db")
			dest := filepath.Join(tmpDir, "backup.db")

			manager, err := New(src).Open()
			if err != nil {
				t.Fatalf("failed to create manager: %v", err)
			}
			if _, err := manager.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec(); err != nil {
				t.Fatalf("failed to create table: %v", err)
			}
			for i := range 100 {
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", fmt.Sprintf("User%d", i)).Exec(); err != nil {
					t.Fatalf("insert %d failed: %v", i, err)
				}
			}
			closeResource(t, manager)

			manager, err = New(src).Open()
			if err != nil {
				t.Fatalf("failed to reopen manager: %v", err)
			}
			if err := manager.Backup(dest, method).Write(); err != nil {
				t.Fatalf("backup failed: %v", err)
			}
			closeResource(t, manager)

			info, err := os.Stat(dest)
			if err != nil {
				t.Fatalf("backup file not found: %v", err)
			}
			if info.Size() == 0 {
				t.Fatal("backup file is empty")
			}
			t.Attr("backup_size_bytes", strconv.FormatInt(info.Size(), 10))

			verifyBackupFile(t, dest, 100)

			backupManager, err := New(dest).Open()
			if err != nil {
				t.Fatalf("failed to open backup: %v", err)
			}
			defer closeResource(t, backupManager)

			if count := readCount(t, backupManager, "SELECT COUNT(*) FROM users"); count != 100 {
				t.Errorf("backup has %d rows, want 100", count)
			}
		}
	}

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "default method", run: runMethod(backup.Default)},
		{name: "API method", run: runMethod(backup.API)},
		{name: "vacuum method", run: runMethod(backup.Vacuum)},
		{
			name: "async runs through actor",
			run: func(t *testing.T) {
				tmpDir := t.TempDir()
				src := filepath.Join(tmpDir, "source.db")
				dest := filepath.Join(tmpDir, "backup.db")

				manager, err := New(src).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}

				if _, err := manager.Query("CREATE TABLE t (id INTEGER PRIMARY KEY)").Exec(); err != nil {
					t.Fatalf("create table: %v", err)
				}
				for range 10 {
					if _, err := manager.Query("INSERT INTO t DEFAULT VALUES").Exec(); err != nil {
						t.Fatalf("insert: %v", err)
					}
				}

				id, err := manager.Backup(dest, backup.Vacuum).Async()
				if err != nil {
					t.Fatalf("async backup submit: %v", err)
				}
				if id == "" {
					t.Error("expected a non-empty job id")
				}

				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("wait for idle: %v", err)
				}
				closeResource(t, manager)

				info, err := os.Stat(dest)
				if err != nil {
					t.Fatalf("backup file not found: %v", err)
				}
				if info.Size() == 0 {
					t.Fatal("backup file is empty")
				}
			},
		},
		{
			name: "fails when destination exists",
			run: func(t *testing.T) {
				tmpDir := t.TempDir()
				src := filepath.Join(tmpDir, "source.db")
				dest := filepath.Join(tmpDir, "backup.db")

				manager, err := New(src).Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}
				defer closeResource(t, manager)

				if err := os.WriteFile(dest, []byte("existing content"), 0644); err != nil {
					t.Fatalf("failed to create existing file: %v", err)
				}

				if err := manager.Backup(dest, backup.Default).Write(); err == nil {
					t.Error("expected error when backup destination exists, got nil")
				}
			},
		},
		{
			name: "cleans up partial destination",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "retries after cancelled failure",
			run: func(t *testing.T) {
				dir := t.TempDir()
				src := filepath.Join(dir, "source.db")
				dest := filepath.Join(dir, "backup.db")

				manager, err := New(src).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				if _, err := manager.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
					t.Fatalf("create: %v", err)
				}

				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if err := manager.Backup(dest, backup.API).WithContext(ctx).Write(); err == nil {
					t.Fatal("cancelled backup returned nil error")
				}
				if info, err := os.Stat(dest); err == nil && info.Size() > 0 {
					t.Errorf("partial destination (size %d) left after failed backup", info.Size())
				}

				if err := manager.Backup(dest, backup.API).Write(); err != nil {
					t.Fatalf("retry after failed backup: %v", err)
				}
				if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
					t.Errorf("retried backup produced no data (err = %v)", err)
				}
			},
		},
		{
			name: "copies large database across multiple steps",
			run: func(t *testing.T) {
				dir := t.TempDir()
				src := filepath.Join(dir, "source.db")
				dest := filepath.Join(dir, "backup.db")

				manager, err := New(src).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB)").Exec(); err != nil {
					t.Fatalf("create: %v", err)
				}
				for range 2 {
					if _, err := manager.Query("INSERT INTO blobs (data) VALUES (randomblob(6291456))").Exec(); err != nil {
						t.Fatalf("insert blob: %v", err)
					}
				}

				if err := manager.Backup(dest, backup.API).Write(); err != nil {
					t.Fatalf("backup: %v", err)
				}
				info, err := os.Stat(dest)
				if err != nil {
					t.Fatalf("stat backup: %v", err)
				}
				if info.Size() < 12*1024*1024 {
					t.Errorf("backup size = %d, want >= 12MiB", info.Size())
				}
			},
		},
		{
			name: "default falls back to vacuum when driver lacks API",
			run: func(t *testing.T) {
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
				manager, err := NewSQL(reader, writer).Open()
				if err != nil {
					t.Fatalf("open manager: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
					t.Fatalf("create: %v", err)
				}
				if _, err := manager.Query("INSERT INTO t (id) VALUES (1)").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}

				var fallback atomic.Int64
				manager.SubscribeFiltered(func(e Event) { fallback.Add(1) },
					func(et EventType) bool { return et == EventBackupFallback })

				if err := manager.Backup(dest, backup.Default).Write(); err != nil {
					t.Fatalf("backup Default: %v", err)
				}
				if fallback.Load() == 0 {
					t.Error("EventBackupFallback not emitted; Default did not fall back to VACUUM INTO")
				}
				if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
					t.Errorf("fallback backup produced no output (err=%v)", err)
				}
			},
		},
		{
			name: "async failure does not truncate completed backup",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				t.Cleanup(func() { closeResource(t, manager) })
				setupTable(t, manager)
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				dest := filepath.Join(t.TempDir(), "backup.db")
				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				if _, err := manager.Backup(dest, backup.Vacuum).Async(); err != nil {
					t.Fatalf("first backup: %v", err)
				}
				if _, err := manager.Backup(dest, backup.Vacuum).Async(); err != nil {
					t.Fatalf("second backup: %v", err)
				}
				releaseOnce()

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				info, err := os.Stat(dest)
				if err != nil {
					t.Fatalf("backup destination missing after a successful backup: %v", err)
				}
				if info.Size() == 0 {
					t.Fatal("a later failed backup truncated the completed backup at the same destination to zero bytes")
				}
			},
		},
		{
			name: "vacuum runs on reader-only manager",
			run: func(t *testing.T) {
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

				manager, err := New(path, Options{EnableReader: true}).Open()
				if err != nil {
					t.Fatalf("reader-only open: %v", err)
				}
				defer closeResource(t, manager)

				dest := filepath.Join(t.TempDir(), "backup.db")
				if err := manager.Backup(dest, backup.Vacuum).Write(); err != nil {
					t.Fatalf("Backup(backup.Vacuum).Write() on a reader-only manager: %v", err)
				}
				if info, err := os.Stat(dest); err != nil || info.Size() == 0 {
					t.Errorf("reader-pool backup produced no output (err=%v)", err)
				}
			},
		},
		{
			name: "returns ErrManagerClosed after close",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				if err := manager.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}

				err := manager.Backup(filepath.Join(t.TempDir(), "b.db"), backup.Vacuum).Write()
				if !errors.Is(err, ErrManagerClosed) {
					t.Errorf("Backup(...).Write() on a closed manager = %v; want ErrManagerClosed", err)
				}
			},
		},
		{
			name: "emits failed event on connection error",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				var started, failed int
				manager.SubscribeFiltered(func(e Event) {
					switch e.Type {
					case EventBackupStarted:
						started++
					case EventBackupFailed:
						failed++
					}
				}, BackupEvents())

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				err := manager.Backup(filepath.Join(t.TempDir(), "cancelled.db"), backup.API).WithContext(ctx).Write()
				if !errors.Is(err, ErrBackupConnection) {
					t.Errorf("Backup with cancelled ctx = %v, want ErrBackupConnection", err)
				}
				if started != 1 || failed != 1 {
					t.Errorf("events started=%d failed=%d, want 1 and 1", started, failed)
				}
			},
		},
		{
			name: "escapes single quote in vacuum destination path",
			run: func(t *testing.T) {
				manager, err := New(filepath.Join(t.TempDir(), "src.db")).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (a)").Exec(); err != nil {
					t.Fatalf("create table: %v", err)
				}

				dest := filepath.Join(t.TempDir(), "we'ird.db")
				if err := manager.Backup(dest, backup.Vacuum).Write(); err != nil {
					t.Fatalf("backup to a quoted path failed (quote not escaped?): %v", err)
				}
				if _, err := os.Stat(dest); err != nil {
					t.Errorf("backup file not created at %q: %v", dest, err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
