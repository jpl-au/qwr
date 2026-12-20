package qwr

import (
	"context"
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

func TestWithContext(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "cancels read after manager context cancellation",
			run: func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				opts := DefaultOptions
				opts.UseContexts = true

				manager, err := New(testDSN(t), opts).WithContext(ctx).Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}
				defer closeResource(t, manager)

				setupTable(t, manager)
				cancel()

				_, err = manager.Query("SELECT * FROM users").Read()
				if !errors.Is(err, context.Canceled) {
					t.Errorf("read after cancel err = %v, want context.Canceled", err)
				}
			},
		},
		{
			name: "interrupts running statement on per-call cancel",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UseContexts = true
				opts.JobTimeout = time.Hour
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)
				setupTable(t, manager)

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() {
					_, err := manager.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c").
						WithContext(ctx).Exec()
					done <- err
				}()

				time.Sleep(150 * time.Millisecond)
				cancel()

				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("Exec after cancel = %v, want context.Canceled", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("cancellation did not return; the running statement was not interrupted")
				}

				ctx2, cancel2 := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel2()
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "after").WithContext(ctx2).Exec(); err != nil {
					t.Fatalf("writer wedged after cancellation (statement not interrupted): %v", err)
				}
			},
		},
		{
			name: "job without context executes to completion without cancellation",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				t.Cleanup(func() { closeResource(t, manager) })
				setupTable(t, manager)

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				id, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'default')").Async()
				if err != nil {
					t.Fatalf("Async: %v", err)
				}
				releaseOnce()

				if !eventually(func() bool { return readCount(t, manager, "SELECT COUNT(*) FROM users WHERE id = 1") == 1 }) {
					t.Fatal("accepted job without context did not execute")
				}
				if _, found := manager.ErrorByID(id); found {
					t.Error("job without context landed in the failure queues despite succeeding")
				}
			},
		},
		{
			name: "emits EventUncancellableWork when work is queued",
			run: func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				manager, err := New(testDSN(t)).WithContext(ctx).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				t.Cleanup(func() { closeResource(t, manager) })
				getEvents := collectEvents(manager)
				setupTable(t, manager)

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'queued')").Async(); err != nil {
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
			},
		},
		{
			name: "does not emit EventUncancellableWork when idle",
			run: func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				manager, err := New(testDSN(t)).WithContext(ctx).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				getEvents := collectEvents(manager)

				cancel()
				time.Sleep(50 * time.Millisecond)
				for _, e := range getEvents() {
					if e.Type == EventUncancellableWork {
						t.Fatal("EventUncancellableWork emitted with no work queued or executing")
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestCheckpoint(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "truncates WAL on close",
			run: func(t *testing.T) {
				tmpDir := t.TempDir()
				dbPath := filepath.Join(tmpDir, "test.db")
				walPath := dbPath + "-wal"

				manager, err := New(dbPath).
					Checkpoint(checkpoint.Truncate).
					Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}

				if _, err := manager.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec(); err != nil {
					t.Fatalf("failed to create table: %v", err)
				}
				for i := range 100 {
					if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "User").Exec(); err != nil {
						t.Fatalf("insert %d failed: %v", i, err)
					}
				}

				walInfo, err := os.Stat(walPath)
				if err != nil {
					t.Fatalf("WAL file should exist before close: %v", err)
				}
				if walInfo.Size() == 0 {
					t.Fatal("WAL file should have content before close")
				}
				t.Attr("wal_size_bytes", strconv.FormatInt(walInfo.Size(), 10))

				if err := manager.Close(); err != nil {
					t.Fatalf("close failed: %v", err)
				}

				walInfo, err = os.Stat(walPath)
				if err != nil {
					if os.IsNotExist(err) {
						t.Log("WAL file removed after truncate checkpoint")
						return
					}
					t.Fatalf("failed to stat WAL after close: %v", err)
				}
				if walInfo.Size() != 0 {
					t.Errorf("WAL file should be truncated to 0 bytes, got %d", walInfo.Size())
				}
			},
		},
		{
			name: "mode string values",
			run: func(t *testing.T) {
				modes := []struct {
					mode checkpoint.Mode
					want string
				}{
					{checkpoint.None, ""},
					{checkpoint.Passive, "PASSIVE"},
					{checkpoint.Full, "FULL"},
					{checkpoint.Restart, "RESTART"},
					{checkpoint.Truncate, "TRUNCATE"},
				}
				for _, m := range modes {
					if string(m.mode) != m.want {
						t.Errorf("checkpoint.Mode %q != %q", m.mode, m.want)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestManager(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "emits lifecycle events",
			run: func(t *testing.T) {
				var mu sync.Mutex
				var received []EventType

				handler := func(e Event) {
					mu.Lock()
					received = append(received, e.Type)
					mu.Unlock()
				}

				manager, err := New("file::memory:?cache=shared", DefaultOptions).
					Subscribe(handler).
					Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}
				if err := manager.Close(); err != nil {
					t.Fatalf("close failed: %v", err)
				}

				mu.Lock()
				defer mu.Unlock()

				var hasOpened, hasClosing, hasClosed bool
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
			},
		},
		{
			name: "reports database name",
			run: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "mydb.sqlite")
				manager, err := New(path).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				if got := manager.Database(); got != "mydb.sqlite" {
					t.Errorf("Database() = %q, want mydb.sqlite", got)
				}
			},
		},
		{
			name: "exposes profiles and empty error state",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					Reader(profile.ReadBalanced()).
					Writer(profile.WriteBalanced()).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.ReaderProfile() == nil {
					t.Error("ReaderProfile() returned nil")
				}
				if manager.WriterProfile() == nil {
					t.Error("WriterProfile() returned nil")
				}
				if errs := manager.Errors(); len(errs) != 0 {
					t.Errorf("Errors() = %d entries, want 0", len(errs))
				}
				if _, found := manager.ErrorByID("999"); found {
					t.Error("ErrorByID should not find absent ID")
				}
				status, err := manager.JobStatus("999")
				if err != nil {
					t.Errorf("JobStatus: %v", err)
				}
				if status != JobStatusUnknown {
					t.Errorf("JobStatus = %q, want %q", status, JobStatusUnknown)
				}
			},
		},
		{
			name: "toggles secure delete",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				if err := manager.SetSecureDelete(true); err != nil {
					t.Errorf("SetSecureDelete(true): %v", err)
				}
				if err := manager.SetSecureDelete(false); err != nil {
					t.Errorf("SetSecureDelete(false): %v", err)
				}

				ro, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
				if err != nil {
					t.Fatalf("open reader-only: %v", err)
				}
				defer closeResource(t, ro)
				if err := ro.SetSecureDelete(true); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("SetSecureDelete on reader-only = %v, want ErrWriterDisabled", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
