package qwr

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

func TestSubmit(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "query resolves handle and closes Done",
			run: func(t *testing.T) {
				mgr := newTestMgr(t, DefaultOptions)
				defer mgr.Close()
				setupTable(t, mgr)

				h := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Submit()
				res, err := h.Wait()
				if err != nil {
					t.Fatalf("submit query failed: %v", err)
				}
				if res == nil {
					t.Fatal("expected a non-nil QueryResult")
				}
				select {
				case <-h.Done():
				default:
					t.Error("Done() should be closed after Wait() returns")
				}
			},
		},
		{
			name: "failed query surfaces via handle and dead-letter queue",
			run: func(t *testing.T) {
				mgr, err := New(testDSN(t)).
					ErrorQueue(QueueConfig{MaxSize: 100}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer mgr.Close()
				setupTable(t, mgr)

				if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
					t.Fatalf("seed insert: %v", err)
				}

				h := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "dup").Submit()
				if _, err = h.Wait(); err == nil {
					t.Fatal("expected duplicate insert to fail via handle")
				}
				if !eventually(func() bool { return len(mgr.Errors()) == 1 }) {
					t.Errorf("failed Submit job did not reach dead-letter queue (got %d)", len(mgr.Errors()))
				}
			},
		},
		{
			name: "backup resolves OpResult",
			run: func(t *testing.T) {
				mgr := newTestMgr(t, DefaultOptions)
				defer mgr.Close()
				setupTable(t, mgr)

				dest := t.TempDir() + "/backup.db"
				res, err := mgr.Backup(dest, backup.Vacuum).Submit().Wait()
				if err != nil {
					t.Fatalf("submit backup failed: %v", err)
				}
				if res == nil {
					t.Fatal("expected a non-nil OpResult")
				}
			},
		},
		{
			name: "enqueue timeout is dead-lettered",
			run: func(t *testing.T) {
				mgr := newTestMgr(t, Options{WorkerQueueDepth: 1, QueueSubmitTimeout: 50 * time.Millisecond})
				t.Cleanup(func() { mgr.Close() })
				setupTable(t, mgr)

				release := occupyActor(t, mgr)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (100, 'x')").Async(); err != nil {
					t.Fatalf("Async: %v", err)
				}

				qb := mgr.Query("INSERT INTO users (id, name) VALUES (2, 'y')").GenID()
				id := qb.ID()
				if _, err := qb.Submit().Wait(); !errors.Is(err, ErrQueueTimeout) {
					t.Fatalf("handle.Wait() = %v, want ErrQueueTimeout", err)
				}
				if !eventually(func() bool { _, found := mgr.ErrorByID(id); return found }) {
					t.Fatal("submit-step failure was not captured in dead-letter queue")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
