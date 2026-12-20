package qwr

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
	"github.com/jpl-au/qwr/checkpoint"
)

// occupyActor submits a blocking operation that holds the actor until release
// is closed, so a test can queue jobs behind it and control when the drain
// runs. It returns once the operation is actually executing.
func occupyActor(t *testing.T, manager *Manager) (release chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	release = make(chan struct{})
	op := &opJob{
		jobID:  nextJobID(),
		events: manager.events,
		exec: func(execEnv) error {
			close(started)
			<-release
			return nil
		},
	}
	if _, err := manager.actor.submit(nil, op, DispatchAsync); err != nil {
		t.Fatalf("submit blocking op: %v", err)
	}
	<-started
	return release
}

// routedCount returns the RoutedCount carried by the EventShutdownItemsRouted
// event, or -1 if no such event was emitted.
func routedCount(events []Event) int {
	for _, e := range events {
		if e.Type == EventShutdownItemsRouted {
			return e.RoutedCount
		}
	}
	return -1
}

func TestClose(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "drains queued jobs cleanly",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer func() {
					if err := manager.Abort(); err != nil {
						t.Errorf("Abort: %v", err)
					}
				}()
				setupTable(t, manager)

				const n = 4
				for i := range n {
					if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
						t.Fatalf("Async %d: %v", i, err)
					}
				}

				if err := manager.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if got := manager.errorQueue.count(); got != 0 {
					t.Errorf("dead-letter count = %d, want 0 after a clean drain", got)
				}
			},
		},
		{
			name: "is idempotent across close variants",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})

				if err := manager.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if err := manager.Close(); err != nil {
					t.Errorf("second Close: %v", err)
				}
				if err := manager.Abort(); err != nil {
					t.Errorf("Abort after Close: %v", err)
				}
				if err := manager.CloseContext(t.Context()); err != nil {
					t.Errorf("CloseContext after Close: %v", err)
				}
			},
		},
		{
			name: "executes pending batch buffer",
			run: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "close_batch.db")
				manager, err := New(path, Options{BatchSize: 100, BatchTimeout: time.Hour}).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				setupTable(t, manager)

				for i := range 2 {
					if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Batch(); err != nil {
						t.Fatalf("Batch %d: %v", i, err)
					}
				}

				if err := manager.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				db, err := sql.Open("sqlite", "file:"+path)
				if err != nil {
					t.Fatalf("raw open: %v", err)
				}
				defer closeResource(t, db)
				var got int
				if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&got); err != nil {
					t.Fatalf("count: %v", err)
				}
				if got != 2 {
					t.Errorf("row count = %d after Close, want 2 (final batch must run)", got)
				}
			},
		},
		{
			name: "accounts for concurrent submissions",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				getEvents := collectEvents(manager)
				setupTable(t, manager)

				var mu sync.Mutex
				var accepted []JobID

				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() {
						for {
							id, err := manager.Query("INSERT INTO users (name) VALUES (?)", "x").Async()
							if err != nil {
								return
							}
							mu.Lock()
							accepted = append(accepted, id)
							mu.Unlock()
						}
					})
				}

				time.Sleep(10 * time.Millisecond)
				if err := manager.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				wg.Wait()

				completed := make(map[JobID]bool)
				for _, e := range getEvents() {
					if e.Type == EventJobCompleted || e.Type == EventJobFailed {
						completed[e.JobID] = true
					}
				}
				mu.Lock()
				defer mu.Unlock()
				for _, id := range accepted {
					if completed[id] {
						continue
					}
					if _, found := manager.ErrorByID(id); !found {
						t.Errorf("job %s accepted but neither executed nor dead-lettered (stranded)", id)
					}
				}
			},
		},
		{
			name: "routes queued jobs to dead-letter on CloseDeadline expiry",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{CloseDeadline: 50 * time.Millisecond})
				setupTable(t, manager)

				release := occupyActor(t, manager)

				const n = 3
				for i := range n {
					if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
						t.Fatalf("Async %d: %v", i, err)
					}
				}

				done := make(chan error, 1)
				go func() { done <- manager.Close() }()

				waitForAbandon(t, manager)
				close(release)

				if err := <-done; err != nil {
					t.Fatalf("Close: %v", err)
				}
				if got := manager.errorQueue.count(); got != n {
					t.Errorf("dead-letter count = %d, want %d after CloseDeadline expiry", got, n)
				}
			},
		},
		{
			name: "checkpoint shares drain deadline",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{CloseDeadline: 300 * time.Millisecond}).
					Checkpoint(checkpoint.Truncate).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				getEvents := collectEvents(manager)
				setupTable(t, manager)

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				const queued = 3
				ids := make(map[JobID]bool, queued)
				for i := range queued {
					id, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i+100, "x").Async()
					if err != nil {
						t.Fatalf("Async %d: %v", i, err)
					}
					ids[id] = true
				}

				done := make(chan error, 1)
				go func() { done <- manager.Close() }()

				time.Sleep(600 * time.Millisecond)
				releaseOnce()

				select {
				case err := <-done:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("Close err = %v, want context.DeadlineExceeded", err)
					}
				case <-time.After(2 * time.Second):
					t.Error("Close did not return promptly once the in-flight job finished")
					if err := <-done; err != nil && !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("Close err = %v", err)
					}
				}

				events := getEvents()
				if rc := routedCount(events); rc < queued {
					t.Errorf("expected %d jobs queued at deadline to route to DLQ, got RoutedCount=%d", queued, rc)
				}
				for _, e := range events {
					if e.Type == EventJobCompleted && ids[e.JobID] {
						t.Errorf("job %s queued at deadline executed during Close instead of dead-lettered", e.JobID)
					}
				}
			},
		},
		{
			name: "resolves abandoned sync Exec without dead-lettering",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				setupTable(t, manager)

				release := occupyActor(t, manager)

				asyncID, err := manager.Query("INSERT INTO users (name) VALUES (?)", "async").Async()
				if err != nil {
					t.Fatalf("Async: %v", err)
				}

				execErr := make(chan error, 1)
				go func() {
					_, err := manager.Query("INSERT INTO users (name) VALUES (?)", "sync").Exec()
					execErr <- err
				}()

				if !eventually(func() bool { return len(manager.actor.queue) == 2 }) {
					t.Fatal("queued jobs did not land on the actor queue")
				}

				done := make(chan error, 1)
				go func() { done <- manager.Abort() }()
				waitForAbandon(t, manager)
				close(release)
				if err := <-done; err != nil {
					t.Fatalf("Abort: %v", err)
				}

				select {
				case err := <-execErr:
					if !errors.Is(err, ErrManagerClosed) {
						t.Errorf("abandoned Exec err = %v, want ErrManagerClosed", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("abandoned Exec never returned; its sink was not resolved")
				}

				if _, found := manager.ErrorByID(asyncID); !found {
					t.Error("abandoned async job missing from the dead-letter queue")
				}
				if got := manager.errorQueue.count(); got != 1 {
					t.Errorf("dead-letter count = %d, want 1 (async only)", got)
				}
			},
		},
		{
			name: "verbs return ErrManagerClosed after close",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				if err := manager.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}

				const insert = "INSERT INTO t (v) VALUES (1)"
				noop := func(*sql.Tx) (any, error) { return nil, nil }
				dest := filepath.Join(t.TempDir(), "backup.db")

				verbs := []struct {
					name string
					call func() error
				}{
					{"Query.Write", func() error { _, err := manager.Query(insert).Write(); return err }},
					{"Query.Exec", func() error { _, err := manager.Query(insert).Exec(); return err }},
					{"Query.Async", func() error { _, err := manager.Query(insert).Async(); return err }},
					{"Query.Submit", func() error { _, err := manager.Query(insert).Submit().Wait(); return err }},
					{"Query.Batch", func() error { _, err := manager.Query(insert).Batch(); return err }},
					{"Query.Read", func() error { _, err := manager.Query("SELECT 1").Read(); return err }},
					{"Query.ReadRow", func() error { _, err := manager.Query("SELECT 1").ReadRow(); return err }},
					{"Transaction.Write", func() error { _, err := manager.Transaction().Add(insert).Write(); return err }},
					{"Transaction.Exec", func() error { _, err := manager.Transaction().Add(insert).Exec(); return err }},
					{"Transaction.Submit", func() error { _, err := manager.Transaction().Add(insert).Submit().Wait(); return err }},
					{"TransactionFunc.Write", func() error { _, err := manager.TransactionFunc(noop).Write(); return err }},
					{"TransactionFunc.Exec", func() error { _, err := manager.TransactionFunc(noop).Exec(); return err }},
					{"ReadTransaction.Run", func() error { return manager.ReadTransaction(func(*sql.Tx) error { return nil }).Run() }},
					{"Vacuum.Exec", func() error { return manager.Vacuum().Exec() }},
					{"Vacuum.Async", func() error { _, err := manager.Vacuum().Async(); return err }},
					{"IncrementalVacuum.Exec", func() error { return manager.IncrementalVacuum(0).Exec() }},
					{"Checkpoint.Exec", func() error { return manager.Checkpoint(checkpoint.Passive).Exec() }},
					{"Checkpoint.Submit", func() error { _, err := manager.Checkpoint(checkpoint.Passive).Submit().Wait(); return err }},
					{"Backup.Write", func() error { return manager.Backup(dest, backup.Default).Write() }},
					{"Backup.Async", func() error { _, err := manager.Backup(dest, backup.Default).Async(); return err }},
					{"Backup.Submit", func() error { _, err := manager.Backup(dest, backup.Default).Submit().Wait(); return err }},
					{"SetSecureDelete", func() error { return manager.SetSecureDelete(true) }},
					{"Attach", func() error { return manager.Attach("extra", "extra.db") }},
					{"ResetReaderPool", func() error { return manager.ResetReaderPool() }},
					{"RetryJob", func() error { return manager.RetryJob("missing") }},
				}

				for _, v := range verbs {
					if err := v.call(); !errors.Is(err, ErrManagerClosed) {
						t.Errorf("%s after Close = %v, want ErrManagerClosed", v.name, err)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestCloseContext(t *testing.T) {
	manager := newTestManager(t, Options{})
	getEvents := collectEvents(manager)
	setupTable(t, manager)

	release := occupyActor(t, manager)

	const n = 3
	for i := range n {
		if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	done := make(chan error, 1)
	go func() { done <- manager.CloseContext(ctx) }()

	waitForAbandon(t, manager)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("CloseContext: %v", err)
	}

	if got := manager.errorQueue.count(); got != n {
		t.Errorf("dead-letter count = %d, want %d", got, n)
	}

	events := getEvents()
	if !hasEventType(events, EventShutdownComplete) {
		t.Error("expected EventShutdownComplete")
	}
	if hasEventType(events, EventShutdownAborted) {
		t.Error("deadline path must not emit EventShutdownAborted")
	}
	if got := routedCount(events); got != n {
		t.Errorf("EventShutdownItemsRouted RoutedCount = %d, want %d", got, n)
	}
}

func TestAbort(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "routes queued async jobs to dead-letter queue",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				getEvents := collectEvents(manager)
				setupTable(t, manager)

				release := occupyActor(t, manager)

				const n = 5
				for i := range n {
					if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
						t.Fatalf("Async %d: %v", i, err)
					}
				}

				done := make(chan error, 1)
				go func() { done <- manager.Abort() }()

				waitForAbandon(t, manager)
				close(release)

				if err := <-done; err != nil {
					t.Fatalf("Abort: %v", err)
				}

				if got := manager.errorQueue.count(); got != n {
					t.Errorf("dead-letter count = %d, want %d", got, n)
				}
				for _, je := range manager.errorQueue.all() {
					if !errors.Is(je.Err, ErrManagerClosed) {
						t.Errorf("dead-letter entry err = %v, want ErrManagerClosed", je.Err)
					}
				}

				events := getEvents()
				if !hasEventType(events, EventShutdownAborted) {
					t.Error("expected EventShutdownAborted")
				}
				if hasEventType(events, EventShutdownComplete) {
					t.Error("Abort must not emit EventShutdownComplete")
				}
				if got := routedCount(events); got != n {
					t.Errorf("EventShutdownItemsRouted RoutedCount = %d, want %d", got, n)
				}
			},
		},
		{
			name: "releases in-flight count for WaitForIdle",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				setupTable(t, manager)

				release := occupyActor(t, manager)

				for i := range 3 {
					if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
						t.Fatalf("Async %d: %v", i, err)
					}
				}

				done := make(chan error, 1)
				go func() { done <- manager.Abort() }()

				waitForAbandon(t, manager)
				close(release)

				if err := <-done; err != nil {
					t.Fatalf("Abort: %v", err)
				}

				if got := manager.actor.inFlight.Load(); got != 0 {
					t.Errorf("inFlight = %d after Abort, want 0", got)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Errorf("WaitForIdle after Abort: %v", err)
				}
			},
		},
		{
			name: "routes pending batch buffer to dead-letter queue",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 100, BatchTimeout: time.Hour})
				setupTable(t, manager)

				release := occupyActor(t, manager)

				const n = 3
				ids := make([]JobID, 0, n)
				for i := range n {
					id, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Batch()
					if err != nil {
						t.Fatalf("Batch %d: %v", i, err)
					}
					ids = append(ids, id)
				}

				done := make(chan error, 1)
				go func() { done <- manager.Abort() }()

				waitForAbandon(t, manager)
				close(release)

				if err := <-done; err != nil {
					t.Fatalf("Abort: %v", err)
				}

				for _, id := range ids {
					je, found := manager.ErrorByID(id)
					if !found {
						t.Errorf("batched query %s missing from dead-letter queue", id)
						continue
					}
					if !errors.Is(je.Err, ErrManagerClosed) {
						t.Errorf("batched query %s err = %v, want ErrManagerClosed", id, je.Err)
					}
				}
			},
		},
		{
			name: "routes declarative transaction as one grouped entry",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				setupTable(t, manager)

				release := occupyActor(t, manager)

				tx := manager.Transaction().
					Add("INSERT INTO users (name) VALUES (?)", "a").
					Add("INSERT INTO users (name) VALUES (?)", "b")
				txID := tx.ID()
				tx.Submit()

				done := make(chan error, 1)
				go func() { done <- manager.Abort() }()
				waitForAbandon(t, manager)
				close(release)
				if err := <-done; err != nil {
					t.Fatalf("Abort: %v", err)
				}

				je, found := manager.ErrorByID(txID)
				if !found {
					t.Fatalf("abandoned transaction %s missing from dead-letter queue", txID)
				}
				if je.JobType != JobTypeTransaction {
					t.Errorf("JobType = %v, want JobTypeTransaction", je.JobType)
				}
				if len(je.Statements) != 2 {
					t.Errorf("grouped entry has %d statements, want 2", len(je.Statements))
				}
				if !errors.Is(je.Err, ErrManagerClosed) {
					t.Errorf("err = %v, want ErrManagerClosed", je.Err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
