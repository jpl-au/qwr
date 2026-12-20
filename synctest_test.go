package qwr

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func countType(events []Event, t EventType) int {
	n := 0
	for _, e := range events {
		if e.Type == t {
			n++
		}
	}
	return n
}

func TestActor(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "drains queued submissions during Close",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					manager := newTestManager(t, Options{})
					defer func() {
						if err := manager.Abort(); err != nil {
							t.Errorf("Abort: %v", err)
						}
					}()
					setupTable(t, manager)
					getEvents := collectEvents(manager)

					release := occupyActor(t, manager)

					const n = 6
					for i := range n {
						if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
							t.Fatalf("Async %d: %v", i, err)
						}
					}

					done := make(chan error, 1)
					go func() { done <- manager.Close() }()

					synctest.Wait()
					close(release)

					if err := <-done; err != nil {
						t.Fatalf("Close: %v", err)
					}

					events := getEvents()
					if got := countType(events, EventJobCompleted); got != n {
						t.Errorf("EventJobCompleted = %d, want %d (a clean drain runs every queued job)", got, n)
					}
					if got := countType(events, EventJobFailed); got != 0 {
						t.Errorf("EventJobFailed = %d, want 0 (nothing should be orphaned)", got)
					}
				})
			},
		},
		{
			name: "stays running after manager context cancel",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					manager, err := New(memDSN(t), Options{}).WithContext(ctx).Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer closeResource(t, manager)
					setupTable(t, manager)

					cancel()
					synctest.Wait()

					if !manager.actor.running() {
						t.Fatal("actor stopped on manager-ctx cancel (it must be quit-only)")
					}

					if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "ok").
						WithContext(context.Background()).Exec(); err != nil {
						t.Fatalf("submission after manager-ctx cancel failed: %v", err)
					}

					if err := manager.WaitForIdle(context.Background()); err != nil {
						t.Fatalf("WaitForIdle: %v", err)
					}
				})
			},
		},
		{
			name: "resolves queued context job cancelled before dequeue",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					manager := newTestManager(t, Options{})
					defer func() {
						if err := manager.Abort(); err != nil {
							t.Errorf("Abort: %v", err)
						}
					}()
					setupTable(t, manager)

					release := occupyActor(t, manager)

					ctx, cancel := context.WithCancel(context.Background())
					ar := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "x").
						WithContext(ctx).Submit()

					cancel()
					synctest.Wait()
					close(release)

					_, err := ar.Wait()
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("handle resolved with %v, want context.Canceled", err)
					}
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestSchedulerStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, err := New(memDSN(t), Options{}).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			ErrorQueue(QueueConfig{MaxSize: 100}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			if err := manager.Abort(); err != nil {
				t.Errorf("Abort: %v", err)
			}
		}()
		setupTable(t, manager)

		injectFailure(manager, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
		synctest.Wait()

		if _, found := manager.RetryByID("1"); !found {
			t.Fatal("retryable failure was not scheduled")
		}

		if err := manager.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		if _, found := manager.errorQueue.get("1"); !found {
			t.Error("pending retry was not routed to the dead-letter queue at Close")
		}
	})
}

func TestBatchCollector(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "flushes pending buffer on Close",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := DefaultOptions
					opts.BatchSize = 100
					opts.BatchTimeout = time.Hour
					manager := newTestManager(t, opts)
					defer func() {
						if err := manager.Abort(); err != nil {
							t.Errorf("Abort: %v", err)
						}
					}()
					setupTable(t, manager)
					getEvents := collectEvents(manager)

					const n = 3
					for i := range n {
						if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
							t.Fatalf("batch %d: %v", i, err)
						}
					}
					synctest.Wait()

					if err := manager.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}

					events := getEvents()
					if got := countType(events, EventJobCompleted); got != 1 {
						t.Errorf("EventJobCompleted = %d, want 1 (the close flush)", got)
					}
					if !hasEventType(events, EventBatchFlushed) {
						t.Error("expected EventBatchFlushed on the close-time flush")
					}
					if got := countType(events, EventJobFailed); got != 0 {
						t.Errorf("EventJobFailed = %d, want 0", got)
					}
				})
			},
		},
		{
			name: "DiscardBatch mid-arm drops queries to dead-letter queue",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := DefaultOptions
					opts.BatchSize = 100
					opts.BatchTimeout = time.Hour
					manager, err := New(memDSN(t), opts).ErrorQueue(QueueConfig{MaxSize: 100}).Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer func() {
						if err := manager.Abort(); err != nil {
							t.Errorf("Abort: %v", err)
						}
					}()
					setupTable(t, manager)

					const n = 3
					for i := range n {
						if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
							t.Fatalf("batch %d: %v", i, err)
						}
					}
					synctest.Wait()

					if got := manager.DiscardBatch(); got != n {
						t.Errorf("DiscardBatch = %d, want %d", got, n)
					}
					synctest.Wait()

					if err := manager.WaitForIdle(context.Background()); err != nil {
						t.Fatalf("WaitForIdle: %v", err)
					}
					if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
						t.Errorf("discarded queries executed: found %d rows", count)
					}

					errs := manager.Errors()
					if len(errs) != n {
						t.Fatalf("dead-letter entries = %d, want %d", len(errs), n)
					}
					for _, je := range errs {
						if !errors.Is(je.Err, ErrDiscarded) {
							t.Errorf("dead-letter err = %v, want ErrDiscarded", je.Err)
						}
					}
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
