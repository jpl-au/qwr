package qwr

import (
	"context"
	"sync"
	"testing"
)

// TestEventJobQueuedFields verifies the per-submission canonical fields are
// populated on EventJobQueued (refactor §2.5): the dispatch mode, and the
// queue-depth / in-flight snapshot taken just after the job entered the queue.
func TestEventJobQueuedFields(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	capacity := cap(mgr.actor.queue)

	var mu sync.Mutex
	var queued []Event
	mgr.SubscribeFiltered(func(e Event) {
		mu.Lock()
		queued = append(queued, e)
		mu.Unlock()
	}, func(t EventType) bool { return t == EventJobQueued })

	// A blocking Execute is dispatched sync.
	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "sync").Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	// A fire-and-forget Async is dispatched async.
	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "async").Async(); err != nil {
		t.Fatalf("async: %v", err)
	}
	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(queued) != 2 {
		t.Fatalf("got %d EventJobQueued, want 2", len(queued))
	}

	var sawSync, sawAsync bool
	for _, e := range queued {
		switch e.Dispatch {
		case DispatchSync:
			sawSync = true
		case DispatchAsync:
			sawAsync = true
		default:
			t.Errorf("EventJobQueued has unexpected Dispatch %v", e.Dispatch)
		}
		// The submitting job is itself counted in flight, so the snapshot is
		// never below one.
		if e.InFlightAtSubmit < 1 {
			t.Errorf("InFlightAtSubmit = %d, want >= 1", e.InFlightAtSubmit)
		}
		// Depth is the buffered backlog: bounded by the queue capacity.
		if e.QueueDepthAtSubmit < 0 || e.QueueDepthAtSubmit > capacity {
			t.Errorf("QueueDepthAtSubmit = %d, out of range [0, %d]", e.QueueDepthAtSubmit, capacity)
		}
	}
	if !sawSync {
		t.Error("no EventJobQueued with DispatchSync (Execute)")
	}
	if !sawAsync {
		t.Error("no EventJobQueued with DispatchAsync (Async)")
	}
}

// TestEventJobFailedRetryStrategy verifies EventJobFailed carries the classified
// retry strategy and category, matching what the classifier returns for the
// failure (refactor §2.5).
func TestEventJobFailedRetryStrategy(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	var mu sync.Mutex
	var failed *Event
	mgr.SubscribeFiltered(func(e Event) {
		mu.Lock()
		ev := e
		failed = &ev
		mu.Unlock()
	}, func(t EventType) bool { return t == EventJobFailed })

	// Writing to a non-existent table is a terminal (non-retriable) failure.
	_, _ = mgr.Query("INSERT INTO nonexistent (x) VALUES (1)").Execute()
	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if failed == nil {
		t.Fatal("no EventJobFailed captured")
	}
	if failed.Err == nil {
		t.Fatal("EventJobFailed has no Err")
	}

	want := ClassifyError(failed.Err, "job")
	if failed.RetryStrategy != want.Strategy {
		t.Errorf("RetryStrategy = %v, want %v", failed.RetryStrategy, want.Strategy)
	}
	if failed.ErrCategory != want.Category {
		t.Errorf("ErrCategory = %v, want %v", failed.ErrCategory, want.Category)
	}
	// A schema error never retries.
	if failed.RetryStrategy != RetryStrategyNone {
		t.Errorf("RetryStrategy = %v, want RetryStrategyNone for a terminal failure", failed.RetryStrategy)
	}
}
