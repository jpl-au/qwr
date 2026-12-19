// event_integration_test.go verifies that each qwr subsystem (worker queue,
// direct writes, batching, caching, backups, vacuums, lifecycle) emits the
// correct events. Each test creates a real Manager, performs an operation, and
// checks that the expected EventTypes appeared.
//
// For EventBus mechanics (subscribe, unsubscribe, filtering, concurrency),
// see event_test.go. For observer usage patterns (metrics, logging, alerting),
// see observer_test.go and metrics_test.go.
package qwr

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

// collectEvents is a test helper that subscribes to all events and returns
// a function to retrieve collected events.
func collectEvents(mgr *Manager) func() []Event {
	var mu sync.Mutex
	var events []Event
	mgr.Subscribe(func(e Event) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	})
	return func() []Event {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(events)
	}
}

// hasEventType checks if the event list contains the given type.
func hasEventType(events []Event, t EventType) bool {
	return slices.ContainsFunc(events, func(e Event) bool {
		return e.Type == t
	})
}

func TestObserverExecEvents(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	setupTable(t, mgr)

	_, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec()
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventJobQueued) {
		t.Error("missing EventJobQueued")
	}
	if !hasEventType(events, EventJobStarted) {
		t.Error("missing EventJobStarted")
	}
	if !hasEventType(events, EventJobCompleted) {
		t.Error("missing EventJobCompleted")
	}
}

func TestObserverDirectWriteEvents(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	setupTable(t, mgr)

	_, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "Bob").Write()
	if err != nil {
		t.Fatalf("write failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventDirectWriteCompleted) {
		t.Error("missing EventDirectWriteCompleted")
	}
}

func TestObserverDirectWriteFailedEvents(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	// Write to a non-existent table should fail
	_, _ = mgr.Query("INSERT INTO nonexistent (name) VALUES (?)", "Bob").Write()

	events := getEvents()
	if !hasEventType(events, EventDirectWriteFailed) {
		t.Error("missing EventDirectWriteFailed")
	}
}

func TestObserverBatchEvents(t *testing.T) {
	opts := DefaultOptions
	opts.BatchSize = 2
	opts.BatchTimeout = 100 * time.Millisecond

	mgr := newTestMgr(t, opts)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	setupTable(t, mgr)

	// Add enough queries to trigger a batch flush
	for i := range 3 {
		_, err := mgr.Query("INSERT INTO users (name) VALUES (?)", i).Batch()
		if err != nil {
			t.Fatalf("batch add failed: %v", err)
		}
	}

	// Wait for batch to be processed
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("wait for idle failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventBatchQueryAdded) {
		t.Error("missing EventBatchQueryAdded")
	}
	if !hasEventType(events, EventBatchFlushed) {
		t.Error("missing EventBatchFlushed")
	}
}

func TestObserverCacheEvents(t *testing.T) {
	opts := DefaultOptions
	opts.UsePreparedStatements = true

	mgr := newTestMgr(t, opts)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	setupTable(t, mgr)

	// First call: cache miss (prepare)
	_, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec()
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	// Second call: cache hit
	_, err = mgr.Query("INSERT INTO users (name) VALUES (?)", "Bob").Exec()
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventCacheMiss) {
		t.Error("missing EventCacheMiss")
	}
	if !hasEventType(events, EventCacheHit) {
		t.Error("missing EventCacheHit")
	}
}

func TestObserverBackupEvents(t *testing.T) {
	tmpDir := t.TempDir()

	dbPath := filepath.Join(tmpDir, "test.db")
	mgr, err := New(dbPath).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	setupTable(t, mgr)

	destPath := filepath.Join(tmpDir, "backup.db")
	if err := mgr.Backup(destPath, backup.Default).Write(); err != nil {
		t.Fatalf("backup failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventBackupStarted) {
		t.Error("missing EventBackupStarted")
	}
	if !hasEventType(events, EventBackupCompleted) {
		t.Error("missing EventBackupCompleted")
	}
}

func TestObserverManagerLifecycle(t *testing.T) {
	var mu sync.Mutex
	var events []Event

	mgr, err := New("file::memory:?cache=shared", DefaultOptions).
		Subscribe(func(e Event) {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
		}).
		Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	var types []EventType
	for _, e := range events {
		types = append(types, e.Type)
	}

	// Verify order: EventWorkerStarted before EventManagerOpened, EventShutdownStarted before EventShutdownComplete
	openedIdx := -1
	closingIdx := -1
	closedIdx := -1
	for i, et := range types {
		switch et {
		case EventManagerOpened:
			openedIdx = i
		case EventShutdownStarted:
			closingIdx = i
		case EventShutdownComplete:
			closedIdx = i
		}
	}

	if openedIdx == -1 {
		t.Fatal("missing EventManagerOpened")
	}
	if closingIdx == -1 {
		t.Fatal("missing EventShutdownStarted")
	}
	if closedIdx == -1 {
		t.Fatal("missing EventShutdownComplete")
	}
	if closingIdx >= closedIdx {
		t.Errorf("EventShutdownStarted (idx=%d) should come before EventShutdownComplete (idx=%d)", closingIdx, closedIdx)
	}
	if openedIdx >= closingIdx {
		t.Errorf("EventManagerOpened (idx=%d) should come before EventShutdownStarted (idx=%d)", openedIdx, closingIdx)
	}
}

func TestObserverVacuumEvents(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	getEvents := collectEvents(mgr)
	defer mgr.Close()

	if err := mgr.Vacuum().Exec(); err != nil {
		t.Fatalf("vacuum failed: %v", err)
	}

	events := getEvents()
	if !hasEventType(events, EventVacuumStarted) {
		t.Error("missing EventVacuumStarted")
	}
	if !hasEventType(events, EventVacuumCompleted) {
		t.Error("missing EventVacuumCompleted")
	}
}

// TestErrorQueueHandlerReentrancy verifies an event handler may call back into
// the queue that emitted the event. Regression test: Store emitted
// EventErrorStored while holding the queue's write lock, so a handler calling
// Errors() (a read lock on the same mutex) deadlocked the emitting goroutine,
// which is the failure router: routing stopped and Close hung forever.
func TestErrorQueueHandlerReentrancy(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	reentered := make(chan int, 8)
	mgr.SubscribeFiltered(func(e Event) {
		reentered <- len(mgr.Errors()) // calls back into the emitting queue
	}, func(et EventType) bool { return et == EventErrorStored })

	// Drive a terminal failure through the router into the dead-letter queue.
	if _, err := mgr.Query("INSERT INTO missing_table (x) VALUES (1)").Async(); err != nil {
		t.Fatalf("async: %v", err)
	}

	select {
	case n := <-reentered:
		if n == 0 {
			t.Error("handler saw 0 errors; the stored entry should be visible")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler never ran; emitting under the queue lock deadlocked the router")
	}
}

// TestBatchHandlerReentrancy verifies an event handler may call back into the
// batcher. Regression test: EventBatchQueryAdded and the flush events were
// emitted under the batcher mutex, so a handler calling DiscardBatch (or
// WaitForIdle, which reads the pending count under the same mutex) deadlocked.
func TestBatchHandlerReentrancy(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 100, BatchTimeout: time.Hour})
	defer mgr.Close()
	setupTable(t, mgr)

	discarded := make(chan int, 1)
	mgr.SubscribeFiltered(func(e Event) {
		select {
		case discarded <- mgr.DiscardBatch(): // calls back into the batcher
		default:
		}
	}, func(et EventType) bool { return et == EventBatchQueryAdded })

	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "x").Batch(); err != nil {
		t.Fatalf("batch: %v", err)
	}

	select {
	case n := <-discarded:
		if n != 1 {
			t.Errorf("DiscardBatch from handler = %d, want 1", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler never completed; emitting under the batcher mutex deadlocked")
	}
}

func TestObserverReaderEvents(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		mgr := newTestMgr(t, Options{EnableReader: true, EnableWriter: true})
		defer mgr.Close()
		setupTable(t, mgr)

		var readCount atomic.Int64
		mgr.SubscribeFiltered(func(e Event) {
			readCount.Add(1)
		}, ReadEvents())

		rows, err := mgr.Query("SELECT * FROM users").Read()
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()

		_, _ = mgr.Query("SELECT COUNT(*) FROM users").ReadRow()

		if readCount.Load() != 2 {
			t.Errorf("read events = %d, want 2", readCount.Load())
		}
	})

	t.Run("failure", func(t *testing.T) {
		mgr := newTestMgr(t, Options{EnableReader: true})
		defer mgr.Close()

		var failCount atomic.Int64
		mgr.SubscribeFiltered(func(e Event) {
			if e.Type == EventReaderQueryFailed {
				failCount.Add(1)
			}
		}, ErrorEvents())

		_, _ = mgr.Query("SELECT * FROM nonexistent").Read()

		if failCount.Load() != 1 {
			t.Errorf("reader failure events = %d, want 1", failCount.Load())
		}
	})
}

func TestEventJobFields(t *testing.T) {
	t.Run("queued fields", func(t *testing.T) {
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
		}, func(et EventType) bool { return et == EventJobQueued })

		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "sync").Exec(); err != nil {
			t.Fatalf("exec: %v", err)
		}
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
				t.Errorf("unexpected Dispatch %v", e.Dispatch)
			}
			if e.InFlightAtSubmit < 1 {
				t.Errorf("InFlightAtSubmit = %d, want >= 1", e.InFlightAtSubmit)
			}
			if e.QueueDepthAtSubmit < 0 || e.QueueDepthAtSubmit > capacity {
				t.Errorf("QueueDepthAtSubmit = %d, out of range [0, %d]", e.QueueDepthAtSubmit, capacity)
			}
		}
		if !sawSync || !sawAsync {
			t.Errorf("sawSync=%v sawAsync=%v, want both true", sawSync, sawAsync)
		}
	})

	t.Run("failed strategy and category", func(t *testing.T) {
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
		}, func(et EventType) bool { return et == EventJobFailed })

		_, _ = mgr.Query("INSERT INTO nonexistent (x) VALUES (1)").Exec()
		if err := mgr.WaitForIdle(context.Background()); err != nil {
			t.Fatalf("wait: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if failed == nil || failed.Err == nil {
			t.Fatal("expected EventJobFailed with non-nil Err")
		}
		want := ClassifyError(failed.Err, "job")
		if failed.RetryStrategy != want.Strategy {
			t.Errorf("RetryStrategy = %v, want %v", failed.RetryStrategy, want.Strategy)
		}
		if failed.ErrCategory != want.Category {
			t.Errorf("ErrCategory = %v, want %v", failed.ErrCategory, want.Category)
		}
		if failed.RetryStrategy != RetryStrategyNone {
			t.Errorf("RetryStrategy = %v, want RetryStrategyNone", failed.RetryStrategy)
		}
	})
}

func TestObserverPattern(t *testing.T) {
	t.Run("subscribe and unsubscribe", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()

		var eventCount atomic.Int64
		id := mgr.Subscribe(func(e Event) { eventCount.Add(1) })
		if id == 0 {
			t.Fatal("expected non-zero subscription ID")
		}

		_, _ = mgr.Query("CREATE TABLE test (id INT)").Exec()
		mgr.WaitForIdle(context.Background())
		if eventCount.Load() == 0 {
			t.Error("expected events, got none")
		}

		mgr.Unsubscribe(id)
		lastCount := eventCount.Load()
		_, _ = mgr.Query("INSERT INTO test (id) VALUES (1)").Exec()
		mgr.WaitForIdle(context.Background())
		if eventCount.Load() != lastCount {
			t.Errorf("received events after Unsubscribe: got %d, want %d", eventCount.Load(), lastCount)
		}
	})

	t.Run("filtered subscription", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		setupTable(t, mgr)

		var jobEvents []Event
		var mu sync.Mutex
		mgr.SubscribeFiltered(func(e Event) {
			mu.Lock()
			jobEvents = append(jobEvents, e)
			mu.Unlock()
		}, JobEvents())

		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "observer_test").Exec(); err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		mgr.WaitForIdle(context.Background())

		mu.Lock()
		defer mu.Unlock()
		if len(jobEvents) == 0 {
			t.Fatal("no job events received")
		}
		for _, e := range jobEvents {
			switch e.Type {
			case EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed:
			default:
				t.Errorf("unexpected event type: %v", e.Type)
			}
		}
	})

	t.Run("event data extraction", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		setupTable(t, mgr)

		var captured Event
		done := make(chan struct{})
		mgr.SubscribeFiltered(func(e Event) {
			if e.Type == EventJobCompleted {
				captured = e
				close(done)
			}
		}, JobEvents())

		const sqlText = "INSERT INTO users (name) VALUES (?)"
		_, _ = mgr.Query(sqlText, "data_extraction").Exec()

		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("timed out waiting for EventJobCompleted")
		}

		if captured.SQL != sqlText {
			t.Errorf("SQL = %q, want %q", captured.SQL, sqlText)
		}
		if captured.ExecTime <= 0 {
			t.Errorf("ExecTime = %v, want positive", captured.ExecTime)
		}
		if captured.JobID == "" {
			t.Error("expected non-empty JobID")
		}
	})

	t.Run("batching events", func(t *testing.T) {
		mgr := newTestMgr(t, Options{
			BatchSize:    2,
			BatchTimeout: 100 * time.Millisecond,
			Inline:       InlineOn,
		})
		defer mgr.Close()
		setupTable(t, mgr)

		var batchFlushed, batchOptimised bool
		var mu sync.Mutex
		mgr.SubscribeFiltered(func(e Event) {
			mu.Lock()
			defer mu.Unlock()
			if e.Type == EventBatchFlushed {
				batchFlushed = true
				if e.BatchSize != 2 {
					t.Errorf("BatchSize = %d, want 2", e.BatchSize)
				}
				if e.BatchReason != "size_limit" {
					t.Errorf("BatchReason = %q, want size_limit", e.BatchReason)
				}
			}
			if e.Type == EventBatchInlineOptimised {
				batchOptimised = true
			}
		}, BatchEvents())

		const sqlText = "INSERT INTO users (name) VALUES (?)"
		if _, err := mgr.Query(sqlText, "batch1").Batch(); err != nil {
			t.Fatalf("batch1: %v", err)
		}
		if _, err := mgr.Query(sqlText, "batch2").Batch(); err != nil {
			t.Fatalf("batch2: %v", err)
		}
		mgr.WaitForIdle(context.Background())

		mu.Lock()
		defer mu.Unlock()
		if !batchFlushed {
			t.Error("EventBatchFlushed not received")
		}
		if !batchOptimised {
			t.Error("EventBatchInlineOptimised not received")
		}
	})

	t.Run("lifecycle events", func(t *testing.T) {
		var opened, closing, closed bool
		var mu sync.Mutex

		handler := func(e Event) {
			mu.Lock()
			defer mu.Unlock()
			switch e.Type {
			case EventManagerOpened:
				opened = true
			case EventShutdownStarted:
				closing = true
			case EventShutdownComplete:
				closed = true
			}
		}

		mgr, err := New("file::memory:?cache=shared", Options{}).
			Subscribe(handler).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		mgr.Close()

		mu.Lock()
		defer mu.Unlock()
		if !opened || !closing || !closed {
			t.Errorf("opened=%v closing=%v closed=%v, want all true", opened, closing, closed)
		}
	})

	t.Run("multiple subscribers", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()

		var count1, count2 atomic.Int64
		mgr.Subscribe(func(e Event) { count1.Add(1) })
		mgr.Subscribe(func(e Event) { count2.Add(1) })

		_, _ = mgr.Query("SELECT 1").Exec()
		mgr.WaitForIdle(context.Background())

		if count1.Load() == 0 || count1.Load() != count2.Load() {
			t.Errorf("subscriber mismatch: count1=%d, count2=%d", count1.Load(), count2.Load())
		}
	})
}
