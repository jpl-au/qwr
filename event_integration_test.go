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
	"os"
	"path/filepath"
	"slices"
	"sync"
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
	tmpDir, err := os.MkdirTemp("", "qwr-observer-backup-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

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
