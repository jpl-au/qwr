// event_integration_test.go verifies that each qwr subsystem (worker queue,
// direct writes, batching, caching, backups, vacuums, lifecycle) emits the
// correct events.
//
// For eventBus mechanics (subscribe, unsubscribe, filtering, concurrency),
// see event_test.go.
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

// collectEvents subscribes to all events and returns a snapshot function.
func collectEvents(manager *Manager) func() []Event {
	var mu sync.Mutex
	var events []Event
	manager.Subscribe(func(e Event) {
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

// hasEventType reports whether events contains an event of type t.
func hasEventType(events []Event, t EventType) bool {
	return slices.ContainsFunc(events, func(e Event) bool {
		return e.Type == t
	})
}

func TestSubscribe(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "exec emits queued, started and completed events",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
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
			},
		},
		{
			name: "direct write emits completed event",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Write(); err != nil {
					t.Fatalf("write failed: %v", err)
				}
				if !hasEventType(getEvents(), EventDirectWriteCompleted) {
					t.Error("missing EventDirectWriteCompleted")
				}
			},
		},
		{
			name: "direct write failure emits failed event",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)

				if _, err := manager.Query("INSERT INTO nonexistent (name) VALUES (?)", "Bob").Write(); err == nil {
					t.Fatal("expected error inserting into nonexistent table")
				}
				if !hasEventType(getEvents(), EventDirectWriteFailed) {
					t.Error("missing EventDirectWriteFailed")
				}
			},
		},
		{
			name: "batch emits added and flushed events",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.BatchSize = 2
				opts.BatchTimeout = 100 * time.Millisecond

				manager := newTestManager(t, opts)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				for i := range 3 {
					if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
						t.Fatalf("batch add failed: %v", err)
					}
				}

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Fatalf("wait for idle failed: %v", err)
				}

				events := getEvents()
				if !hasEventType(events, EventBatchQueryAdded) {
					t.Error("missing EventBatchQueryAdded")
				}
				if !hasEventType(events, EventBatchFlushed) {
					t.Error("missing EventBatchFlushed")
				}
			},
		},
		{
			name: "statement cache emits miss then hit",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UsePreparedStatements = true

				manager := newTestManager(t, opts)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
					t.Fatalf("execute failed: %v", err)
				}
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Exec(); err != nil {
					t.Fatalf("execute failed: %v", err)
				}

				events := getEvents()
				if !hasEventType(events, EventCacheMiss) {
					t.Error("missing EventCacheMiss")
				}
				if !hasEventType(events, EventCacheHit) {
					t.Error("missing EventCacheHit")
				}
			},
		},
		{
			name: "backup emits started and completed events",
			run: func(t *testing.T) {
				tmpDir := t.TempDir()
				dbPath := filepath.Join(tmpDir, "test.db")
				manager, err := New(dbPath).Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				destPath := filepath.Join(tmpDir, "backup.db")
				if err := manager.Backup(destPath, backup.Default).Write(); err != nil {
					t.Fatalf("backup failed: %v", err)
				}

				events := getEvents()
				if !hasEventType(events, EventBackupStarted) {
					t.Error("missing EventBackupStarted")
				}
				if !hasEventType(events, EventBackupCompleted) {
					t.Error("missing EventBackupCompleted")
				}
			},
		},
		{
			name: "manager lifecycle emits events in order",
			run: func(t *testing.T) {
				var mu sync.Mutex
				var events []Event

				manager, err := New("file::memory:?cache=shared", DefaultOptions).
					Subscribe(func(e Event) {
						mu.Lock()
						events = append(events, e)
						mu.Unlock()
					}).
					Open()
				if err != nil {
					t.Fatalf("failed to create manager: %v", err)
				}
				if err := manager.Close(); err != nil {
					t.Fatalf("close failed: %v", err)
				}

				mu.Lock()
				defer mu.Unlock()

				openedIdx, closingIdx, closedIdx := -1, -1, -1
				for i, e := range events {
					switch e.Type {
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
					t.Errorf("EventShutdownStarted (idx=%d) should precede EventShutdownComplete (idx=%d)", closingIdx, closedIdx)
				}
				if openedIdx >= closingIdx {
					t.Errorf("EventManagerOpened (idx=%d) should precede EventShutdownStarted (idx=%d)", openedIdx, closingIdx)
				}
			},
		},
		{
			name: "vacuum emits started and completed events",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)

				if err := manager.Vacuum().Exec(); err != nil {
					t.Fatalf("vacuum failed: %v", err)
				}

				events := getEvents()
				if !hasEventType(events, EventVacuumStarted) {
					t.Error("missing EventVacuumStarted")
				}
				if !hasEventType(events, EventVacuumCompleted) {
					t.Error("missing EventVacuumCompleted")
				}
			},
		},
		{
			name: "error queue handler reentrancy does not deadlock",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				reentered := make(chan int, 8)
				manager.SubscribeFiltered(func(e Event) {
					reentered <- len(manager.Errors())
				}, func(et EventType) bool { return et == EventErrorStored })

				if _, err := manager.Query("INSERT INTO missing_table (x) VALUES (1)").Async(); err != nil {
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
			},
		},
		{
			name: "batch handler reentrancy does not deadlock",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 100, BatchTimeout: time.Hour})
				defer closeResource(t, manager)
				setupTable(t, manager)

				discarded := make(chan int, 1)
				manager.SubscribeFiltered(func(e Event) {
					select {
					case discarded <- manager.DiscardBatch():
					default:
					}
				}, func(et EventType) bool { return et == EventBatchQueryAdded })

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "x").Batch(); err != nil {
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
			},
		},
		{
			name: "reader queries emit ReadEvents",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{EnableReader: true, EnableWriter: true})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var readCount atomic.Int64
				manager.SubscribeFiltered(func(e Event) { readCount.Add(1) }, ReadEvents())

				rows, err := manager.Query("SELECT * FROM users").Read()
				if err != nil {
					t.Fatal(err)
				}
				closeResource(t, rows)

				row, err := manager.Query("SELECT COUNT(*) FROM users").ReadRow()
				if err != nil {
					t.Fatalf("ReadRow: %v", err)
				}
				var count int
				if err := row.Scan(&count); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if count != 0 {
					t.Errorf("count = %d, want 0", count)
				}

				if readCount.Load() != 2 {
					t.Errorf("read events = %d, want 2", readCount.Load())
				}
			},
		},
		{
			name: "reader failure emits EventReaderQueryFailed",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{EnableReader: true})
				defer closeResource(t, manager)

				var failCount atomic.Int64
				manager.SubscribeFiltered(func(e Event) {
					if e.Type == EventReaderQueryFailed {
						failCount.Add(1)
					}
				}, ErrorEvents())

				if rows, err := manager.Query("SELECT * FROM nonexistent").Read(); err == nil {
					closeResource(t, rows)
					t.Fatal("expected error reading nonexistent table")
				}

				if failCount.Load() != 1 {
					t.Errorf("reader failure events = %d, want 1", failCount.Load())
				}
			},
		},
		{
			name: "queued event carries dispatch, in-flight and depth fields",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				capacity := cap(manager.actor.queue)
				var mu sync.Mutex
				var queued []Event
				manager.SubscribeFiltered(func(e Event) {
					mu.Lock()
					queued = append(queued, e)
					mu.Unlock()
				}, func(et EventType) bool { return et == EventJobQueued })

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "sync").Exec(); err != nil {
					t.Fatalf("exec: %v", err)
				}
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "async").Async(); err != nil {
					t.Fatalf("async: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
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
			},
		},
		{
			name: "failed event carries strategy and error category",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var mu sync.Mutex
				var failed *Event
				manager.SubscribeFiltered(func(e Event) {
					mu.Lock()
					ev := e
					failed = &ev
					mu.Unlock()
				}, func(et EventType) bool { return et == EventJobFailed })

				if _, err := manager.Query("INSERT INTO nonexistent (x) VALUES (1)").Exec(); err == nil {
					t.Fatal("expected error inserting into nonexistent table")
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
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
			},
		},
		{
			name: "subscribe and unsubscribe via manager",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				var eventCount atomic.Int64
				id := manager.Subscribe(func(e Event) { eventCount.Add(1) })
				if id == 0 {
					t.Fatal("expected non-zero subscription ID")
				}

				if _, err := manager.Query("CREATE TABLE test (id INT)").Exec(); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}
				if eventCount.Load() == 0 {
					t.Error("expected events, got none")
				}

				manager.Unsubscribe(id)
				lastCount := eventCount.Load()
				if _, err := manager.Query("INSERT INTO test (id) VALUES (1)").Exec(); err != nil {
					t.Fatalf("INSERT: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}
				if eventCount.Load() != lastCount {
					t.Errorf("received events after Unsubscribe: got %d, want %d", eventCount.Load(), lastCount)
				}
			},
		},
		{
			name: "filtered subscription receives only matching events",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var jobEvents []Event
				var mu sync.Mutex
				manager.SubscribeFiltered(func(e Event) {
					mu.Lock()
					jobEvents = append(jobEvents, e)
					mu.Unlock()
				}, JobEvents())

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "observer_test").Exec(); err != nil {
					t.Fatalf("Query failed: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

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
			},
		},
		{
			name: "completed job event exposes SQL, ExecTime and JobID",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var captured Event
				done := make(chan struct{})
				manager.SubscribeFiltered(func(e Event) {
					if e.Type == EventJobCompleted {
						captured = e
						close(done)
					}
				}, JobEvents())

				const sqlText = "INSERT INTO users (name) VALUES (?)"
				if _, err := manager.Query(sqlText, "data_extraction").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}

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
			},
		},
		{
			name: "inline batch emits flushed and inline optimised events",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{
					BatchSize:    2,
					BatchTimeout: 100 * time.Millisecond,
					Inline:       InlineOn,
				})
				defer closeResource(t, manager)
				setupTable(t, manager)

				var batchFlushed, batchOptimized bool
				var mu sync.Mutex
				manager.SubscribeFiltered(func(e Event) {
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
					if e.Type == EventBatchInlineOptimized {
						batchOptimized = true
					}
				}, BatchEvents())

				const sqlText = "INSERT INTO users (name) VALUES (?)"
				if _, err := manager.Query(sqlText, "batch1").Batch(); err != nil {
					t.Fatalf("batch1: %v", err)
				}
				if _, err := manager.Query(sqlText, "batch2").Batch(); err != nil {
					t.Fatalf("batch2: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				mu.Lock()
				defer mu.Unlock()
				if !batchFlushed {
					t.Error("EventBatchFlushed not received")
				}
				if !batchOptimized {
					t.Error("EventBatchInlineOptimized not received")
				}
			},
		},
		{
			name: "builder Subscribe receives lifecycle events",
			run: func(t *testing.T) {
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

				manager, err := New("file::memory:?cache=shared", Options{}).
					Subscribe(handler).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				closeResource(t, manager)

				mu.Lock()
				defer mu.Unlock()
				if !opened || !closing || !closed {
					t.Errorf("opened=%v closing=%v closed=%v, want all true", opened, closing, closed)
				}
			},
		},
		{
			name: "multiple subscribers receive identical event counts",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				var count1, count2 atomic.Int64
				manager.Subscribe(func(e Event) { count1.Add(1) })
				manager.Subscribe(func(e Event) { count2.Add(1) })

				if _, err := manager.Query("SELECT 1").Exec(); err != nil {
					t.Fatalf("SELECT 1: %v", err)
				}
				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				if count1.Load() == 0 || count1.Load() != count2.Load() {
					t.Errorf("subscriber mismatch: count1=%d, count2=%d", count1.Load(), count2.Load())
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
