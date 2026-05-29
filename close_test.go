package qwr

import (
	"context"
	"errors"
	"testing"
	"time"
)

// occupyActor submits a blocking operation that holds the actor until release
// is closed, so a test can queue jobs behind it and control when the drain
// runs. It returns once the operation is actually executing.
func occupyActor(t *testing.T, mgr *Manager) (release chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	release = make(chan struct{})
	op := &opJob{
		jobID:  nextJobID(),
		events: mgr.events,
		exec: func(execEnv) error {
			close(started)
			<-release
			return nil
		},
	}
	if _, err := mgr.actor.submit(nil, op, DispatchAsync); err != nil {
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

func TestAbortRoutesQueuedToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 5
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Abort() }()

	// Let Abort close the abandon signal before releasing the actor, so the
	// queued queries are abandoned rather than drained.
	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("Abort: %v", err)
	}

	if got := mgr.errorQueue.Count(); got != n {
		t.Errorf("dead-letter count = %d, want %d", got, n)
	}
	for _, je := range mgr.errorQueue.GetAll() {
		if !errors.Is(je.Err(), ErrManagerClosed) {
			t.Errorf("dead-letter entry err = %v, want ErrManagerClosed", je.Err())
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
}

func TestCloseContextDeadlineRoutesToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	release := occupyActor(t, mgr)

	const n = 3
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	// An already-cancelled context makes the drain wait expire immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() { done <- mgr.CloseContext(ctx) }()

	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("CloseContext: %v", err)
	}

	if got := mgr.errorQueue.Count(); got != n {
		t.Errorf("dead-letter count = %d, want %d", got, n)
	}

	events := getEvents()
	// The deadline path is a clean close, not an abort.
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

func TestCloseDrainsCleanly(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Abort() // no-op after a successful Close; guards an early failure
	setupTable(t, mgr)

	const n = 4
	for i := range n {
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", i, "x").Async(); err != nil {
			t.Fatalf("Async %d: %v", i, err)
		}
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A clean drain runs every queued job, so nothing lands in the DLQ.
	if got := mgr.errorQueue.Count(); got != 0 {
		t.Errorf("dead-letter count = %d, want 0 after a clean drain", got)
	}
}

func TestCloseIdempotentAcrossShapes(t *testing.T) {
	mgr := newTestMgr(t, Options{})

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Subsequent calls (any shape) return the same cached result and do nothing.
	if err := mgr.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if err := mgr.Abort(); err != nil {
		t.Errorf("Abort after Close: %v", err)
	}
	if err := mgr.CloseContext(context.Background()); err != nil {
		t.Errorf("CloseContext after Close: %v", err)
	}
}
