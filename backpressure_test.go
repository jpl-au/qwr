package qwr

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// captureEvents subscribes to the queue backpressure events and returns the
// captured slice plus its guarding mutex. Backpressure events are emitted
// synchronously from the submit / dequeue path, so the slice is fully populated
// once the operation under test returns.
func captureQueueEvents(events *EventBus) (*[]Event, *sync.Mutex) {
	var mu sync.Mutex
	captured := &[]Event{}
	events.SubscribeFiltered(func(e Event) {
		mu.Lock()
		*captured = append(*captured, e)
		mu.Unlock()
	}, QueueEvents())
	return captured, &mu
}

func enqueueN(t *testing.T, a *actor, n int) {
	t.Helper()
	for i := range n {
		item := workItem{job: bareQuery{Query: Query{SQL: "x", id: JobID(fmt.Sprintf("job-%d", i))}}, dispatch: DispatchAsync}
		if err := a.enqueue(nil, item); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
}

// TestQueueDepthBackpressureEvents verifies the state-edge crossings: a warn
// event when the depth first reaches the warn threshold, a critical event at the
// critical threshold, and a drained event when the depth falls back below the
// warn line (refactor §2.4). The actor's loop is not started, so the queue fills
// deterministically and stays filled until the test drains it by hand.
func TestQueueDepthBackpressureEvents(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	// queueDepth 10 -> warnAt 7, criticalAt 9.
	a := newActor(nil, 10, events, nil, Options{
		QueueSubmitTimeout:    time.Second,
		WarnQueueDepthPct:     70,
		CriticalQueueDepthPct: 90,
	})

	captured, mu := captureQueueEvents(events)

	// Fill to capacity. Warn fires at depth 7, critical at depth 9.
	enqueueN(t, a, 10)

	assertTypes := func(want []EventType) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if len(*captured) != len(want) {
			t.Fatalf("got %d events %v, want %d %v", len(*captured), typesOf(*captured), len(want), want)
		}
		for i, w := range want {
			if (*captured)[i].Type != w {
				t.Errorf("event %d = %v, want %v", i, (*captured)[i].Type, w)
			}
		}
	}

	assertTypes([]EventType{EventQueueDepthWarn, EventQueueDepthCritical})

	// The warn event reported its depth and the capacity.
	mu.Lock()
	warn := (*captured)[0]
	mu.Unlock()
	if warn.Depth != 7 {
		t.Errorf("warn Depth = %d, want 7", warn.Depth)
	}
	if warn.Capacity != 10 {
		t.Errorf("warn Capacity = %d, want 10", warn.Capacity)
	}

	// Drain four items (depth 10 -> 6), crossing back below warnAt: one drained.
	for range 4 {
		<-a.queue
		a.checkDepth()
	}
	assertTypes([]EventType{EventQueueDepthWarn, EventQueueDepthCritical, EventQueueDrained})
}

// TestQueueFullEvent verifies that a submission rejected because the queue is at
// capacity emits EventQueueFull and returns ErrQueueTimeout (refactor §2.4).
func TestQueueFullEvent(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	// Zero-capacity queue, no running loop: every submit times out at once.
	a := newActor(nil, 0, events, nil, Options{QueueSubmitTimeout: 10 * time.Millisecond})
	captured, mu := captureQueueEvents(events)

	err := a.enqueue(nil, workItem{job: bareQuery{Query: Query{SQL: "x"}}, dispatch: DispatchAsync})
	if err != ErrQueueTimeout {
		t.Fatalf("enqueue err = %v, want ErrQueueTimeout", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*captured) != 1 || (*captured)[0].Type != EventQueueFull {
		t.Fatalf("got %v, want a single EventQueueFull", typesOf(*captured))
	}
}

// TestBackpressureDisabled verifies that a negative threshold percentage
// disables the corresponding event (refactor §2.4).
func TestBackpressureDisabled(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	a := newActor(nil, 10, events, nil, Options{
		QueueSubmitTimeout:    time.Second,
		WarnQueueDepthPct:     -1,
		CriticalQueueDepthPct: -1,
	})
	captured, mu := captureQueueEvents(events)

	enqueueN(t, a, 10)

	mu.Lock()
	defer mu.Unlock()
	if len(*captured) != 0 {
		t.Errorf("got %v, want no backpressure events when disabled", typesOf(*captured))
	}
}

func typesOf(events []Event) []EventType {
	ts := make([]EventType, len(events))
	for i, e := range events {
		ts[i] = e.Type
	}
	return ts
}
