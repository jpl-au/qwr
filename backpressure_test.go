package qwr

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func captureQueueEvents(events *eventBus) (*[]Event, *sync.Mutex) {
	var mu sync.Mutex
	captured := &[]Event{}
	events.subscribeFiltered(func(e Event) {
		mu.Lock()
		*captured = append(*captured, e)
		mu.Unlock()
	}, QueueEvents())
	return captured, &mu
}

func enqueueN(t *testing.T, a *actor, n int) {
	t.Helper()
	for i := range n {
		item := workItem{job: bareQuery{query: query{SQL: "x", id: JobID(fmt.Sprintf("job-%d", i))}}, dispatch: DispatchAsync}
		if err := a.enqueue(nil, item); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
}

func typesOf(events []Event) []EventType {
	ts := make([]EventType, len(events))
	for i, e := range events {
		ts[i] = e.Type
	}
	return ts
}

func TestCheckDepth(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "emits warn, critical and drained transitions",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				a := newActor(nil, 10, events, nil, Options{
					QueueSubmitTimeout:        time.Second,
					WarnQueueDepthPercent:     70,
					CriticalQueueDepthPercent: 90,
				})

				captured, mu := captureQueueEvents(events)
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

				mu.Lock()
				warn := (*captured)[0]
				mu.Unlock()
				if warn.Depth != 7 {
					t.Errorf("warn Depth = %d, want 7", warn.Depth)
				}
				if warn.Capacity != 10 {
					t.Errorf("warn Capacity = %d, want 10", warn.Capacity)
				}

				for range 4 {
					<-a.queue
					a.checkDepth()
				}
				assertTypes([]EventType{EventQueueDepthWarn, EventQueueDepthCritical, EventQueueDrained})
			},
		},
		{
			name: "emits EventQueueFull on timeout",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				a := newActor(nil, 0, events, nil, Options{QueueSubmitTimeout: 10 * time.Millisecond})
				captured, mu := captureQueueEvents(events)

				err := a.enqueue(nil, workItem{job: bareQuery{query: query{SQL: "x"}}, dispatch: DispatchAsync})
				if !errors.Is(err, ErrQueueTimeout) {
					t.Fatalf("enqueue err = %v, want ErrQueueTimeout", err)
				}

				mu.Lock()
				defer mu.Unlock()
				if len(*captured) != 1 || (*captured)[0].Type != EventQueueFull {
					t.Fatalf("got %v, want a single EventQueueFull", typesOf(*captured))
				}
			},
		},
		{
			name: "negative thresholds disable backpressure events",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				a := newActor(nil, 10, events, nil, Options{
					QueueSubmitTimeout:        time.Second,
					WarnQueueDepthPercent:     -1,
					CriticalQueueDepthPercent: -1,
				})
				captured, mu := captureQueueEvents(events)

				enqueueN(t, a, 10)

				mu.Lock()
				defer mu.Unlock()
				if len(*captured) != 0 {
					t.Errorf("got %v, want no backpressure events when disabled", typesOf(*captured))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
