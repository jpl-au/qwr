// event_test.go tests eventBus mechanics: subscribe/unsubscribe, filtering,
// timestamp handling, concurrent emit, panic recovery, slow-handler logging,
// event type names, close semantics, and re-entrant handlers.
//
// For per-subsystem event emission, see event_integration_test.go.
package qwr

import (
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEventBusSubscribeEmit(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var received []Event
	eb.subscribe(func(e Event) {
		received = append(received, e)
	})

	eb.emit(Event{Type: EventManagerOpened})
	eb.emit(Event{Type: EventShutdownComplete})

	if len(received) != 2 {
		t.Fatalf("expected 2 events, got %d", len(received))
	}
	if received[0].Type != EventManagerOpened {
		t.Errorf("expected EventManagerOpened, got %v", received[0].Type)
	}
	if received[1].Type != EventShutdownComplete {
		t.Errorf("expected EventShutdownComplete, got %v", received[1].Type)
	}
}

func TestEventBusFiltered(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var received []Event
	eb.subscribeFiltered(func(e Event) {
		received = append(received, e)
	}, func(t EventType) bool {
		return t == EventJobCompleted
	})

	eb.emit(Event{Type: EventJobQueued})
	eb.emit(Event{Type: EventJobStarted})
	eb.emit(Event{Type: EventJobCompleted})
	eb.emit(Event{Type: EventJobFailed})

	if len(received) != 1 {
		t.Fatalf("expected 1 filtered event, got %d", len(received))
	}
	if received[0].Type != EventJobCompleted {
		t.Errorf("expected EventJobCompleted, got %v", received[0].Type)
	}
}

func TestEventBusUnsubscribe(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var count int
	id := eb.subscribe(func(e Event) {
		count++
	})

	eb.emit(Event{Type: EventJobQueued})
	if count != 1 {
		t.Fatalf("expected 1, got %d", count)
	}

	eb.unsubscribe(id)
	eb.emit(Event{Type: EventJobQueued})
	if count != 1 {
		t.Errorf("expected count still 1 after unsubscribe, got %d", count)
	}
}

func TestEventBusTimestamp(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var received Event
	eb.subscribe(func(e Event) {
		received = e
	})

	before := time.Now()
	eb.emit(Event{Type: EventManagerOpened})
	after := time.Now()

	if received.Timestamp.Before(before) || received.Timestamp.After(after) {
		t.Errorf("timestamp %v not between %v and %v", received.Timestamp, before, after)
	}
}

func TestEventBusPreserveExplicitTimestamp(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var received Event
	eb.subscribe(func(e Event) {
		received = e
	})

	explicit := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	eb.emit(Event{Type: EventManagerOpened, Timestamp: explicit})

	if !received.Timestamp.Equal(explicit) {
		t.Errorf("expected explicit timestamp preserved, got %v", received.Timestamp)
	}
}

func TestEventBusConcurrentEmit(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var count atomic.Int64
	eb.subscribe(func(e Event) {
		count.Add(1)
	})

	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			for range 100 {
				eb.emit(Event{Type: EventJobQueued})
			}
		})
	}
	wg.Wait()

	if count.Load() != 10000 {
		t.Errorf("expected 10000 events, got %d", count.Load())
	}
}

func TestEventBusZeroSubscribers(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	// Should not panic with no subscribers
	eb.emit(Event{Type: EventJobQueued})
	eb.emit(Event{Type: EventJobCompleted})
}

func TestEventBusClose(t *testing.T) {
	eb := newEventBus(nil)

	var count int
	eb.subscribe(func(e Event) {
		count++
	})

	eb.emit(Event{Type: EventJobQueued})
	if count != 1 {
		t.Fatalf("expected 1, got %d", count)
	}

	eb.close()

	// After close, no events should be delivered
	eb.emit(Event{Type: EventJobQueued})
	if count != 1 {
		t.Errorf("expected count still 1 after close, got %d", count)
	}
}

func TestEventBusMultipleSubscribers(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var count1, count2 int
	eb.subscribe(func(e Event) { count1++ })
	eb.subscribe(func(e Event) { count2++ })

	eb.emit(Event{Type: EventJobQueued})

	if count1 != 1 || count2 != 1 {
		t.Errorf("expected both subscribers called, got %d and %d", count1, count2)
	}
}

func TestEventBusPanicRecovery(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	// First handler panics
	eb.subscribe(func(e Event) {
		panic("handler exploded")
	})

	// Second handler should still be called
	var called bool
	eb.subscribe(func(e Event) {
		called = true
	})

	// Emit should not panic - the panicking handler is recovered
	eb.emit(Event{Type: EventJobQueued})

	if !called {
		t.Error("second handler was not called after first handler panicked")
	}
}

func TestEventBusSubscribeFromHandler(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var dynamicCount int
	eb.subscribe(func(e Event) {
		if e.Type == EventManagerOpened {
			// Subscribe from within a handler - should not deadlock or corrupt
			eb.subscribe(func(e Event) {
				dynamicCount++
			})
		}
	})

	// This emit triggers the inner Subscribe
	eb.emit(Event{Type: EventManagerOpened})

	// The dynamically added subscriber should receive this event
	eb.emit(Event{Type: EventJobQueued})

	if dynamicCount != 1 {
		t.Errorf("expected dynamic subscriber to receive 1 event, got %d", dynamicCount)
	}
}

func TestEventBusUnsubscribeFromHandler(t *testing.T) {
	eb := newEventBus(nil)
	defer eb.close()

	var count int
	var subID uint64
	subID = eb.subscribe(func(e Event) {
		count++
		// Unsubscribe self after first event - should not deadlock or corrupt
		eb.unsubscribe(subID)
	})

	// Another subscriber to verify iteration isn't corrupted
	var otherCount int
	eb.subscribe(func(e Event) {
		otherCount++
	})

	eb.emit(Event{Type: EventJobQueued}) // first handler runs, unsubscribes self
	eb.emit(Event{Type: EventJobQueued}) // first handler should NOT run

	if count != 1 {
		t.Errorf("expected self-unsubscribing handler to run once, got %d", count)
	}
	if otherCount != 2 {
		t.Errorf("expected other handler to run twice, got %d", otherCount)
	}
}

func TestEventBusConcurrentEmitAndClose(t *testing.T) {
	eb := newEventBus(nil)

	var count atomic.Int64
	eb.subscribe(func(e Event) {
		count.Add(1)
	})

	var wg sync.WaitGroup
	// Hammer Emit from multiple goroutines
	for range 10 {
		wg.Go(func() {
			for range 1000 {
				eb.emit(Event{Type: EventJobQueued})
			}
		})
	}

	// Close concurrently
	wg.Go(func() {
		time.Sleep(time.Millisecond)
		eb.close()
	})

	wg.Wait()

	// After Close, Emit must be a no-op
	before := count.Load()
	eb.emit(Event{Type: EventJobQueued})
	if count.Load() != before {
		t.Error("Emit delivered an event after Close")
	}
}

func TestEventTypeNames(t *testing.T) {
	for i, name := range eventTypeNames {
		if name == "" {
			t.Errorf("EventType(%d).String() = %q", i, EventType(i).String())
		}
	}
}

func TestEventHandlerLogging(t *testing.T) {
	t.Run("slow handler warning", func(t *testing.T) {
		original := slog.Default()
		t.Cleanup(func() { slog.SetDefault(original) })

		var buf strings.Builder
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

		eb := newEventBus(nil)
		defer eb.close()

		eb.subscribe(func(e Event) {
			time.Sleep(150 * time.Millisecond)
		})
		eb.emit(Event{Type: EventJobCompleted})

		output := buf.String()
		if !strings.Contains(output, "slow event handler detected") {
			t.Errorf("expected watchdog warning log, got: %q", output)
		}
		if !strings.Contains(output, "EventJobCompleted") {
			t.Errorf("expected event type in log, got: %q", output)
		}
	})

	t.Run("panicking handler error", func(t *testing.T) {
		original := slog.Default()
		t.Cleanup(func() { slog.SetDefault(original) })

		var buf strings.Builder
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

		eb := newEventBus(nil)
		defer eb.close()

		eb.subscribe(func(e Event) {
			panic("boom")
		})
		eb.emit(Event{Type: EventJobCompleted})

		output := buf.String()
		if !strings.Contains(output, "event handler panicked") {
			t.Errorf("expected panic error log, got: %q", output)
		}
		if !strings.Contains(output, "boom") {
			t.Errorf("expected panic message in log, got: %q", output)
		}
	})
}

func TestEventHandlerSubmitDuringStop(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	a := newActor(nil, 4, events, nil, Options{
		QueueSubmitTimeout:    100 * time.Millisecond,
		WarnQueueDepthPct:     25,
		CriticalQueueDepthPct: 75,
	})

	stopStarted := make(chan struct{})
	stopDone := make(chan struct{})
	submitDone := make(chan struct{})

	var once sync.Once
	events.subscribe(func(e Event) {
		if e.Type != EventQueueDepthWarn {
			return
		}
		once.Do(func() {
			go func() {
				close(stopStarted)
				a.drainAndStop(nil, true)
				close(stopDone)
			}()
			<-stopStarted
			time.Sleep(100 * time.Millisecond)

			item := workItem{job: bareQuery{query: query{SQL: "x", id: nextJobID()}}, dispatch: DispatchAsync}
			if err := a.enqueue(nil, item); err != nil {
				t.Logf("handler submit refused: %v", err)
			}
		})
	})

	go func() {
		item := workItem{job: bareQuery{query: query{SQL: "w", id: nextJobID()}}, dispatch: DispatchAsync}
		if err := a.enqueue(nil, item); err != nil {
			t.Errorf("first enqueue: %v", err)
		}
		close(submitDone)
	}()

	for name, ch := range map[string]chan struct{}{"submit": submitDone, "stop": stopDone} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s deadlocked against the stop lock", name)
		}
	}
}

func BenchmarkEventBusEmitZeroSubscribers(b *testing.B) {
	eb := newEventBus(nil)
	defer eb.close()
	event := Event{Type: EventJobQueued}

	for b.Loop() {
		eb.emit(event)
	}
}

func BenchmarkEventBusEmitOneSubscriber(b *testing.B) {
	eb := newEventBus(nil)
	defer eb.close()
	eb.subscribe(func(e Event) {})
	event := Event{Type: EventJobQueued}

	for b.Loop() {
		eb.emit(event)
	}
}

func BenchmarkEventBusEmitFilteredSubscriber(b *testing.B) {
	eb := newEventBus(nil)
	defer eb.close()
	eb.subscribeFiltered(func(e Event) {}, JobEvents())
	event := Event{Type: EventCacheHit} // won't match filter

	for b.Loop() {
		eb.emit(event)
	}
}
