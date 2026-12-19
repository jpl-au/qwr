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

func TestEventBus(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "subscribe and emit",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var received []Event
				eb.subscribe(func(e Event) { received = append(received, e) })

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
			},
		},
		{
			name: "filtered subscription",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var received []Event
				eb.subscribeFiltered(func(e Event) { received = append(received, e) },
					func(et EventType) bool { return et == EventJobCompleted })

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
			},
		},
		{
			name: "unsubscribe stops delivery",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var count int
				id := eb.subscribe(func(e Event) { count++ })

				eb.emit(Event{Type: EventJobQueued})
				if count != 1 {
					t.Fatalf("expected 1, got %d", count)
				}

				eb.unsubscribe(id)
				eb.emit(Event{Type: EventJobQueued})
				if count != 1 {
					t.Errorf("expected count still 1 after unsubscribe, got %d", count)
				}
			},
		},
		{
			name: "populates timestamp when unset",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var received Event
				eb.subscribe(func(e Event) { received = e })

				before := time.Now()
				eb.emit(Event{Type: EventManagerOpened})
				after := time.Now()

				if received.Timestamp.Before(before) || received.Timestamp.After(after) {
					t.Errorf("timestamp %v not between %v and %v", received.Timestamp, before, after)
				}
			},
		},
		{
			name: "preserves explicit timestamp",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var received Event
				eb.subscribe(func(e Event) { received = e })

				explicit := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
				eb.emit(Event{Type: EventManagerOpened, Timestamp: explicit})

				if !received.Timestamp.Equal(explicit) {
					t.Errorf("expected explicit timestamp preserved, got %v", received.Timestamp)
				}
			},
		},
		{
			name: "concurrent emit",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var count atomic.Int64
				eb.subscribe(func(e Event) { count.Add(1) })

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
			},
		},
		{
			name: "zero subscribers",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				eb.emit(Event{Type: EventJobQueued})
				eb.emit(Event{Type: EventJobCompleted})
			},
		},
		{
			name: "close stops delivery",
			run: func(t *testing.T) {
				eb := newEventBus(nil)

				var count int
				eb.subscribe(func(e Event) { count++ })

				eb.emit(Event{Type: EventJobQueued})
				if count != 1 {
					t.Fatalf("expected 1, got %d", count)
				}

				eb.close()
				eb.emit(Event{Type: EventJobQueued})
				if count != 1 {
					t.Errorf("expected count still 1 after close, got %d", count)
				}
			},
		},
		{
			name: "multiple subscribers",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var count1, count2 int
				eb.subscribe(func(e Event) { count1++ })
				eb.subscribe(func(e Event) { count2++ })

				eb.emit(Event{Type: EventJobQueued})
				if count1 != 1 || count2 != 1 {
					t.Errorf("expected both subscribers called, got %d and %d", count1, count2)
				}
			},
		},
		{
			name: "panic recovery isolates handlers",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				eb.subscribe(func(e Event) { panic("handler exploded") })

				var called bool
				eb.subscribe(func(e Event) { called = true })

				eb.emit(Event{Type: EventJobQueued})
				if !called {
					t.Error("second handler was not called after first handler panicked")
				}
			},
		},
		{
			name: "subscribe from handler",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var dynamicCount int
				eb.subscribe(func(e Event) {
					if e.Type == EventManagerOpened {
						eb.subscribe(func(e Event) { dynamicCount++ })
					}
				})

				eb.emit(Event{Type: EventManagerOpened})
				eb.emit(Event{Type: EventJobQueued})

				if dynamicCount != 1 {
					t.Errorf("expected dynamic subscriber to receive 1 event, got %d", dynamicCount)
				}
			},
		},
		{
			name: "unsubscribe from handler",
			run: func(t *testing.T) {
				eb := newEventBus(nil)
				defer eb.close()

				var count int
				var subID uint64
				subID = eb.subscribe(func(e Event) {
					count++
					eb.unsubscribe(subID)
				})

				var otherCount int
				eb.subscribe(func(e Event) { otherCount++ })

				eb.emit(Event{Type: EventJobQueued})
				eb.emit(Event{Type: EventJobQueued})

				if count != 1 {
					t.Errorf("expected self-unsubscribing handler to run once, got %d", count)
				}
				if otherCount != 2 {
					t.Errorf("expected other handler to run twice, got %d", otherCount)
				}
			},
		},
		{
			name: "concurrent emit and close",
			run: func(t *testing.T) {
				eb := newEventBus(nil)

				var count atomic.Int64
				eb.subscribe(func(e Event) { count.Add(1) })

				var wg sync.WaitGroup
				for range 10 {
					wg.Go(func() {
						for range 1000 {
							eb.emit(Event{Type: EventJobQueued})
						}
					})
				}
				wg.Go(func() {
					time.Sleep(time.Millisecond)
					eb.close()
				})
				wg.Wait()

				before := count.Load()
				eb.emit(Event{Type: EventJobQueued})
				if count.Load() != before {
					t.Error("emit delivered an event after close")
				}
			},
		},
		{
			name: "slow handler logs warning",
			run: func(t *testing.T) {
				original := slog.Default()
				t.Cleanup(func() { slog.SetDefault(original) })

				var buf strings.Builder
				slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

				eb := newEventBus(nil)
				defer eb.close()

				eb.subscribe(func(e Event) { time.Sleep(150 * time.Millisecond) })
				eb.emit(Event{Type: EventJobCompleted})

				output := buf.String()
				if !strings.Contains(output, "slow event handler detected") {
					t.Errorf("expected watchdog warning log, got: %q", output)
				}
				if !strings.Contains(output, "EventJobCompleted") {
					t.Errorf("expected event type in log, got: %q", output)
				}
			},
		},
		{
			name: "panicking handler logs error",
			run: func(t *testing.T) {
				original := slog.Default()
				t.Cleanup(func() { slog.SetDefault(original) })

				var buf strings.Builder
				slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

				eb := newEventBus(nil)
				defer eb.close()

				eb.subscribe(func(e Event) { panic("boom") })
				eb.emit(Event{Type: EventJobCompleted})

				output := buf.String()
				if !strings.Contains(output, "event handler panicked") {
					t.Errorf("expected panic error log, got: %q", output)
				}
				if !strings.Contains(output, "boom") {
					t.Errorf("expected panic message in log, got: %q", output)
				}
			},
		},
		{
			name: "depth event handler may submit during stop without deadlock",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				a := newActor(nil, 4, events, nil, Options{
					QueueSubmitTimeout:        100 * time.Millisecond,
					WarnQueueDepthPercent:     25,
					CriticalQueueDepthPercent: 75,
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestEventType(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "all defined event types have names",
			run: func(t *testing.T) {
				for i, name := range eventTypeNames {
					if name == "" {
						t.Errorf("EventType(%d).String() = %q", i, EventType(i).String())
					}
				}
			},
		},
		{
			name: "negative value formats safely",
			run: func(t *testing.T) {
				if got := EventType(-1).String(); got != "EventType(-1)" {
					t.Errorf("EventType(-1).String() = %q, want EventType(-1)", got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func BenchmarkEventBus(b *testing.B) {
	tests := []struct {
		name  string
		setup func(eb *eventBus)
		event Event
	}{
		{
			name:  "zero subscribers",
			setup: func(eb *eventBus) {},
			event: Event{Type: EventJobQueued},
		},
		{
			name: "one subscriber",
			setup: func(eb *eventBus) {
				eb.subscribe(func(e Event) {})
			},
			event: Event{Type: EventJobQueued},
		},
		{
			name: "filtered subscriber",
			setup: func(eb *eventBus) {
				eb.subscribeFiltered(func(e Event) {}, JobEvents())
			},
			event: Event{Type: EventCacheHit},
		},
	}

	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			eb := newEventBus(nil)
			defer eb.close()
			tt.setup(eb)
			for b.Loop() {
				eb.emit(tt.event)
			}
		})
	}
}
