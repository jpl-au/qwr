package qwr

import (
	"sync"
	"testing"
	"time"
)

// TestDepthEventHandlerMaySubmitDuringStop: depth events must be emitted after
// the stop lock is released, or a handler that submits a write deadlocks the
// whole manager. The choreography: a submit crosses the warn line and runs the
// handler; a concurrent drainAndStop makes its write lock pending; the handler
// then submits. If the handler runs under the submit path's read lock, its
// second read lock queues behind the pending writer, which waits on the first
// read lock this goroutine still holds - a permanent deadlock, and Close never
// returns.
func TestDepthEventHandlerMaySubmitDuringStop(t *testing.T) {
	events := NewEventBus(nil)
	defer events.Close()

	// warnAt = 1: the first enqueue crosses the warn line and emits.
	a := newActor(nil, 4, events, nil, Options{
		QueueSubmitTimeout:    100 * time.Millisecond,
		WarnQueueDepthPct:     25,
		CriticalQueueDepthPct: 75,
	})

	stopStarted := make(chan struct{})
	stopDone := make(chan struct{})
	submitDone := make(chan struct{})

	var once sync.Once
	events.Subscribe(func(e Event) {
		if e.Type != EventQueueDepthWarn {
			return
		}
		once.Do(func() {
			// Begin the stop while this handler is running, and give its
			// write lock time to become pending before submitting.
			go func() {
				close(stopStarted)
				a.drainAndStop(nil, true)
				close(stopDone)
			}()
			<-stopStarted
			time.Sleep(100 * time.Millisecond)

			// The submit may be refused (the actor is stopping); it must not
			// deadlock.
			item := workItem{job: bareQuery{Query: Query{SQL: "x", id: nextJobID()}}, dispatch: DispatchAsync}
			if err := a.enqueue(nil, item); err != nil {
				t.Logf("handler submit refused: %v", err)
			}
		})
	})

	go func() {
		item := workItem{job: bareQuery{Query: Query{SQL: "w", id: nextJobID()}}, dispatch: DispatchAsync}
		if err := a.enqueue(nil, item); err != nil {
			t.Errorf("first enqueue: %v", err)
		}
		close(submitDone)
	}()

	for name, ch := range map[string]chan struct{}{"submit": submitDone, "stop": stopDone} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not complete: an event handler that submits has deadlocked against the stop lock", name)
		}
	}
}
