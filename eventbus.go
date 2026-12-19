package qwr

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// EventHandler is a callback that receives events from the Manager.
//
// Handlers are called synchronously on the goroutine that emitted the event. In
// practice this means handlers run on the write worker goroutine for job
// events, or on the caller's goroutine for direct operations such as Write.
//
// When multiple handlers are registered, they are called sequentially in
// subscription order for each event. A slow handler delays all handlers
// after it for that event AND blocks the caller (e.g., the write worker).
//
// Handlers MUST NOT block. A slow handler stalls the write worker, which
// prevents all other queued jobs from executing. If you need to do expensive
// work (network I/O, disk writes, etc.), send the event to a channel and
// process it in a separate goroutine.
//
// Panics in handlers are recovered and do not propagate.
type EventHandler func(Event)

// EventFilter returns true if the handler should receive this event type.
// Use the predefined filters (JobEvents, ErrorEvents, etc.) or provide your own.
type EventFilter func(EventType) bool

// subscription pairs a handler with an optional filter.
type subscription struct {
	id      uint64
	handler EventHandler
	filter  EventFilter
}

// eventBus provides synchronous, in-process event dispatch.
//
// Delivery guarantee: each event is delivered exactly once to every subscriber
// whose filter matches at the time of the emit call. Events are never queued,
// retried, or persisted - if no subscribers are registered, the event is
// silently discarded. After close, all emit calls are no-ops.
//
// Concurrency model:
//   - Multiple goroutines may call emit concurrently.
//   - Each handler is called on the emitting goroutine (not a background worker).
//   - subscribe, unsubscribe, and emit may all be called concurrently, including
//     from within a handler (see emit for details).
//   - After close, emit is a no-op. close is safe to call concurrently with emit.
type eventBus struct {
	// mu serialises writers (subscribeFiltered, unsubscribe, close) and guards
	// nextID. emit takes no lock: it reads the subscriber snapshot atomically.
	mu     sync.Mutex
	nextID uint64

	// subs holds an immutable snapshot of the subscriber list. Writers publish
	// a brand-new slice via Store under mu (copy-on-write); emit reads it with
	// Load and never mutates it, so dispatch needs no lock and no per-emit copy.
	subs atomic.Pointer[[]subscription]

	// closed is checked by emit. Without it, a subscribe racing close could
	// re-populate subs after close; the flag keeps emit a no-op regardless.
	closed atomic.Bool

	logger *slog.Logger // nil means slog.Default()
}

// newEventBus creates a ready-to-use eventBus that logs panicking and slow
// handlers to logger, or to slog.Default() when logger is nil.
func newEventBus(logger *slog.Logger) *eventBus {
	return &eventBus{logger: logger}
}

// load returns the current subscriber snapshot, or nil if none. The returned
// slice is immutable and must not be modified.
func (eb *eventBus) load() []subscription {
	if p := eb.subs.Load(); p != nil {
		return *p
	}
	return nil
}

// subscribe registers a handler that receives all events.
// Returns a subscription ID that can be passed to unsubscribe.
func (eb *eventBus) subscribe(handler EventHandler) uint64 {
	return eb.subscribeFiltered(handler, nil)
}

// subscribeFiltered registers a handler that only receives events accepted by filter.
// If filter is nil the handler receives all events.
func (eb *eventBus) subscribeFiltered(handler EventHandler, filter EventFilter) uint64 {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	eb.nextID++
	id := eb.nextID

	old := eb.load()
	next := make([]subscription, len(old)+1)
	copy(next, old)
	next[len(old)] = subscription{id: id, handler: handler, filter: filter}
	eb.subs.Store(&next)
	return id
}

// unsubscribe removes the subscription with the given ID.
func (eb *eventBus) unsubscribe(id uint64) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	old := eb.load()
	next := make([]subscription, 0, len(old))
	for _, s := range old {
		if s.id != id {
			next = append(next, s)
		}
	}
	eb.subs.Store(&next)
}

// emit dispatches an event to all matching subscribers synchronously.
// Safe to call concurrently. The Timestamp field is set automatically if zero.
//
// After close, emit is a no-op. Panics in handlers are recovered and do not
// propagate to the caller.
//
// Handlers are called outside the lock, so it is safe to call subscribe or
// unsubscribe from within a handler without deadlocking. Changes to the
// subscriber list take effect on the next emit call, not the current one.
func (eb *eventBus) emit(event Event) {
	if eb.closed.Load() {
		return
	}

	// Read the immutable snapshot without a lock and without copying it.
	// Writers publish a new slice rather than mutating this one, so iterating
	// here is safe even if a handler calls subscribe or unsubscribe.
	subs := eb.load()
	if len(subs) == 0 {
		// Fast path: with no subscribers the event is discarded anyway, so
		// skip the timestamp work and the dispatch loop entirely.
		return
	}

	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	for _, sub := range subs {
		if sub.filter == nil || sub.filter(event.Type) {
			eb.invokeHandler(sub.handler, event)
		}
	}
}

// invokeHandler calls the handler and recovers from any panics so that a
// faulty handler cannot crash the write worker or other internal goroutines.
func (eb *eventBus) invokeHandler(handler EventHandler, event Event) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			loggerOrDefault(eb.logger).Error("qwr: event handler panicked",
				"event_type", event.Type.String(),
				"panic", r)
		}
		duration := time.Since(start)
		if duration > 100*time.Millisecond {
			loggerOrDefault(eb.logger).Warn("qwr: slow event handler detected",
				"event_type", event.Type.String(),
				"duration", duration,
				"recommendation", "handlers must not block; use background goroutines for I/O")
		}
	}()
	handler(event)
}

// close stops all future event delivery. After close returns, emit is a no-op.
// Any emit calls already in progress will finish delivering to their snapshot
// of subscribers, but no new emit calls will proceed.
func (eb *eventBus) close() {
	eb.mu.Lock()
	defer eb.mu.Unlock()
	eb.closed.Store(true)
	eb.subs.Store(nil)
}
