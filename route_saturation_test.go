package qwr

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// The failure router is the actor's sole downstream consumer, so it must never
// wait for space in the queue only the actor drains: while the router waits,
// the actor may itself be blocked handing the router the next completion, and
// the whole write path stalls until a submit timeout breaks the cycle. The
// tests here pin that property for the router's two outbound edges - the
// inline fallback and the retry scheduler - using an unstarted actor with a
// zero-capacity queue, so saturation is deterministic.

// TestFanOutInlinedNeverWaitsOnFullQueue: resubmitting a terminal inlined
// group's rows must not block on a saturated queue; a row that cannot be
// placed immediately is recorded in the DLQ instead.
func TestFanOutInlinedNeverWaitsOnFullQueue(t *testing.T) {
	events := NewEventBus(nil)
	defer events.Close()

	opts := Options{QueueSubmitTimeout: time.Second}
	m := &Manager{
		actor:      newActor(nil, 0, events, nil, opts),
		events:     events,
		errorQueue: NewErrorQueue(events, nil, "dead_letter", 100, ""),
		options:    opts,
	}

	combined := Query{
		SQL: "INSERT INTO t (v) VALUES (?), (?)",
		inlined: []Query{
			{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()},
			{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r2"}, id: nextJobID()},
		},
		id: nextJobID(),
	}

	start := time.Now()
	m.fanOutInlined(queryDisposition(combined, errors.New("terminal failure"), 0, nil))
	elapsed := time.Since(start)

	if elapsed > 500*time.Millisecond {
		t.Errorf("fanOutInlined took %v on a full queue: the router waited for queue space that only the goroutine it is blocking can free", elapsed)
	}
	if got := len(m.errorQueue.GetAll()); got != 2 {
		t.Errorf("DLQ has %d entries, want 2: every row that could not be placed must be recorded", got)
	}
}

// TestSchedulerResubmitNeverWaitsOnFullQueue: a due retry that cannot be
// placed must flow into the re-arm policy immediately. A scheduler camped in a
// blocking submit holds the entry's backlog claim for the whole submit window
// (the entry is uninspectable and unretryable meanwhile) and stops draining
// the add channel, which is what lets the failure router block behind it.
func TestSchedulerResubmitNeverWaitsOnFullQueue(t *testing.T) {
	events := NewEventBus(nil)
	defer events.Close()

	backlog := NewErrorQueue(events, nil, "retry", 100, "")
	dlq := NewErrorQueue(events, nil, "dead_letter", 100, "")
	opts := Options{QueueSubmitTimeout: 5 * time.Second}
	config := RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: 10 * time.Millisecond}

	s := newScheduler(newActor(nil, 0, events, nil, opts), events, backlog, dlq, config, opts)
	s.start()
	defer s.stop()

	// A camped scheduler emits nothing for the whole submit window; a
	// responsive one reports the failed placement within milliseconds.
	var mu sync.Mutex
	var sawSubmitFailed bool
	events.Subscribe(func(e Event) {
		if e.Type == EventRetrySubmitFailed {
			mu.Lock()
			sawSubmitFailed = true
			mu.Unlock()
		}
	})

	q := Query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
	jobErr := queryJobError(q, errors.New("database is locked"), 0)
	backlog.Store(jobErr)
	s.schedule(&retryEntry{
		job:         bareQuery{Query: q},
		jobErr:      jobErr,
		nextRetryAt: time.Now(),
	})

	if !eventually(func() bool { mu.Lock(); defer mu.Unlock(); return sawSubmitFailed }) {
		t.Fatal("no EventRetrySubmitFailed within the poll window: the scheduler is camped in a blocking submit instead of re-arming immediately")
	}
	// The re-arm must also restore the entry, so it stays inspectable and
	// manually retryable while it waits for queue space.
	if !eventually(func() bool { return len(backlog.GetAll()) == 1 }) {
		t.Fatal("backlog entry not restored after the failed placement")
	}
}
