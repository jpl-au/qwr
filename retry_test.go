package qwr

import (
	"errors"
	"testing"
	"time"
)

// TestSchedulerStallRoutesToDLQ verifies that when the retry scheduler cannot
// get a resubmission onto a saturated queue for longer than
// MaxSubmitStallDuration, it routes the entry to the dead-letter queue with
// ErrSubmitStalled instead of re-arming forever (refactor §2.12).
func TestSchedulerStallRoutesToDLQ(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	errorQueue := NewErrorQueue(events, "error", 100, "")

	// An actor whose queue has no capacity and no running loop: every submit
	// times out, simulating sustained saturation.
	opts := Options{QueueSubmitTimeout: time.Millisecond, MaxSubmitStallDuration: 10 * time.Millisecond}
	a := newActor(nil, 0, events, nil, opts)

	s := newScheduler(a, events, nil, errorQueue,
		RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Millisecond}, opts)
	s.start()
	defer s.stop()

	s.schedule(&retryEntry{
		job:         bareQuery{Query: Query{id: 1}},
		jobErr:      JobError{Query: Query{id: 1}},
		nextRetryAt: time.Now(),
	})

	if !eventually(func() bool {
		je, found := errorQueue.Get(1)
		return found && errors.Is(je.Err(), ErrSubmitStalled)
	}) {
		t.Fatal("stalled retry was not routed to the dead-letter queue with ErrSubmitStalled")
	}
}

// TestCloseCancelsPendingRetry verifies that Close returns promptly when a
// retry is still pending on the scheduler. Close must stop the scheduler and
// route the pending heap entry to the DLQ rather than block.
func TestCloseCancelsPendingRetry(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		// A long BaseDelay guarantees the retry is still pending (not yet
		// resubmitted) at Close.
		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		// A retriable async failure within the retry budget schedules a retry.
		injectFailure(mgr, 1, DispatchAsync, codedError{code: 5, msg: "database is locked"})
		if !eventually(func() bool { _, found := mgr.RetryByID(1); return found }) {
			t.Fatal("retriable failure was not captured/scheduled")
		}

		done := make(chan error, 1)
		go func() { done <- mgr.Close() }()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("close returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close hung with a pending retry (deadlock)")
		}
	})
}

// TestCalculateNextRetryCaps verifies the backoff is capped and neither
// overflows nor panics at a high retry count.
func TestCalculateNextRetryCaps(t *testing.T) {
	je := JobError{Query: Query{retries: 100}}

	je.CalculateNextRetry(30 * time.Second) // must not panic

	delay := time.Until(je.nextRetryAt)
	if delay <= 0 {
		t.Fatalf("delay overflowed to non-positive: %v", delay)
	}
	if delay > 2*maxRetryDelay {
		t.Fatalf("delay not capped: %v (cap ~%v)", delay, maxRetryDelay)
	}
}
