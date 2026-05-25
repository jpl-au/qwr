package qwr

import (
	"testing"
	"time"
)

// TestCloseCancelsPendingRetry verifies that Close returns promptly when a
// retry timer is still pending. The timer's retryWg.Done lives in its callback,
// so cancelling it before it fires must balance the WaitGroup; otherwise Close
// blocks forever waiting on a Done that never happens.
func TestCloseCancelsPendingRetry(t *testing.T) {
	eachBackend(t, func(t *testing.T, dsn string) {
		// A long BaseDelay guarantees the timer is still pending (not yet
		// fired) at Close, which is the case that used to deadlock.
		mgr, err := New(dsn).
			RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		// A retriable async failure within the retry budget schedules a timer.
		mgr.events.Emit(Event{
			Type:     EventJobFailed,
			JobType:  JobTypeQuery,
			Dispatch: DispatchAsync,
			JobID:    1,
			Err:      codedError{code: 5, msg: "database is locked"},
		})

		done := make(chan error, 1)
		go func() { done <- mgr.Close() }()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("close returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close hung with a pending retry timer (deadlock)")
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
