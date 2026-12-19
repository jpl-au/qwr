package qwr

import (
	"errors"
	"testing"
	"time"
)

// TestStaleSchedulerEntryCannotReclaimRestoredJob: a heap entry is a claim on
// one failure generation, identified by Attempt. After a manual RetryJob
// claims the backlog entry and its resubmission fails again, the router
// re-stores the job under the same ID one attempt later; a stale heap entry
// armed for the earlier generation must not claim it, or the same write
// executes twice, concurrently with the newer generation's own retry.
func TestStaleSchedulerEntryCannotReclaimRestoredJob(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	backlog := newErrorQueue(events, nil, "retry", 10, "")
	a := newActor(nil, 4, events, nil, Options{})
	s := newScheduler(a, events, backlog, nil, RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Second}, Options{})

	q := query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
	jobErr := queryJobError(q, errors.New("database is locked"), 0)
	stale := &retryEntry{job: bareQuery{query: q}, jobErr: jobErr, nextRetryAt: time.Now()}

	// A manual RetryJob claims the stored entry; its resubmission fails again
	// and the router re-stores the job under the same ID, one attempt later.
	backlog.store(jobErr)
	backlog.remove(jobErr.JobID)
	restored := jobErr
	restored.Attempt++
	backlog.store(restored)

	s.resubmit(stale)

	if got := len(a.queue); got != 0 {
		t.Errorf("the stale heap entry submitted the job (queue length %d): the same write can now execute twice", got)
	}
	if entries := backlog.all(); len(entries) != 1 || entries[0].Attempt != restored.Attempt {
		t.Errorf("backlog = %+v, want the attempt-%d entry left intact for its own scheduled retry", entries, restored.Attempt)
	}
}
