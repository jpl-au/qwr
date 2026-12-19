// manager_routing.go decides what happens to a failed async job: which failure
// queue it goes into, whether it is resubmitted, and what is recorded about
// it. Each job shape describes its own failures (see disposition.go). This
// file holds the policy that is applied to those descriptions.

package qwr

import "time"

// routeFailures receives every failed async job from the actor and routes it
// to the retry backlog or the dead-letter queue. It runs in its own goroutine
// so that the actor never waits on disk writes or on a slow event subscriber.
// It exits when the actor's done channel is closed during shutdown.
func (m *Manager) routeFailures() {
	defer m.routerWg.Done()
	for c := range m.actor.done {
		m.route(c)
		// The actor took one in-flight hold before handing over this
		// completion. Release it here, after routing. Any rows that route
		// resubmitted have already taken their own holds, so the in-flight
		// count never drops to zero part way through routing and WaitForIdle
		// stays accurate.
		m.actor.release()
	}
}

// route sends each failed statement in a completion to the retry backlog, the
// dead-letter queue, or the retry scheduler. A single query produces one
// record. A batch produces one record per failed member, because its members
// succeed and fail independently. Failures from Exec and Write never arrive
// here, because the caller already received those errors.
func (m *Manager) route(c completion) {
	if c.result.err == nil || c.dispatch != DispatchAsync {
		return
	}

	for _, d := range c.job.dispositions(c.result, c.execTime) {
		m.apply(d)
	}
}

// apply files one failure that a job shape reported. The shape has already
// said what failed and what job would retry it. This function decides whether
// that retry happens.
func (m *Manager) apply(d disposition) {
	// A statement that a panic touched, or a one-shot operation, is never
	// resubmitted. It skips classification and goes straight to the
	// dead-letter queue.
	if d.terminal {
		m.deadLetter(d.jobErr)
		return
	}

	// A combined multi-row INSERT keeps its combined shape while a retry is
	// still worth making. Splitting it into single rows would send many
	// statements into a writer that is already under the pressure that caused
	// the failure. Once the failure cannot be retried, or the retries have run
	// out, the rows are sent back individually, so that only the rows that
	// really fail are recorded.
	if len(d.fanOut) > 0 {
		exhausted := m.retryConfig.AutoRetry && m.scheduler != nil && d.jobErr.Attempt >= m.retryConfig.MaxRetries
		if !d.jobErr.Retriable() || exhausted {
			m.fanOutInlined(d)
			return
		}
	}

	m.routeClassified(d.jobErr, d.retry)
}

// routeClassified files a JobError that has already been built. A failure that
// cannot be retried goes to the dead-letter queue. A failure that can be
// retried goes into the retry backlog, and when auto-retry is on it is also
// handed to the scheduler, which resubmits retryJob when the backoff expires.
func (m *Manager) routeClassified(jobErr JobError, retryJob job) {
	// A failure that cannot be retried goes straight to the dead-letter queue.
	if !jobErr.Retriable() {
		m.deadLetter(jobErr)
		return
	}

	// When the retries have run out, the failure goes straight to the
	// dead-letter queue and never enters the retry backlog. Storing it in the
	// backlog first would give a concurrent RetryJob a moment to claim the
	// entry and run the job one more time than MaxRetries allows, while this
	// function records it as exhausted.
	if m.retryConfig.AutoRetry && m.scheduler != nil && jobErr.Attempt >= m.retryConfig.MaxRetries {
		m.deadLetter(jobErr)
		m.events.emit(Event{Type: EventRetryExhausted, JobID: jobErr.JobID, Err: jobErr.Err, Attempt: jobErr.Attempt})
		return
	}

	// A retry is scheduled only when auto-retry is on and shutdown has not
	// begun. The retry time is calculated before the record is stored, so that
	// the backlog entry can report it through NextRetry. When no retry is
	// scheduled the time stays zero, and the entry waits for a manual RetryJob.
	scheduling := m.retryConfig.AutoRetry && m.scheduler != nil && !m.closed.Load()
	if scheduling {
		jobErr.calculateNextRetry(m.retryConfig.BaseDelay)
	}

	// Store the failure in the retry backlog, so it can be inspected and
	// retried, either by the scheduler below or manually through RetryJob.
	if m.retryQueue != nil {
		m.retryQueue.store(jobErr)
	}

	// Without a scheduled retry there is nothing more to do. If shutdown has
	// begun, the entry stays in the backlog. When the backlog has an audit
	// log, the close-time flush appends the entry to it. An in-memory backlog
	// is the caller's explicit choice not to persist (see errorQueue.close).
	if !scheduling {
		return
	}

	m.events.emit(Event{Type: EventRetryScheduled, JobID: jobErr.JobID, Attempt: jobErr.Attempt + 1, NextRetry: jobErr.nextRetryAt})

	m.scheduler.schedule(&retryEntry{
		job:         retryJob,
		jobErr:      jobErr,
		nextRetryAt: jobErr.nextRetryAt,
	})
}

// fanOutInlined resubmits the original statements of a combined multi-row
// INSERT as individual queries through the normal submit path, so that each
// row commits or fails on its own.
func (m *Manager) fanOutInlined(d disposition) {
	m.events.emit(Event{
		Type:          EventBatchInlineFallback,
		OriginalCount: len(d.fanOut),
		Err:           d.jobErr.Err,
		ErrCategory:   d.jobErr.Category,
	})

	// Remove the combined group's backlog entry if an earlier retry pass
	// stored one. The rows are now resubmitted individually and will be
	// recorded on their own.
	if m.retryQueue != nil {
		m.retryQueue.remove(d.jobErr.JobID)
	}

	// Never wait for queue space here. This code runs on the failure router,
	// which is the only consumer of the actor's completions. If the queue is
	// full, the actor may be blocked trying to hand this same goroutine its
	// next completion, and waiting here would deadlock. A row that cannot be
	// placed right now, because the queue is full or shutdown has begun, is
	// recorded in the dead-letter queue so it is not lost.
	for _, orig := range d.fanOut {
		o := orig
		o.retries = 0
		o.inlined = nil
		if _, err := m.actor.trySubmit(bareQuery{query: o}, DispatchAsync); err != nil {
			m.deadLetter(queryJobError(o, err, 0))
		}
	}
}

// DiscardBatch drops every query waiting in the batcher's buffer and returns
// how many were dropped. Each dropped query is recorded in the dead-letter
// queue with ErrDiscarded, and one EventBatchDiscarded event carries the
// count. The batcher has no per-query handle, so the count and the event are
// the only way to observe what was dropped. It always drops the whole buffer.
// There is no way to cancel one batched query on its own.
func (m *Manager) DiscardBatch() int {
	if m.batcher == nil {
		return 0
	}

	dropped := m.batcher.Discard()
	if len(dropped) == 0 {
		return 0
	}

	for _, q := range dropped {
		m.deadLetter(queryJobError(q, ErrDiscarded, 0))
	}
	m.events.emit(Event{Type: EventBatchDiscarded, DiscardedCount: len(dropped)})
	return len(dropped)
}

// deadLetter records a failure in the dead-letter queue. When the queue is
// disabled nothing more is done, because the failure was already reported
// through EventJobFailed.
func (m *Manager) deadLetter(jobErr JobError) {
	// A failure in the dead-letter queue is never scheduled again. Clear any
	// retry time the record carried from the backlog, so NextRetry returns
	// zero.
	jobErr.nextRetryAt = time.Time{}
	if m.errorQueue != nil {
		m.errorQueue.store(jobErr)
	}
}

// deadLetterQueries records one dead-letter entry for each query in a set that
// never reached the actor's queue. A combined multi-row INSERT is expanded
// back into the rows it was built from, so the recorded IDs are the ones Batch
// handed to the caller rather than the combined group's internal ID.
func (m *Manager) deadLetterQueries(queries []query, err error) {
	for _, q := range queries {
		for _, orig := range expandInlined(q) {
			m.deadLetter(queryJobError(orig, err, 0))
		}
	}
}

// deadLetterAbandoned records every statement a job would have written, for a
// job that was abandoned during shutdown. It asks the job for its
// dispositions, exactly as the failure router does after a real failure, so
// that each shape describes its failures in one place.
//
// The difference from routing a real failure is that nothing is resubmitted.
// The writer is shutting down, so a combined multi-row INSERT is recorded as
// its original rows rather than sent back through the queue. A callback
// transaction records nothing, because qwr never sees the statements inside
// the callback.
func (m *Manager) deadLetterAbandoned(j job) {
	for _, d := range j.dispositions(jobResult{id: j.id(), err: ErrManagerClosed}, 0) {
		if len(d.fanOut) > 0 {
			for _, orig := range d.fanOut {
				m.deadLetter(queryJobError(orig, ErrManagerClosed, 0))
			}
			continue
		}
		m.deadLetter(d.jobErr)
	}
}

// queryJobError builds the JobError for one failed query. The error is
// classified so that the record carries a category for inspection and a retry
// strategy for routing.
func queryJobError(q query, runErr error, execTime time.Duration) JobError {
	qwrErr := ClassifyError(runErr, "async_query")
	return JobError{
		JobID:      q.ID(),
		JobType:    JobTypeQuery,
		Statements: []Statement{{SQL: q.SQL, Args: copyArgs(q.Args)}},
		Err:        runErr,
		Category:   qwrErr.Category,
		Attempt:    q.retries,
		timestamp:  time.Now(),
		duration:   execTime,
		strategy:   qwrErr.Strategy,
		source:     new(cloneQuery(q)),
	}
}
