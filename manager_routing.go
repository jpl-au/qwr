// manager_routing.go decides what happens to a failed async job: which failure
// queue it lands in, whether it is resubmitted, and what is recorded about it.
// The job shapes describe their own failures (see disposition.go); this file
// holds the policy applied to them.

package qwr

import "time"

// routeFailures consumes failed async jobs from the actor and routes them to
// the retry backlog / dead-letter queue. It runs in its own goroutine so the
// actor never blocks on disk I/O or a slow subscriber. It
// exits when the actor's done channel is closed at shutdown.
func (m *Manager) routeFailures() {
	defer m.routerWg.Done()
	for c := range m.actor.done {
		m.route(c)
		// Balance the acquire the actor took before the handoff. Any synchronous
		// fallback resubmit in route has already re-acquired by now, so the
		// in-flight count never dips to zero mid-routing (keeps WaitForIdle honest).
		m.actor.release()
	}
}

// route classifies a failed completion and sends each failed statement to the
// retry backlog, the dead-letter queue, or the retry scheduler. A single query
// is routed once; a best-effort batch is routed per failed member statement.
// Failures the caller already owns (sync/direct) never reach here.
func (m *Manager) route(c completion) {
	if c.result.err == nil || c.dispatch != DispatchAsync {
		return
	}

	for _, d := range c.job.dispositions(c.result, c.execTime) {
		m.apply(d)
	}
}

// apply files one reported failure. This is where policy lives: the shape has
// already said what failed and what would retry it, and the manager decides
// whether that happens.
func (m *Manager) apply(d disposition) {
	// A panicked statement or a one-shot operation is never resubmitted, so it
	// skips classification and goes straight to the dead-letter queue.
	if d.terminal {
		m.deadLetter(d.jobErr)
		return
	}

	// A combined INSERT group keeps its shape while a retry is still worth
	// making: fanning N rows into an already contended writer would only
	// amplify the pressure that caused the failure. Once the failure is
	// terminal, or the retries are spent, the rows go back individually so only
	// those that really fail are recorded.
	if len(d.fanOut) > 0 {
		exhausted := m.retryConfig.AutoRetry && d.jobErr.Attempt >= m.retryConfig.MaxRetries
		if !d.jobErr.Retriable() || exhausted {
			m.fanOutInlined(d)
			return
		}
	}

	m.routeClassified(d.jobErr, d.retry)
}

// routeClassified routes an already-built JobError. Terminal failures go
// straight to the dead-letter queue; retriable ones are captured in the backlog
// and, when auto-retry is enabled, scheduled for resubmission via retryJob.
func (m *Manager) routeClassified(jobErr JobError, retryJob job) {
	// Terminal failures go straight to the dead-letter queue.
	if !jobErr.Retriable() {
		m.deadLetter(jobErr)
		return
	}

	// Retries exhausted: dead-letter directly, never transiting the retry
	// backlog. Storing first would open a window for a concurrent RetryJob to
	// claim the entry and run the job past MaxRetries while the router records
	// it as exhausted.
	if m.retryConfig.AutoRetry && m.scheduler != nil && jobErr.Attempt >= m.retryConfig.MaxRetries {
		m.deadLetter(jobErr)
		m.events.Emit(Event{Type: EventRetryExhausted, JobID: jobErr.JobID, Err: jobErr.Err, Attempt: jobErr.Attempt})
		return
	}

	// Retriable: capture in the retry backlog so it is inspectable and can be
	// retried, automatically below or manually via RetryJob.
	if m.retryQueue != nil {
		m.retryQueue.Store(jobErr)
	}

	// Auto-retry is opt-in. Without it (or with no scheduler), capture is all
	// we do.
	if !m.retryConfig.AutoRetry || m.scheduler == nil {
		return
	}

	// Don't schedule if shutdown has begun. The entry stays in the backlog,
	// which the close-time flush persists to the retry DB for the next run
	// when one is configured; an in-memory backlog is the caller's explicit
	// opt-out from persistence (see ErrorQueue.Close).
	if m.closed.Load() {
		return
	}

	jobErr.CalculateNextRetry(m.retryConfig.BaseDelay)
	m.events.Emit(Event{Type: EventRetryScheduled, JobID: jobErr.JobID, Attempt: jobErr.Attempt + 1, NextRetry: jobErr.nextRetryAt})

	m.scheduler.schedule(&retryEntry{
		job:         retryJob,
		jobErr:      jobErr,
		nextRetryAt: jobErr.nextRetryAt,
	})
}

// fanOutInlined resubmits a combined group's original statements as individual
// queries through the normal submit path, so each commits or fails on its own.
func (m *Manager) fanOutInlined(d disposition) {
	m.events.Emit(Event{
		Type:          EventBatchInlineFallback,
		OriginalCount: len(d.fanOut),
		Err:           d.jobErr.Err,
		ErrCategory:   d.jobErr.Category,
	})

	// Drop the combined group's backlog entry if a retry pass had stored it;
	// the rows now resubmit individually and surface on their own.
	if m.retryQueue != nil {
		m.retryQueue.Remove(d.jobErr.JobID)
	}

	// Never wait for queue space here: this runs on the failure router, the
	// actor's sole consumer, so the actor may be blocked handing this very
	// goroutine its next completion while the queue stays full. A row that
	// cannot be placed right now (saturation or shutdown) is recorded so it
	// is not silently lost.
	for _, orig := range d.fanOut {
		o := orig
		o.retries = 0
		o.inlined = nil
		if _, err := m.actor.trySubmit(bareQuery{Query: o}, DispatchAsync); err != nil {
			m.deadLetter(queryJobError(o, err, 0))
		}
	}
}

// DiscardBatch drops the auto-batcher's pending buffer and returns the number
// of queries dropped. Each dropped query surfaces as a JobError carrying
// ErrDiscarded in the dead-letter queue, and EventBatchDiscarded is emitted with
// the count. Because the auto-batcher is handle-free, the count
// and the event are the observation path; there is no per-entry handle to
// resolve. It is whole-buffer by design, not a per-entry cancel.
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
	m.events.Emit(Event{Type: EventBatchDiscarded, DiscardedCount: len(dropped)})
	return len(dropped)
}

// deadLetter records a terminal async failure in the dead-letter queue. When
// that queue is disabled the failure has already surfaced via EventJobFailed,
// so nothing more is done.
func (m *Manager) deadLetter(jobErr JobError) {
	if m.errorQueue != nil {
		m.errorQueue.Store(jobErr)
	}
}

// deadLetterQueries records a set of queries that never reached the queue, one
// entry each. A combined INSERT group expands back to the rows it was built
// from, so the IDs in the queue are the ones Batch() handed out rather than the
// combiner's synthetic one.
func (m *Manager) deadLetterQueries(queries []Query, err error) {
	for _, q := range queries {
		for _, orig := range expandInlined(q) {
			m.deadLetter(queryJobError(orig, err, 0))
		}
	}
}

// deadLetterAbandoned records everything a job would have written, for a job
// abandoned at shutdown. It asks the job the same question the failure router
// asks, so a shape describes its failures in one place whether it failed or
// never ran.
//
// Nothing is resubmitted here, which is the difference from routing a real
// failure: the writer is shutting down, so a combined INSERT group is recorded
// as its original rows rather than sent back through the queue. A callback
// transaction reports nothing, because qwr never saw the closure's statements.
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

// queryJobError builds a single-statement JobError for a failed query, with the
// error classified for routing (Retriable, Strategy) and inspection (Category).
func queryJobError(q Query, runErr error, execTime time.Duration) JobError {
	qwrErr := ClassifyError(runErr, "async_query")
	src := cloneQuery(q)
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
		source:     &src,
	}
}
