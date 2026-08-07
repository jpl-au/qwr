package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
	_ "modernc.org/sqlite"
)

// Manager handles serialised database operations
type Manager struct {
	reader         *sql.DB
	writer         *sql.DB
	actor          *actor
	batcher        *batchCollector
	retryQueue     *ErrorQueue      // retriable async failures (retry backlog)
	errorQueue     *ErrorQueue      // terminal async failures (dead-letter)
	retryConfig    RetryQueueConfig // governs auto-retry of the retry backlog
	events         *EventBus
	options        Options
	ctx            context.Context // User-facing context (can be nil)
	internalCtx    context.Context // Private batcher context, never the user's ctx (never nil)
	readerProfile  *profile.Profile
	writerProfile  *profile.Profile
	readStmtCache  *stmtCache
	writeStmtCache *stmtCache
	path           string          // Database path for logging context
	checkpoint     checkpoint.Mode // WAL checkpoint mode to run on Close()

	// ATTACH support
	attachMu        sync.Mutex   // Protects attachments slice
	attachments     []attachment // Attached databases for checkpoint on close
	readerConnector *connInit    // Connector for reader pool (nil for NewSQL)
	writerConnector *connInit    // Connector for writer pool (nil for NewSQL)
	isSQL           bool         // true when created via NewSQL

	// readerMu guards reader and readStmtCache, which ResetReaderPool swaps at
	// runtime. Reads RLock to fetch the pair; the swap takes Lock.
	readerMu sync.RWMutex

	// Failure routing
	scheduler *scheduler     // min-heap retry scheduler (nil unless auto-retry)
	routerWg  sync.WaitGroup // tracks the failure-routing goroutine

	// Shutdown coordination
	closed    atomic.Bool // fast check for retry callbacks and submissions
	closeOnce sync.Once   // ensures Close() runs exactly once
	closeErr  error       // cached result from first Close()
}

// Database extracts the database filename for logging context
func (m *Manager) Database() string {
	if m.path == "" {
		return ""
	}
	return filepath.Base(m.path)
}

// Subscribe registers an event handler that receives all events.
// Returns a subscription ID for later removal via Unsubscribe.
func (m *Manager) Subscribe(handler EventHandler) uint64 {
	return m.events.Subscribe(handler)
}

// SubscribeFiltered registers an event handler with a filter.
// The handler only receives events for which filter returns true.
func (m *Manager) SubscribeFiltered(handler EventHandler, filter EventFilter) uint64 {
	return m.events.SubscribeFiltered(handler, filter)
}

// Unsubscribe removes a previously registered event handler.
func (m *Manager) Unsubscribe(id uint64) {
	m.events.Unsubscribe(id)
}

// Query creates a new query with the given SQL and arguments
func (m *Manager) Query(sql string, args ...any) *QueryBuilder {
	qb := getQueryBuilder()
	qb.manager = m
	qb.query.SQL = sql
	qb.query.prepared = m.options.UsePreparedStatements

	// Ensure Args slice has enough capacity
	if cap(qb.query.Args) < len(args) {
		qb.query.Args = make([]any, len(args))
	} else {
		qb.query.Args = qb.query.Args[:len(args)]
	}
	copy(qb.query.Args, args)

	return qb
}

// resolveCtx makes the context-tier decision for every execution shape. An
// explicit per-call context always wins; otherwise UseContexts decides whether
// the shape takes the context path at all, falling back to the manager-level
// context or, when none was supplied, to context.Background(). A nil return
// selects the bare path.
//
// Opting in via UseContexts opts a shape into cancellation, not into a deadline.
// What deadline the context path imposes is the shape's own business: JobTimeout
// for a query, TransactionTimeout for a transaction, and none at all for a
// heavyweight one-shot such as VACUUM or a backup, which must not be cut off
// part-way by a timeout the caller never chose. That is why enabling the option
// changes no observable behaviour for those operations even though it moves them
// onto the context path.
//
// Every shape resolves its context here. Five near-identical copies of this
// decision had already drifted apart once, leaving ReadTransaction running
// unbounded while every other shape honoured the option.
func (m *Manager) resolveCtx(callCtx context.Context) context.Context {
	if callCtx != nil {
		return callCtx
	}
	if !m.options.UseContexts {
		return nil
	}
	if m.ctx != nil {
		return m.ctx
	}
	return context.Background()
}

// routeFailures consumes failed async jobs from the actor and routes them to
// the retry backlog / dead-letter queue. It runs in its own goroutine so the
// actor never blocks on disk I/O or a slow subscriber (refactor §2.12). It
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
// is routed once; a best-effort batch is routed per failed member statement
// (§2.7). Failures the caller already owns (sync/direct) never reach here.
func (m *Manager) route(c completion) {
	if c.result.err == nil || c.dispatch != DispatchAsync {
		return
	}

	switch j := c.job.(type) {
	case queryJob:
		q := j.query()
		// A combined inlined INSERT group (possibly mid-retry) routes through
		// the fallback path, which keeps its originals (§2.10).
		if len(q.inlined) > 0 {
			m.routeInlinedFailure(q, c.result.err, c.execTime)
			return
		}
		// retry() keeps the job's tier (ctx-aware or bare) but detaches a
		// ctx-tier retry from the request context that submitted it, which may
		// be dead by the time the backoff fires. The tier is also recorded on
		// the JobError so a manual RetryJob replay preserves it.
		jobErr := queryJobError(q, c.result.err, c.execTime)
		if cj, ok := c.job.(ctxQuery); ok {
			jobErr.ctxTier = true
			jobErr.ctxTimeout = cj.timeout
		}
		m.routeClassified(jobErr, j.retry())

	case batchOp:
		br, ok := c.result.value.(*batchResult)
		if !ok {
			// Batch execution recovers its own panics and always returns a
			// typed result, so this should be unreachable. An empty result
			// dead-letters every member below as a backstop, so none can
			// vanish from the failure queues.
			br = &batchResult{}
		}
		queries := j.batchQueries()
		for i, rq := range queries {
			var qr *QueryResult
			if i < len(br.Results) {
				qr = br.Results[i]
			}
			// No result means a panic stopped this member from running (or, at
			// the panic point, from finishing - its fate is unknown). Nothing a
			// panic touched is resubmitted: the caller's original statements
			// are recorded in the DLQ with the panic error instead.
			if qr == nil {
				originals := rq.inlined
				if len(originals) == 0 {
					originals = []Query{rq}
				}
				for _, o := range originals {
					m.deadLetter(queryJobError(o, c.result.err, c.execTime))
				}
				continue
			}
			// A committed member is done: routing it again would re-apply a
			// write that is already in the file.
			if qr.Error() == nil {
				continue
			}
			// A failed statement's implicit transaction rolled back, so the
			// per-statement routing stays safe: a combined inlined group falls
			// back to per-statement resubmission; an ordinary member retries
			// as an individual query.
			if len(rq.inlined) > 0 {
				m.routeInlinedFailure(rq, qr.Error(), c.execTime)
				continue
			}
			rq.retries++
			m.routeFailure(queries[i], qr.Error(), c.execTime, bareQuery{Query: rq})
		}

	case txJob:
		// A declarative transaction fails as one unit: capture every statement
		// it held in a single grouped DLQ entry, and retry the whole tx (§2.7).
		qwrErr := ClassifyError(c.result.err, "async_transaction")
		jobErr := JobError{
			JobID:      j.id(),
			JobType:    JobTypeTransaction,
			Statements: j.statements(),
			Err:        c.result.err,
			Category:   qwrErr.Category,
			Attempt:    j.attempt(),
			timestamp:  time.Now(),
			duration:   c.execTime,
			strategy:   qwrErr.Strategy,
		}
		// Record the tier so a manual RetryJob replay preserves it (the
		// TransactionTimeout itself comes from the manager options at
		// execution, so the flag alone is enough).
		if _, ok := c.job.(ctxTx); ok {
			jobErr.ctxTier = true
		}
		m.routeClassified(jobErr, j.retry())

	case operation:
		// Maintenance and backup ops carry no statements and are not auto-retried
		// (they are heavyweight one-shots). Capture the failure in the DLQ as the
		// async backstop (§2.6); the op also emitted its own EventVacuumFailed /
		// EventBackupFailed / EventCheckpointFailed.
		m.deadLetter(JobError{
			JobID:     j.id(),
			JobType:   JobTypeOperation,
			Err:       c.result.err,
			Category:  ClassifyError(c.result.err, "async_operation").Category,
			timestamp: time.Now(),
			duration:  c.execTime,
		})
	}
}

// routeFailure routes one failed single statement (a query or a batch member),
// building its grouped record before handing off to routeClassified.
func (m *Manager) routeFailure(failed Query, runErr error, execTime time.Duration, retryJob job) {
	m.routeClassified(queryJobError(failed, runErr, execTime), retryJob)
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

// routeInlinedFailure handles a failed auto-inlined INSERT group (refactor
// §2.10). A retriable failure (busy, locked) retries the combined group as-is,
// because per-row resubmission would only produce N of the same error. A
// terminal failure, or a retriable one that has exhausted its retries, falls
// back to resubmitting the original statements individually so only the rows
// that actually fail land in the dead-letter queue.
func (m *Manager) routeInlinedFailure(combined Query, runErr error, execTime time.Duration) {
	qwrErr := ClassifyError(runErr, "async_query")

	// A retriable failure keeps the combined group intact: fanning N rows out
	// into an already-contended writer at the moment it is busiest would only
	// amplify the pressure that caused the failure. The group is captured in
	// the retry backlog (and scheduled when auto-retry is on); the per-row
	// fallback is reserved for terminal failures and retry exhaustion.
	exhausted := m.retryConfig.AutoRetry && combined.retries >= m.retryConfig.MaxRetries
	if qwrErr.IsRetriable() && !exhausted {
		retried := combined
		retried.retries++
		m.routeFailure(combined, runErr, execTime, bareQuery{Query: retried})
		return
	}

	m.fallbackInlined(combined, runErr, qwrErr.Category)
}

// fallbackInlined resubmits an inlined group's original statements as individual
// queries through the normal submit path, so each commits or fails on its own.
func (m *Manager) fallbackInlined(combined Query, runErr error, category ErrorCategory) {
	m.events.Emit(Event{
		Type:          EventBatchInlineFallback,
		OriginalCount: len(combined.inlined),
		Err:           runErr,
		ErrCategory:   category,
	})

	// Drop the combined group's backlog entry if a retry pass had stored it;
	// the rows now resubmit individually and surface on their own.
	if m.retryQueue != nil {
		m.retryQueue.Remove(combined.ID())
	}

	// Never wait for queue space here: this runs on the failure router, the
	// actor's sole consumer, so the actor may be blocked handing this very
	// goroutine its next completion while the queue stays full. A row that
	// cannot be placed right now (saturation or shutdown) is recorded so it
	// is not silently lost.
	for _, orig := range combined.inlined {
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
// the count (refactor §2.7). Because the auto-batcher is handle-free, the count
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

// Close drains the actor's queue and closes all connections. The drain is
// bounded by the configured CloseDeadline (default 30s); jobs still queued when
// it expires are routed to the dead-letter queue rather than run. A job already
// executing always runs to completion. Safe to call multiple times - subsequent
// calls return the same result. Close, CloseContext, and Abort share one
// sync.Once: whichever is called first drives the shutdown (refactor §2.3).
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		var drainCtx context.Context
		var cancel context.CancelFunc
		if m.options.CloseDeadline > 0 {
			drainCtx, cancel = context.WithTimeout(context.Background(), m.options.CloseDeadline)
			defer cancel()
		}
		m.closeErr = m.doClose(drainCtx, false)
	})
	return m.closeErr
}

// CloseContext drains and closes like Close, but bounds the drain wait by ctx
// instead of CloseDeadline. When ctx is cancelled, the jobs still queued route
// to the dead-letter queue; a job already mid-statement still runs to
// completion (ctx never interrupts a running job, only the drain wait).
func (m *Manager) CloseContext(ctx context.Context) error {
	m.closeOnce.Do(func() {
		m.closeErr = m.doClose(ctx, false)
	})
	return m.closeErr
}

// Abort closes the manager without draining: every queued job (and every
// pending retry) routes straight to the dead-letter queue. A job already
// executing still runs to completion, since interrupting mid-statement risks a
// partial write. Use it when a clean drain is not worth the wait.
func (m *Manager) Abort() error {
	m.closeOnce.Do(func() {
		m.closeErr = m.doClose(nil, true)
	})
	return m.closeErr
}

// runCloseCheckpoint runs the configured WAL checkpoint (main database and each
// attached database) through the actor, so it is ordered after all queued
// writes. The wait is bounded by ctx (the close drain deadline): the checkpoint
// queues behind every pending write, and an unbounded wait here would let a
// deep or wedged queue hold Close past its deadline before the drain ever ran.
// It returns the joined checkpoint errors.
func (m *Manager) runCloseCheckpoint(ctx context.Context) error {
	mode := m.checkpoint

	m.attachMu.Lock()
	atts := m.attachments
	m.attachMu.Unlock()

	j := &opJob{
		jobID:  nextJobID(),
		events: m.events,
		exec: func(e execEnv) error {
			var errs []error

			m.events.Emit(Event{Type: EventCheckpointStarted, CheckpointMode: string(mode)})
			if _, err := e.db.Exec(fmt.Sprintf("PRAGMA wal_checkpoint(%s)", mode)); err != nil {
				m.events.Emit(Event{Type: EventCheckpointFailed, CheckpointMode: string(mode), Err: err})
				errs = append(errs, err)
			} else {
				m.events.Emit(Event{Type: EventCheckpointCompleted, CheckpointMode: string(mode)})
			}

			for _, att := range atts {
				stmt := fmt.Sprintf("PRAGMA %s.wal_checkpoint(%s)", att.alias, mode)
				if _, err := e.db.Exec(stmt); err != nil {
					errs = append(errs, fmt.Errorf("checkpoint %s: %w", att.alias, err))
				}
			}
			return errors.Join(errs...)
		},
	}

	res, err := m.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}

func (m *Manager) doClose(drainCtx context.Context, abort bool) error {
	var errs []error

	m.events.Emit(Event{Type: EventShutdownStarted})

	// Reject new external submissions and stop the retry scheduler from
	// scheduling fresh work.
	m.closed.Store(true)

	// Final batch flush so the pending buffer makes it onto the queue.
	if m.batcher != nil {
		if err := m.batcher.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Run the close-time checkpoint through the actor while it is still alive,
	// so it is ordered after every queued write (refactor §2.6). Abort skips it:
	// an emergency close does not wait on a checkpoint. The wait shares the
	// drain deadline; on expiry the checkpoint is abandoned with everything
	// else still queued and drainAndStop below routes the remainder.
	if !abort && m.actor != nil && m.checkpoint != checkpoint.None {
		if err := m.runCloseCheckpoint(drainCtx); err != nil {
			errs = append(errs, err)
		}
	}

	if m.actor != nil {
		// Drain the queue (bounded by drainCtx, or immediately on abort). Jobs
		// that did not run route to the dead-letter queue (refactor §2.3).
		remaining := m.actor.drainAndStop(drainCtx, abort)
		if len(remaining) > 0 {
			m.routeAbandoned(remaining)
			m.events.Emit(Event{Type: EventShutdownItemsRouted, RoutedCount: len(remaining)})
		}

		// The actor has stopped sending; close its done channel so the router
		// drains the remainder and exits (actor first, router second; §2.12).
		close(m.actor.done)
		m.routerWg.Wait()
	}

	// Dead-letter anything still in the batcher's buffer. A query accepted in
	// the instant before the closed flag was set can land after the final
	// flush took the buffer; nothing would ever flush it again, so capture it
	// here while the failure queues are still open to persist it.
	if m.batcher != nil {
		for _, q := range m.batcher.Discard() {
			m.deadLetter(queryJobError(q, ErrManagerClosed, 0))
		}
	}

	// Stop the scheduler last among the write components: it routes any pending
	// heap entries to the DLQ (§2.3).
	if m.scheduler != nil {
		m.scheduler.stop()
	}

	// Close async-failure queues (flushes to disk when persistence is on)
	if m.retryQueue != nil {
		m.retryQueue.Close()
	}
	if m.errorQueue != nil {
		m.errorQueue.Close()
	}

	// Fetch the swappable reader pair once under the lock; another goroutine
	// may be mid-swap in ResetReaderPool.
	reader, readCache := m.readerPool()

	// Close statement caches
	if readCache != nil {
		readCache.Close()
	}

	if m.writeStmtCache != nil {
		m.writeStmtCache.Close()
	}

	// Close writer
	if m.writer != nil {
		if err := m.writer.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Close reader
	if reader != nil {
		if err := reader.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if abort {
		m.events.Emit(Event{Type: EventShutdownAborted})
	} else {
		m.events.Emit(Event{Type: EventShutdownComplete})
	}
	m.events.Close()

	return errors.Join(errs...)
}

// routeAbandoned resolves every job still queued at shutdown with
// ErrManagerClosed (so a blocked Exec/Submit caller does not wait forever) and
// dead-letters the async ones. Sync jobs are never dead-lettered: their caller
// receives the error through the resolved sink and owns it, matching route()'s
// async-only routing. Each abandoned job never ran. Query and batch jobs
// record their statements; callback transactions have no statements to record
// (consistent with the current multi-statement DLQ limitation) and surface
// only through their handle.
func (m *Manager) routeAbandoned(items []workItem) {
	for _, item := range items {
		if item.sink != nil {
			item.sink.res = jobResult{id: item.job.id(), err: ErrManagerClosed}
			close(item.sink.done)
		}

		if item.dispatch == DispatchAsync {
			switch j := item.job.(type) {
			case queryJob:
				m.deadLetterAbandoned(j.query())
			case batchOp:
				for _, q := range j.batchQueries() {
					m.deadLetterAbandoned(q)
				}
			case txJob:
				// A declarative transaction abandoned at shutdown captures its
				// whole statement set in one grouped entry, matching how a
				// failed async transaction routes (§2.7). Callback
				// transactions have no statements to record and surface only
				// through their handle.
				m.deadLetter(shutdownTxError(j.id(), j.statements()))
			case operation:
				// Maintenance and backup ops carry no statements; record the
				// abandonment so an async op cannot vanish at shutdown - the
				// same backstop route gives a failed op.
				m.deadLetter(JobError{
					JobID:     j.id(),
					JobType:   JobTypeOperation,
					Err:       ErrManagerClosed,
					Category:  ClassifyError(ErrManagerClosed, "async_operation").Category,
					timestamp: time.Now(),
				})
			}
		}

		// Balance the acquire taken when the item was enqueued; the release
		// normally happens in processJob, which abandoned items never reach.
		// Without it inFlight never returns to zero and WaitForIdle hangs.
		m.actor.release()
	}
}

// deadLetterAbandoned records an abandoned query in the dead-letter queue,
// expanding a combined inlined INSERT group back to its original per-row
// queries (matching routeInlinedFailure) so callers can look up the job IDs
// they were given at submission.
func (m *Manager) deadLetterAbandoned(q Query) {
	if len(q.inlined) > 0 {
		for _, orig := range q.inlined {
			m.deadLetter(shutdownJobError(orig))
		}
		return
	}
	m.deadLetter(shutdownJobError(q))
}

// shutdownJobError builds a dead-letter entry for a query abandoned at shutdown.
func shutdownJobError(q Query) JobError {
	return queryJobError(q, ErrManagerClosed, 0)
}

// shutdownTxError builds a grouped dead-letter entry for a declarative
// transaction abandoned at shutdown.
func shutdownTxError(id JobID, statements []Statement) JobError {
	return JobError{
		JobID:      id,
		JobType:    JobTypeTransaction,
		Statements: statements,
		Err:        ErrManagerClosed,
		Category:   ClassifyError(ErrManagerClosed, "shutdown_transaction").Category,
		timestamp:  time.Now(),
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

// WaitForIdle blocks until no work is queued, executing, or pending in the
// auto-batcher, or until ctx is cancelled. It is event-driven: each job
// completion that returns the in-flight count to zero wakes every waiter, so
// there is no polling. Work submitted concurrently with WaitForIdle is raced by
// definition and may or may not be observed.
func (m *Manager) WaitForIdle(ctx context.Context) error {
	if m.actor == nil {
		return nil
	}

	for {
		// Capture the wakeup channel before checking idleness so a completion
		// racing the check cannot be lost: if it fires between here and the
		// select, the captured channel is already closed.
		signal := m.actor.idleSignal()

		if m.isIdle() {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-signal:
			// A job completed (or the count otherwise reached zero); re-check.
		}
	}
}

// isIdle reports whether there is no outstanding write work. It checks the
// batcher's pending count first, under the batcher's mutex, then the actor's
// in-flight count. That order matters: takeBatch clears the buffer and takes
// an in-flight hold under the same mutex, so checking the batcher first
// guarantees a waiter never sees both as zero across the flush handoff.
func (m *Manager) isIdle() bool {
	if m.batcher != nil {
		m.batcher.mutex.Lock()
		pending := len(m.batcher.queries)
		m.batcher.mutex.Unlock()
		if pending > 0 {
			return false
		}
	}
	return m.actor.inFlight.Load() == 0
}

// ReaderProfile returns the current reader profile
func (m *Manager) ReaderProfile() *profile.Profile {
	return m.readerProfile
}

// WriterProfile returns the current writer profile
func (m *Manager) WriterProfile() *profile.Profile {
	return m.writerProfile
}

// Errors returns the dead-letter queue: terminal async failures that are
// non-retriable or have exhausted their retries.
func (m *Manager) Errors() []JobError {
	if m.errorQueue == nil {
		return nil
	}
	return m.errorQueue.GetAll()
}

// Retryable returns the retry backlog: retriable async failures awaiting
// automatic or manual retry.
func (m *Manager) Retryable() []JobError {
	if m.retryQueue == nil {
		return nil
	}
	return m.retryQueue.GetAll()
}

// RetryByID retrieves a specific entry from the retry backlog.
func (m *Manager) RetryByID(jobID JobID) (JobError, bool) {
	if m.retryQueue == nil {
		return JobError{}, false
	}
	return m.retryQueue.Get(jobID)
}

// ErrorByID retrieves a specific entry from the dead-letter queue.
func (m *Manager) ErrorByID(jobID JobID) (JobError, bool) {
	if m.errorQueue == nil {
		return JobError{}, false
	}
	return m.errorQueue.Get(jobID)
}

// RemoveError removes a specific error from the queue
func (m *Manager) RemoveError(jobID JobID) bool {
	if m.errorQueue == nil {
		return false
	}
	return m.errorQueue.Remove(jobID)
}

// ClearErrors empties the dead-letter queue.
func (m *Manager) ClearErrors() {
	if m.errorQueue != nil {
		m.errorQueue.Clear()
	}
}

// ClearRetryable empties the retry backlog.
func (m *Manager) ClearRetryable() {
	if m.retryQueue != nil {
		m.retryQueue.Clear()
	}
}

// RetryJob manually resubmits a failed job from the retry backlog by its ID.
// Removing the backlog entry is the claim: exactly one of a manual retry and
// the auto-retry scheduler wins it, so the job can never execute twice. A
// transaction entry resubmits as a whole transaction, preserving atomicity.
// A replay stays on the tier the job failed on, mirroring the scheduler's
// automatic retries: a ctx-tier entry rebuilds as a ctx job, detached from
// the original request context but keeping the timeout the caller opted
// into, while a bare entry replays bare.
func (m *Manager) RetryJob(jobID JobID) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.retryQueue == nil {
		return ErrErrorQueueDisabled
	}

	jobError, found := m.retryQueue.Get(jobID)
	if !found {
		return ErrJobNotFound
	}

	// Claim before submitting; a concurrent claimant winning the removal owns
	// the resubmission instead.
	if !m.retryQueue.Remove(jobID) {
		return ErrJobNotFound
	}

	// A transaction entry replays as a whole declarative transaction (every
	// statement, one atomic unit); anything else replays as a single query.
	// Either shape rebuilds on the tier it failed on (ctxTier), detached from
	// the original request context for the same reason scheduled retries are.
	var j job
	if jobError.JobType == JobTypeTransaction {
		queries := make([]Query, len(jobError.Statements))
		for i, s := range jobError.Statements {
			// Clone the args: the caller may still hold this JobError and must
			// not share backing storage with the queued resubmission.
			queries[i] = Query{SQL: s.SQL, Args: copyArgs(s.Args)}
		}
		tx := &Transaction{
			queries: queries,
			id:      jobError.JobID,
			retries: jobError.Attempt + 1,
			manager: m,
		}
		if jobError.ctxTier {
			j = ctxTx{tx: tx, ctx: context.Background()}
		} else {
			j = bareTx{tx: tx}
		}
	} else {
		q := jobError.CreateRetryQuery()
		if jobError.ctxTier {
			timeout := jobError.ctxTimeout
			if timeout <= 0 {
				timeout = m.options.JobTimeout
			}
			j = ctxQuery{Query: q, ctx: context.Background(), timeout: timeout}
		} else {
			j = bareQuery{Query: q}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.options.QueueSubmitTimeout)
	defer cancel()

	if _, err := m.actor.submit(ctx, j, DispatchAsync); err != nil {
		// Restore the claimed entry so the failure stays inspectable and can
		// be retried again.
		m.retryQueue.Store(jobError)
		return fmt.Errorf("%w: %v", ErrRetrySubmissionFailed, err)
	}
	return nil
}

// ResetCaches clears all cached prepared statements, freeing memory.
// The cache remains usable - new statements will be prepared on demand.
func (m *Manager) ResetCaches() {
	if _, cache := m.readerPool(); cache != nil {
		cache.Clear()
	}
	if m.writeStmtCache != nil {
		m.writeStmtCache.Clear()
	}
}

// Attach attaches a database at runtime. The ATTACH statement runs immediately
// on the writer connection. The reader connector is updated so new reader
// connections get the attachment automatically as the pool recycles them.
// Call ResetReaderPool to force immediate reader access to the attached database.
//
// An optional profile configures per-schema PRAGMAs for the attached database.
// Only PRAGMA settings are used - pool parameters are ignored.
//
// Not supported for managers created with NewSQL.
func (m *Manager) Attach(alias, path string, p ...*profile.Profile) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.isSQL {
		return ErrAttachNotSupported
	}

	var prof *profile.Profile
	if len(p) > 0 {
		prof = p[0]
	}

	att, err := newAttachment(alias, path, m.path, prof)
	if err != nil {
		return err
	}

	m.attachMu.Lock()
	defer m.attachMu.Unlock()

	// Check for duplicate alias across existing attachments. SQLite schema
	// names are case-insensitive, so compare case-folded, matching the
	// builder's Open-time check.
	for _, existing := range m.attachments {
		if strings.EqualFold(existing.alias, alias) {
			return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
		}
	}
	if m.readerConnector != nil && m.readerConnector.hasAlias(alias) {
		return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
	}

	// Run ATTACH + PRAGMAs on the writer using a single raw connection.
	// This prevents the write worker from interleaving between the ATTACH
	// and its per-schema PRAGMAs.
	if m.writer != nil {
		if err := m.attachOnWriter(att); err != nil {
			return err
		}
	}

	// Update connectors so new connections get the attachment
	if m.readerConnector != nil {
		m.readerConnector.addAttachment(att)
	}
	if m.writerConnector != nil {
		m.writerConnector.addAttachment(att)
	}

	// Store for close-time checkpoint
	m.attachments = append(m.attachments, att)
	return nil
}

// attachOnWriter runs ATTACH + per-schema PRAGMAs through the actor so the
// runtime attachment is ordered against in-flight writes (refactor §2.6). The
// job pins a single writer connection for the duration so the worker cannot
// interleave between the ATTACH and its per-schema PRAGMAs.
func (m *Manager) attachOnWriter(att attachment) error {
	// Attach takes the context path when the manager opted into contexts, so a
	// wedged ATTACH can be interrupted. The *sql.Conn API requires a context
	// either way, so the bare path normalises to Background rather than
	// branching on nil: its Done channel is nil, which makes it exactly as
	// uncancellable as passing no context at all.
	//
	// The context governs execution only, never the wait below. Attach is the
	// one shape whose outcome the manager records: abandoning the wait while the
	// job runs on would let the ATTACH commit on the pooled writer connection
	// while m.attachments never learns of it, which is precisely the phantom
	// attachment the rollback further down exists to prevent. Waiting on the
	// job's own resolution instead means a cancellation surfaces as a failed
	// driver call and the caller always learns the true outcome.
	ctx := m.resolveCtx(nil)
	if ctx == nil {
		ctx = context.Background()
	}

	j := &opJob{
		jobID:  nextJobID(),
		events: m.events,
		exec: func(e execEnv) error {
			conn, err := e.db.Conn(ctx)
			if err != nil {
				return fmt.Errorf("failed to acquire writer connection for attach: %w", err)
			}
			defer conn.Close()

			if _, err := conn.ExecContext(ctx, att.attachSQL, att.path); err != nil {
				return fmt.Errorf("failed to attach %q on writer: %w", att.alias, err)
			}

			for _, stmt := range att.schemaStatements {
				if _, err := conn.ExecContext(ctx, stmt); err != nil {
					// Roll back the ATTACH to avoid a phantom attachment. The
					// rollback keeps its own background context: a cancellation
					// is one of the ways the PRAGMA above fails, and a DETACH
					// issued on the dead context would fail too, leaving exactly
					// the phantom attachment this is here to prevent. A failed
					// DETACH leaves the schema attached on the single writer
					// connection while m.attachments never records it, so this
					// log line is the only trace.
					if _, derr := conn.ExecContext(context.Background(), fmt.Sprintf("DETACH DATABASE %s", att.alias)); derr != nil {
						slog.Warn("qwr: failed to detach after pragma failure; the writer connection may keep a phantom attachment",
							"alias", att.alias, "error", derr)
					}
					return fmt.Errorf("failed to apply pragma for %q on writer: %w", att.alias, err)
				}
			}
			return nil
		},
	}

	res, err := m.actor.submitWait(nil, j, DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}

// readerPool returns the current reader pool and its statement cache as a
// consistent pair. ResetReaderPool can swap both at runtime, so callers must
// fetch them together under readerMu rather than reading the fields directly.
func (m *Manager) readerPool() (*sql.DB, *stmtCache) {
	m.readerMu.RLock()
	defer m.readerMu.RUnlock()
	return m.reader, m.readStmtCache
}

// Ping reports whether each pool can produce a working connection right now,
// returning one error per pool because the writer and reader are independent and
// callers often treat them differently (a down writer is usually critical, a down
// reader only degraded). Each error is the driver's *sql.DB.Ping result.
//
// readerErr is ErrNoReaderConfigured when no reader pool exists. Both errors are
// ErrManagerClosed once the manager is closed. Ping checks reachability only;
// for pool saturation use ReaderStats / WriterStats.
func (m *Manager) Ping() (writerErr, readerErr error) {
	if m.closed.Load() {
		return ErrManagerClosed, ErrManagerClosed
	}

	if m.writer != nil {
		writerErr = m.writer.Ping()
	} else {
		writerErr = ErrWriterDisabled
	}

	if reader, _ := m.readerPool(); reader != nil {
		readerErr = reader.Ping()
	} else {
		readerErr = ErrNoReaderConfigured
	}

	return writerErr, readerErr
}

// ReaderStats returns the reader pool's sql.DBStats (connection counts, wait
// counts and durations) for saturation monitoring. It returns the zero value
// when no reader pool is configured.
func (m *Manager) ReaderStats() sql.DBStats {
	reader, _ := m.readerPool()
	if reader == nil {
		return sql.DBStats{}
	}
	return reader.Stats()
}

// WriterStats returns the writer pool's sql.DBStats. WaitCount and WaitDuration
// reveal when callers are blocked at the writer pool behind the worker or an
// in-flight Write(). It returns the zero value when the writer is disabled.
func (m *Manager) WriterStats() sql.DBStats {
	if m.writer == nil {
		return sql.DBStats{}
	}
	return m.writer.Stats()
}

// ResetReaderPool creates a new reader pool using the same connector,
// then drains and closes the old one. New connections will include any
// attachments added via Manager.Attach since the pool was last created.
//
// In-flight queries that have already started (rows being iterated) will
// complete before the old resources are released. However, a read that
// grabs the old pool pointer just before the swap may see a transient
// "database is closed" error. This is benign and safe to retry.
func (m *Manager) ResetReaderPool() error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	reader, _ := m.readerPool()
	if reader == nil {
		return ErrReaderDisabled
	}
	if m.readerConnector == nil {
		return errors.New("reader pool reset requires a qwr-managed connector (not available with NewSQL)")
	}

	// Build new resources before touching the old ones. This ensures we
	// don't leave the manager in a broken state if creation fails.
	newReader := sql.OpenDB(m.readerConnector)
	m.readerProfile.ApplyPool(newReader)

	if err := newReader.Ping(); err != nil {
		return errors.Join(fmt.Errorf("failed to verify new reader pool: %w", err), newReader.Close())
	}

	newCache, err := newStmtCache(m.events, m.options)
	if err != nil {
		return errors.Join(fmt.Errorf("failed to create reader statement cache: %w", err), newReader.Close())
	}

	// Swap under the lock so concurrent reads observe a consistent pair. The
	// closed flag is re-checked under the same lock: Close fetches the pair it
	// will tear down under readerMu too, so without this check a reset racing
	// Close could install a fresh pool after Close had already fetched (and
	// would only ever close) the old one, leaking the new pool for the process
	// lifetime. That interleaving cannot be produced deterministically in a
	// test, so this ordering argument is the proof.
	m.readerMu.Lock()
	if m.closed.Load() {
		m.readerMu.Unlock()
		// newCache is nil when the statement cache is disabled, exactly as
		// the swap below and Close treat it.
		if newCache != nil {
			newCache.Close()
		}
		return errors.Join(ErrManagerClosed, newReader.Close())
	}
	oldReader := m.reader
	oldCache := m.readStmtCache
	m.reader = newReader
	m.readStmtCache = newCache
	m.readerMu.Unlock()

	// Close the old pool first - sql.DB.Close() waits for in-flight
	// queries to finish. Only then close the cache, so no statements
	// are pulled out from under active readers. The reset has already
	// succeeded, so a close failure here is logged rather than returned.
	if err := oldReader.Close(); err != nil {
		slog.Warn("failed to close old reader pool after reset", "error", err)
	}
	if oldCache != nil {
		oldCache.Close()
	}

	return nil
}

// SetSecureDelete enables or disables secure_delete. It runs through the actor
// so it is ordered against in-flight writes (refactor §2.6).
func (m *Manager) SetSecureDelete(enabled bool) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil || m.actor == nil {
		return ErrWriterDisabled
	}
	val := "OFF"
	if enabled {
		val = "ON"
	}
	sql := fmt.Sprintf("PRAGMA secure_delete = %s", val)

	ctx := m.resolveCtx(nil)
	j := &opJob{
		jobID:  nextJobID(),
		events: m.events,
		exec: func(e execEnv) error {
			if ctx != nil {
				_, err := e.db.ExecContext(ctx, sql)
				return err
			}
			_, err := e.db.Exec(sql)
			return err
		},
	}

	res, err := m.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}

// JobStatus reports an async job's state from the failure queues: "retrying"
// if it is in the retry backlog, "failed" if it reached the dead-letter queue,
// or "unknown" otherwise.
func (m *Manager) JobStatus(jobID JobID) (string, error) {
	if m.retryQueue == nil && m.errorQueue == nil {
		return "", ErrErrorQueueDisabled
	}

	if m.retryQueue != nil {
		if _, found := m.retryQueue.Get(jobID); found {
			return "retrying", nil
		}
	}
	if m.errorQueue != nil {
		if _, found := m.errorQueue.Get(jobID); found {
			return "failed", nil
		}
	}

	return "unknown", nil
}
