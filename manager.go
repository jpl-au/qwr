// manager.go holds the Manager itself and its public surface: building queries,
// subscribing to events, waiting for idle, and inspecting or replaying the
// failure queues. Routing, shutdown and connection management live in the
// manager_*.go files beside it.

package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"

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

// resolveCtx makes the context-tier decision for every execution shape. The
// most specific context wins: the per-call one, then the manager-level one. A
// context supplied at either level is used, because handing one to qwr is
// itself the request to run on the context path. UseContexts only decides what
// happens when none was supplied at all, taking the context path with a
// background context so the shape's timeout still applies. A nil return selects
// the bare path.
//
// Keeping the two settings independent is deliberate: supplying a context and
// enabling the option answer different questions, so no order of builder calls
// can produce a state that has to be arbitrated.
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
	if m.ctx != nil {
		return m.ctx
	}
	if m.options.UseContexts {
		return context.Background()
	}
	return nil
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
