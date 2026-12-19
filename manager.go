// manager.go holds the Manager type and the methods that callers use directly:
// building queries, subscribing to events, waiting for the queue to empty, and
// inspecting or replaying the failure queues. Failure routing, shutdown, and
// connection management are in the other manager_*.go files.

package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
	_ "modernc.org/sqlite"
)

// Manager owns the reader pool, the single writer connection, and the worker
// that runs writes one at a time. Create one with New or NewSQL and close it
// with Close.
type Manager struct {
	reader         *sql.DB
	writer         *sql.DB
	actor          *actor
	batcher        *batchCollector
	retryQueue     *errorQueue      // async failures that can be retried (the retry backlog)
	errorQueue     *errorQueue      // async failures that will not be retried (the dead-letter queue)
	retryConfig    RetryQueueConfig // controls automatic retry of the retry backlog
	events         *eventBus
	options        Options
	ctx            context.Context // the context given to WithContext; nil when none was given
	internalCtx    context.Context // the batcher's own context; never the caller's, and never nil
	readerProfile  *profile.Profile
	writerProfile  *profile.Profile
	readStmtCache  *stmtCache
	writeStmtCache *stmtCache
	path           string          // database path; a relative attachment path is resolved against its directory
	checkpoint     checkpoint.Mode // the WAL checkpoint to run during Close

	// Attached databases.
	attachMu        sync.Mutex   // guards attachments
	attachments     []attachment // every database attached so far; the close-time checkpoint runs on each
	readerConnector *connInit    // opens reader connections and attaches the databases on each; nil with NewSQL
	writerConnector *connInit    // opens writer connections and attaches the databases on each; nil with NewSQL
	isSQL           bool         // true when the manager was created with NewSQL

	// readerMu guards reader and readStmtCache. ResetReaderPool replaces both
	// at runtime. A read takes the read lock to fetch the pair, and the swap
	// takes the write lock.
	readerMu sync.RWMutex

	// Failure routing.
	scheduler *scheduler     // resubmits retryable failures when they come due; nil unless auto-retry is on
	routerWg  sync.WaitGroup // waits for the failure-routing goroutine to exit

	// Shutdown.
	closed    atomic.Bool // set when Close begins; every entry point checks it before accepting work
	closeOnce sync.Once   // runs the shutdown once, whichever of Close, CloseContext or Abort is called first
	closeErr  error       // the result of that first shutdown, returned by every later call
}

// Database returns the file name of the database without its directory. It
// returns an empty string for a manager created with NewSQL, which has no path.
func (m *Manager) Database() string {
	if m.path == "" {
		return ""
	}
	return filepath.Base(m.path)
}

// Subscribe registers a handler that receives every event. It returns a
// subscription ID that Unsubscribe accepts.
func (m *Manager) Subscribe(handler EventHandler) uint64 {
	return m.events.subscribe(handler)
}

// SubscribeFiltered registers a handler that receives only the events for
// which filter returns true. It returns a subscription ID that Unsubscribe
// accepts.
func (m *Manager) SubscribeFiltered(handler EventHandler, filter EventFilter) uint64 {
	return m.events.subscribeFiltered(handler, filter)
}

// Unsubscribe removes the handler registered under id.
func (m *Manager) Unsubscribe(id uint64) {
	m.events.unsubscribe(id)
}

// Query starts building a query from the SQL text and its arguments. Finish it
// with one of the verbs on QueryBuilder, such as Exec or Read. The builder
// comes from a pool and the verb returns it to the pool, so do not use the
// builder after the verb returns.
func (m *Manager) Query(sql string, args ...any) *QueryBuilder {
	qb := getQueryBuilder()
	qb.manager = m
	qb.query.SQL = sql
	qb.query.prepared = m.options.UsePreparedStatements

	// Reuse the pooled argument slice when it is large enough. Otherwise
	// allocate a new one.
	if cap(qb.query.Args) < len(args) {
		qb.query.Args = make([]any, len(args))
	} else {
		qb.query.Args = qb.query.Args[:len(args)]
	}
	copy(qb.query.Args, args)

	return qb
}

// resolveCtx decides whether a piece of work runs on the context path or the
// bare path, and which context it runs with. Every execution shape (queries,
// transactions, read transactions, maintenance operations and backups) calls
// it, so the decision is made in one place.
//
// The most specific context wins. A context given for this call is used
// first. Otherwise the manager-level context from WithContext is used. If
// neither was given, the UseContexts option decides: when it is on, the work
// runs on the context path with a background context, so the shape's timeout
// still applies. When it is off, resolveCtx returns nil and the work runs on
// the bare path.
//
// Giving a context and setting UseContexts answer two different questions.
// Giving a context is itself the request to run on the context path.
// UseContexts only says what to do when no context was given. Because the two
// settings never overlap, the order the builder methods are called in does not
// matter.
//
// The context path grants cancellation, not a deadline. Each shape chooses its
// own deadline: JobTimeout for a query, TransactionTimeout for a transaction,
// and no deadline at all for a VACUUM, a checkpoint or a backup. Those
// operations take as long as the database needs, and a timeout the caller
// never chose must not cut them off part way. So turning on UseContexts
// changes nothing that a caller can observe for them.
//
// This decision used to be copied into five places. The copies drifted, and
// ReadTransaction ended up running with no timeout while every other shape
// honoured the option. That is why every shape now calls this one function.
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

// checkWriter reports whether the writer can accept work. It returns
// ErrManagerClosed once Close has begun, and ErrWriterDisabled when the manager
// was built without a writer. Every write verb calls it first, so all of them
// give the same answer for the same state. The closed check comes first
// because once the manager is closed, how it was configured no longer matters
// to the caller.
func (m *Manager) checkWriter() error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil || m.actor == nil {
		return ErrWriterDisabled
	}
	return nil
}

// emitDirectWrite emits EventDirectWriteCompleted or EventDirectWriteFailed
// for a direct (non-queued) write operation.
func (m *Manager) emitDirectWrite(jobID JobID, sqlText string, execTime time.Duration, sqlResult sql.Result, err error) {
	ev := Event{
		Type:     EventDirectWriteCompleted,
		JobID:    jobID,
		Dispatch: DispatchDirect,
		SQL:      sqlText,
		ExecTime: execTime,
		Result:   sqlResult,
	}
	if err != nil {
		ev.Type = EventDirectWriteFailed
		ev.Result = nil
		ev.Err = err
	}
	m.events.emit(ev)
}

// checkReader reports whether reads can run. It returns ErrManagerClosed once
// Close has begun, and ErrReaderDisabled when the manager was built without a
// reader pool. On success it returns the reader pool and its statement cache,
// fetched together under readerMu so that ResetReaderPool cannot swap one of
// them out between the two reads. Every read verb calls it first, so all of
// them give the same answer for the same state.
func (m *Manager) checkReader() (*sql.DB, *stmtCache, error) {
	if m.closed.Load() {
		return nil, nil, ErrManagerClosed
	}
	reader, cache := m.readerPool()
	if reader == nil {
		return nil, nil, ErrReaderDisabled
	}
	return reader, cache, nil
}

// WaitForIdle blocks until no write work is queued, running, or waiting in the
// batcher, or until ctx is cancelled, in which case it returns ctx.Err(). It
// does not poll: each time the count of unfinished jobs drops to zero, every
// waiter is woken. Work submitted while WaitForIdle is running may or may not
// be counted, because the two are racing each other.
func (m *Manager) WaitForIdle(ctx context.Context) error {
	if m.actor == nil {
		return nil
	}

	for {
		// Take the wake-up channel before checking whether the manager is
		// idle. If a job finishes between the check and the select below, the
		// channel taken here has already been closed, so the completion is
		// not missed.
		signal := m.actor.idleSignal()

		if m.isIdle() {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-signal:
			// The count reached zero. Check again in case new work arrived.
		}
	}
}

// isIdle reports whether there is no unfinished write work. It checks the
// batcher's pending count first and the actor's in-flight count second. The
// order matters. When the batcher hands a batch to the actor, takeBatch
// empties the buffer and takes an in-flight hold under the same mutex that
// pending reads. Checking the batcher first therefore guarantees that a waiter
// never sees both counts as zero while a batch is in the middle of that
// handoff.
func (m *Manager) isIdle() bool {
	if m.batcher != nil && m.batcher.pending() > 0 {
		return false
	}
	return m.actor.inFlight.Load() == 0
}

// ReaderProfile returns the profile the reader pool was opened with.
func (m *Manager) ReaderProfile() *profile.Profile {
	return m.readerProfile
}

// WriterProfile returns the profile the writer was opened with.
func (m *Manager) WriterProfile() *profile.Profile {
	return m.writerProfile
}

// Errors returns every entry in the dead-letter queue: async failures that
// cannot be retried, or whose retries have run out. It returns nil when the
// dead-letter queue is disabled.
func (m *Manager) Errors() []JobError {
	if m.errorQueue == nil {
		return nil
	}
	return m.errorQueue.all()
}

// Retryable returns every entry in the retry backlog: async failures that can
// be retried, either automatically or by calling RetryJob. It returns nil when
// the retry backlog is disabled.
func (m *Manager) Retryable() []JobError {
	if m.retryQueue == nil {
		return nil
	}
	return m.retryQueue.all()
}

// RetryByID returns the retry backlog entry for jobID, and whether one exists.
func (m *Manager) RetryByID(jobID JobID) (JobError, bool) {
	if m.retryQueue == nil {
		return JobError{}, false
	}
	return m.retryQueue.get(jobID)
}

// ErrorByID returns the dead-letter queue entry for jobID, and whether one
// exists.
func (m *Manager) ErrorByID(jobID JobID) (JobError, bool) {
	if m.errorQueue == nil {
		return JobError{}, false
	}
	return m.errorQueue.get(jobID)
}

// RemoveError removes the dead-letter queue entry for jobID. It reports
// whether an entry was removed.
func (m *Manager) RemoveError(jobID JobID) bool {
	if m.errorQueue == nil {
		return false
	}
	return m.errorQueue.remove(jobID)
}

// ClearErrors removes every entry from the dead-letter queue.
func (m *Manager) ClearErrors() {
	if m.errorQueue != nil {
		m.errorQueue.clear()
	}
}

// ClearRetryable removes every entry from the retry backlog.
func (m *Manager) ClearRetryable() {
	if m.retryQueue != nil {
		m.retryQueue.clear()
	}
}

// RetryJob resubmits the failed job with the given ID from the retry backlog.
// It returns ErrManagerClosed after Close, ErrErrorQueueDisabled when the retry
// backlog is disabled, ErrJobNotFound when no entry exists for the ID, and
// ErrRetrySubmissionFailed when the job could not be placed on the queue.
//
// Removing the backlog entry is how the job is claimed. A manual retry and the
// automatic scheduler can both try to claim the same entry, and only one of
// them succeeds, so the job can never run twice. A transaction entry is
// resubmitted as one whole transaction, so it stays atomic. The job is rebuilt
// on the same path it failed on, exactly as the scheduler's automatic retries
// are: an entry from the context path becomes a context job with the timeout
// the caller chose, but with a fresh background context instead of the
// original request's context, and an entry from the bare path becomes a bare
// job.
func (m *Manager) RetryJob(jobID JobID) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.retryQueue == nil {
		return ErrErrorQueueDisabled
	}

	jobError, found := m.retryQueue.get(jobID)
	if !found {
		return ErrJobNotFound
	}

	// Claim the entry by removing it before submitting. If another caller
	// removed it first, that caller owns the resubmission and this one reports
	// the job as not found.
	if !m.retryQueue.remove(jobID) {
		return ErrJobNotFound
	}

	// A transaction entry is rebuilt as one declarative transaction with every
	// statement in it. Any other entry is rebuilt as a single query. Both are
	// rebuilt on the path they failed on, which ctxTier records. A context job
	// gets a fresh background context rather than the original request's
	// context, for the same reason a scheduled retry does: the original request
	// is usually finished by now, and a cancelled context would fail the retry
	// before it ran.
	var j job
	if jobError.JobType == JobTypeTransaction {
		queries := make([]query, len(jobError.Statements))
		for i, s := range jobError.Statements {
			// Copy the arguments. The caller may still hold this JobError, and
			// it must not share memory with the job now on the queue.
			queries[i] = query{SQL: s.SQL, Args: copyArgs(s.Args)}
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
		q := jobError.createRetryQuery()
		if jobError.ctxTier {
			timeout := jobError.ctxTimeout
			if timeout <= 0 {
				timeout = m.options.JobTimeout
			}
			j = ctxQuery{query: q, ctx: context.Background(), timeout: timeout}
		} else {
			j = bareQuery{query: q}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.options.QueueSubmitTimeout)
	defer cancel()

	if _, err := m.actor.submit(ctx, j, DispatchAsync); err != nil {
		// Put the entry back, so the failure can still be inspected and retried
		// later.
		m.retryQueue.store(jobError)
		return fmt.Errorf("%w: %w", ErrRetrySubmissionFailed, err)
	}
	return nil
}

// JobStatus identifies where an async job's failure is recorded.
type JobStatus string

const (
	// JobStatusRetrying means the job is in the retry backlog awaiting retry.
	JobStatusRetrying JobStatus = "retrying"
	// JobStatusFailed means the job is in the dead-letter queue.
	JobStatusFailed JobStatus = "failed"
	// JobStatusUnknown means the job is not recorded in either failure queue
	// (it succeeded, is still in flight, or its queue is disabled).
	JobStatusUnknown JobStatus = "unknown"
)

// JobStatus reports where an async job's failure is recorded:
// JobStatusRetrying when it is in the retry backlog, JobStatusFailed when it
// is in the dead-letter queue, and JobStatusUnknown when it is in neither. It
// returns ErrErrorQueueDisabled when both queues are disabled.
func (m *Manager) JobStatus(jobID JobID) (JobStatus, error) {
	if m.retryQueue == nil && m.errorQueue == nil {
		return "", ErrErrorQueueDisabled
	}

	if m.retryQueue != nil {
		if _, found := m.retryQueue.get(jobID); found {
			return JobStatusRetrying, nil
		}
	}
	if m.errorQueue != nil {
		if _, found := m.errorQueue.get(jobID); found {
			return JobStatusFailed, nil
		}
	}

	return JobStatusUnknown, nil
}
