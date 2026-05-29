package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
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
	serialiser     *WriteSerialiser
	batcher        *BatchCollector
	retryQueue     *ErrorQueue      // retriable async failures (retry backlog)
	errorQueue     *ErrorQueue      // terminal async failures (dead-letter)
	retryConfig    RetryQueueConfig // governs auto-retry of the retry backlog
	events         *EventBus
	options        Options
	ctx            context.Context // User-facing context (can be nil)
	internalCtx    context.Context // Private batcher context, never the user's ctx (never nil)
	readerProfile  *profile.Profile
	writerProfile  *profile.Profile
	readStmtCache  *StmtCache
	writeStmtCache *StmtCache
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

	// Shutdown coordination
	closed      atomic.Bool    // fast check for retry callbacks and submissions
	closeOnce   sync.Once      // ensures Close() runs exactly once
	closeErr    error          // cached result from first Close()
	retryMu     sync.Mutex     // protects retryTimers slice
	retryTimers []*time.Timer  // pending retry timers for cancellation on Close()
	retryWg     sync.WaitGroup // tracks in-flight retry callbacks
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
	qb := GetQueryBuilder()
	qb.manager = m
	qb.query.SQL = sql
	qb.query.prepared = m.options.UsePreparedStatements
	qb.useContexts = m.options.UseContexts

	// Ensure Args slice has enough capacity
	if cap(qb.query.Args) < len(args) {
		qb.query.Args = make([]any, len(args))
	} else {
		qb.query.Args = qb.query.Args[:len(args)]
	}
	copy(qb.query.Args, args)

	return qb
}

// Batch adds a job to be executed as part of a batch
func (m *Manager) Batch(job Job) error {
	if m.writer == nil || m.serialiser == nil || m.batcher == nil {
		return ErrWriterDisabled
	}

	return m.batcher.Add(job)
}

// handleJobFailed records a failed async query and, when auto-retry is enabled,
// schedules its resubmission. Retriable failures go to the retry backlog;
// terminal failures (non-retriable, or retries exhausted) go to the dead-letter
// queue. Capturing is independent of retry. Registered as an internal
// subscriber for EventJobFailed.
func (m *Manager) handleJobFailed(e Event) {
	// Only query jobs are captured here; batch and transaction jobs carry
	// multiple statements and are not resubmitted automatically.
	if e.JobType != JobTypeQuery {
		return
	}

	// Only async submissions are captured. Sync (Execute) and direct (Write)
	// failures are returned to the caller, who owns handling them.
	if e.Dispatch != DispatchAsync {
		return
	}

	qwrErr := ClassifyError(e.Err, "async_query")
	jobErr := JobError{
		Query:     Query{SQL: e.SQL, id: e.JobID, async: true, retries: e.Attempt},
		err:       e.Err,
		timestamp: time.Now(),
		duration:  e.ExecTime,
		errType:   qwrErr,
	}

	// Terminal failures go straight to the dead-letter queue.
	if !qwrErr.IsRetriable() {
		m.deadLetter(jobErr)
		return
	}

	// Retriable: capture in the retry backlog so it is inspectable and can be
	// retried, automatically below or manually via RetryJob.
	if m.retryQueue != nil {
		m.retryQueue.Store(jobErr)
	}

	// Auto-retry is opt-in. Without it, capture is all we do.
	if !m.retryConfig.AutoRetry {
		return
	}

	// Retries exhausted: move from the retry backlog to the dead-letter queue.
	if jobErr.Query.retries >= m.retryConfig.MaxRetries {
		if m.retryQueue != nil {
			m.retryQueue.Remove(jobErr.Query.ID())
		}
		m.deadLetter(jobErr)
		m.events.Emit(Event{Type: EventRetryExhausted, JobID: e.JobID, Err: e.Err, Attempt: jobErr.Query.retries})
		return
	}

	jobErr.CalculateNextRetry(m.retryConfig.BaseDelay)
	m.events.Emit(Event{Type: EventRetryScheduled, JobID: e.JobID, Attempt: jobErr.Query.retries + 1, NextRetry: jobErr.nextRetryAt})

	// Schedule retry at the calculated time.
	delay := max(time.Until(jobErr.nextRetryAt), 0)

	// Don't schedule if shutdown has begun.
	if m.closed.Load() {
		return
	}

	m.retryWg.Add(1)
	timer := time.AfterFunc(delay, func() {
		defer m.retryWg.Done()

		// Bail out if shutdown has begun.
		if m.closed.Load() {
			return
		}

		m.events.Emit(Event{Type: EventRetryStarted, JobID: e.JobID, Attempt: jobErr.Query.retries + 1})

		retryQuery := jobErr.CreateRetryQuery()
		retryQuery.async = true

		ctx, cancel := context.WithTimeout(context.Background(), m.options.RetrySubmitTimeout)
		_, err := m.serialiser.SubmitNoWait(ctx, NewQueryJob(retryQuery))
		cancel()

		if err != nil {
			if retryQuery.retries >= m.retryConfig.MaxRetries {
				if m.retryQueue != nil {
					m.retryQueue.Remove(jobErr.Query.ID())
				}
				m.deadLetter(jobErr)
				m.events.Emit(Event{Type: EventRetryExhausted, JobID: e.JobID, Err: e.Err, Attempt: retryQuery.retries})
			} else {
				m.events.Emit(Event{Type: EventRetrySubmitFailed, JobID: e.JobID, Err: err})
				slog.Warn("failed to submit background retry",
					"job_id", e.JobID,
					"error", err,
					"attempt", retryQuery.retries)
			}
		} else {
			if m.retryQueue != nil {
				m.retryQueue.Remove(jobErr.Query.ID())
			}
		}
	})

	m.retryMu.Lock()
	m.retryTimers = append(m.retryTimers, timer)
	m.retryMu.Unlock()
}

// deadLetter records a terminal async failure in the dead-letter queue. When
// that queue is disabled the failure has already surfaced via EventJobFailed,
// so nothing more is done.
func (m *Manager) deadLetter(jobErr JobError) {
	if m.errorQueue != nil {
		m.errorQueue.Store(jobErr)
	}
}

// cancelRetryTimers stops all pending retry timers and waits for any
// in-flight retry callbacks to complete. Must be called before closing
// the serialiser, error queue, or event bus.
func (m *Manager) cancelRetryTimers() {
	m.closed.Store(true)

	m.retryMu.Lock()
	for _, t := range m.retryTimers {
		// Stop reports true when it cancels a timer before its callback runs.
		// That callback owns the matching retryWg.Done, so balance it here;
		// otherwise retryWg.Wait below would block forever on a pending retry.
		if t.Stop() {
			m.retryWg.Done()
		}
	}
	m.retryTimers = nil
	m.retryMu.Unlock()

	m.retryWg.Wait()
}

// Close closes all database connections and stops the worker pool.
// Safe to call multiple times - subsequent calls return the same result.
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		m.closeErr = m.doClose()
	})
	return m.closeErr
}

func (m *Manager) doClose() error {
	var errs []error

	m.events.Emit(Event{Type: EventManagerClosing})

	// Cancel pending retries before stopping dependent components
	m.cancelRetryTimers()

	// Stop batch collector
	if m.batcher != nil {
		if err := m.batcher.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Stop worker pool
	if m.serialiser != nil {
		if err := m.serialiser.Stop(); err != nil {
			errs = append(errs, err)
		}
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

	// Run WAL checkpoint if configured (before closing writer)
	if m.checkpoint != checkpoint.None && m.writer != nil {
		// Checkpoint main database
		m.events.Emit(Event{Type: EventCheckpointStarted, CheckpointMode: string(m.checkpoint)})
		if _, err := m.writer.Exec(fmt.Sprintf("PRAGMA wal_checkpoint(%s)", m.checkpoint)); err != nil {
			m.events.Emit(Event{Type: EventCheckpointFailed, CheckpointMode: string(m.checkpoint), Err: err})
			errs = append(errs, err)
		} else {
			m.events.Emit(Event{Type: EventCheckpointCompleted, CheckpointMode: string(m.checkpoint)})
		}

		// Checkpoint each attached database
		m.attachMu.Lock()
		atts := m.attachments
		m.attachMu.Unlock()
		for _, att := range atts {
			stmt := fmt.Sprintf("PRAGMA %s.wal_checkpoint(%s)", att.alias, m.checkpoint)
			if _, err := m.writer.Exec(stmt); err != nil {
				errs = append(errs, fmt.Errorf("checkpoint %s: %w", att.alias, err))
			}
		}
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

	m.events.Emit(Event{Type: EventManagerClosed})
	m.events.Close()

	return errors.Join(errs...)
}

// WaitForIdle blocks until no work is queued, executing, or pending in the
// auto-batcher, or until ctx is cancelled. It is event-driven: each job
// completion that returns the in-flight count to zero wakes every waiter, so
// there is no polling. Work submitted concurrently with WaitForIdle is raced by
// definition and may or may not be observed.
func (m *Manager) WaitForIdle(ctx context.Context) error {
	if m.serialiser == nil {
		return nil
	}

	for {
		// Capture the wakeup channel before checking idleness so a completion
		// racing the check cannot be lost: if it fires between here and the
		// select, the captured channel is already closed.
		signal := m.serialiser.idleSignal()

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
// batcher's pending count first, under the batcher's mutex, then the serialiser's
// in-flight count. That order matters: a flush clears the batcher and bumps the
// in-flight count under the same mutex, so checking the batcher first guarantees
// a waiter never sees both as zero across the handoff.
func (m *Manager) isIdle() bool {
	if m.batcher != nil {
		m.batcher.mutex.Lock()
		pending := len(m.batcher.queries)
		m.batcher.mutex.Unlock()
		if pending > 0 {
			return false
		}
	}
	return m.serialiser.inFlight.Load() == 0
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
func (m *Manager) RetryByID(jobID int64) (JobError, bool) {
	if m.retryQueue == nil {
		return JobError{}, false
	}
	return m.retryQueue.Get(jobID)
}

// ErrorByID retrieves a specific entry from the dead-letter queue.
func (m *Manager) ErrorByID(jobID int64) (JobError, bool) {
	if m.errorQueue == nil {
		return JobError{}, false
	}
	return m.errorQueue.Get(jobID)
}

// RemoveError removes a specific error from the queue
func (m *Manager) RemoveError(jobID int64) bool {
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
func (m *Manager) RetryJob(jobID int64) error {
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

	retryQuery := jobError.CreateRetryQuery()
	retryQuery.async = true

	ctx, cancel := context.WithTimeout(context.Background(), m.options.RetrySubmitTimeout)
	defer cancel()

	_, err := m.serialiser.SubmitNoWait(ctx, NewQueryJob(retryQuery))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrRetrySubmissionFailed, err)
	}

	// Remove from the retry backlog since we successfully resubmitted.
	m.retryQueue.Remove(jobID)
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

// RunVacuum performs a VACUUM operation on the main database or an
// attached database if a schema name is provided.
func (m *Manager) RunVacuum(schema ...string) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil {
		return ErrWriterDisabled
	}
	stmt := "VACUUM"
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			return err
		}
		stmt = fmt.Sprintf("VACUUM %s", schema[0])
	}
	m.events.Emit(Event{Type: EventVacuumStarted})
	_, err := m.writer.Exec(stmt)
	if err != nil {
		m.events.Emit(Event{Type: EventVacuumFailed, Err: err})
	} else {
		m.events.Emit(Event{Type: EventVacuumCompleted})
	}
	return err
}

// RunIncrementalVacuum performs incremental vacuum on the main database
// or an attached database if a schema name is provided.
func (m *Manager) RunIncrementalVacuum(pages int, schema ...string) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil {
		return ErrWriterDisabled
	}
	if pages < 0 {
		return fmt.Errorf("invalid pages value: must be non-negative, got %d", pages)
	}
	prefix := "PRAGMA"
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			return err
		}
		prefix = fmt.Sprintf("PRAGMA %s.", schema[0])
	}
	m.events.Emit(Event{Type: EventVacuumStarted})
	_, err := m.writer.Exec(fmt.Sprintf("%sincremental_vacuum(%d)", prefix, pages))
	if err != nil {
		m.events.Emit(Event{Type: EventVacuumFailed, Err: err})
	} else {
		m.events.Emit(Event{Type: EventVacuumCompleted})
	}
	return err
}

// RunCheckpoint triggers a WAL checkpoint on the main database or an
// attached database if a schema name is provided.
func (m *Manager) RunCheckpoint(mode checkpoint.Mode, schema ...string) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil {
		return ErrWriterDisabled
	}
	if mode == checkpoint.None {
		return nil
	}
	if !mode.Valid() {
		return fmt.Errorf("%w: %q", checkpoint.ErrInvalidMode, mode)
	}
	prefix := "PRAGMA"
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			return err
		}
		prefix = fmt.Sprintf("PRAGMA %s.", schema[0])
	}
	m.events.Emit(Event{Type: EventCheckpointStarted, CheckpointMode: string(mode)})
	_, err := m.writer.Exec(fmt.Sprintf("%swal_checkpoint(%s)", prefix, mode))
	if err != nil {
		m.events.Emit(Event{Type: EventCheckpointFailed, CheckpointMode: string(mode), Err: err})
	} else {
		m.events.Emit(Event{Type: EventCheckpointCompleted, CheckpointMode: string(mode)})
	}
	return err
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

	// Check for duplicate alias across existing attachments
	for _, existing := range m.attachments {
		if existing.alias == alias {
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

// attachOnWriter runs ATTACH + per-schema PRAGMAs on a single raw connection,
// preventing the write worker from interleaving between statements.
func (m *Manager) attachOnWriter(att attachment) error {
	conn, err := m.writer.Conn(context.Background())
	if err != nil {
		return fmt.Errorf("failed to acquire writer connection for attach: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(context.Background(), att.attachSQL, att.path); err != nil {
		return fmt.Errorf("failed to attach %q on writer: %w", att.alias, err)
	}

	for _, stmt := range att.schemaStatements {
		if _, err := conn.ExecContext(context.Background(), stmt); err != nil {
			// Rollback the ATTACH to avoid a phantom attachment
			conn.ExecContext(context.Background(), fmt.Sprintf("DETACH DATABASE %s", att.alias)) //nolint:errcheck
			return fmt.Errorf("failed to apply pragma for %q on writer: %w", att.alias, err)
		}
	}

	return nil
}

// readerPool returns the current reader pool and its statement cache as a
// consistent pair. ResetReaderPool can swap both at runtime, so callers must
// fetch them together under readerMu rather than reading the fields directly.
func (m *Manager) readerPool() (*sql.DB, *StmtCache) {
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

	newCache, err := NewStmtCache(m.events, m.options)
	if err != nil {
		return errors.Join(fmt.Errorf("failed to create reader statement cache: %w", err), newReader.Close())
	}

	// Swap under the lock so concurrent reads observe a consistent pair.
	m.readerMu.Lock()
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

// SetSecureDelete enables or disables secure_delete
func (m *Manager) SetSecureDelete(enabled bool) error {
	if m.writer == nil {
		return ErrWriterDisabled
	}
	val := "OFF"
	if enabled {
		val = "ON"
	}
	_, err := m.writer.Exec(fmt.Sprintf("PRAGMA secure_delete = %s", val))
	return err
}

// JobStatus reports an async job's state from the failure queues: "retrying"
// if it is in the retry backlog, "failed" if it reached the dead-letter queue,
// or "unknown" otherwise.
func (m *Manager) JobStatus(jobID int64) (string, error) {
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
