// manager_shutdown.go holds the three ways a manager stops (Close,
// CloseContext and Abort) and the steps they share: stop accepting work, flush
// the batcher, run the checkpoint, drain or abandon the queue, then close the
// connections. Work that the drain never ran is recorded from here.

package qwr

import (
	"context"
	"errors"
	"fmt"

	"github.com/jpl-au/qwr/checkpoint"
)

// Close stops the manager and closes every connection. It first waits for the
// queued writes to finish, for at most CloseDeadline (30 seconds by default).
// Any job still queued when that time runs out is recorded in the dead-letter
// queue instead of being run. A job that is already running always runs to
// completion. Close is safe to call more than once; every call after the first
// returns the same result. Close, CloseContext and Abort share one sync.Once,
// so whichever is called first performs the shutdown.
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

// CloseContext stops the manager like Close, but waits for the queue to drain
// only until ctx is cancelled, instead of until CloseDeadline expires. When ctx
// is cancelled, the jobs still queued are recorded in the dead-letter queue. A
// job that is already running still runs to completion. The context bounds the
// wait only; it never interrupts a running job.
func (m *Manager) CloseContext(ctx context.Context) error {
	m.closeOnce.Do(func() {
		m.closeErr = m.doClose(ctx, false)
	})
	return m.closeErr
}

// Abort stops the manager without waiting for the queue to drain. Every queued
// job, and every pending retry, is recorded in the dead-letter queue. A job
// that is already running still runs to completion, because interrupting it
// part way through a statement could leave a partial write. Use Abort when a
// clean drain is not worth waiting for.
func (m *Manager) Abort() error {
	m.closeOnce.Do(func() {
		m.closeErr = m.doClose(nil, true)
	})
	return m.closeErr
}

// runCloseCheckpoint runs the configured WAL checkpoint on the main database
// and then on each attached database. Each checkpoint goes through the actor,
// so it runs after every write that was queued before it. Each checkpoint is
// built by the Checkpoint builder and submitted to the actor directly. The
// public verbs cannot be used here because they refuse work once the closed
// flag is set. The checkpoint job runs without a context, so when the drain
// deadline expires a checkpoint that is still queued is abandoned, but one
// that is already running is never interrupted. The wait for each checkpoint
// is bounded by ctx, which is the drain deadline, because the checkpoint
// queues behind every pending write. Without that bound, a deep or stuck queue
// could hold Close past its deadline before the drain even started. It returns
// every checkpoint error, joined.
func (m *Manager) runCloseCheckpoint(ctx context.Context) error {
	m.attachMu.Lock()
	atts := m.attachments
	m.attachMu.Unlock()

	schemas := []string{""}
	for _, att := range atts {
		schemas = append(schemas, att.alias)
	}

	var errs []error
	for _, schema := range schemas {
		res, err := m.actor.submitWait(ctx, m.Checkpoint(m.checkpoint, schema).job(nil), DispatchSync)
		if err != nil {
			// The wait was abandoned, or the actor refused the job. The
			// remaining checkpoints would get the same answer, so stop here.
			errs = append(errs, err)
			break
		}
		if res.err != nil {
			if schema != "" {
				res.err = fmt.Errorf("checkpoint %s: %w", schema, res.err)
			}
			errs = append(errs, res.err)
		}
	}
	return errors.Join(errs...)
}

// doClose performs the shutdown for Close, CloseContext and Abort. drainCtx
// bounds the wait for the queue to drain, and nil means wait without limit.
// When abort is true the queue is not drained at all.
func (m *Manager) doClose(drainCtx context.Context, abort bool) error {
	var errs []error

	m.events.emit(Event{Type: EventShutdownStarted})

	// Reject new submissions from callers, and stop the failure router from
	// scheduling new retries.
	m.closed.Store(true)

	// Flush the batcher one last time, so the queries in its buffer reach the
	// queue.
	if m.batcher != nil {
		if err := m.batcher.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Run the close-time checkpoint while the actor is still running, so it
	// runs after every queued write. Abort skips it, because an emergency
	// close does not wait for a checkpoint. The wait shares the drain
	// deadline. If the deadline expires, the checkpoint is abandoned along
	// with everything else still queued, and drainAndStop below hands the
	// remainder back for recording.
	if !abort && m.actor != nil && m.checkpoint != checkpoint.None {
		if err := m.runCloseCheckpoint(drainCtx); err != nil {
			errs = append(errs, err)
		}
	}

	if m.actor != nil {
		// Drain the queue, waiting for at most drainCtx, or not at all on
		// abort. Jobs that did not run are recorded in the dead-letter queue.
		remaining := m.actor.drainAndStop(drainCtx, abort)
		if len(remaining) > 0 {
			m.routeAbandoned(remaining)
			m.events.emit(Event{Type: EventShutdownItemsRouted, RoutedCount: len(remaining)})
		}

		// The actor has stopped and will send no more completions. Close its
		// done channel so the router finishes what is left and exits. The
		// actor must stop first and the router second.
		close(m.actor.done)
		m.routerWg.Wait()
	}

	// Record anything still in the batcher's buffer. A query accepted in the
	// instant before the closed flag was set can land in the buffer after the
	// final flush emptied it. Nothing would ever flush it again, so record it
	// here while the failure queues are still open.
	if m.batcher != nil {
		for _, q := range m.batcher.Discard() {
			m.deadLetter(queryJobError(q, ErrManagerClosed, 0))
		}
	}

	// Stop the scheduler after the router, because it records every retry
	// still pending in the dead-letter queue.
	if m.scheduler != nil {
		m.scheduler.stop()
	}

	// Close the failure queues. When a queue has an audit log, this appends
	// every entry it still holds.
	if m.retryQueue != nil {
		if err := m.retryQueue.close(); err != nil {
			errs = append(errs, err)
		}
	}
	if m.errorQueue != nil {
		if err := m.errorQueue.close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Fetch the reader pool and its statement cache together under the lock.
	// Another goroutine may be in the middle of swapping them in
	// ResetReaderPool.
	reader, readCache := m.readerPool()

	// Close the statement caches.
	if readCache != nil {
		readCache.Close()
	}

	if m.writeStmtCache != nil {
		m.writeStmtCache.Close()
	}

	// Close the writer.
	if m.writer != nil {
		if err := m.writer.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Close the reader.
	if reader != nil {
		if err := reader.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if abort {
		m.events.emit(Event{Type: EventShutdownAborted})
	} else {
		m.events.emit(Event{Type: EventShutdownComplete})
	}
	m.events.close()

	return errors.Join(errs...)
}

// routeAbandoned handles every job that was still queued when shutdown ended
// the drain. Each job is resolved with ErrManagerClosed, so a caller blocked in
// Exec or waiting on a Submit handle does not wait forever. Async jobs are also
// recorded in the dead-letter queue. Sync jobs are not, because their caller
// receives the error directly and owns it, which matches how route treats a
// sync failure. None of these jobs ran. Query and batch jobs record their
// statements. A callback transaction has no statements to record and is
// reported only through its handle.
func (m *Manager) routeAbandoned(items []workItem) {
	for _, item := range items {
		// Resolve the caller's handle before recording the failure.
		// AsyncResult.Done promises that the handle resolves before the failure
		// is recorded, so a caller who reads the failure queues the moment Done
		// closes may find nothing yet. Recording first would silently reverse
		// that promise.
		item.resolve(jobResult{id: item.job.id(), err: ErrManagerClosed})

		if item.dispatch == DispatchAsync {
			m.deadLetterAbandoned(item.job)
		}

		// Release the in-flight hold that was taken when the item was queued.
		// The release normally happens in processJob, which an abandoned item
		// never reaches. Without it the in-flight count never returns to zero
		// and WaitForIdle blocks forever.
		m.actor.release()
	}
}
