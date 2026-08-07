// manager_shutdown.go holds the three ways a manager stops - Close,
// CloseContext and Abort - and the ordering they share: stop accepting work,
// flush the batcher, checkpoint, drain or abandon the queue, then close the
// resources. Work the drain never ran is routed from here.

package qwr

import (
	"context"
	"errors"
	"fmt"

	"github.com/jpl-au/qwr/checkpoint"
)

// Close drains the actor's queue and closes all connections. The drain is
// bounded by the configured CloseDeadline (default 30s); jobs still queued when
// it expires are routed to the dead-letter queue rather than run. A job already
// executing always runs to completion. Safe to call multiple times - subsequent
// calls return the same result. Close, CloseContext, and Abort share one
// sync.Once: whichever is called first drives the shutdown.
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
	// so it is ordered after every queued write. Abort skips it:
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
		// that did not run route to the dead-letter queue.
		remaining := m.actor.drainAndStop(drainCtx, abort)
		if len(remaining) > 0 {
			m.routeAbandoned(remaining)
			m.events.Emit(Event{Type: EventShutdownItemsRouted, RoutedCount: len(remaining)})
		}

		// The actor has stopped sending; close its done channel so the router
		// drains the remainder and exits (actor first, router second).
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
	// heap entries to the DLQ.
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
		// Resolve the caller's handle first. AsyncResult.Done documents that
		// resolution precedes routing, so a handle that has resolved may still
		// find nothing in the failure queues for a moment; recording first would
		// quietly reverse that.
		item.resolve(jobResult{id: item.job.id(), err: ErrManagerClosed})

		if item.dispatch == DispatchAsync {
			m.deadLetterAbandoned(item.job)
		}

		// Balance the acquire taken when the item was enqueued; the release
		// normally happens in processJob, which abandoned items never reach.
		// Without it inFlight never returns to zero and WaitForIdle hangs.
		m.actor.release()
	}
}
