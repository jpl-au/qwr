package qwr

import (
	"context"
	"fmt"

	"github.com/jpl-au/qwr/checkpoint"
)

// maintenanceOp is the fluent builder for a one-shot writer maintenance
// operation: Vacuum, IncrementalVacuum, or Checkpoint. The terminal verbs run
// it through the actor so it is ordered against other queued writes (refactor
// §2.6). Supply a per-call context with WithContext to make a long-running
// operation cancellable.
//
//	err     := db.Vacuum().Exec()                  // queued, blocks
//	id, err := db.Vacuum().Async()                 // queued, fire-and-forget
//	err     := db.Checkpoint(mode).WithContext(ctx).Exec()
type maintenanceOp struct {
	manager   *Manager
	sql       string
	started   *Event
	completed *Event
	failed    *Event
	ctx       context.Context
	noop      bool  // Checkpoint(None) is a no-op
	buildErr  error // validation error captured at build time
}

// Vacuum builds a VACUUM of the main database, or of an attached database when
// a schema name is given.
func (m *Manager) Vacuum(schema ...string) *maintenanceOp {
	op := &maintenanceOp{
		manager:   m,
		started:   &Event{Type: EventVacuumStarted},
		completed: &Event{Type: EventVacuumCompleted},
		failed:    &Event{Type: EventVacuumFailed},
		sql:       "VACUUM",
	}
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			op.buildErr = err
			return op
		}
		op.sql = fmt.Sprintf("VACUUM %s", schema[0])
	}
	return op
}

// IncrementalVacuum builds an incremental vacuum that releases up to pages
// freelist pages from the main database, or from an attached database when a
// schema name is given.
func (m *Manager) IncrementalVacuum(pages int, schema ...string) *maintenanceOp {
	op := &maintenanceOp{
		manager:   m,
		started:   &Event{Type: EventVacuumStarted},
		completed: &Event{Type: EventVacuumCompleted},
		failed:    &Event{Type: EventVacuumFailed},
	}
	if pages < 0 {
		op.buildErr = fmt.Errorf("invalid pages value: must be non-negative, got %d", pages)
		return op
	}
	prefix := "PRAGMA "
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			op.buildErr = err
			return op
		}
		prefix = fmt.Sprintf("PRAGMA %s.", schema[0])
	}
	op.sql = fmt.Sprintf("%sincremental_vacuum(%d)", prefix, pages)
	return op
}

// Checkpoint builds a WAL checkpoint of the main database in the given mode, or
// of an attached database when a schema name is given. checkpoint.None is a
// no-op terminal verb.
func (m *Manager) Checkpoint(mode checkpoint.Mode, schema ...string) *maintenanceOp {
	op := &maintenanceOp{
		manager:   m,
		started:   &Event{Type: EventCheckpointStarted, CheckpointMode: string(mode)},
		completed: &Event{Type: EventCheckpointCompleted, CheckpointMode: string(mode)},
		failed:    &Event{Type: EventCheckpointFailed, CheckpointMode: string(mode)},
	}
	// Validate the schema before the checkpoint.None short-circuit: a typo'd
	// schema must surface as an error under every mode, not silently succeed
	// because the configured mode happens to be the no-op.
	prefix := "PRAGMA "
	if len(schema) > 0 && schema[0] != "" {
		if err := validSchema(schema[0]); err != nil {
			op.buildErr = err
			return op
		}
		prefix = fmt.Sprintf("PRAGMA %s.", schema[0])
	}
	if mode == checkpoint.None {
		op.noop = true
		return op
	}
	if !mode.Valid() {
		op.buildErr = fmt.Errorf("%w: %q", checkpoint.ErrInvalidMode, mode)
		return op
	}
	op.sql = fmt.Sprintf("%swal_checkpoint(%s)", prefix, mode)
	return op
}

// WithContext supplies a per-call context. A long-running maintenance operation
// is cancelled when the context is cancelled (the operations are all safe to
// interrupt mid-flight; see refactor §2.6).
func (op *maintenanceOp) WithContext(ctx context.Context) *maintenanceOp {
	op.ctx = ctx
	return op
}

// Exec queues the operation and blocks until it completes.
func (op *maintenanceOp) Exec() error {
	if err := op.precheck(); err != nil {
		return err
	}
	if op.noop {
		return nil
	}
	ctx := op.effectiveCtx()
	res, err := op.manager.actor.submitWait(ctx, op.job(ctx), DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}

// Async queues the operation and returns its job ID without waiting. Failure
// surfaces through the operation's event family (EventVacuumFailed /
// EventCheckpointFailed).
func (op *maintenanceOp) Async() (JobID, error) {
	if err := op.precheck(); err != nil {
		return "", err
	}
	if op.noop {
		return "", nil
	}
	ctx := op.effectiveCtx()
	return op.manager.actor.submit(ctx, op.job(ctx), DispatchAsync)
}

// Submit queues the operation and returns a handle to observe its outcome
// (refactor §2.2).
func (op *maintenanceOp) Submit() *AsyncResult[*OpResult] {
	if err := op.precheck(); err != nil {
		return newAsyncResult[*OpResult](resolvedResult(jobResult{err: err}))
	}
	if op.noop {
		return newAsyncResult[*OpResult](resolvedResult(jobResult{value: &OpResult{}}))
	}
	ctx := op.effectiveCtx()
	// Operations carry no statements to replay, so a submit-step failure lives
	// on the handle alone; the handle is the only consumer of an op's outcome.
	sink, _ := op.manager.actor.submitHandle(ctx, op.job(ctx), DispatchAsync)
	return newAsyncResult[*OpResult](sink)
}

// precheck validates build-time state and the manager's readiness.
func (op *maintenanceOp) precheck() error {
	if op.buildErr != nil {
		return op.buildErr
	}
	if op.manager.closed.Load() {
		return ErrManagerClosed
	}
	if op.manager.writer == nil || op.manager.actor == nil {
		return ErrWriterDisabled
	}
	return nil
}

// effectiveCtx resolves the operation context. A non-nil result makes the
// operation cancellable but imposes no deadline of its own: a VACUUM or
// checkpoint is a one-shot whose duration depends on the database, so bounding
// it by a query timeout the caller never chose would abort useful work.
func (op *maintenanceOp) effectiveCtx() context.Context {
	return op.manager.resolveCtx(op.ctx)
}

// job builds the actor job. A non-nil ctx runs the statement with ExecContext
// so the operation is cancellable; otherwise it runs bare.
func (op *maintenanceOp) job(ctx context.Context) *opJob {
	sql := op.sql
	return &opJob{
		jobID:     nextJobID(),
		events:    op.manager.events,
		started:   op.started,
		completed: op.completed,
		failed:    op.failed,
		exec: func(e execEnv) error {
			if ctx != nil {
				_, err := e.db.ExecContext(ctx, sql)
				return err
			}
			_, err := e.db.Exec(sql)
			return err
		},
	}
}
