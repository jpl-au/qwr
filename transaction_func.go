// transaction_func.go provides callback-based transactions for interleaved
// read-write operations within the serialised writer.
//
// Unlike Transaction (which pre-collects statements and runs them as Exec),
// TransactionFunc gives the caller a *sql.Tx and lets them interleave reads
// and writes freely. qwr manages BeginTx/Commit/Rollback.

package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// TransactionFunc executes a caller-provided function within a serialised
// transaction. The callback receives a *sql.Tx for full read-write access.
// qwr handles transaction lifecycle (begin, commit on success, rollback on
// error or panic).
type TransactionFunc struct {
	fn      func(*sql.Tx) (any, error)
	id      JobID
	ctx     context.Context
	manager *Manager
}

// TransactionFunc creates a new callback-based transaction. The function
// receives a *sql.Tx and may perform any combination of reads and writes.
// Return a non-nil error to trigger rollback; return nil to commit.
func (m *Manager) TransactionFunc(fn func(*sql.Tx) (any, error)) *TransactionFunc {
	return &TransactionFunc{
		fn:      fn,
		id:      nextJobID(),
		manager: m,
	}
}

// WithContext adds context to the transaction. When set, qwr uses BeginTx
// with a timeout derived from Options.TransactionTimeout.
func (tf *TransactionFunc) WithContext(ctx context.Context) *TransactionFunc {
	tf.ctx = ctx
	return tf
}

// ID returns the unique identifier for this transaction.
func (tf *TransactionFunc) ID() JobID {
	return tf.id
}

// Exec runs the transaction through the actor queue. Blocks until the callback
// completes and the transaction is committed or rolled back.
func (tf *TransactionFunc) Exec() (*TransactionFuncResult, error) {
	if tf.manager.writer == nil || tf.manager.actor == nil {
		return nil, ErrWriterDisabled
	}

	ctx := tf.effectiveCtx()

	var j job
	if ctx != nil {
		j = ctxTxFunc{tf: tf, ctx: ctx}
	} else {
		j = bareTxFunc{tf: tf}
	}

	result, err := tf.manager.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		return nil, err
	}

	r, ok := result.value.(*TransactionFuncResult)
	if !ok {
		// A panicked job carries its error but no typed result; surface it.
		if result.err != nil {
			return nil, result.err
		}
		return nil, ErrInvalidResult
	}
	return r, r.err
}

// effectiveCtx resolves the context for this transaction: the per-call ctx if
// set, otherwise the manager-level default, otherwise nil (the bare path).
func (tf *TransactionFunc) effectiveCtx() context.Context {
	if tf.ctx != nil {
		return tf.ctx
	}
	if tf.manager.ctx != nil {
		return tf.manager.ctx
	}
	if tf.manager.options.UseContexts {
		// Contexts are enabled but none was supplied anywhere: still take
		// the ctx-aware path so TransactionTimeout applies as documented.
		return context.Background()
	}
	return nil
}

// Write executes the transaction directly on the writer connection,
// bypassing the queue. The callback still runs within a real transaction.
func (tf *TransactionFunc) Write() (*TransactionFuncResult, error) {
	if tf.manager.writer == nil {
		return nil, ErrWriterDisabled
	}

	start := time.Now()
	result := tf.execute(tf.effectiveCtx(), tf.manager.writer)

	execTime := time.Since(start)

	if result.err != nil {
		tf.manager.events.Emit(Event{
			Type:     EventDirectWriteFailed,
			JobID:    tf.id,
			ExecTime: execTime,
			Err:      result.err,
		})
	} else {
		tf.manager.events.Emit(Event{
			Type:     EventDirectWriteCompleted,
			JobID:    tf.id,
			ExecTime: execTime,
		})
	}

	return result, result.err
}

// execute runs the callback within a transaction on the given db. Used by the
// actor to dispatch TransactionFunc jobs and by Write for the direct path.
func (tf *TransactionFunc) execute(ctx context.Context, db *sql.DB) *TransactionFuncResult {
	start := time.Now()
	result := &TransactionFuncResult{id: tf.id}

	// Apply transaction timeout when context is available.
	if ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, tf.manager.options.TransactionTimeout)
		defer cancel()
	}

	tx, err := tf.beginTx(ctx, db)
	if err != nil {
		result.err = err
		result.duration = time.Since(start)
		return result
	}

	val, err := tf.callFn(tx)
	if err != nil {
		rollbackTx(tx)
		result.err = err
		result.duration = time.Since(start)
		return result
	}

	if err := tx.Commit(); err != nil {
		result.err = err
		result.duration = time.Since(start)
		return result
	}

	result.Value = val
	result.duration = time.Since(start)
	return result
}

// beginTx starts a transaction. Uses BeginTx when context is available,
// plain Begin otherwise.
func (tf *TransactionFunc) beginTx(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if ctx == nil {
		return db.Begin()
	}
	return db.BeginTx(ctx, &sql.TxOptions{ReadOnly: false})
}

// callFn invokes the user callback, converting any panic into an error.
// This protects the write serialiser worker from being killed by a
// misbehaving callback.
func (tf *TransactionFunc) callFn(tx *sql.Tx) (val any, err error) {
	defer func() {
		if p := recover(); p != nil {
			rollbackTx(tx)
			err = fmt.Errorf("transaction callback panicked: %v", p)
		}
	}()
	return tf.fn(tx)
}
