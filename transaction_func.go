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
	"runtime/debug"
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
	if err := tf.manager.checkWriter(); err != nil {
		return nil, err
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

// effectiveCtx resolves the context for this transaction. A non-nil result
// applies TransactionTimeout.
func (tf *TransactionFunc) effectiveCtx() context.Context {
	return tf.manager.resolveCtx(tf.ctx)
}

// Write executes the transaction directly on the writer connection,
// bypassing the queue. The callback still runs within a real transaction.
func (tf *TransactionFunc) Write() (*TransactionFuncResult, error) {
	if err := tf.manager.checkWriter(); err != nil {
		return nil, err
	}

	start := time.Now()
	result := tf.execute(tf.effectiveCtx(), tf.manager.writer)

	execTime := time.Since(start)

	if result.err != nil {
		tf.manager.events.emit(Event{
			Type:     EventDirectWriteFailed,
			JobID:    tf.id,
			Dispatch: DispatchDirect,
			ExecTime: execTime,
			Err:      result.err,
		})
	} else {
		tf.manager.events.emit(Event{
			Type:     EventDirectWriteCompleted,
			JobID:    tf.id,
			Dispatch: DispatchDirect,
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
		rollbackTx(tx, tf.manager.options.Logger)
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

// callFn invokes the user callback, converting any panic into an error
// wrapping ErrJobPanicked and logging the stack trace. The caller rolls back
// the transaction when callFn returns a non-nil error.
func (tf *TransactionFunc) callFn(tx *sql.Tx) (val any, err error) {
	defer func() {
		if p := recover(); p != nil {
			loggerOrDefault(tf.manager.options.Logger).Error("qwr: recovered panic in transaction callback",
				"job_id", tf.id,
				"panic", p,
				"stack", string(debug.Stack()))
			err = fmt.Errorf("%w: transaction callback panicked: %v", ErrJobPanicked, p)
		}
	}()
	return tf.fn(tx)
}
