// read_transaction.go provides read-only snapshot transactions on the reader
// pool. Unlike the writer transaction shapes, these bypass the actor entirely
// and run concurrently with writes.

package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"runtime/debug"
	"time"
)

// ReadTransaction begins a read-only transaction on the reader pool and runs the
// callback against it. Every statement the callback issues sees one consistent
// snapshot, because the transaction is pinned to a single reader connection for
// its lifetime. Terminate the chain with Run.
//
// This is the read-side counterpart to TransactionFunc. It has a single verb,
// Run: reads are not jobs, so there is no Exec/Async/Submit and no retry or
// dead-lettering. If no reader pool is configured it returns
// ErrReaderDisabled rather than falling back to the writer, since holding
// the single writer connection for arbitrary callback code would block the
// worker.
func (m *Manager) ReadTransaction(fn func(*sql.Tx) error) *ReadTransaction {
	return &ReadTransaction{manager: m, fn: fn}
}

// ReadTransaction is a builder for a reader-pool snapshot transaction.
type ReadTransaction struct {
	manager *Manager
	fn      func(*sql.Tx) error
	ctx     context.Context
}

// WithContext sets a per-call context, overriding any manager-level default. It
// bounds the transaction (and, via the driver, the callback's statements); if it
// is cancelled the transaction rolls back.
func (rt *ReadTransaction) WithContext(ctx context.Context) *ReadTransaction {
	rt.ctx = ctx
	return rt
}

// Run executes the callback inside the read transaction and returns its error.
// On a callback error or panic the transaction rolls back; otherwise it commits.
// Errors propagate to the caller and are never retried or dead-lettered.
func (rt *ReadTransaction) Run() error {
	reader, _, err := rt.manager.checkReader()
	if err != nil {
		return err
	}

	start := time.Now()
	err = rt.run(rt.effectiveCtx(), reader)
	execTime := time.Since(start)

	if err != nil {
		rt.manager.events.emit(Event{
			Type:        EventReaderTransactionFailed,
			ExecTime:    execTime,
			Err:         err,
			ErrCategory: ClassifyError(err, "read_transaction").Category,
		})
	} else {
		rt.manager.events.emit(Event{
			Type:     EventReaderTransactionCompleted,
			ExecTime: execTime,
		})
	}

	return err
}

// effectiveCtx resolves the context for this read transaction. A non-nil result
// applies TransactionTimeout, matching the writer-side transaction shapes.
func (rt *ReadTransaction) effectiveCtx() context.Context {
	return rt.manager.resolveCtx(rt.ctx)
}

// run begins the read-only transaction, invokes the callback (recovering any
// panic so a misbehaving callback cannot crash the process), and commits or
// rolls back. When a context is supplied it bounds the transaction with
// TransactionTimeout; the bare path uses a background context, as reads still
// require one to begin a transaction.
func (rt *ReadTransaction) run(ctx context.Context, reader *sql.DB) (err error) {
	txCtx := context.Background()
	if ctx != nil {
		var cancel context.CancelFunc
		txCtx, cancel = context.WithTimeout(ctx, rt.manager.options.TransactionTimeout)
		defer cancel()
	}

	tx, err := reader.BeginTx(txCtx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			loggerOrDefault(rt.manager.options.Logger).Error("qwr: recovered panic in read transaction callback",
				"panic", p,
				"stack", string(debug.Stack()))
			rollbackTx(tx, rt.manager.options.Logger)
			err = fmt.Errorf("%w: read transaction callback panicked: %v", ErrJobPanicked, p)
		}
	}()

	if cbErr := rt.fn(tx); cbErr != nil {
		rollbackTx(tx, rt.manager.options.Logger)
		return cbErr
	}

	return tx.Commit()
}
