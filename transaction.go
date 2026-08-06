package qwr

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// Transaction represents multiple SQL statements to execute in a transaction
type Transaction struct {
	queries []Query
	id      JobID
	retries int // prior auto-retry attempts, tracked for grouped DLQ routing
	ctx     context.Context
	manager *Manager
}

// Transaction creates a new transaction
func (m *Manager) Transaction(capacity ...int) *Transaction {
	cap := 2 // default capacity
	if len(capacity) > 0 && capacity[0] > 0 {
		cap = capacity[0]
	}

	return &Transaction{
		queries: make([]Query, 0, cap),
		id:      nextJobID(),
		ctx:     nil,
		manager: m,
	}
}

// WithContext adds context to the transaction
func (t *Transaction) WithContext(ctx context.Context) *Transaction {
	t.ctx = ctx
	return t
}

// Add adds a query to the transaction
func (t *Transaction) Add(sql string, args ...any) *Transaction {
	query := Query{
		SQL:      sql,
		Args:     append(make([]any, 0, len(args)), args...),
		id:       nextJobID(),
		prepared: false,
	}
	t.queries = append(t.queries, query)
	return t
}

// AddPrepared adds a prepared query to the transaction
func (t *Transaction) AddPrepared(sql string, args ...any) *Transaction {
	query := Query{
		SQL:      sql,
		Args:     append(make([]any, 0, len(args)), args...),
		id:       nextJobID(),
		prepared: true,
	}
	t.queries = append(t.queries, query)
	return t
}

// Write executes the transaction directly
func (t *Transaction) Write() (*TransactionResult, error) {
	if t.manager.writer == nil {
		return nil, ErrWriterDisabled
	}

	start := time.Now()
	result := t.execute(t.effectiveCtx(), t.manager.writer)

	execTime := time.Since(start)

	if result.err != nil {
		t.manager.events.Emit(Event{
			Type:     EventDirectWriteFailed,
			JobID:    t.id,
			ExecTime: execTime,
			Err:      result.err,
		})
	} else {
		t.manager.events.Emit(Event{
			Type:     EventDirectWriteCompleted,
			JobID:    t.id,
			ExecTime: execTime,
		})
	}

	return result, result.err
}

// Exec runs the transaction through the actor queue
func (t *Transaction) Exec() (*TransactionResult, error) {
	if t.manager.writer == nil || t.manager.actor == nil {
		return nil, ErrWriterDisabled
	}

	ctx := t.effectiveCtx()

	var j job
	if ctx != nil {
		j = ctxTx{tx: t, ctx: ctx}
	} else {
		j = bareTx{tx: t}
	}

	result, err := t.manager.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		return nil, err
	}

	tr, ok := result.value.(*TransactionResult)
	if !ok {
		// A panicked job carries its error but no typed result; surface it.
		if result.err != nil {
			return nil, result.err
		}
		return nil, ErrInvalidResult
	}
	return tr, tr.err
}

// Submit queues the transaction and returns a handle to observe its outcome
// (refactor §2.2). It is dispatched async; the handle resolves with the
// transaction's result or error.
func (t *Transaction) Submit() *AsyncResult[*TransactionResult] {
	if t.manager.writer == nil || t.manager.actor == nil {
		return newAsyncResult[*TransactionResult](resolvedResult(jobResult{err: ErrWriterDisabled}))
	}

	ctx := t.effectiveCtx()

	var j job
	if ctx != nil {
		j = ctxTx{tx: t, ctx: ctx}
	} else {
		j = bareTx{tx: t}
	}

	sink, err := t.manager.actor.submitHandle(ctx, j, DispatchAsync)
	if err != nil {
		// The transaction never reached the queue; capture it so dropping the
		// optional handle does not lose the failure.
		qwrErr := ClassifyError(err, "async_transaction")
		t.manager.deadLetter(JobError{
			JobID:      t.id,
			JobType:    JobTypeTransaction,
			Statements: statementsOf(t.queries),
			Err:        err,
			Category:   qwrErr.Category,
			Attempt:    t.retries,
			timestamp:  time.Now(),
			strategy:   qwrErr.Strategy,
		})
	}
	return newAsyncResult[*TransactionResult](sink)
}

// effectiveCtx resolves the context for this transaction: the per-call ctx if
// set, otherwise the manager-level default, otherwise nil (the bare path).
func (t *Transaction) effectiveCtx() context.Context {
	if t.ctx != nil {
		return t.ctx
	}
	if t.manager.ctx != nil {
		return t.manager.ctx
	}
	if t.manager.options.UseContexts {
		// Contexts are enabled but none was supplied anywhere: still take
		// the ctx-aware path so TransactionTimeout applies as documented.
		return context.Background()
	}
	return nil
}

// ID returns the transaction ID
func (t *Transaction) ID() JobID {
	return t.id
}

// rollbackTx rolls tx back, logging a failure at Warn: on the single writer
// connection a rollback that fails for a reason database/sql does not treat
// as a bad connection returns that connection to the pool in an unknown
// state, and this log line is the only trace. sql.ErrTxDone is skipped - the
// transaction already resolved (a failed commit force-rolls-back in the
// driver, and a second rollback after a recovered panic is harmless).
func rollbackTx(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		slog.Warn("qwr: transaction rollback failed", "error", err)
	}
}

// execute runs all queries within a single transaction. Used by the actor to
// dispatch Transaction jobs and by Write for the direct path. A non-nil ctx
// switches on the TransactionTimeout and the context-aware database methods.
func (t *Transaction) execute(ctx context.Context, db *sql.DB) *TransactionResult {
	start := time.Now()
	result := &TransactionResult{
		id:      t.id,
		Results: make([]*QueryResult, 0, len(t.queries)),
	}

	if len(t.queries) == 0 {
		result.err = ErrInvalidQuery
		result.duration = time.Since(start)
		return result
	}

	// Apply transaction timeout when context is available.
	if ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.manager.options.TransactionTimeout)
		defer cancel()
	}

	// Leases are held for the whole transaction so cache eviction cannot
	// close a statement between fetch and use.
	preparedStmts := t.fetchPreparedStmts(db)
	defer func() {
		for _, lease := range preparedStmts {
			lease.Release()
		}
	}()

	tx, err := t.beginTx(ctx, db)
	if err != nil {
		result.err = err
		result.duration = time.Since(start)
		return result
	}

	defer func() {
		if p := recover(); p != nil {
			rollbackTx(tx)
			panic(p)
		}
	}()

	// Results grows by append, so it holds exactly one entry per statement
	// that ran and never a nil hole: an early failure leaves the failed
	// statement's entry last, and callers can range over Results safely.
	for _, query := range t.queries {
		qStart := time.Now()
		qr := &QueryResult{id: query.ID()}

		sqlResult, err := t.execQuery(ctx, tx, query, preparedStmts)
		if err != nil {
			rollbackTx(tx)
			qr.err = err
			result.Results = append(result.Results, qr)
			result.err = err
			result.duration = time.Since(start)
			return result
		}

		qr.SQLResult = sqlResult
		qr.duration = time.Since(qStart)
		result.Results = append(result.Results, qr)
	}

	if err := tx.Commit(); err != nil {
		result.err = err
	}

	result.duration = time.Since(start)
	return result
}

// beginTx starts a transaction. Uses BeginTx when context is available,
// plain Begin otherwise.
func (t *Transaction) beginTx(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	if ctx == nil {
		return db.Begin()
	}
	return db.BeginTx(ctx, &sql.TxOptions{ReadOnly: false})
}

// fetchPreparedStmts pre-fetches cached prepared statement leases for all
// queries that request them. Called before beginning the transaction
// to avoid cache lookups inside the critical section. The caller releases
// every lease once the transaction has completed.
func (t *Transaction) fetchPreparedStmts(db *sql.DB) map[string]*stmtLease {
	stmts := make(map[string]*stmtLease)
	for _, query := range t.queries {
		if query.prepared && t.manager.writeStmtCache != nil {
			if _, exists := stmts[query.SQL]; !exists {
				if lease, err := t.manager.writeStmtCache.Get(db, query.SQL); err == nil {
					stmts[query.SQL] = lease
				}
			}
		}
	}
	return stmts
}

// execQuery runs a single query within a transaction, using context-aware
// methods when ctx is non-nil.
func (t *Transaction) execQuery(ctx context.Context, tx *sql.Tx, query Query, stmts map[string]*stmtLease) (sql.Result, error) {
	if query.prepared {
		if lease, exists := stmts[query.SQL]; exists {
			if ctx != nil {
				txStmt := tx.StmtContext(ctx, lease.Stmt())
				defer txStmt.Close()
				return txStmt.ExecContext(ctx, query.Args...)
			}
			txStmt := tx.Stmt(lease.Stmt())
			defer txStmt.Close()
			return txStmt.Exec(query.Args...)
		}
	}
	if ctx != nil {
		return tx.ExecContext(ctx, query.SQL, query.Args...)
	}
	return tx.Exec(query.SQL, query.Args...)
}
