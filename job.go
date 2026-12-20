package qwr

import (
	"context"
	"database/sql"
	"slices"
	"time"
)

// job is the actor's unit of work. It knows nothing about contexts: the
// ctx-aware concrete variants carry their own ctx and execution timeout, while
// the bare variants have no context on their path at all.
// The actor dequeues a job, runs it, and routes the jobResult.
type job interface {
	id() JobID
	jobType() JobType
	run(e execEnv) jobResult
	// dispositions reports the failures this job produced, one per record the
	// router must file. The shape owns the mapping from its own result to those
	// records; the router owns what happens to them. See disposition.go.
	dispositions(res jobResult, elapsed time.Duration) []disposition
}

// execEnv is what a job runs against: the writer pool and its statement cache. The
// pool's MaxOpenConns(1) is the serialisation point, so the actor never pins a
// connection; jobs that need a dedicated *sql.Conn acquire one
// inside their own run.
type execEnv struct {
	db         *sql.DB
	writeCache *stmtCache
}

// jobResult is the actor's internal result. The shape-specific typed result
// (*QueryResult, *TransactionResult, ...) travels in value as any so the job
// interface need not be generic; callers assert it once. sql and attempt are
// populated by query jobs only, for the observability events.
type jobResult struct {
	id      JobID
	err     error
	value   any
	sql     string
	attempt int
}

// JobType identifies the shape of a job's work. It is orthogonal to dispatch
// (how the job was submitted). JobType is carried on events and on JobError so
// consumers can distinguish a single-statement query failure from a multi-
// statement batch or transaction failure.
type JobType int

const (
	JobTypeQuery JobType = iota
	JobTypeTransaction
	JobTypeBatch
	JobTypeTransactionFunc
	JobTypeOperation // maintenance, backup, attach, secure-delete
)

// String returns the name of the job type.
func (t JobType) String() string {
	switch t {
	case JobTypeQuery:
		return "query"
	case JobTypeTransaction:
		return "transaction"
	case JobTypeBatch:
		return "batch"
	case JobTypeTransactionFunc:
		return "transaction_func"
	case JobTypeOperation:
		return "operation"
	default:
		return "unknown"
	}
}

// bareQuery is the zero-ctx query variant, one half of the two-path design
// (see the package documentation's Two Execution Paths section). Its run uses
// db.Exec / stmt.Exec and honours no per-job timeout. The distinction from the
// ctx variant is the timeout and the cancellation lever, not the driver method:
// database/sql defines Exec as ExecContext with a background context, so what
// the bare path really means is a context that can never be cancelled and no
// deadline layered over it. This is deliberate, not an omission. A bare job
// is uncancellable by contract: once accepted onto the queue it always runs
// to completion, because interrupting a write the caller never opted into
// cancelling has an ambiguous outcome. Cancellation and timeouts live
// exclusively on the ctx variants below.
type bareQuery struct {
	query
}

func (j bareQuery) id() JobID        { return j.query.id }
func (j bareQuery) jobType() JobType { return JobTypeQuery }

func (j bareQuery) retry() job {
	q := j.query
	q.retries++
	return bareQuery{query: q}
}

func (j bareQuery) run(e execEnv) jobResult {
	start := time.Now()
	res := &QueryResult{id: j.query.id}

	if j.prepared && e.writeCache != nil {
		lease, err := e.writeCache.Get(e.db, j.SQL)
		if err != nil {
			res.err = err
			res.duration = time.Since(start)
			return jobResult{id: j.query.id, err: err, value: res, sql: j.SQL, attempt: j.retries}
		}
		// Deferred so a driver panic (recovered by runJob) cannot skip the
		// release and pin the cached statement forever.
		defer lease.Release()
		res.SQLResult, res.err = lease.Stmt().Exec(j.Args...)
	} else {
		res.SQLResult, res.err = e.db.Exec(j.SQL, j.Args...)
	}

	res.duration = time.Since(start)
	return jobResult{id: j.query.id, err: res.err, value: res, sql: j.SQL, attempt: j.retries}
}

// ctxQuery is the ctx-aware query variant. It carries the caller's ctx and the
// JobTimeout, wrapping execution with context.WithTimeout and using ExecContext.
type ctxQuery struct {
	query
	ctx     context.Context
	timeout time.Duration
}

func (j ctxQuery) id() JobID        { return j.query.id }
func (j ctxQuery) jobType() JobType { return JobTypeQuery }

// retry stays on the context path (keeping the JobTimeout bound the caller
// opted into) but detaches from the submitting request's context: that ctx is
// often dead by the time the backoff fires, and a cancelled ctx would fail
// every attempt instantly with context.Canceled, burning the retry budget
// without a real attempt. Cancellation governs the first attempt only.
func (j ctxQuery) retry() job {
	q := j.query
	q.retries++
	return ctxQuery{query: q, ctx: context.Background(), timeout: j.timeout}
}

func (j ctxQuery) run(e execEnv) jobResult {
	start := time.Now()
	res := &QueryResult{id: j.query.id}

	ctx, cancel := context.WithTimeout(j.ctx, j.timeout)
	defer cancel()

	if j.prepared && e.writeCache != nil {
		lease, err := e.writeCache.Get(e.db, j.SQL)
		if err != nil {
			res.err = err
			res.duration = time.Since(start)
			return jobResult{id: j.query.id, err: err, value: res, sql: j.SQL, attempt: j.retries}
		}
		// Deferred so a driver panic (recovered by runJob) cannot skip the
		// release and pin the cached statement forever.
		defer lease.Release()
		res.SQLResult, res.err = lease.Stmt().ExecContext(ctx, j.Args...)
	} else {
		res.SQLResult, res.err = e.db.ExecContext(ctx, j.SQL, j.Args...)
	}

	res.duration = time.Since(start)
	return jobResult{id: j.query.id, err: res.err, value: res, sql: j.SQL, attempt: j.retries}
}

// txJob is implemented by the declarative-transaction variants so the failure
// router can capture the whole transaction's statements as one grouped DLQ
// entry and rebuild a retry job that re-runs the transaction with the
// attempt count advanced.
type txJob interface {
	job
	statements() []Statement
	attempt() int
	retry() job
}

// statementsOf converts a query slice into the JobError Statement slice.
func statementsOf(queries []query) []Statement {
	statements := make([]Statement, len(queries))
	for i, q := range queries {
		statements[i] = Statement{SQL: q.SQL, Args: copyArgs(q.Args)}
	}
	return statements
}

// copyArgs returns a shallow copy of args so a JobError handed to the caller
// never shares backing storage with the live query that is also queued for
// retry: mutating the returned slice must not race the pending resubmission.
func copyArgs(args []any) []any {
	if len(args) == 0 {
		return nil
	}
	return slices.Clone(args)
}

// bareTx / ctxTx wrap a declarative Transaction. Both delegate to
// Transaction.execute; the ctx variant passes its ctx (which switches on the
// TransactionTimeout), the bare variant passes nil.
type bareTx struct{ tx *Transaction }

func (j bareTx) id() JobID               { return j.tx.id }
func (j bareTx) jobType() JobType        { return JobTypeTransaction }
func (j bareTx) statements() []Statement { return statementsOf(j.tx.queries) }
func (j bareTx) attempt() int            { return j.tx.retries }

func (j bareTx) retry() job {
	cp := *j.tx
	cp.retries++
	return bareTx{tx: &cp}
}

func (j bareTx) run(e execEnv) jobResult {
	tr := j.tx.execute(nil, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

type ctxTx struct {
	tx  *Transaction
	ctx context.Context
}

func (j ctxTx) id() JobID               { return j.tx.id }
func (j ctxTx) jobType() JobType        { return JobTypeTransaction }
func (j ctxTx) statements() []Statement { return statementsOf(j.tx.queries) }
func (j ctxTx) attempt() int            { return j.tx.retries }

// retry stays on the context path (keeping the TransactionTimeout switch the
// caller opted into) but detaches from the request context, for the same
// reason ctxQuery.retry does: a retry must not inherit a context that may
// already be dead.
func (j ctxTx) retry() job {
	cp := *j.tx
	cp.retries++
	return ctxTx{tx: &cp, ctx: context.Background()}
}

func (j ctxTx) run(e execEnv) jobResult {
	tr := j.tx.execute(j.ctx, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

// bareTxFunc / ctxTxFunc wrap a callback transaction.
type bareTxFunc struct{ tf *TransactionFunc }

func (j bareTxFunc) id() JobID        { return j.tf.id }
func (j bareTxFunc) jobType() JobType { return JobTypeTransactionFunc }

func (j bareTxFunc) run(e execEnv) jobResult {
	r := j.tf.execute(nil, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

type ctxTxFunc struct {
	tf  *TransactionFunc
	ctx context.Context
}

func (j ctxTxFunc) id() JobID        { return j.tf.id }
func (j ctxTxFunc) jobType() JobType { return JobTypeTransactionFunc }

func (j ctxTxFunc) run(e execEnv) jobResult {
	r := j.tf.execute(j.ctx, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

// bareBatch wraps an auto-batcher batchJob. Batch has no ctx variant: a flush
// runs after the submitting contexts may already be dead, so it always
// executes on the bare path and cannot be cancelled or time-bounded (see the
// package documentation's Two Execution Paths section).
type bareBatch struct{ batch batchJob }

func (j bareBatch) id() JobID        { return j.batch.id }
func (j bareBatch) jobType() JobType { return JobTypeBatch }

func (j bareBatch) run(e execEnv) jobResult {
	br := j.batch.execute(nil, e.db)
	return jobResult{id: br.id, err: br.err, value: br}
}
