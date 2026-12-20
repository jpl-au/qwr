package qwr

import (
	"context"
	"database/sql"
	"slices"
	"time"
)

// job is the actor's unit of work. It knows nothing about contexts: the
// opt-in context variants carry their own ctx and execution timeout, while
// the default variants have no context on their path at all.
// The actor dequeues a job, runs it, and routes the jobResult.
type job interface {
	id() JobID
	jobType() JobType
	run(e execEnv) jobResult
	// dispositions reports the failures this job produced, one per record the
	// router must file. Each job type owns the mapping from its own result to
	// those records; the router owns what happens to them. See disposition.go.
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

// jobResult is the actor's internal result. The typed result (*QueryResult,
// *TransactionResult, ...) travels in value as any so the job interface need
// not be generic; callers assert it once. sql and attempt are populated by
// query jobs only, for the observability events.
type jobResult struct {
	id      JobID
	err     error
	value   any
	sql     string
	attempt int
}

// JobType identifies the kind of work a job performs. It is orthogonal to
// dispatch (how the job was submitted). JobType is carried on events and on
// JobError so consumers can distinguish a single-statement query failure from
// a multi-statement batch or transaction failure.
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

// queryJob is the default query job (without a context), one half of the
// two-path design (see the package documentation's Two Execution Paths
// section). Its run uses db.Exec / stmt.Exec and honours no per-job timeout.
// The distinction from the context variant is the timeout and the cancellation
// lever, not the driver method: database/sql defines Exec as ExecContext with
// a background context, so the default path means a context that can never be
// cancelled and no deadline layered over it. This is deliberate, not an
// omission. A job without a context is uncancellable by contract: once
// accepted onto the queue it always runs to completion, because interrupting a
// write the caller never opted into cancelling has an ambiguous outcome.
// Cancellation and timeouts live exclusively on the context variants below.
type queryJob struct {
	query
}

func (j queryJob) id() JobID        { return j.query.id }
func (j queryJob) jobType() JobType { return JobTypeQuery }

func (j queryJob) retry() job {
	q := j.query
	q.retries++
	return queryJob{query: q}
}

func (j queryJob) run(e execEnv) jobResult {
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

// ctxQueryJob is the opt-in context query variant. It carries the caller's ctx
// and the JobTimeout, wrapping execution with context.WithTimeout and using
// ExecContext.
type ctxQueryJob struct {
	query
	ctx     context.Context
	timeout time.Duration
}

func (j ctxQueryJob) id() JobID        { return j.query.id }
func (j ctxQueryJob) jobType() JobType { return JobTypeQuery }

// retry stays on the context path (keeping the JobTimeout bound the caller
// opted into) but detaches from the submitting request's context: that ctx is
// often dead by the time the backoff fires, and a cancelled ctx would fail
// every attempt instantly with context.Canceled, burning the retry budget
// without a real attempt. Cancellation governs the first attempt only.
func (j ctxQueryJob) retry() job {
	q := j.query
	q.retries++
	return ctxQueryJob{query: q, ctx: context.Background(), timeout: j.timeout}
}

func (j ctxQueryJob) run(e execEnv) jobResult {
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

// txJob and ctxTxJob wrap a declarative Transaction. Both delegate to
// Transaction.execute; ctxTxJob passes its ctx (which switches on
// TransactionTimeout), while txJob passes nil.
type txJob struct{ tx *Transaction }

func (j txJob) id() JobID        { return j.tx.id }
func (j txJob) jobType() JobType { return JobTypeTransaction }

func (j txJob) retry() job {
	cp := *j.tx
	cp.retries++
	return txJob{tx: &cp}
}

func (j txJob) run(e execEnv) jobResult {
	tr := j.tx.execute(nil, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

type ctxTxJob struct {
	tx  *Transaction
	ctx context.Context
}

func (j ctxTxJob) id() JobID        { return j.tx.id }
func (j ctxTxJob) jobType() JobType { return JobTypeTransaction }

// retry stays on the context path (keeping the TransactionTimeout switch the
// caller opted into) but detaches from the request context, for the same
// reason ctxQueryJob.retry does: a retry must not inherit a context that may
// already be dead.
func (j ctxTxJob) retry() job {
	cp := *j.tx
	cp.retries++
	return ctxTxJob{tx: &cp, ctx: context.Background()}
}

func (j ctxTxJob) run(e execEnv) jobResult {
	tr := j.tx.execute(j.ctx, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

// txFuncJob and ctxTxFuncJob wrap a callback transaction.
type txFuncJob struct{ tf *TransactionFunc }

func (j txFuncJob) id() JobID        { return j.tf.id }
func (j txFuncJob) jobType() JobType { return JobTypeTransactionFunc }

func (j txFuncJob) run(e execEnv) jobResult {
	r := j.tf.execute(nil, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

type ctxTxFuncJob struct {
	tf  *TransactionFunc
	ctx context.Context
}

func (j ctxTxFuncJob) id() JobID        { return j.tf.id }
func (j ctxTxFuncJob) jobType() JobType { return JobTypeTransactionFunc }

func (j ctxTxFuncJob) run(e execEnv) jobResult {
	r := j.tf.execute(j.ctx, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

// batchJob implements job directly. Batch has no context variant: a flush runs
// after the submitting contexts may already be dead, so it always executes
// without a context and cannot be cancelled or time-bounded (see the package
// documentation's Two Execution Paths section).
func (b batchJob) id() JobID        { return b.jobID }
func (b batchJob) jobType() JobType { return JobTypeBatch }

func (b batchJob) run(e execEnv) jobResult {
	br := b.execute(nil, e.db)
	return jobResult{id: br.id, err: br.err, value: br}
}
