package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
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
	stmts := make([]Statement, len(queries))
	for i, q := range queries {
		stmts[i] = Statement{SQL: q.SQL, Args: copyArgs(q.Args)}
	}
	return stmts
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

// Statement is one SQL statement and its arguments, as captured in a JobError.
// A single-query failure records one statement; a batch or declarative-
// transaction failure records one per member; a callback-transaction failure
// records none, because qwr never sees the closure's statements.
type Statement struct {
	SQL  string
	Args []any
}

// JobError is the record of a failed async job, held in the retry backlog or
// the dead-letter queue. One record shape serves every job
// shape: Statements carries the job's own statements, so a consumer inspects a
// single-query, batch, or transaction failure the same way.
type JobError struct {
	JobID      JobID         // the failed job's ID
	JobType    JobType       // query, batch, transaction, transactionFunc
	Statements []Statement   // the job's statements; empty for callback-tx failures
	Err        error         // the error that occurred
	Category   ErrorCategory // classification of Err
	Attempt    int           // prior retries; 0 on the first failure

	timestamp   time.Time     // when the failure occurred
	duration    time.Duration // how long the job ran before failing
	strategy    RetryStrategy // retry strategy classified for Err
	nextRetryAt time.Time     // when the scheduler will next attempt it

	// source is a private clone of the failed query, kept so a manual RetryJob
	// can rebuild the job with full fidelity: the prepared flag, the query's
	// own ID, and (for a combined inlined INSERT group) the original per-row
	// statements that the per-row fallback needs on a terminal failure.
	// Statements alone cannot carry these. Nil for batch/transaction records.
	source *query

	// ctxTier records that the failed job ran on the context path, and
	// ctxTimeout the JobTimeout it carried (query entries only; a transaction
	// takes TransactionTimeout from the manager options at execution). A
	// manual RetryJob replay uses them to rebuild the job on the tier it
	// failed on, mirroring the scheduler's automatic retries, instead of
	// silently demoting it to the bare (uncancellable) path.
	ctxTier    bool
	ctxTimeout time.Duration
}

// String returns a readable summary of the failure.
func (je JobError) String() string {
	return fmt.Sprintf("JobError{ID:%s, Type:%v, Error:%v, Timestamp:%v, Attempt:%d}",
		je.JobID, je.JobType, je.Err, je.timestamp.Format(time.RFC3339), je.Attempt)
}

// Age returns how long ago the failure occurred.
func (je JobError) Age() time.Duration {
	return time.Since(je.timestamp)
}

// Retryable reports whether the failure was classified as retryable.
func (je JobError) Retryable() bool {
	return je.strategy != RetryStrategyNone
}

// Strategy returns the retry strategy classified for the failure.
func (je JobError) Strategy() RetryStrategy {
	return je.strategy
}

// NextRetry returns when the scheduler will next resubmit the job, or the zero
// time when no retry is scheduled: auto-retry is off, the entry is in the
// dead-letter queue, or shutdown began before it could be armed. An entry
// awaiting a manual RetryJob therefore reports the zero time.
func (je JobError) NextRetry() time.Time {
	return je.nextRetryAt
}

// maxRetryDelay caps the exponential backoff. It stops the computed delay from
// overflowing time.Duration (int64 nanoseconds) at high retry counts and bounds
// how long a retryable job waits between attempts.
const maxRetryDelay = time.Hour

// calculateNextRetry sets the next retry time according to the record's retry
// strategy, with ±25% jitter to prevent synchronised retry storms.
//
//   - RetryStrategyImmediate: resubmits immediately with no delay.
//   - RetryStrategyLinear: baseDelay * (Attempt + 1), capped at maxRetryDelay.
//   - RetryStrategyExponential (and default): baseDelay * 2^Attempt, capped at
//     maxRetryDelay so it cannot overflow regardless of retry count.
//
// Callers read the result through NextRetry.
func (je *JobError) calculateNextRetry(baseDelay time.Duration) {
	if je.strategy == RetryStrategyImmediate {
		je.nextRetryAt = time.Now()
		return
	}

	delay := min(baseDelay, maxRetryDelay)
	if delay > 0 {
		switch je.strategy {
		case RetryStrategyLinear:
			// Multiply safely without overflowing time.Duration.
			factor := max(je.Attempt+1, 1)
			if delay >= maxRetryDelay/time.Duration(factor) {
				delay = maxRetryDelay
			} else {
				delay *= time.Duration(factor)
			}
		default:
			for range je.Attempt {
				// Cap before doubling so delay*2 can never overflow.
				if delay >= maxRetryDelay/2 {
					delay = maxRetryDelay
					break
				}
				delay *= 2
			}
		}
	}

	// Add ±25% jitter. Guard against a non-positive span, which would make
	// rand.N panic (e.g. when baseDelay is zero).
	if variation := delay / 4; variation > 0 {
		delay += rand.N(variation*2) - variation
	}

	je.nextRetryAt = time.Now().Add(delay)
}

// createRetryQuery rebuilds a single-statement query for resubmission by
// RetryJob, with the attempt count advanced. Transaction entries carry
// multiple statements and RetryJob rebuilds them whole, never through this
// path. The rebuild clones its argument storage: a JobError handed to the
// caller must never share backing arrays with a queued resubmission (the
// copyArgs invariant).
func (je JobError) createRetryQuery() query {
	if je.source != nil {
		q := cloneQuery(*je.source)
		q.retries = je.Attempt + 1
		return q
	}
	var s Statement
	if len(je.Statements) > 0 {
		s = je.Statements[0]
	}
	return query{SQL: s.SQL, Args: copyArgs(s.Args), id: je.JobID, retries: je.Attempt + 1}
}

// cloneQuery returns a copy of q whose Args (and any inlined originals' Args)
// share no backing storage with the input, upholding the copyArgs invariant
// for queries held inside JobError records and rebuilt retry jobs.
func cloneQuery(q query) query {
	q.Args = copyArgs(q.Args)
	if len(q.inlined) > 0 {
		cp := make([]query, len(q.inlined))
		for i, o := range q.inlined {
			o.Args = copyArgs(o.Args)
			cp[i] = o
		}
		q.inlined = cp
	}
	return q
}
