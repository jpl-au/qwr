package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"time"
)

// job is the actor's unit of work. It knows nothing about contexts: the
// ctx-aware concrete variants carry their own ctx and execution timeout, while
// the bare variants have no context on their path at all (see refactor §2.1).
// The actor dequeues a job, runs it, and routes the jobResult.
type job interface {
	id() int64
	jobType() JobType
	run(e execEnv) jobResult
}

// execEnv is what a job runs against: the writer pool and its statement cache. The
// pool's MaxOpenConns(1) is the serialisation point, so the actor never pins a
// connection (refactor §2.1); jobs that need a dedicated *sql.Conn acquire one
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
	id      int64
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
)

// queryJob is implemented by the single-statement query variants (bare and
// ctx). The failure router uses it to extract the failed query and rebuild a
// retry job carrying an incremented attempt count, without caring which ctx
// variant produced it.
type queryJob interface {
	job
	query() Query
	retry() job
}

// bareQuery is the zero-ctx query variant. Its run has no context on its path:
// it uses db.Exec / stmt.Exec directly and honours no per-job timeout.
type bareQuery struct {
	Query
}

func (j bareQuery) id() int64        { return j.Query.id }
func (j bareQuery) jobType() JobType { return JobTypeQuery }
func (j bareQuery) query() Query     { return j.Query }

func (j bareQuery) retry() job {
	q := j.Query
	q.retries++
	return bareQuery{Query: q}
}

func (j bareQuery) run(e execEnv) jobResult {
	start := time.Now()
	res := &QueryResult{id: j.Query.id}

	if j.prepared && e.writeCache != nil {
		stmt, err := e.writeCache.Get(e.db, j.SQL)
		if err != nil {
			res.err = err
			res.duration = time.Since(start)
			return jobResult{id: j.Query.id, err: err, value: res, sql: j.SQL, attempt: j.retries}
		}
		res.SQLResult, res.err = stmt.Exec(j.Args...)
	} else {
		res.SQLResult, res.err = e.db.Exec(j.SQL, j.Args...)
	}

	res.duration = time.Since(start)
	return jobResult{id: j.Query.id, err: res.err, value: res, sql: j.SQL, attempt: j.retries}
}

// ctxQuery is the ctx-aware query variant. It carries the caller's ctx and the
// JobTimeout, wrapping execution with context.WithTimeout and using ExecContext.
type ctxQuery struct {
	Query
	ctx     context.Context
	timeout time.Duration
}

func (j ctxQuery) id() int64        { return j.Query.id }
func (j ctxQuery) jobType() JobType { return JobTypeQuery }
func (j ctxQuery) query() Query     { return j.Query }

func (j ctxQuery) retry() job {
	q := j.Query
	q.retries++
	return ctxQuery{Query: q, ctx: j.ctx, timeout: j.timeout}
}

func (j ctxQuery) run(e execEnv) jobResult {
	start := time.Now()
	res := &QueryResult{id: j.Query.id}

	ctx, cancel := context.WithTimeout(j.ctx, j.timeout)
	defer cancel()

	if j.prepared && e.writeCache != nil {
		stmt, err := e.writeCache.Get(e.db, j.SQL)
		if err != nil {
			res.err = err
			res.duration = time.Since(start)
			return jobResult{id: j.Query.id, err: err, value: res, sql: j.SQL, attempt: j.retries}
		}
		res.SQLResult, res.err = stmt.ExecContext(ctx, j.Args...)
	} else {
		res.SQLResult, res.err = e.db.ExecContext(ctx, j.SQL, j.Args...)
	}

	res.duration = time.Since(start)
	return jobResult{id: j.Query.id, err: res.err, value: res, sql: j.SQL, attempt: j.retries}
}

// bareTx / ctxTx wrap a declarative Transaction. Both delegate to
// Transaction.execute; the ctx variant passes its ctx (which switches on the
// TransactionTimeout), the bare variant passes nil.
type bareTx struct{ tx *Transaction }

func (j bareTx) id() int64        { return j.tx.id }
func (j bareTx) jobType() JobType { return JobTypeTransaction }

func (j bareTx) run(e execEnv) jobResult {
	tr := j.tx.execute(nil, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

type ctxTx struct {
	tx  *Transaction
	ctx context.Context
}

func (j ctxTx) id() int64        { return j.tx.id }
func (j ctxTx) jobType() JobType { return JobTypeTransaction }

func (j ctxTx) run(e execEnv) jobResult {
	tr := j.tx.execute(j.ctx, e.db)
	return jobResult{id: tr.id, err: tr.err, value: tr}
}

// bareTxFunc / ctxTxFunc wrap a callback transaction.
type bareTxFunc struct{ tf *TransactionFunc }

func (j bareTxFunc) id() int64        { return j.tf.id }
func (j bareTxFunc) jobType() JobType { return JobTypeTransactionFunc }

func (j bareTxFunc) run(e execEnv) jobResult {
	r := j.tf.execute(nil, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

type ctxTxFunc struct {
	tf  *TransactionFunc
	ctx context.Context
}

func (j ctxTxFunc) id() int64        { return j.tf.id }
func (j ctxTxFunc) jobType() JobType { return JobTypeTransactionFunc }

func (j ctxTxFunc) run(e execEnv) jobResult {
	r := j.tf.execute(j.ctx, e.db)
	return jobResult{id: r.id, err: r.err, value: r}
}

// batchOp is implemented by the batch variants so the failure router can route
// each failed member statement individually (best-effort, §2.7).
type batchOp interface {
	batchQueries() []Query
}

// bareBatch / ctxBatch wrap an auto-batcher batchJob.
type bareBatch struct{ batch batchJob }

func (j bareBatch) batchQueries() []Query { return j.batch.Queries }
func (j ctxBatch) batchQueries() []Query  { return j.batch.Queries }

func (j bareBatch) id() int64        { return j.batch.id }
func (j bareBatch) jobType() JobType { return JobTypeBatch }

func (j bareBatch) run(e execEnv) jobResult {
	br := j.batch.execute(nil, e.db)
	return jobResult{id: br.id, err: br.err, value: br}
}

type ctxBatch struct {
	batch batchJob
	ctx   context.Context
}

func (j ctxBatch) id() int64        { return j.batch.id }
func (j ctxBatch) jobType() JobType { return JobTypeBatch }

func (j ctxBatch) run(e execEnv) jobResult {
	br := j.batch.execute(j.ctx, e.db)
	return jobResult{id: br.id, err: br.err, value: br}
}

// JobError represents an error that occurred during async job execution
type JobError struct {
	Query       Query         // The query that failed
	err         error         // The error that occurred
	timestamp   time.Time     // When the error occurred
	duration    time.Duration // How long the job took before failing
	errType     *QWRError     // Classification of the error
	nextRetryAt time.Time     // When to attempt next retry
}

func (je JobError) ID() int64 {
	return je.Query.ID()
}

// String returns a string representation of the error
func (je JobError) String() string {
	return fmt.Sprintf("JobError{ID:%d, Error:%v, Timestamp:%v, Retries:%d}",
		je.Query.ID(), je.err, je.timestamp.Format(time.RFC3339), je.Query.retries)
}

// SQL returns the SQL statement and arguments
func (je JobError) SQL() (string, []any) {
	return je.Query.SQL, je.Query.Args
}

// Age returns how long ago the error occurred
func (je JobError) Age() time.Duration {
	return time.Since(je.timestamp)
}

// Err returns the underlying error that caused the failure. Use it with
// errors.Is / errors.As to match against specific causes.
func (je JobError) Err() error {
	return je.err
}

// Retriable reports whether the failure was classified as retriable.
func (je JobError) Retriable() bool {
	return je.errType != nil && je.errType.IsRetriable()
}

// Category returns the classified category of the failure, or
// ErrorCategoryUnknown if it was not classified.
func (je JobError) Category() ErrorCategory {
	if je.errType == nil {
		return ErrorCategoryUnknown
	}
	return je.errType.Category
}

// Strategy returns the retry strategy classified for the failure, or
// RetryStrategyNone if it was not classified.
func (je JobError) Strategy() RetryStrategy {
	if je.errType == nil {
		return RetryStrategyNone
	}
	return je.errType.Strategy
}

// maxRetryDelay caps the exponential backoff. It stops the computed delay from
// overflowing time.Duration (int64 nanoseconds) at high retry counts and bounds
// how long a retriable job waits between attempts.
const maxRetryDelay = time.Hour

// CalculateNextRetry sets the next retry time using exponential backoff with
// jitter to prevent synchronised retry storms. The delay is baseDelay doubled
// once per prior attempt, capped at maxRetryDelay so it cannot overflow
// regardless of the retry count.
func (je *JobError) CalculateNextRetry(baseDelay time.Duration) {
	delay := baseDelay
	for range je.Query.retries {
		// Cap before doubling so delay*2 can never overflow.
		if delay >= maxRetryDelay/2 {
			delay = maxRetryDelay
			break
		}
		delay *= 2
	}

	// Add ±25% jitter. Guard against a non-positive span, which would make
	// rand.N panic (e.g. when baseDelay is zero).
	if variation := delay / 4; variation > 0 {
		delay += rand.N(variation*2) - variation
	}

	je.nextRetryAt = time.Now().Add(delay)
}

// ShouldRetry determines if this error should be retried based on error type and retry count
func (je JobError) ShouldRetry(maxRetries int) bool {
	return je.errType != nil && je.errType.IsRetriable() && je.Query.retries < maxRetries
}

// CreateRetryQuery creates a new query for retry with incremented retry count
func (je JobError) CreateRetryQuery() Query {
	retryQuery := je.Query
	retryQuery.retries++
	return retryQuery
}
