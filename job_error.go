package qwr

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Statement is one SQL statement and its arguments, as captured in a JobError.
// A single-query failure records one statement; a batch or declarative-
// transaction failure records one per member; a callback-transaction failure
// records none, because qwr never sees the closure's statements.
type Statement struct {
	SQL  string
	Args []any
}

// JobError is the record of a failed async job, held in the retry backlog or
// the dead-letter queue. One record type serves every job type: Statements
// carries the job's own statements, so a consumer inspects a single-query,
// batch, or transaction failure the same way.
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

	// withContext records that the failed job ran on the context path, and
	// timeout records the JobTimeout it carried (query entries only; a
	// transaction takes TransactionTimeout from the manager options at
	// execution). A manual RetryJob replay uses them to rebuild the job on the
	// path it failed on, mirroring the scheduler's automatic retries, instead
	// of silently demoting it to the default (uncancellable) path.
	withContext bool
	timeout     time.Duration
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
