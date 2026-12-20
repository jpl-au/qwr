package qwr

import "time"

// disposition is one failure a completed job produced: the record to file, and
// what may be done about it. Each job type reports its own, so the router
// applies retry and dead-letter policy without knowing which job type it came from.
//
// Each job type reports what it knows; the manager decides what happens. A
// query knows it is one statement, a batch knows which of its members
// committed, a combined INSERT knows the rows it was built from. None of them
// know the retry limits or own the queues.
type disposition struct {
	// jobErr is the record filed in the retry backlog or the dead-letter queue.
	jobErr JobError

	// retry resubmits this failure if it is retryable and attempts remain. Nil
	// for job types that are never resubmitted automatically.
	retry job

	// terminal files the record in the dead-letter queue whatever the error
	// classification says. It marks a failure that must never be resubmitted
	// even though it looks retryable: a statement a panic touched, whose fate is
	// unknown, or a heavyweight one-shot that is not replayed.
	terminal bool

	// fanOut holds the statements a combined multi-row INSERT was built from.
	// Only such a group sets it. The group stays combined while a retry is
	// still worth making, and falls back to these originals once the failure
	// is terminal or the retries are spent, so only rows that really fail are
	// recorded.
	fanOut []query
}

// queryDisposition builds the disposition for one failed statement.
func queryDisposition(q query, runErr error, elapsed time.Duration, retry job) disposition {
	return disposition{
		jobErr: queryJobError(q, runErr, elapsed),
		retry:  retry,
		fanOut: q.inlined,
	}
}

func (j queryJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	return []disposition{queryDisposition(j.query, res.err, elapsed, j.retry())}
}

func (j ctxQueryJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	d := queryDisposition(j.query, res.err, elapsed, j.retry())
	// Record that the job ran with a context so a manual RetryJob replay
	// rebuilds it on the context path instead of silently demoting it to the
	// default path.
	d.jobErr.withContext = true
	d.jobErr.timeout = j.timeout
	return []disposition{d}
}

// txDisposition builds the single grouped record for a failed declarative
// transaction. A transaction fails as one unit, so its statements are captured
// together and the whole transaction is what gets retried.
func txDisposition(tx *Transaction, runErr error, elapsed time.Duration, retry job) disposition {
	qwrErr := ClassifyError(runErr, "async_transaction")
	return disposition{
		jobErr: JobError{
			JobID:      tx.id,
			JobType:    JobTypeTransaction,
			Statements: statementsOf(tx.queries),
			Err:        runErr,
			Category:   qwrErr.Category,
			Attempt:    tx.retries,
			timestamp:  time.Now(),
			duration:   elapsed,
			strategy:   qwrErr.Strategy,
		},
		retry: retry,
	}
}

func (j txJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	return []disposition{txDisposition(j.tx, res.err, elapsed, j.retry())}
}

func (j ctxTxJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	d := txDisposition(j.tx, res.err, elapsed, j.retry())
	d.jobErr.withContext = true
	return []disposition{d}
}

// dispositions reports none for a callback transaction. qwr never sees the
// closure's statements, so there is nothing to record or replay; the outcome
// reaches the caller through the handle alone.
func (j txFuncJob) dispositions(jobResult, time.Duration) []disposition { return nil }

func (j ctxTxFuncJob) dispositions(jobResult, time.Duration) []disposition { return nil }

// dispositions reports one terminal record. An operation carries no statements
// and is a heavyweight one-shot, so it is captured as the async backstop and
// never resubmitted, however its error classifies. It has already announced
// itself through its own event family.
//
// The record carries no retry strategy, so it would dead-letter even without
// the terminal flag. The flag is kept because that is incidental: it states the
// rule here rather than resting on an unset field elsewhere, and a later change
// that gave operation records a strategy would otherwise make them retryable by
// accident.
func (o *opJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	return []disposition{{
		terminal: true,
		jobErr: JobError{
			JobID:     o.jobID,
			JobType:   JobTypeOperation,
			Err:       res.err,
			Category:  ClassifyError(res.err, "async_operation").Category,
			timestamp: time.Now(),
			duration:  elapsed,
		},
	}}
}

// dispositions reports one per failed member. A batch is best effort, so its
// members succeed and fail independently and are routed the same way: this is
// the only place that knows a batch result maps back to member statements, or
// that a member may be a combined INSERT group.
func (b batchJob) dispositions(res jobResult, elapsed time.Duration) []disposition {
	// Batch execution recovers its own panics and always returns a typed result,
	// so the assertion should always hold. An empty result records every member
	// below as a backstop, so none can vanish.
	br, ok := res.value.(*batchResult)
	if !ok {
		br = &batchResult{}
	}

	var out []disposition
	for i, q := range b.Queries {
		var qr *QueryResult
		if i < len(br.Results) {
			qr = br.Results[i]
		}

		// No result means a panic stopped this member running, or stopped it
		// finishing, leaving its fate unknown. Nothing a panic touched is
		// resubmitted; the caller's own statements are recorded instead.
		if qr == nil {
			for _, orig := range expandInlined(q) {
				out = append(out, disposition{
					jobErr:   queryJobError(orig, res.err, elapsed),
					terminal: true,
				})
			}
			continue
		}

		// A committed member is done. Routing it again would re-apply a write
		// that is already in the file.
		if qr.Error() == nil {
			continue
		}

		// A failed statement's implicit transaction rolled back, so routing it
		// on its own is safe.
		retried := q
		retried.retries++
		out = append(out, queryDisposition(q, qr.Error(), elapsed, queryJob{query: retried}))
	}
	return out
}
