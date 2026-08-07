package qwr

import "time"

// disposition is one failure a completed job produced: the record to file, and
// what may be done about it. Each job shape reports its own, so the router
// applies retry and dead-letter policy without knowing which shape it came from.
//
// A shape reports what it knows; the manager decides what happens. A query knows
// it is one statement, a batch knows which of its members committed, a combined
// INSERT knows the rows it was built from. None of them know the retry limits or
// own the queues.
type disposition struct {
	// jobErr is the record filed in the retry backlog or the dead-letter queue.
	jobErr JobError

	// retry resubmits this failure if it is retriable and attempts remain. Nil
	// for shapes that are never resubmitted automatically.
	retry job

	// terminal files the record in the dead-letter queue whatever the error
	// classification says. It marks a failure that must never be resubmitted
	// even though it looks retriable: a statement a panic touched, whose fate is
	// unknown, or a heavyweight one-shot that is not replayed.
	terminal bool

	// fanOut holds the statements a combined multi-row INSERT was built from.
	// Only such a group sets it. The group keeps its combined shape while a
	// retry is still worth making, and falls back to these originals once the
	// failure is terminal or the retries are spent, so only rows that really
	// fail are recorded.
	fanOut []Query
}

// queryDisposition builds the disposition for one failed statement.
func queryDisposition(q Query, runErr error, elapsed time.Duration, retry job) disposition {
	return disposition{
		jobErr: queryJobError(q, runErr, elapsed),
		retry:  retry,
		fanOut: q.inlined,
	}
}

func (j bareQuery) dispositions(res jobResult, elapsed time.Duration) []disposition {
	return []disposition{queryDisposition(j.Query, res.err, elapsed, j.retry())}
}

func (j ctxQuery) dispositions(res jobResult, elapsed time.Duration) []disposition {
	d := queryDisposition(j.Query, res.err, elapsed, j.retry())
	// Record the tier so a manual RetryJob replay rebuilds the job on the path
	// it failed on instead of silently demoting it to the bare one.
	d.jobErr.ctxTier = true
	d.jobErr.ctxTimeout = j.timeout
	return []disposition{d}
}

// txDisposition builds the single grouped record for a failed declarative
// transaction. A transaction fails as one unit, so its statements are captured
// together and the whole transaction is what gets retried.
func txDisposition(j txJob, runErr error, elapsed time.Duration, retry job) disposition {
	qwrErr := ClassifyError(runErr, "async_transaction")
	return disposition{
		jobErr: JobError{
			JobID:      j.id(),
			JobType:    JobTypeTransaction,
			Statements: j.statements(),
			Err:        runErr,
			Category:   qwrErr.Category,
			Attempt:    j.attempt(),
			timestamp:  time.Now(),
			duration:   elapsed,
			strategy:   qwrErr.Strategy,
		},
		retry: retry,
	}
}

func (j bareTx) dispositions(res jobResult, elapsed time.Duration) []disposition {
	return []disposition{txDisposition(j, res.err, elapsed, j.retry())}
}

func (j ctxTx) dispositions(res jobResult, elapsed time.Duration) []disposition {
	d := txDisposition(j, res.err, elapsed, j.retry())
	d.jobErr.ctxTier = true
	return []disposition{d}
}

// dispositions reports none for a callback transaction. qwr never sees the
// closure's statements, so there is nothing to record or replay; the outcome
// reaches the caller through the handle alone.
func (j bareTxFunc) dispositions(jobResult, time.Duration) []disposition { return nil }

func (j ctxTxFunc) dispositions(jobResult, time.Duration) []disposition { return nil }

// dispositions reports one terminal record. An operation carries no statements
// and is a heavyweight one-shot, so it is captured as the async backstop and
// never resubmitted, however its error classifies. It has already announced
// itself through its own event family.
//
// The record carries no retry strategy, so it would dead-letter even without
// the terminal flag. The flag is kept because that is incidental: it states the
// rule here rather than resting on an unset field elsewhere, and a later change
// that gave operation records a strategy would otherwise make them retriable by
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
func (j bareBatch) dispositions(res jobResult, elapsed time.Duration) []disposition {
	// Batch execution recovers its own panics and always returns a typed result,
	// so the assertion should always hold. An empty result records every member
	// below as a backstop, so none can vanish.
	br, ok := res.value.(*batchResult)
	if !ok {
		br = &batchResult{}
	}

	var out []disposition
	for i, q := range j.batch.Queries {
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
		out = append(out, queryDisposition(q, qr.Error(), elapsed, bareQuery{Query: retried}))
	}
	return out
}
