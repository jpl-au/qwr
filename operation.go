package qwr

import "time"

// OpResult is the outcome of a one-shot writer operation (backup, vacuum,
// checkpoint) observed through a Submit handle: how long it ran and whether it
// failed.
type OpResult struct {
	err      error
	id       JobID
	duration time.Duration
}

// ID returns the job ID of the operation.
func (r *OpResult) ID() JobID { return r.id }

// Error returns any error the operation produced.
func (r *OpResult) Error() error { return r.err }

// Duration returns how long the operation took.
func (r *OpResult) Duration() time.Duration { return r.duration }

// operation marks a job that runs a one-shot writer operation (maintenance,
// backup, attach, secure delete) through the actor for ordering. Such a job
// emits its own event family, so the actor skips the generic EventJob*
// lifecycle events (queued, started, completed, failed) for it: a VACUUM is not
// a write a throughput dashboard should count as one. It embeds job so the
// failure router can read its ID when capturing an op failure in the DLQ.
type operation interface {
	job
	isOperation()
}

// opJob runs a writer operation on the actor and emits its own lifecycle
// events. started, completed and failed are emitted around exec; a nil template
// skips that emission. The failed template is emitted with its Err filled in.
type opJob struct {
	jobID     JobID
	exec      func(e execEnv) error
	events    *EventBus
	started   *Event
	completed *Event
	failed    *Event
}

func (o *opJob) id() JobID { return o.jobID }

// jobType reports an operation. The actor skips the generic EventJob* events
// for operations, but the failure router uses it to tag a DLQ entry (§2.6).
func (o *opJob) jobType() JobType { return JobTypeOperation }

func (o *opJob) isOperation() {}

func (o *opJob) run(e execEnv) jobResult {
	start := time.Now()

	if o.started != nil {
		o.events.Emit(*o.started)
	}

	err := o.exec(e)

	if err != nil {
		if o.failed != nil {
			ev := *o.failed
			ev.Err = err
			o.events.Emit(ev)
		}
	} else if o.completed != nil {
		o.events.Emit(*o.completed)
	}

	return jobResult{
		id:    o.jobID,
		err:   err,
		value: &OpResult{id: o.jobID, err: err, duration: time.Since(start)},
	}
}
