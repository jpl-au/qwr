package qwr

// operation marks a job that runs a one-shot writer operation (maintenance,
// backup, attach, secure delete) through the actor for ordering. Such a job
// emits its own event family, so the actor skips the generic EventJob*
// lifecycle events (queued, started, completed, failed) for it: a VACUUM is not
// a write a throughput dashboard should count as one.
type operation interface {
	isOperation()
}

// opJob runs a writer operation on the actor and emits its own lifecycle
// events. started, completed and failed are emitted around exec; a nil template
// skips that emission. The failed template is emitted with its Err filled in.
type opJob struct {
	jobID     int64
	exec      func(e execEnv) error
	events    *EventBus
	started   *Event
	completed *Event
	failed    *Event
}

func (o *opJob) id() int64 { return o.jobID }

// jobType is unused for operations: the actor skips the generic EventJob*
// events for them, so this value is never read off the wire.
func (o *opJob) jobType() JobType { return JobTypeQuery }

func (o *opJob) isOperation() {}

func (o *opJob) run(e execEnv) jobResult {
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

	return jobResult{id: o.jobID, err: err}
}
