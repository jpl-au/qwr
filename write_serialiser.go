package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// WriteSerialiser manages a single worker that processes database jobs.
//
// Shutdown is driven solely by the quit channel (closed once via shutdownOnce).
// The worker selects on queue + quit only; a manager-level context never governs
// its lifecycle, so a cancelled context can no longer strand the worker (see
// refactor §2.3). The queue is never closed, so a submit racing shutdown cannot
// panic on a closed channel - submitters select on quit and back out instead,
// which removes the need for the per-submit mutex this type used to hold.
type WriteSerialiser struct {
	db           *sql.DB
	queue        chan workItem
	quit         chan struct{}
	workerWg     sync.WaitGroup
	events       *EventBus
	writeCache   *StmtCache
	shutdownOnce sync.Once

	// inFlight counts jobs that have been accepted but not yet completed: those
	// still queued plus the one executing. It is incremented just before a job is
	// enqueued and decremented when processJob finishes, so a waiter never sees an
	// executing job as idle (the gap QueueLen alone would miss). idleCh is closed
	// and replaced on every inFlight -> 0 transition, broadcasting to all waiters
	// in WaitForIdle; idleMu guards that swap.
	inFlight atomic.Int64
	idleMu   sync.Mutex
	idleCh   chan struct{}

	// Store timeout values directly
	jobTimeout         time.Duration
	transactionTimeout time.Duration
	queueSubmitTimeout time.Duration
}

type workItem struct {
	job        Job
	ctx        context.Context
	queuedAt   time.Time
	resultChan chan JobResult
	dispatch   DispatchMode
}

// NewWorkerPool creates a new worker pool for database jobs
func NewWorkerPool(db *sql.DB, queueDepth int, events *EventBus, writeCache *StmtCache, options Options) *WriteSerialiser {
	wp := &WriteSerialiser{
		db:                 db,
		queue:              make(chan workItem, queueDepth),
		quit:               make(chan struct{}),
		idleCh:             make(chan struct{}),
		events:             events,
		writeCache:         writeCache,
		jobTimeout:         options.JobTimeout,
		transactionTimeout: options.TransactionTimeout,
		queueSubmitTimeout: options.QueueSubmitTimeout,
	}

	return wp
}

// Start begins the worker processing loop.
//
// The ctx parameter no longer governs the worker lifecycle: quit is the sole
// shutdown signal (see refactor §2.3), so a cancelled manager context can never
// strand the worker. The parameter is retained for call-site compatibility and
// is removed when the actor package lands in Phase 3.
func (wp *WriteSerialiser) Start(_ context.Context) {
	wp.workerWg.Go(func() {
		wp.worker()
	})
	wp.events.Emit(Event{Type: EventWorkerStarted})
}

// Stop shuts down the worker pool. Closing quit rejects new submissions and tells
// the worker to drain whatever is already buffered before exiting. It is safe to
// call more than once; only the first call takes effect.
func (wp *WriteSerialiser) Stop() error {
	wp.shutdownOnce.Do(func() {
		close(wp.quit)

		// Wait for the worker to drain remaining buffered jobs and exit.
		wp.workerWg.Wait()

		wp.events.Emit(Event{Type: EventWorkerStopped})
	})

	return nil
}

// acquire records one more accepted-but-incomplete job. Call it immediately
// before enqueuing so a waiter can never observe the queue as empty while a job
// is about to be sent.
func (wp *WriteSerialiser) acquire() {
	wp.inFlight.Add(1)
}

// release records that a job has completed (or that an acquired job was never
// enqueued, e.g. the submit was cancelled). On the transition back to zero it
// closes and replaces idleCh, waking every waiter in WaitForIdle.
func (wp *WriteSerialiser) release() {
	if wp.inFlight.Add(-1) == 0 {
		wp.idleMu.Lock()
		close(wp.idleCh)
		wp.idleCh = make(chan struct{})
		wp.idleMu.Unlock()
	}
}

// idleSignal returns the channel that closes on the next inFlight -> 0
// transition. Callers must capture it before checking inFlight so a completion
// racing the check cannot be missed.
func (wp *WriteSerialiser) idleSignal() <-chan struct{} {
	wp.idleMu.Lock()
	defer wp.idleMu.Unlock()
	return wp.idleCh
}

// running reports whether the worker is still accepting work; it returns false
// once Stop has closed quit. The check is advisory: a caller may observe true and
// still race a concurrent Stop, in which case the submit paths select on quit and
// back out rather than send (see the Submit* methods).
func (wp *WriteSerialiser) running() bool {
	select {
	case <-wp.quit:
		return false
	default:
		return true
	}
}

// SubmitWait submits a job to the queue and waits for its result
func (wp *WriteSerialiser) SubmitWait(ctx context.Context, job Job) (JobResult, error) {
	resultChan := make(chan JobResult, 1)
	item := workItem{
		job:        job,
		ctx:        ctx,
		queuedAt:   time.Now(),
		resultChan: resultChan,
		dispatch:   DispatchSync,
	}

	wp.acquire()
	select {
	case wp.queue <- item:
		wp.events.Emit(Event{Type: EventJobQueued, JobID: job.ID(), JobType: job.Type})
	case <-ctx.Done():
		// Do not close resultChan here as the worker might be about to write to it
		wp.release()
		return JobResult{}, ctx.Err()
	case <-wp.quit:
		wp.release()
		return JobResult{}, ErrWorkerNotRunning
	}

	// The job is enqueued; processJob now owns its release. These branches just
	// stop waiting for the result, they do not undo the in-flight accounting.
	select {
	case result := <-resultChan:
		return result, result.Error()
	case <-ctx.Done():
		return JobResult{}, ctx.Err()
	case <-wp.quit:
		return JobResult{}, ErrWorkerNotRunning
	}
}

// SubmitNoWait submits a job to the queue without waiting
func (wp *WriteSerialiser) SubmitNoWait(ctx context.Context, job Job) (int64, error) {
	item := workItem{
		job:        job,
		ctx:        ctx,
		queuedAt:   time.Now(),
		resultChan: nil,
		dispatch:   DispatchAsync,
	}

	wp.acquire()
	select {
	case wp.queue <- item:
		wp.events.Emit(Event{Type: EventJobQueued, JobID: job.ID(), JobType: job.Type})
		return job.ID(), nil
	case <-ctx.Done():
		wp.release()
		return job.ID(), ctx.Err()
	case <-wp.quit:
		wp.release()
		return job.ID(), ErrWorkerNotRunning
	}
}

// SubmitWaitNoContext submits a job without using any context
func (wp *WriteSerialiser) SubmitWaitNoContext(job Job) (JobResult, error) {
	resultChan := make(chan JobResult, 1)
	item := workItem{
		job:        job,
		ctx:        nil,
		queuedAt:   time.Now(),
		resultChan: resultChan,
		dispatch:   DispatchSync,
	}

	// Fast path: a non-blocking send avoids allocating a timer in the common
	// case (queue has space). Only under contention do we fall back to a timed
	// wait, stopping the timer as soon as the send succeeds.
	wp.acquire()
	select {
	case wp.queue <- item:
	case <-wp.quit:
		wp.release()
		return JobResult{}, ErrWorkerNotRunning
	default:
		timer := time.NewTimer(wp.queueSubmitTimeout)
		select {
		case wp.queue <- item:
			timer.Stop()
		case <-timer.C:
			// Do not close resultChan to avoid a race with the worker.
			wp.release()
			return JobResult{}, ErrQueueTimeout
		case <-wp.quit:
			timer.Stop()
			wp.release()
			return JobResult{}, ErrWorkerNotRunning
		}
	}
	wp.events.Emit(Event{Type: EventJobQueued, JobID: job.ID(), JobType: job.Type})

	// The job is enqueued; processJob owns its release from here.
	select {
	case result := <-resultChan:
		return result, result.Error()
	case <-wp.quit:
		return JobResult{}, ErrWorkerNotRunning
	}
}

// SubmitNoWaitNoContext submits a job without using any context
func (wp *WriteSerialiser) SubmitNoWaitNoContext(job Job) (int64, error) {
	item := workItem{
		job:        job,
		ctx:        nil,
		queuedAt:   time.Now(),
		resultChan: nil,
		dispatch:   DispatchAsync,
	}

	// Fast path: a non-blocking send avoids allocating a timer in the common
	// case (queue has space). Only under contention do we fall back to a timed
	// wait, stopping the timer as soon as the send succeeds.
	wp.acquire()
	select {
	case wp.queue <- item:
	case <-wp.quit:
		wp.release()
		return 0, ErrWorkerNotRunning
	default:
		timer := time.NewTimer(wp.queueSubmitTimeout)
		select {
		case wp.queue <- item:
			timer.Stop()
		case <-timer.C:
			wp.release()
			return 0, ErrQueueTimeout
		case <-wp.quit:
			timer.Stop()
			wp.release()
			return 0, ErrWorkerNotRunning
		}
	}
	wp.events.Emit(Event{Type: EventJobQueued, JobID: job.ID(), JobType: job.Type})
	return job.ID(), nil
}

// worker pulls jobs off the queue until shutdown. Quit is the sole stop signal:
// a manager-level context never reaches here, so cancelling it cannot strand the
// worker (the shutdown bug this design removes; see refactor §2.3). On quit the
// worker drains any jobs already buffered, then returns - so work submitted just
// before shutdown still runs rather than vanishing.
func (wp *WriteSerialiser) worker() {
	for {
		select {
		case item := <-wp.queue:
			wp.processJob(item)

		case <-wp.quit:
			for {
				select {
				case item := <-wp.queue:
					wp.processJob(item)
				default:
					return
				}
			}
		}
	}
}

// processJob handles the execution of a single job
func (wp *WriteSerialiser) processJob(item workItem) {
	// Every enqueued item was acquired at submit time; release it here so the
	// in-flight count drops (and WaitForIdle is signalled) once the job is done.
	defer wp.release()

	queueWait := time.Since(item.queuedAt)
	start := time.Now()

	wp.events.Emit(Event{
		Type:      EventJobStarted,
		JobID:     item.job.ID(),
		JobType:   item.job.Type,
		Dispatch:  item.dispatch,
		QueueWait: queueWait,
	})

	// Execute the job, recovering any panic into a failed result so a single
	// bad job fails alone instead of crashing the worker goroutine, which would
	// take down the whole process.
	result := wp.runJob(item)

	execTime := time.Since(start)

	// Only query jobs have a single SQL statement and a retry counter.
	// Batch and transaction jobs contain multiple statements, so these
	// fields are left at zero for them.
	var jobSQL string
	var attempt int
	if item.job.Type == JobTypeQuery {
		jobSQL = item.job.Query.SQL
		attempt = item.job.Query.retries
	}

	if result.Error() != nil {
		wp.events.Emit(Event{
			Type:        EventJobFailed,
			JobID:       item.job.ID(),
			JobType:     item.job.Type,
			Dispatch:    item.dispatch,
			SQL:         jobSQL,
			QueueWait:   queueWait,
			ExecTime:    execTime,
			Err:         result.Error(),
			ErrCategory: ClassifyError(result.Error(), "job").Category,
			Attempt:     attempt,
		})
	} else {
		wp.events.Emit(Event{
			Type:      EventJobCompleted,
			JobID:     item.job.ID(),
			JobType:   item.job.Type,
			Dispatch:  item.dispatch,
			SQL:       jobSQL,
			QueueWait: queueWait,
			ExecTime:  execTime,
			Attempt:   attempt,
		})
	}

	// Deliver result if someone is waiting
	if item.resultChan != nil {
		item.resultChan <- result
		close(item.resultChan)
	}
}

// runJob executes a job and converts any panic into a failed result. A panic
// during execution (e.g. a driver panic, or the re-panic from a Transaction or
// Batch rollback) would otherwise escape the worker goroutine and crash the
// whole process; here it fails just that one job and the worker keeps running.
func (wp *WriteSerialiser) runJob(item workItem) (result JobResult) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("qwr: recovered panic in write worker",
				"job_id", item.job.ID(),
				"job_type", item.job.Type,
				"panic", r,
				"stack", string(debug.Stack()))
			result = NewQueryResult(QueryResult{
				id:  item.job.ID(),
				err: fmt.Errorf("%w: %v", ErrJobPanicked, r),
			})
		}
	}()

	switch item.job.Type {
	case JobTypeQuery:
		return wp.executeQuery(item.ctx, item.job.Query)
	case JobTypeBatch:
		return item.job.BatchJob.ExecuteWithContext(item.ctx, wp.db)
	case JobTypeTransaction:
		return item.job.Transaction.ExecuteWithContext(item.ctx, wp.db)
	case JobTypeTransactionFunc:
		return item.job.TransactionFunc.ExecuteWithContext(item.ctx, wp.db)
	default:
		return NewQueryResult(QueryResult{id: item.job.ID(), err: ErrInvalidQuery})
	}
}

// executeQuery handles Query execution with cache access
func (wp *WriteSerialiser) executeQuery(ctx context.Context, query Query) JobResult {
	start := time.Now()
	result := &QueryResult{
		id: query.id,
	}

	var sqlResult sql.Result
	var err error
	var stmt *sql.Stmt

	// Handle prepared statement execution with cache
	if query.prepared && wp.writeCache != nil {
		stmt, err = wp.writeCache.Get(wp.db, query.SQL)
		if err != nil {
			result.err = err
			result.duration = time.Since(start)
			return NewQueryResult(*result)
		}

		if ctx != nil {
			jobCtx, cancel := context.WithTimeout(ctx, wp.jobTimeout)
			defer cancel()
			sqlResult, err = stmt.ExecContext(jobCtx, query.Args...)
		} else {
			sqlResult, err = stmt.Exec(query.Args...)
		}
	} else {
		// Direct execution
		if ctx != nil {
			jobCtx, cancel := context.WithTimeout(ctx, wp.jobTimeout)
			defer cancel()
			sqlResult, err = wp.db.ExecContext(jobCtx, query.SQL, query.Args...)
		} else {
			sqlResult, err = wp.db.Exec(query.SQL, query.Args...)
		}
	}

	result.SQLResult = sqlResult
	result.err = err
	result.duration = time.Since(start)
	return NewQueryResult(*result)
}
