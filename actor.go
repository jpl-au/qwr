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

// actor owns the writer connection and processes queued jobs one at a time, in
// order. It is the default ordered path; Write() bypasses it by going straight
// to the 1-conn writer pool. The actor consumes the small
// job interface and knows nothing about contexts: a ctx-aware job carries its
// own ctx and execution deadline.
//
// Shutdown is driven solely by the quit channel (closed once via shutdownOnce).
// The actor selects on queue + quit only; a manager-level context never governs
// its lifecycle, so a cancelled context can no longer strand it.
// The queue is never closed, so a submit racing shutdown cannot panic on a
// closed channel: submitters select on quit and back out instead, and the
// stopMu/stopped gate guarantees any send that does win its select lands
// before drainAndStop collects the leftovers.
type actor struct {
	db           *sql.DB
	queue        chan workItem
	quit         chan struct{}
	abandon      chan struct{}
	workerWg     sync.WaitGroup
	events       *EventBus
	writeCache   *stmtCache
	logger       *slog.Logger // nil means slog.Default()
	shutdownOnce sync.Once
	abandonOnce  sync.Once

	// stopMu and stopped close the submit-vs-shutdown race. enqueue holds the
	// read lock across its send; drainAndStop sets stopped under the write
	// lock after the worker has exited and before collecting leftovers. A
	// send that wins its select therefore lands before collection, and a
	// submitter arriving later is turned away, so an accepted job can never
	// be stranded on the queue. Without the gate, quit closed plus a queue
	// with space makes both select cases ready and Go picks randomly.
	// In-flight read lockers resolve promptly once quit is closed (every
	// blocking select includes quit), so the closer is never held up.
	stopMu  sync.RWMutex
	stopped bool

	// inFlight counts jobs that have been accepted but not yet completed: those
	// still queued, the one executing, plus any failed async completion handed to
	// the router but not yet routed. It is incremented just before a job is
	// enqueued and decremented when processJob finishes; a failed async job
	// re-acquires before it is handed to the router and is released once the router
	// has routed it, so a waiter never sees idle while a synchronous inline-INSERT
	// fallback is still resubmitting its rows. idleCh is closed
	// and replaced on every inFlight -> 0 transition, broadcasting to all waiters
	// in WaitForIdle; idleMu guards the swap.
	inFlight atomic.Int64
	idleMu   sync.Mutex
	idleCh   chan struct{}

	// done carries failed jobs to the failure router. The
	// actor sends; the router drains it and exits when it is closed at
	// shutdown. Buffered so a brief routing lag does not stall the actor; a
	// full buffer blocks the actor's send, which is intentional backpressure.
	done chan completion

	queueSubmitTimeout time.Duration

	// warnAt / criticalAt are the queue depths (absolute, derived from the
	// configured percentages) at which the backpressure state-edge events fire;
	// zero means that threshold is disabled. zone records the depth band the
	// queue is currently in so each crossing emits exactly once;
	// depthMu guards the compare-and-update.
	warnAt     int
	criticalAt int
	depthMu    sync.Mutex
	zone       queueZone
}

// queueZone is the depth band the actor's queue is currently in. The zero value
// (zoneNormal) is the natural starting state: an empty queue is below every
// threshold.
type queueZone int

const (
	zoneNormal queueZone = iota
	zoneWarn
	zoneCritical
)

// completion is a finished job handed to the failure router: the job itself
// (so a retriable query can be rebuilt), its result, how it was dispatched,
// and how long it ran.
type completion struct {
	job      job
	result   jobResult
	dispatch DispatchMode
	execTime time.Duration
}

// workItem is one unit on the actor's queue: the job plus the bookkeeping the
// actor needs (submit time, optional result channel for blocking callers, and
// the dispatch mode that decides how a failure is routed).
type workItem struct {
	job      job
	dispatch DispatchMode
	queuedAt time.Time
	// sink receives the result for callers that observe it (Exec via
	// submitWait, Submit via the AsyncResult handle). nil for fire-and-forget.
	sink *pendingResult
}

// resolve delivers res to a caller waiting on this item, if one is. Every
// accepted item resolves exactly once: after execution in processJob, or
// through abandon when the drain never ran it.
func (item workItem) resolve(res jobResult) {
	if item.sink == nil {
		return
	}
	item.sink.res = res
	close(item.sink.done)
}

// newActor creates an actor bound to the writer pool and its statement cache.
func newActor(db *sql.DB, queueDepth int, events *EventBus, writeCache *stmtCache, options Options) *actor {
	return &actor{
		db:                 db,
		queue:              make(chan workItem, queueDepth),
		quit:               make(chan struct{}),
		abandon:            make(chan struct{}),
		idleCh:             make(chan struct{}),
		done:               make(chan completion, queueDepth*2),
		events:             events,
		writeCache:         writeCache,
		logger:             options.Logger,
		queueSubmitTimeout: options.QueueSubmitTimeout,
		warnAt:             depthThreshold(queueDepth, options.WarnQueueDepthPct),
		criticalAt:         depthThreshold(queueDepth, options.CriticalQueueDepthPct),
	}
}

// depthThreshold converts a percentage of the queue depth into an absolute
// depth, returning 0 (disabled) for a non-positive percentage.
func depthThreshold(queueDepth, pct int) int {
	if pct <= 0 {
		return 0
	}
	return queueDepth * pct / 100
}

// Start begins the actor's processing loop.
func (a *actor) Start() {
	a.workerWg.Go(func() {
		a.run()
	})
	a.events.Emit(Event{Type: EventWorkerStarted})
}

// shutdownDrainTick is how often EventShutdownDraining fires while the actor's
// queue is draining at shutdown. It only matters for drains long enough to span
// a tick; a fast clean drain emits no draining events.
const shutdownDrainTick = time.Second

// drainAndStop shuts the actor down and returns the jobs that were still queued
// but did not run. Closing quit rejects new submissions and tells the worker to
// drain whatever is buffered before exiting. The wait for that drain is bounded
// by drainCtx (nil waits indefinitely); when drainCtx expires, or when abort is
// true, the worker is told to abandon the rest of the queue (a job already
// executing always runs to completion), and the leftover items are returned for
// the caller to route to the dead-letter queue. Safe to call
// more than once; only the first call drives the shutdown.
func (a *actor) drainAndStop(drainCtx context.Context, abort bool) []workItem {
	a.shutdownOnce.Do(func() { close(a.quit) })

	if abort {
		a.abandonOnce.Do(func() { close(a.abandon) })
	}

	waited := make(chan struct{})
	go func() {
		a.workerWg.Wait()
		close(waited)
	}()

	var ctxDone <-chan struct{}
	if drainCtx != nil {
		ctxDone = drainCtx.Done()
	}

	ticker := time.NewTicker(shutdownDrainTick)
	defer ticker.Stop()

	for draining := true; draining; {
		select {
		case <-waited:
			draining = false
		case <-ctxDone:
			// Deadline expired: stop draining and leave the rest for routing.
			a.abandonOnce.Do(func() { close(a.abandon) })
			<-waited
			draining = false
		case <-ticker.C:
			a.events.Emit(Event{Type: EventShutdownDraining, PendingCount: len(a.queue)})
		}
	}

	a.events.Emit(Event{Type: EventWorkerStopped})

	// The worker has exited. Bar further sends before collecting: in-flight
	// enqueues (holding the read lock) finish first, so every accepted job is
	// either already in the queue for collection below or was rejected.
	a.stopMu.Lock()
	a.stopped = true
	a.stopMu.Unlock()

	// Collect whatever is still buffered; these jobs never ran.
	var remaining []workItem
	for {
		select {
		case item := <-a.queue:
			remaining = append(remaining, item)
		default:
			return remaining
		}
	}
}

// acquire records one more accepted-but-incomplete job. Call it immediately
// before enqueuing so a waiter can never observe the queue as empty while a job
// is about to be sent.
func (a *actor) acquire() {
	a.inFlight.Add(1)
}

// release records that a job has completed (or that an acquired job was never
// enqueued, e.g. the submit was cancelled). On the transition back to zero it
// closes and replaces idleCh, waking every waiter in WaitForIdle.
func (a *actor) release() {
	if a.inFlight.Add(-1) == 0 {
		a.idleMu.Lock()
		close(a.idleCh)
		a.idleCh = make(chan struct{})
		a.idleMu.Unlock()
	}
}

// idleSignal returns the channel that closes on the next inFlight -> 0
// transition. Callers must capture it before checking inFlight so a completion
// racing the check cannot be missed.
func (a *actor) idleSignal() <-chan struct{} {
	a.idleMu.Lock()
	defer a.idleMu.Unlock()
	return a.idleCh
}

// zoneFor maps a queue depth to its band, treating a zero threshold as
// disabled (that band can never be entered).
func (a *actor) zoneFor(depth int) queueZone {
	if a.criticalAt > 0 && depth >= a.criticalAt {
		return zoneCritical
	}
	if a.warnAt > 0 && depth >= a.warnAt {
		return zoneWarn
	}
	return zoneNormal
}

// checkDepth samples the queue depth and emits a backpressure state-edge event
// when the depth band changes. It is called after each dequeue
// (depth fell); the enqueue paths use depthCrossing directly so the emit runs
// after stopMu is released.
func (a *actor) checkDepth() {
	if emit := a.depthCrossing(); emit != nil {
		emit()
	}
}

// depthCrossing samples the queue depth and advances the band, returning the
// state-edge emit to run (nil when the band is unchanged). The compare-and-set
// of the current band is guarded so concurrent producers and the actor never
// double-emit a crossing. The emit is returned rather than fired because user
// handlers must never run under stopMu: a handler that submits re-enters the
// read lock, and once a stop has the write lock pending, that recursive read
// lock deadlocks the manager.
func (a *actor) depthCrossing() func() {
	if a.warnAt <= 0 && a.criticalAt <= 0 {
		return nil // backpressure events disabled
	}

	depth := len(a.queue)

	a.depthMu.Lock()
	old := a.zone
	z := a.zoneFor(depth)
	a.zone = z
	a.depthMu.Unlock()

	if z == old {
		return nil
	}

	// Ascending crossings name the band entered (a normal -> critical jump emits
	// Critical only); descending back to normal emits Drained. A critical -> warn
	// step emits nothing: Drained is reserved for falling below the warn line.
	switch {
	case z > old && z == zoneCritical:
		return func() { a.emitDepth(EventQueueDepthCritical, depth) }
	case z > old && z == zoneWarn:
		return func() { a.emitDepth(EventQueueDepthWarn, depth) }
	case z < old && z == zoneNormal:
		return func() { a.emitDepth(EventQueueDrained, depth) }
	}
	return nil
}

// emitDepth emits a backpressure event carrying the current depth and capacity.
func (a *actor) emitDepth(t EventType, depth int) {
	a.events.Emit(Event{Type: t, Depth: depth, Capacity: cap(a.queue)})
}

// running reports whether the actor is still accepting work; it returns false
// once Stop has closed quit. The check is advisory: a caller may observe true
// and still race a concurrent Stop, in which case the submit paths select on
// quit and back out rather than send.
func (a *actor) running() bool {
	select {
	case <-a.quit:
		return false
	default:
		return true
	}
}

// enqueue places item on the queue, bounded by the submit-step wait: the
// earliest of the caller's ctx deadline (when ctx is non-nil) and
// QueueSubmitTimeout. A non-blocking send avoids allocating a
// timer in the common case where the queue has space. enqueue owns the
// acquire/release balance for a failed submit.
func (a *actor) enqueue(ctx context.Context, item workItem) error {
	emit, err := a.enqueueGated(ctx, item)
	if emit != nil {
		emit()
	}
	return err
}

// enqueueGated is enqueue's lock-holding core. Any backpressure event is
// returned as a pending emit instead of being fired here: user handlers must
// never run under stopMu, where a handler that submits re-enters the read
// lock and deadlocks against a pending drainAndStop write lock.
func (a *actor) enqueueGated(ctx context.Context, item workItem) (emit func(), err error) {
	a.acquire()

	// Hold the read lock across the send so a successful enqueue is
	// guaranteed to happen before drainAndStop's leftover collection.
	a.stopMu.RLock()
	defer a.stopMu.RUnlock()
	if a.stopped {
		a.release()
		return nil, ErrWorkerNotRunning
	}

	// Fast path: the queue has space.
	select {
	case a.queue <- item:
		return a.depthCrossing(), nil
	case <-a.quit:
		a.release()
		return nil, ErrWorkerNotRunning
	default:
	}

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	timer := time.NewTimer(a.queueSubmitTimeout)
	defer timer.Stop()

	select {
	case a.queue <- item:
		return a.depthCrossing(), nil
	case <-ctxDone:
		a.release()
		return nil, ctx.Err()
	case <-timer.C:
		// The queue stayed at capacity for the whole submit window: surface the
		// saturation as a state event before rejecting.
		a.release()
		depth := len(a.queue)
		return func() { a.emitDepth(EventQueueFull, depth) }, ErrQueueTimeout
	case <-a.quit:
		a.release()
		return nil, ErrWorkerNotRunning
	}
}

// emitQueued emits EventJobQueued with the per-submission canonical fields: the
// dispatch mode, plus the queue depth and in-flight count observed just after
// the job entered the queue. Operations emit their own
// event family, so callers skip this for them.
func (a *actor) emitQueued(j job, dispatch DispatchMode) {
	a.events.Emit(Event{
		Type:               EventJobQueued,
		JobID:              j.id(),
		JobType:            j.jobType(),
		Dispatch:           dispatch,
		QueueDepthAtSubmit: len(a.queue),
		InFlightAtSubmit:   int(a.inFlight.Load()),
	})
}

// submit queues a job without waiting for its result (the Async path). It
// returns the job ID and any submit-step error.
func (a *actor) submit(ctx context.Context, j job, dispatch DispatchMode) (JobID, error) {
	item := workItem{job: j, dispatch: dispatch, queuedAt: time.Now()}
	if err := a.enqueue(ctx, item); err != nil {
		return j.id(), err
	}
	if _, op := j.(operation); !op {
		a.emitQueued(j, dispatch)
	}
	return j.id(), nil
}

// trySubmit queues a job only if the queue has space right now, never waiting
// for a slot. It exists for the failure router and the retry scheduler: both
// feed jobs back into the queue that only the actor drains, and both sit
// downstream of the actor's completion handoff, so waiting for space there is
// a cycle - the actor may be blocked handing them the next completion.
func (a *actor) trySubmit(j job, dispatch DispatchMode) (JobID, error) {
	item := workItem{job: j, dispatch: dispatch, queuedAt: time.Now()}
	emit, err := a.tryEnqueue(item)
	if emit != nil {
		emit()
	}
	if err != nil {
		return j.id(), err
	}
	if _, op := j.(operation); !op {
		a.emitQueued(j, dispatch)
	}
	return j.id(), nil
}

// tryEnqueue is enqueueGated's fast path alone: it places item only if the
// queue has space right now, returning ErrQueueFull otherwise. Gating, the
// acquire/release balance, and the pending-emit contract mirror enqueueGated
// exactly.
func (a *actor) tryEnqueue(item workItem) (emit func(), err error) {
	a.acquire()

	a.stopMu.RLock()
	defer a.stopMu.RUnlock()
	if a.stopped {
		a.release()
		return nil, ErrWorkerNotRunning
	}

	select {
	case a.queue <- item:
		return a.depthCrossing(), nil
	case <-a.quit:
		a.release()
		return nil, ErrWorkerNotRunning
	default:
		a.release()
		return nil, ErrQueueFull
	}
}

// submitWait queues a job and blocks until it resolves (the Exec path). The
// returned error is the submit-step or wait error only; the job's own execution
// error travels in the jobResult and is surfaced by the caller.
func (a *actor) submitWait(ctx context.Context, j job, dispatch DispatchMode) (jobResult, error) {
	sink := newPendingResult()
	item := workItem{job: j, dispatch: dispatch, queuedAt: time.Now(), sink: sink}

	if err := a.enqueue(ctx, item); err != nil {
		return jobResult{}, err
	}
	if _, op := j.(operation); !op {
		a.emitQueued(j, dispatch)
	}

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	// The job is enqueued, so it is guaranteed to resolve: the worker either
	// runs it (closing sink.done) or, at shutdown, the closer abandons it and
	// resolves the sink with ErrManagerClosed. Waiting on sink.done (not quit)
	// is what closes the sync false-failure window: a job that actually ran is
	// never reported as ErrWorkerNotRunning just because shutdown raced it.
	select {
	case <-sink.done:
		return sink.res, nil
	case <-ctxDone:
		return jobResult{}, ctx.Err()
	}
}

// submitHandle queues a job and returns a sink that resolves when the job
// completes, without blocking (the Submit path). On a submit-step failure the
// sink is returned already resolved with that error so the caller's handle
// surfaces it from Wait, and the error is also returned so the caller can
// dead-letter the job: the handle is optional, and a dropped handle must not
// be the only record of a write that never reached the queue.
func (a *actor) submitHandle(ctx context.Context, j job, dispatch DispatchMode) (*pendingResult, error) {
	sink := newPendingResult()
	item := workItem{job: j, dispatch: dispatch, queuedAt: time.Now(), sink: sink}

	if err := a.enqueue(ctx, item); err != nil {
		return resolvedResult(jobResult{id: j.id(), err: err}), err
	}
	if _, op := j.(operation); !op {
		a.emitQueued(j, dispatch)
	}
	return sink, nil
}

// run pulls jobs off the queue until shutdown. Quit is the sole stop signal: a
// manager-level context never reaches here, so cancelling it cannot strand the
// actor. On quit the actor drains any jobs already buffered,
// then returns, so work submitted just before shutdown still runs.
func (a *actor) run() {
	for {
		// Abandon takes priority over everything: once signalled (Abort, or an
		// expired drain deadline), the actor stops at once and leaves queued
		// jobs for the closer to route to the dead-letter queue. Checked first
		// so a ready queue item cannot win the race after shutdown begins.
		select {
		case <-a.abandon:
			return
		default:
		}

		select {
		case item := <-a.queue:
			a.processJob(item)
		case <-a.abandon:
			return
		case <-a.quit:
			a.drainQueue()
			return
		}
	}
}

// drainQueue runs whatever is buffered after quit closes, stopping early if
// abandon fires. Items left on the queue are routed to the dead-letter queue by
// the closer; a clean drain (abandon never fires) runs every buffered job.
func (a *actor) drainQueue() {
	for {
		select {
		case <-a.abandon:
			return
		default:
		}

		select {
		case <-a.abandon:
			return
		case item := <-a.queue:
			a.processJob(item)
		default:
			return
		}
	}
}

// processJob runs a single job and emits its lifecycle events.
func (a *actor) processJob(item workItem) {
	// Every enqueued item was acquired at submit time; release it here so the
	// in-flight count drops (and WaitForIdle is signalled) once the job is done.
	defer a.release()

	// The item has been pulled off the queue, so the depth has fallen: emit a
	// drained crossing if this dequeue brought it back below the warn line.
	a.checkDepth()

	queueWait := time.Since(item.queuedAt)
	start := time.Now()

	// Operations (maintenance, backup, ...) emit their own event family, so the
	// actor skips the generic job lifecycle events for them.
	_, isOp := item.job.(operation)

	if !isOp {
		a.events.Emit(Event{
			Type:      EventJobStarted,
			JobID:     item.job.id(),
			JobType:   item.job.jobType(),
			Dispatch:  item.dispatch,
			QueueWait: queueWait,
		})
	}

	// Run the job, recovering any panic into a failed result so a single bad job
	// fails alone instead of crashing the actor goroutine.
	result := a.runJob(item)

	execTime := time.Since(start)

	if isOp {
		// Operation lifecycle events were emitted inside the job's run.
	} else if result.err != nil {
		qwrErr := ClassifyError(result.err, "job")
		a.events.Emit(Event{
			Type:          EventJobFailed,
			JobID:         item.job.id(),
			JobType:       item.job.jobType(),
			Dispatch:      item.dispatch,
			SQL:           result.sql,
			QueueWait:     queueWait,
			ExecTime:      execTime,
			Err:           result.err,
			ErrCategory:   qwrErr.Category,
			RetryStrategy: qwrErr.Strategy,
			Attempt:       result.attempt,
		})
	} else {
		a.events.Emit(Event{
			Type:      EventJobCompleted,
			JobID:     item.job.id(),
			JobType:   item.job.jobType(),
			Dispatch:  item.dispatch,
			SQL:       result.sql,
			QueueWait: queueWait,
			ExecTime:  execTime,
			Attempt:   result.attempt,
		})
	}

	// Deliver result to a waiting Exec / Submit handle.
	item.resolve(result)

	// Hand async failures to the router for classification and retry/DLQ
	// routing. Successes, and failures the caller already owns (sync/direct),
	// do not need routing. Re-acquire before the handoff so the in-flight count
	// stays above zero across routing: a terminal inline-INSERT group resubmits
	// its rows synchronously inside route, and those resubmits
	// re-acquire before the router releases, so WaitForIdle never reports idle in
	// the gap. The router releases once it has routed the completion.
	if result.err != nil && item.dispatch == DispatchAsync {
		a.acquire()
		a.done <- completion{
			job:      item.job,
			result:   result,
			dispatch: item.dispatch,
			execTime: execTime,
		}
	}
}

// runJob runs a job and converts any panic into a failed result. A panic during
// execution (a driver panic, or the re-panic from a Transaction or Batch
// rollback) would otherwise escape the actor goroutine and crash the whole
// process; here it fails just that one job and the actor keeps running.
func (a *actor) runJob(item workItem) (result jobResult) {
	defer func() {
		if r := recover(); r != nil {
			loggerOrDefault(a.logger).Error("qwr: recovered panic in write actor",
				"job_id", item.job.id(),
				"job_type", item.job.jobType(),
				"panic", r,
				"stack", string(debug.Stack()))
			result = jobResult{
				id:  item.job.id(),
				err: fmt.Errorf("%w: %v", ErrJobPanicked, r),
			}
		}
	}()

	return item.job.run(execEnv{db: a.db, writeCache: a.writeCache})
}
