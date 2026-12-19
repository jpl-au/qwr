package qwr

import (
	"container/heap"
	"sync"
	"time"
)

// retryEntry is one retry waiting on the scheduler's heap.
type retryEntry struct {
	job                  job       // the job to resubmit; its attempt count is already advanced
	jobErr               JobError  // the backlog record; used to claim the entry and to record it in the dead-letter queue
	nextRetryAt          time.Time // when the entry comes due
	firstSubmitFailureAt time.Time // zero until a resubmit fails to get onto the queue; from then on it bounds how long the entry may stall
	index                int       // position in the heap, kept up to date by container/heap
}

// retryHeap is a min-heap of retry entries ordered by nextRetryAt, so the
// entry due soonest is always at the front.
type retryHeap []*retryEntry

func (h retryHeap) Len() int           { return len(h) }
func (h retryHeap) Less(i, j int) bool { return h[i].nextRetryAt.Before(h[j].nextRetryAt) }
func (h retryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *retryHeap) Push(x any) {
	e := x.(*retryEntry)
	e.index = len(*h)
	*h = append(*h, e)
}

func (h *retryHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

// scheduler holds every pending retry on one heap and resubmits each one to
// the actor when it comes due. One goroutine owns the heap. Nothing else
// touches it, so no lock is needed.
type scheduler struct {
	actor      *actor
	events     *eventBus
	retryQueue *errorQueue
	errorQueue *errorQueue
	config     RetryQueueConfig
	maxStall   time.Duration // MaxSubmitStallDuration; zero means the stall is not bounded

	add  chan *retryEntry
	quit chan struct{}
	wg   sync.WaitGroup
	h    retryHeap
}

// newScheduler builds a scheduler. Call start to run it and stop to end it.
func newScheduler(a *actor, events *eventBus, retryQueue, errorQueue *errorQueue, config RetryQueueConfig, opts Options) *scheduler {
	return &scheduler{
		actor:      a,
		events:     events,
		retryQueue: retryQueue,
		errorQueue: errorQueue,
		config:     config,
		maxStall:   max(opts.MaxSubmitStallDuration, 0),
		add:        make(chan *retryEntry, 64),
		quit:       make(chan struct{}),
	}
}

// start runs the scheduler loop in its own goroutine.
func (s *scheduler) start() {
	s.wg.Add(1)
	go s.run()
}

// stop ends the scheduler loop and records every retry still pending in the
// dead-letter queue, which matches how shutdown treats the rest of the work
// that never ran.
func (s *scheduler) stop() {
	close(s.quit)
	s.wg.Wait()
}

// schedule hands an entry to the scheduler. The scheduler goroutine owns the
// heap, so the entry crosses to it through the add channel. If the scheduler
// is already shutting down, the entry is recorded in the dead-letter queue
// rather than dropped.
func (s *scheduler) schedule(e *retryEntry) {
	select {
	case s.add <- e:
	case <-s.quit:
		s.deadLetter(e.jobErr)
	}
}

// run is the scheduler loop. It waits for whichever comes first: the earliest
// entry coming due, a new entry arriving, or shutdown.
func (s *scheduler) run() {
	defer s.wg.Done()

	for {
		var timer *time.Timer
		var wait <-chan time.Time
		if len(s.h) > 0 {
			d := max(time.Until(s.h[0].nextRetryAt), 0)
			timer = time.NewTimer(d)
			wait = timer.C
		}

		select {
		case e := <-s.add:
			if timer != nil {
				timer.Stop()
			}
			heap.Push(&s.h, e)

		case <-wait:
			now := time.Now()
			for len(s.h) > 0 && !s.h[0].nextRetryAt.After(now) {
				e := heap.Pop(&s.h).(*retryEntry)
				s.resubmit(e)
			}

		case <-s.quit:
			if timer != nil {
				timer.Stop()
			}
			s.drain()
			return
		}
	}
}

// resubmit hands an entry that has come due back to the actor.
//
// The entry is claimed first, by job ID and by attempt number, and a claim
// that fails means this entry is stale and must not run. A manual RetryJob may
// already have claimed and resubmitted this job. If that resubmission failed
// again, the router stored the job under the same ID with the attempt number
// advanced by one. This heap entry was armed for the earlier attempt, and
// running it too would execute the same write twice.
//
// When the resubmit cannot get onto the queue, the backlog entry is restored
// and the entry is armed again without using up a retry attempt. That repeats
// until the entry has been stalled for MaxSubmitStallDuration, at which point
// it is recorded in the dead-letter queue with ErrSubmitStalled.
func (s *scheduler) resubmit(e *retryEntry) {
	if s.retryQueue != nil && !s.retryQueue.claim(e.jobErr.JobID, e.jobErr.Attempt) {
		return
	}

	// Never wait for queue space here. A scheduler blocked in a submit stops
	// draining the add channel, so the failure router blocks behind it, and
	// the actor blocks behind the router. When the queue is full, the re-arm
	// logic below handles it, and that logic already paces the retries and
	// bounds how long they may stall.
	_, err := s.actor.trySubmit(e.job, DispatchAsync)
	if err == nil {
		// The job is back on the queue. If it fails again, the router stores
		// it with the attempt number advanced.
		s.events.emit(Event{Type: EventRetryStarted, JobID: e.jobErr.JobID, Attempt: e.jobErr.Attempt + 1})
		return
	}

	// The queue was full. Arm the entry again without advancing the attempt
	// number. Queue pressure is a different problem from the failure being
	// retried, and it must not use up the retry budget.
	if e.firstSubmitFailureAt.IsZero() {
		e.firstSubmitFailureAt = time.Now()
	}

	if s.maxStall > 0 && time.Since(e.firstSubmitFailureAt) > s.maxStall {
		je := e.jobErr
		je.Err = ErrSubmitStalled
		s.deadLetter(je)
		s.events.emit(Event{Type: EventRetrySubmitFailed, JobID: je.JobID, Err: ErrSubmitStalled})
		return
	}

	// Calculate the new retry time before restoring the entry, so the restored
	// backlog entry carries it and NextRetry can report it.
	e.jobErr.calculateNextRetry(s.config.BaseDelay)
	e.nextRetryAt = e.jobErr.nextRetryAt
	if s.retryQueue != nil {
		s.retryQueue.store(e.jobErr)
	}
	heap.Push(&s.h, e)
	s.events.emit(Event{Type: EventRetrySubmitFailed, JobID: e.jobErr.JobID, Err: err})
}

// drain records every pending entry in the dead-letter queue during shutdown:
// the entries on the heap, and any still waiting in the add channel.
func (s *scheduler) drain() {
	for _, e := range s.h {
		s.deadLetter(e.jobErr)
	}
	s.h = nil

	for {
		select {
		case e := <-s.add:
			s.deadLetter(e.jobErr)
		default:
			return
		}
	}
}

// deadLetter records a failure in the dead-letter queue, when one is
// configured. When there is none, the failure was already reported through
// events. The retry backlog entry is removed first, so the job is never
// recorded in both queues. For a stalled resubmit the entry was already
// claimed and the removal does nothing. The shutdown drain relies on the
// removal.
func (s *scheduler) deadLetter(je JobError) {
	if s.retryQueue != nil {
		s.retryQueue.remove(je.JobID)
	}
	// A failure in the dead-letter queue is never scheduled again. Clear the
	// retry time so NextRetry returns zero.
	je.nextRetryAt = time.Time{}
	if s.errorQueue != nil {
		s.errorQueue.store(je)
	}
}
