package qwr

import (
	"container/heap"
	"sync"
	"time"
)

// retryEntry is one pending retry on the scheduler's min-heap.
type retryEntry struct {
	job                  job      // the retry job (attempt already incremented)
	jobErr               JobError // for backlog removal and DLQ routing
	nextRetryAt          time.Time
	firstSubmitFailureAt time.Time // zero until a submit fails; bounds the stall
	index                int       // heap index, maintained by container/heap
}

// retryHeap is a min-heap of retry entries keyed by nextRetryAt.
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

// scheduler owns the retry min-heap and resubmits entries to the actor when
// they come due. One goroutine, one heap: it is the sole owner of pending
// retries, replacing the old per-failure time.AfterFunc timers (refactor §2.12).
type scheduler struct {
	actor      *actor
	events     *EventBus
	retryQueue *ErrorQueue
	errorQueue *ErrorQueue
	config     RetryQueueConfig
	maxStall   time.Duration // MaxSubmitStallDuration; 0 disables the bound

	add  chan *retryEntry
	quit chan struct{}
	wg   sync.WaitGroup
	h    retryHeap
}

// newScheduler builds a retry scheduler. It is started with start and stopped
// with stop.
func newScheduler(a *actor, events *EventBus, retryQueue, errorQueue *ErrorQueue, config RetryQueueConfig, opts Options) *scheduler {
	return &scheduler{
		actor:      a,
		events:     events,
		retryQueue: retryQueue,
		errorQueue: errorQueue,
		config:     config,
		maxStall:   opts.MaxSubmitStallDuration,
		add:        make(chan *retryEntry, 64),
		quit:       make(chan struct{}),
	}
}

func (s *scheduler) start() {
	s.wg.Add(1)
	go s.run()
}

// stop ends the scheduler and routes any pending heap entries to the DLQ (per
// §2.3's "route remainder to DLQ" shutdown policy).
func (s *scheduler) stop() {
	close(s.quit)
	s.wg.Wait()
}

// schedule hands an entry to the scheduler. The scheduler owns the heap, so the
// entry crosses goroutines via the add channel. If the scheduler is already
// shutting down, the entry routes straight to the DLQ rather than being dropped.
func (s *scheduler) schedule(e *retryEntry) {
	select {
	case s.add <- e:
	case <-s.quit:
		s.deadLetter(e.jobErr)
	}
}

// run is the scheduler loop. It waits for the earliest entry to come due, the
// arrival of a new entry, or shutdown.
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

// resubmit hands a due entry back to the actor. Claiming the backlog entry
// first - by JobID and failure generation (Attempt) - is what makes the heap
// entry single-use: a manual RetryJob may have claimed and resubmitted this
// job already, and if its resubmission failed again the router re-stored the
// job under the same ID one attempt later, a generation this entry was never
// armed for. Running it here as well would execute the write twice. A submit
// failure restores the backlog entry and re-arms (without burning a retry
// attempt) until MaxSubmitStallDuration is exceeded, at which point it routes
// to the DLQ with ErrSubmitStalled (refactor §2.12).
func (s *scheduler) resubmit(e *retryEntry) {
	if s.retryQueue != nil && !s.retryQueue.claim(e.jobErr.JobID, e.jobErr.Attempt) {
		return
	}

	// Never wait for queue space here: a scheduler camped in a blocking
	// submit stops draining the add channel, so the failure router blocks
	// behind it while the actor blocks behind the router. A full queue flows
	// into the re-arm policy below instead, which already paces and bounds
	// the wait.
	_, err := s.actor.trySubmit(e.job, DispatchAsync)
	if err == nil {
		// Resubmitted; if the retry fails again the router re-stores it with
		// the incremented attempt.
		s.events.Emit(Event{Type: EventRetryStarted, JobID: e.jobErr.JobID, Attempt: e.jobErr.Attempt + 1})
		return
	}

	// Submit failed (queue saturated). Re-arm without incrementing the attempt:
	// queue pressure is a different signal and must not burn the retry budget.
	if e.firstSubmitFailureAt.IsZero() {
		e.firstSubmitFailureAt = time.Now()
	}

	if s.maxStall > 0 && time.Since(e.firstSubmitFailureAt) > s.maxStall {
		je := e.jobErr
		je.Err = ErrSubmitStalled
		s.deadLetter(je)
		s.events.Emit(Event{Type: EventRetrySubmitFailed, JobID: je.JobID, Err: ErrSubmitStalled})
		return
	}

	// Restore the claimed entry so the job stays inspectable while it waits.
	if s.retryQueue != nil {
		s.retryQueue.Store(e.jobErr)
	}
	e.jobErr.CalculateNextRetry(s.config.BaseDelay)
	e.nextRetryAt = e.jobErr.nextRetryAt
	heap.Push(&s.h, e)
	s.events.Emit(Event{Type: EventRetrySubmitFailed, JobID: e.jobErr.JobID, Err: err})
}

// drain routes every pending entry to the DLQ on shutdown: those on the heap
// and any still buffered in the add channel.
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

// deadLetter routes a terminal failure to the dead-letter queue when one is
// configured. When it is not, the failure has already surfaced via events.
// The retry-backlog entry is removed first so the job is never recorded in
// both queues (a stalled resubmit already claimed its entry, so the removal
// is a no-op there; shutdown's drain paths rely on it).
func (s *scheduler) deadLetter(je JobError) {
	if s.retryQueue != nil {
		s.retryQueue.Remove(je.JobID)
	}
	if s.errorQueue != nil {
		s.errorQueue.Store(je)
	}
}
