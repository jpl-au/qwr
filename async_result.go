package qwr

import "sync"

// pendingResult is the actor's delivery target for a job whose outcome a caller
// wants to observe. The actor stores res and closes done exactly once. Both the
// blocking Exec path and the AsyncResult handle read from it; reading res after
// done is closed is safe (the close happens-after the write).
type pendingResult struct {
	done chan struct{}
	res  jobResult
}

func newPendingResult() *pendingResult {
	return &pendingResult{done: make(chan struct{})}
}

// resolvedResult returns a sink that is already resolved with res, for paths
// that fail before the job ever reaches the actor (validation, a saturated
// submit). Wait then returns immediately.
func resolvedResult(res jobResult) *pendingResult {
	s := newPendingResult()
	s.res = res
	close(s.done)
	return s
}

// AsyncResult is the observation-only handle returned by Submit (refactor §2.2).
// T is the shape's result type (*QueryResult, *TransactionResult, *OpResult).
// The handle never changes failure routing: a failed job still lands in the
// error queue as it would for Async, and the handle is a read-only overlay on
// top of that. There is no Cancel (lifecycle control is the caller's ctx) and
// no Result (Wait covers blocking, Done covers select-based polling).
type AsyncResult[T any] struct {
	sink *pendingResult
	once sync.Once
	val  T
	err  error
}

func newAsyncResult[T any](sink *pendingResult) *AsyncResult[T] {
	return &AsyncResult[T]{sink: sink}
}

// Done returns a channel that closes when the job resolves. Resolution
// precedes failure routing: a failed job's retry-backlog or DLQ entry is
// written by the router shortly after Done closes, so a caller that reads
// ErrorByID or RetryByID immediately can find nothing yet - subscribe to
// ErrorEvents to observe the routed record instead. Use Done to poll without
// blocking:
//
//	select {
//	case <-h.Done():
//	    res, err := h.Wait() // returns immediately
//	default:
//	    // not resolved yet
//	}
func (ar *AsyncResult[T]) Done() <-chan struct{} {
	return ar.sink.done
}

// Wait blocks until the job resolves and returns the typed outcome. It is safe
// to call repeatedly and from multiple goroutines; the result is cached on the
// first call. When the job failed before producing a typed result (for example
// a panic, or a submit-step error), the zero value of T is returned alongside
// the error.
func (ar *AsyncResult[T]) Wait() (T, error) {
	<-ar.sink.done
	ar.once.Do(func() {
		if v, ok := ar.sink.res.value.(T); ok {
			ar.val = v
		}
		ar.err = ar.sink.res.err
	})
	return ar.val, ar.err
}
