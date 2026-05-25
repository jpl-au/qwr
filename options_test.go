package qwr

import "testing"

// TestWorkerQueueDepthDefaultConsistent guards the two default sources against
// drifting apart: a zero-value Options run through Validate (the path taken when
// a caller passes an Options struct) must land on the same WorkerQueueDepth as
// DefaultOptions (the path taken when no Options are passed).
func TestWorkerQueueDepthDefaultConsistent(t *testing.T) {
	var o Options
	o.Validate()

	if o.WorkerQueueDepth != DefaultOptions.WorkerQueueDepth {
		t.Errorf("default WorkerQueueDepth disagrees: Validate(zero)=%d, DefaultOptions=%d",
			o.WorkerQueueDepth, DefaultOptions.WorkerQueueDepth)
	}
}
