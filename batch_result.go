package qwr

import "time"

// batchResult represents the outcome of a batch execution
type batchResult struct {
	Results  []*QueryResult
	err      error
	id       int64
	duration time.Duration
}

// ID returns the ID of the batch that produced this result
func (r *batchResult) ID() int64 {
	return r.id
}

// Error returns any error that occurred during execution
func (r *batchResult) Error() error {
	return r.err
}

// Duration returns how long the batch took to execute
func (r *batchResult) Duration() time.Duration {
	return r.duration
}
