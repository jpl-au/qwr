package qwr

import "time"

// batchResult represents the outcome of a batch execution
type batchResult struct {
	Results  []*QueryResult
	err      error
	id       JobID
	duration time.Duration
}
