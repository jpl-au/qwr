package qwr

import (
	"sync/atomic"
)

// jobSeq is a process-wide counter for generating unique job identifiers.
// Each Add(1) returns a value guaranteed unique across all goroutines,
// unlike time.Now().UnixNano() which has only microsecond resolution on
// macOS and can collide under concurrent use.
var jobSeq atomic.Int64

// nextJobID returns a unique job ID. Safe for concurrent use.
func nextJobID() int64 {
	return jobSeq.Add(1)
}

// Query represents a database query operation
type Query struct {
	SQL      string
	Args     []any
	id       int64
	prepared bool
	async    bool // Indicates if this query was submitted via Async() and should use error queue on failure
	retries  int  // Number of retry attempts this query has undergone

	// inlined holds the original statements this query was combined from when
	// the auto-batcher inlined an INSERT group (refactor §2.10). It is set only
	// on a combined multi-row INSERT, and lets the failure router rebuild and
	// resubmit the originals individually on a terminal failure (§2.7).
	inlined []Query
}

// ID returns the unique identifier for this query
func (q Query) ID() int64 {
	return q.id
}
