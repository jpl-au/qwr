package qwr

import (
	"github.com/google/uuid"
)

// JobID uniquely identifies a job (query, batch, transaction, or operation).
// It is a UUIDv7 string: globally unique across processes and restarts, and
// lexicographically ordered by creation time (the timestamp is the high bits).
// The zero value "" means "not yet assigned". Generation is isolated in
// nextJobID, so the underlying scheme can change without touching call sites.
type JobID string

// nextJobID returns a unique job ID. Safe for concurrent use. It uses UUIDv7 so
// IDs are unique across process restarts (unlike a per-run counter) and sort by
// creation time, which matters once failures are persisted via the queues'
// DBPath. uuid.NewV7 only errors if the system RNG fails, which is fatal
// regardless, so Must is appropriate here.
func nextJobID() JobID {
	return JobID(uuid.Must(uuid.NewV7()).String())
}

// Query represents a database query operation
type Query struct {
	SQL      string
	Args     []any
	id       JobID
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
func (q Query) ID() JobID {
	return q.id
}
