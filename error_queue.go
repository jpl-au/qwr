package qwr

import (
	"container/list"
	"database/sql"
	"log/slog"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/jpl-au/qwr/profile"
)

// ErrorQueue is a bounded, in-memory registry of failed async operations with
// optional persistence to a SQLite file. The Manager runs two: one for
// retriable failures (the retry backlog) and one for terminal failures (the
// dead-letter queue). Routing between them happens in the Manager; the queue
// itself just holds what it is given. Events are emitted (and evicted entries
// persisted) only after the queue's lock is released, so an event handler may
// call back into the queue without deadlocking the emitting goroutine.
type ErrorQueue struct {
	mu        sync.RWMutex
	errors    map[JobID]*list.Element
	errorList *list.List
	db        *sql.DB

	events  *EventBus
	name    string // "retry" or "error", for event and log context
	maxSize int    // in-memory bound; oldest entries are evicted beyond it
	dbPath  string // database path for logging context

	// onEvict, when set, receives entries evicted on overflow, after the lock
	// is released and after any persistence. The Manager sets it on the retry
	// backlog to dead-letter evicted entries: their scheduled resubmission
	// treats a missing backlog entry as "claimed elsewhere" and skips it, so
	// without this hook an evicted failure would silently vanish.
	onEvict func([]JobError)
}

// NewErrorQueue creates a bounded error queue. name identifies it in events and
// logs ("retry" or "error"). maxSize bounds the in-memory entries; a value of
// zero or less disables the bound entirely and the queue grows without limit.
// dbPath, when non-empty and not :memory:, persists evicted and shutdown
// entries to a SQLite file; :memory: is rejected to avoid unbounded growth.
func NewErrorQueue(events *EventBus, name string, maxSize int, dbPath string) *ErrorQueue {
	eq := &ErrorQueue{
		errors:    make(map[JobID]*list.Element),
		errorList: list.New(),
		events:    events,
		name:      name,
		maxSize:   maxSize,
		dbPath:    dbPath,
	}

	if dbPath != "" && dbPath != ":memory:" {
		eq.initErrorLogDb(dbPath)
	}

	return eq
}

// Close flushes any errors still held in memory to the error log database
// (when one was configured via WithErrorDB) so retriable failures captured
// before shutdown survive, then closes the database. Without a configured
// error DB the in-memory queue is simply discarded: that is the caller's
// explicit opt-out from persistence, not a loss we paper over.
//
// Entries evicted on overflow or removed after retry exhaustion were already
// persisted and dropped from memory, so this flush does not double-write them.
func (eq *ErrorQueue) Close() {
	if eq.db == nil {
		return
	}

	for _, jobErr := range eq.GetAll() {
		eq.PersistError(jobErr, "shutdown_flush")
	}

	eq.db.Close()
}

// Store adds a failure to the queue, or refreshes it if the job ID is already
// present. The Manager decides which queue a failure belongs in; the queue
// just retains it, bounded by maxSize.
func (eq *ErrorQueue) Store(jobErr JobError) {
	eq.mu.Lock()
	if elem, exists := eq.errors[jobErr.JobID]; exists {
		elem.Value = jobErr
		eq.errorList.MoveToBack(elem)
		eq.mu.Unlock()
		// A refresh is a store too: without the event, a re-stored failure
		// (a submit-stalled retry's every failed placement cycle) is
		// unobservable.
		eq.events.Emit(Event{Type: EventErrorStored, JobID: jobErr.JobID, Err: jobErr.Err})
		return
	}

	elem := eq.errorList.PushBack(jobErr)
	eq.errors[jobErr.JobID] = elem
	evicted := eq.evictExcess()
	eq.mu.Unlock()

	eq.events.Emit(Event{Type: EventErrorStored, JobID: jobErr.JobID, Err: jobErr.Err})
	if len(evicted) > 0 {
		eq.events.Emit(Event{Type: EventErrorQueueOverflow, EvictedCount: len(evicted)})
		for _, old := range evicted {
			eq.PersistError(old, "queue_overflow")
		}
		if eq.onEvict != nil {
			eq.onEvict(evicted)
		}
	}
}

// Get retrieves a specific error by job ID
func (eq *ErrorQueue) Get(jobID JobID) (JobError, bool) {
	eq.mu.RLock()
	defer eq.mu.RUnlock()

	if elem, exists := eq.errors[jobID]; exists {
		jobErr, ok := elem.Value.(JobError)
		if !ok {
			return JobError{}, false
		}
		return jobErr, true
	}
	return JobError{}, false
}

// claim removes the entry for jobID only if its Attempt still matches. The
// retry scheduler arms one heap entry per stored failure generation, and a
// stale heap entry must not claim a newer generation re-stored under the same
// JobID after a manual retry failed again - that would execute the same write
// twice. Plain Remove stays the manual-retry claim: the user takes whatever
// generation is current by explicit choice.
func (eq *ErrorQueue) claim(jobID JobID, attempt int) bool {
	eq.mu.Lock()
	elem, exists := eq.errors[jobID]
	if exists {
		if je, ok := elem.Value.(JobError); !ok || je.Attempt != attempt {
			eq.mu.Unlock()
			return false
		}
		eq.errorList.Remove(elem)
		delete(eq.errors, jobID)
	}
	eq.mu.Unlock()

	if exists {
		eq.events.Emit(Event{Type: EventErrorRemoved, JobID: jobID})
	}
	return exists
}

// Remove removes an error from the queue
func (eq *ErrorQueue) Remove(jobID JobID) bool {
	eq.mu.Lock()
	elem, exists := eq.errors[jobID]
	if exists {
		eq.errorList.Remove(elem)
		delete(eq.errors, jobID)
	}
	eq.mu.Unlock()

	if exists {
		eq.events.Emit(Event{Type: EventErrorRemoved, JobID: jobID})
	}
	return exists
}

// GetAll returns all errors in the queue in chronological order
func (eq *ErrorQueue) GetAll() []JobError {
	eq.mu.RLock()
	defer eq.mu.RUnlock()

	errors := make([]JobError, 0, eq.errorList.Len())
	for e := eq.errorList.Front(); e != nil; e = e.Next() {
		jobErr, ok := e.Value.(JobError)
		if ok {
			errors = append(errors, jobErr)
		}
	}
	return errors
}

// Count returns the number of errors in the queue
func (eq *ErrorQueue) Count() int {
	eq.mu.RLock()
	defer eq.mu.RUnlock()
	return eq.errorList.Len()
}

// Clear removes all errors from the queue
func (eq *ErrorQueue) Clear() {
	eq.mu.Lock()
	eq.errors = make(map[JobID]*list.Element)
	eq.errorList = list.New()
	eq.mu.Unlock()

	eq.events.Emit(Event{Type: EventErrorQueueCleared})
}

// evictExcess removes the oldest entries beyond maxSize and returns them for
// the caller to persist and announce once the lock is released: persistence
// is a synchronous SQLite write and event handlers may call back into the
// queue, so neither may run under the lock. Must be called with eq.mu held.
func (eq *ErrorQueue) evictExcess() []JobError {
	if eq.maxSize <= 0 {
		return nil
	}

	excess := eq.errorList.Len() - eq.maxSize
	if excess <= 0 {
		return nil
	}

	evicted := make([]JobError, 0, excess)
	for i := 0; i < excess && eq.errorList.Front() != nil; i++ {
		oldest := eq.errorList.Front()
		jobErr, ok := oldest.Value.(JobError)
		if !ok {
			// Skip corrupted entry
			eq.errorList.Remove(oldest)
			continue
		}

		evicted = append(evicted, jobErr)
		eq.errorList.Remove(oldest)
		delete(eq.errors, jobErr.JobID)
	}
	return evicted
}

// PersistError logs a failure to the database. The full statement slice is
// stored CBOR-encoded in statements_cbor; the first statement is also written
// to sql_statement / args_cbor so simple single-query failures stay readable
// without decoding the blob (refactor §2.7).
func (eq *ErrorQueue) PersistError(jobErr JobError, reason string) error {
	if eq.db == nil {
		return nil
	}

	var statementsCbor []byte
	if len(jobErr.Statements) > 0 {
		if encoded, err := cbor.Marshal(jobErr.Statements); err == nil {
			statementsCbor = encoded
		}
	}

	var firstSQL string
	var firstArgsCbor []byte
	if len(jobErr.Statements) > 0 {
		first := jobErr.Statements[0]
		firstSQL = first.SQL
		if len(first.Args) > 0 {
			if encoded, err := cbor.Marshal(first.Args); err == nil {
				firstArgsCbor = encoded
			}
		}
	}

	insertSQL := `
		INSERT INTO error_log (
			job_id, error_message, error_type, sql_statement,
			args_cbor, statements_cbor, attempts, first_error_at, last_error_at, reason
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	_, err := eq.db.Exec(insertSQL,
		string(jobErr.JobID),
		jobErr.Err.Error(),
		jobErr.strategy.String(),
		firstSQL,
		firstArgsCbor,
		statementsCbor,
		jobErr.Attempt,
		jobErr.timestamp,
		time.Now(),
		reason)

	if err != nil {
		eq.events.Emit(Event{Type: EventErrorPersistFailed, Err: err, JobID: jobErr.JobID})
	} else {
		eq.events.Emit(Event{Type: EventErrorPersisted, JobID: jobErr.JobID})
	}

	return err
}

// initErrorLogDb creates and initialises the error log database
func (eq *ErrorQueue) initErrorLogDb(errorLogPath string) {
	var err error

	eq.db, err = sql.Open("sqlite", errorLogPath)
	if err != nil {
		slog.Error("Failed to open error log database", "path", errorLogPath, "error", err)
		return
	}

	p := profile.WriteBalanced()

	if err := p.Apply(eq.db); err != nil {
		slog.Error("Failed to apply profile to error log database", "error", err)
		eq.db.Close()
		eq.db = nil // degrade to in-memory; persistence is best-effort
		return
	}

	createTableSQL := `
		CREATE TABLE IF NOT EXISTS error_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT NOT NULL,
			error_message TEXT NOT NULL,
			error_type TEXT NOT NULL,
			sql_statement TEXT,
			args_cbor BLOB,
			statements_cbor BLOB,
			attempts INTEGER DEFAULT 1,
			first_error_at DATETIME,
			last_error_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			reason TEXT NOT NULL
		)
	`

	if _, err := eq.db.Exec(createTableSQL); err != nil {
		slog.Error("Failed to create error log table", "error", err)
		eq.db.Close()
		eq.db = nil // degrade to in-memory; persistence is best-effort
		return
	}
}
