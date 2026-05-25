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
// itself just holds what it is given.
type ErrorQueue struct {
	mu        sync.RWMutex
	errors    map[int64]*list.Element
	errorList *list.List
	db        *sql.DB

	events  *EventBus
	name    string // "retry" or "error", for event and log context
	maxSize int    // in-memory bound; oldest entries are evicted beyond it
	dbPath  string // database path for logging context
}

// NewErrorQueue creates a bounded error queue. name identifies it in events and
// logs ("retry" or "error"). maxSize bounds the in-memory entries. dbPath, when
// non-empty and not :memory:, persists evicted and shutdown entries to a SQLite
// file; :memory: is rejected to avoid unbounded growth.
func NewErrorQueue(events *EventBus, name string, maxSize int, dbPath string) *ErrorQueue {
	eq := &ErrorQueue{
		errors:    make(map[int64]*list.Element),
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
	defer eq.mu.Unlock()

	if elem, exists := eq.errors[jobErr.Query.ID()]; exists {
		elem.Value = jobErr
		eq.errorList.MoveToBack(elem)
		return
	}

	elem := eq.errorList.PushBack(jobErr)
	eq.errors[jobErr.Query.ID()] = elem

	eq.events.Emit(Event{Type: EventErrorStored, JobID: jobErr.Query.ID(), Err: jobErr.err})

	eq.enforceMaxSize()
}

// Get retrieves a specific error by job ID
func (eq *ErrorQueue) Get(jobID int64) (JobError, bool) {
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

// Remove removes an error from the queue
func (eq *ErrorQueue) Remove(jobID int64) bool {
	eq.mu.Lock()
	defer eq.mu.Unlock()

	if elem, exists := eq.errors[jobID]; exists {
		eq.errorList.Remove(elem)
		delete(eq.errors, jobID)
		eq.events.Emit(Event{Type: EventErrorRemoved, JobID: jobID})
		return true
	}
	return false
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
	defer eq.mu.Unlock()

	eq.events.Emit(Event{Type: EventErrorQueueCleared})
	eq.errors = make(map[int64]*list.Element)
	eq.errorList = list.New()
}

// enforceMaxSize removes oldest entries when queue exceeds max size
func (eq *ErrorQueue) enforceMaxSize() {
	if eq.maxSize <= 0 {
		return
	}

	excess := eq.errorList.Len() - eq.maxSize
	if excess <= 0 {
		return
	}

	eq.events.Emit(Event{Type: EventErrorQueueOverflow, EvictedCount: excess})

	for i := 0; i < excess && eq.errorList.Front() != nil; i++ {
		oldest := eq.errorList.Front()
		jobErr, ok := oldest.Value.(JobError)
		if !ok {
			// Skip corrupted entry
			eq.errorList.Remove(oldest)
			continue
		}

		eq.PersistError(jobErr, "queue_overflow")
		eq.errorList.Remove(oldest)
		delete(eq.errors, jobErr.Query.ID())
	}
}

// GetReadyForRetry returns errors that are ready for retry
func (eq *ErrorQueue) GetReadyForRetry(now time.Time, maxRetries int) []JobError {
	eq.mu.RLock()
	defer eq.mu.RUnlock()

	readyErrors := make([]JobError, 0)
	for e := eq.errorList.Front(); e != nil; e = e.Next() {
		jobErr, ok := e.Value.(JobError)
		if !ok {
			continue
		}

		if jobErr.ShouldRetry(maxRetries) &&
			!jobErr.nextRetryAt.IsZero() &&
			now.After(jobErr.nextRetryAt) {
			readyErrors = append(readyErrors, jobErr)
		}
	}
	return readyErrors
}

// PersistError logs an error to the database
func (eq *ErrorQueue) PersistError(jobErr JobError, reason string) error {
	if eq.db == nil {
		return nil
	}

	var argsCbor []byte

	if len(jobErr.Query.Args) > 0 {
		if encoded, err := cbor.Marshal(jobErr.Query.Args); err == nil {
			argsCbor = encoded
		}
	}

	insertSQL := `
		INSERT INTO error_log (
			job_id, error_message, error_type, sql_statement,
			args_cbor, attempts, first_error_at, last_error_at, reason
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	_, err := eq.db.Exec(insertSQL,
		jobErr.Query.ID(),
		jobErr.err.Error(),
		func() string {
			if jobErr.errType != nil {
				return jobErr.errType.Strategy.String()
			}
			return "unknown"
		}(),
		jobErr.Query.SQL,
		argsCbor,
		jobErr.Query.retries,
		jobErr.timestamp,
		time.Now(),
		reason)

	if err != nil {
		eq.events.Emit(Event{Type: EventErrorPersistFailed, Err: err, JobID: jobErr.Query.ID()})
	} else {
		eq.events.Emit(Event{Type: EventErrorPersisted, JobID: jobErr.Query.ID()})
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
			job_id INTEGER NOT NULL,
			error_message TEXT NOT NULL,
			error_type TEXT NOT NULL,
			sql_statement TEXT,
			args_cbor BLOB,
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
