package qwr

import (
	"container/list"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/jpl-au/qwr/profile"
)

// errorQueue holds failed async jobs in memory, bounded by a maximum size, with
// an optional audit log in a SQLite file. The Manager runs two: one for
// failures that can be retried (the retry backlog) and one for failures that
// will not be retried (the dead-letter queue). The Manager decides which queue
// a failure belongs in. The queue only holds what it is given. Events are
// emitted, and evicted entries written to the audit log, only after the
// queue's lock is released, so an event handler may call back into the queue
// without deadlocking the goroutine that emitted the event.
type errorQueue struct {
	mu        sync.RWMutex
	errors    map[JobID]*list.Element
	errorList *list.List
	db        *sql.DB

	events  *eventBus
	logger  *slog.Logger // nil means slog.Default()
	name    string       // "retry" or "error"; names the queue in events and log lines
	maxSize int          // the most entries held in memory; the oldest are evicted beyond it

	// onEvict, when set, receives the entries evicted on overflow. It is
	// called after the lock is released and after the entries are written to
	// the audit log. The Manager sets it on the retry backlog so that evicted
	// entries are recorded in the dead-letter queue. Without it an evicted
	// failure would vanish: its scheduled retry treats a missing backlog entry
	// as one that was claimed elsewhere, and skips it.
	onEvict func([]JobError)
}

// newErrorQueue creates a queue. name identifies it in events and log lines
// ("retry" or "error"). maxSize is the most entries the queue holds in memory;
// zero or less removes the bound and the queue grows without limit. dbPath,
// when it is not empty and not :memory:, names a SQLite file used as an audit
// log, to which evicted entries and entries still held at shutdown are
// appended. :memory: is rejected because it would grow without limit. If the
// audit log cannot be opened, the failure is logged and the queue stays in
// memory, so an unwritable path never stops the manager from opening.
func newErrorQueue(events *eventBus, logger *slog.Logger, name string, maxSize int, dbPath string) *errorQueue {
	eq := &errorQueue{
		errors:    make(map[JobID]*list.Element),
		errorList: list.New(),
		events:    events,
		logger:    logger,
		name:      name,
		maxSize:   maxSize,
	}

	if dbPath != "" && dbPath != ":memory:" {
		db, err := openErrorLog(dbPath, logger)
		if err != nil {
			loggerOrDefault(logger).Error("qwr: failed to open the failure queue's audit log; the queue stays in memory",
				"queue", name, "path", dbPath, "error", err)
		}
		eq.db = db
	}

	return eq
}

// close appends every entry still held in memory to the audit log, when one
// is configured, then closes the log. It is safe to call more than once.
// It returns the errors from the writes and the close, joined. Without an
// audit log the entries are discarded, which is what the caller chose by
// leaving DBPath empty.
//
// Entries evicted on overflow were written to the log at the time and are no
// longer in memory, so this flush does not write them twice.
func (eq *errorQueue) close() error {
	eq.mu.Lock()
	db := eq.db
	eq.db = nil
	entries := eq.snapshotLocked()
	eq.mu.Unlock()

	if db == nil {
		return nil
	}

	var errs []error
	for _, jobErr := range entries {
		if err := eq.persistTo(db, jobErr, "shutdown_flush"); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, db.Close())
	return errors.Join(errs...)
}

// store adds a failure to the queue. If an entry with the same job ID already
// exists, store replaces it and moves it to the newest position. The Manager
// decides which queue a failure belongs in. The queue only holds it, up to
// maxSize entries.
func (eq *errorQueue) store(jobErr JobError) {
	eq.mu.Lock()
	if elem, exists := eq.errors[jobErr.JobID]; exists {
		elem.Value = jobErr
		eq.errorList.MoveToBack(elem)
		eq.mu.Unlock()
		// Emit the event for a replaced entry too. A retry whose resubmission
		// keeps failing to reach the queue is stored again on every attempt,
		// and without this event those attempts could not be observed.
		eq.events.emit(Event{Type: EventErrorStored, JobID: jobErr.JobID, Err: jobErr.Err})
		return
	}

	elem := eq.errorList.PushBack(jobErr)
	eq.errors[jobErr.JobID] = elem
	evicted := eq.evictExcess()
	db := eq.db
	eq.mu.Unlock()

	eq.events.emit(Event{Type: EventErrorStored, JobID: jobErr.JobID, Err: jobErr.Err})
	if len(evicted) > 0 {
		eq.events.emit(Event{Type: EventErrorQueueOverflow, EvictedCount: len(evicted)})
		for _, old := range evicted {
			// store has no caller to return this error to. persistTo emits
			// an event for it, and this log line records it.
			if err := eq.persistTo(db, old, "queue_overflow"); err != nil {
				loggerOrDefault(eq.logger).Warn("qwr: evicted failure was not written to the audit log",
					"queue", eq.name, "job_id", old.JobID, "error", err)
			}
		}
		if eq.onEvict != nil {
			eq.onEvict(evicted)
		}
	}
}

// get returns the entry for jobID, and whether one exists.
func (eq *errorQueue) get(jobID JobID) (JobError, bool) {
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

// claim removes the entry for jobID, but only if its Attempt number still
// matches. The retry scheduler arms one heap entry for each stored failure. A
// stale heap entry must not claim a newer entry stored under the same job ID
// after a manual retry failed again, because that would execute the same
// write twice. remove is the manual-retry claim and has no such check: the
// caller takes whichever attempt is current, by explicit choice.
func (eq *errorQueue) claim(jobID JobID, attempt int) bool {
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
		eq.events.emit(Event{Type: EventErrorRemoved, JobID: jobID})
	}
	return exists
}

// remove removes the entry for jobID. It reports whether an entry was removed.
func (eq *errorQueue) remove(jobID JobID) bool {
	eq.mu.Lock()
	elem, exists := eq.errors[jobID]
	if exists {
		eq.errorList.Remove(elem)
		delete(eq.errors, jobID)
	}
	eq.mu.Unlock()

	if exists {
		eq.events.emit(Event{Type: EventErrorRemoved, JobID: jobID})
	}
	return exists
}

// all returns every entry in the queue, oldest first.
func (eq *errorQueue) all() []JobError {
	eq.mu.RLock()
	defer eq.mu.RUnlock()
	return eq.snapshotLocked()
}

// snapshotLocked copies every entry in oldest-first order. The caller must hold
// eq.mu (read or write).
func (eq *errorQueue) snapshotLocked() []JobError {
	entries := make([]JobError, 0, eq.errorList.Len())
	for e := eq.errorList.Front(); e != nil; e = e.Next() {
		if jobErr, ok := e.Value.(JobError); ok {
			entries = append(entries, jobErr)
		}
	}
	return entries
}

// count returns the number of entries in the queue.
func (eq *errorQueue) count() int {
	eq.mu.RLock()
	defer eq.mu.RUnlock()
	return eq.errorList.Len()
}

// clear removes every entry from the queue.
func (eq *errorQueue) clear() {
	eq.mu.Lock()
	eq.errors = make(map[JobID]*list.Element)
	eq.errorList = list.New()
	eq.mu.Unlock()

	eq.events.emit(Event{Type: EventErrorQueueCleared})
}

// evictExcess removes the oldest entries beyond maxSize and returns them. The
// caller writes them to the audit log and emits the overflow event after
// releasing the lock. Neither may happen under the lock: a write to the log
// is a synchronous SQLite call, and an event handler may call back into the
// queue. The caller must hold eq.mu.
func (eq *errorQueue) evictExcess() []JobError {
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
			// Drop an entry that is not a JobError.
			eq.errorList.Remove(oldest)
			continue
		}

		evicted = append(evicted, jobErr)
		eq.errorList.Remove(oldest)
		delete(eq.errors, jobErr.JobID)
	}
	return evicted
}

// persistTo appends one failure to db. The whole statement list is stored
// CBOR-encoded in the statements_cbor column. The first statement is also
// written to the sql_statement and args_cbor columns, so a single-query
// failure can be read without decoding the blob. Every way a row can fail to
// reach the log, including an argument that cannot be encoded, is reported
// through EventErrorPersistFailed and returned.
func (eq *errorQueue) persistTo(db *sql.DB, jobErr JobError, reason string) error {
	if db == nil {
		return nil
	}

	var statementsCbor, firstArgsCbor []byte
	var firstSQL string
	if len(jobErr.Statements) > 0 {
		var err error
		if statementsCbor, err = cbor.Marshal(jobErr.Statements); err != nil {
			return eq.persistFailed(jobErr, fmt.Errorf("encode statements: %w", err))
		}
		first := jobErr.Statements[0]
		firstSQL = first.SQL
		if len(first.Args) > 0 {
			if firstArgsCbor, err = cbor.Marshal(first.Args); err != nil {
				return eq.persistFailed(jobErr, fmt.Errorf("encode arguments: %w", err))
			}
		}
	}

	var errMsg string
	if jobErr.Err != nil {
		errMsg = jobErr.Err.Error()
	}

	insertSQL := `
		INSERT INTO error_log (
			job_id, error_message, error_type, sql_statement,
			args_cbor, statements_cbor, attempts, first_error_at, last_error_at, reason
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	_, err := db.Exec(insertSQL,
		string(jobErr.JobID),
		errMsg,
		jobErr.strategy.String(),
		firstSQL,
		firstArgsCbor,
		statementsCbor,
		jobErr.Attempt,
		jobErr.timestamp,
		time.Now(),
		reason)
	if err != nil {
		return eq.persistFailed(jobErr, err)
	}

	eq.events.emit(Event{Type: EventErrorPersisted, JobID: jobErr.JobID})
	return nil
}

// persistFailed emits EventErrorPersistFailed for jobErr and returns err, so
// that every failure to write a row is reported in the same way.
func (eq *errorQueue) persistFailed(jobErr JobError, err error) error {
	eq.events.emit(Event{Type: EventErrorPersistFailed, Err: err, JobID: jobErr.JobID})
	return err
}

// errorLogProfile returns a lightweight SQLite profile for a write-only audit
// log: single writer connection, WAL mode, a small 2 MB page cache, and no
// large memory map.
func errorLogProfile() *profile.Profile {
	return profile.New().
		WithMaxOpenConns(1).
		WithMaxIdleConns(1).
		WithJournalMode(profile.JournalWal).
		WithSynchronous(profile.SyncNormal).
		WithPageSize(8192).
		WithCacheSize(-2048).
		WithBusyTimeout(5000).
		WithTempStore(profile.TempStoreMemory)
}

// errorLogSchema creates the audit log's one table. The driver writes the
// timestamp columns in SQLite's own datetime format, because of the
// _time_format DSN parameter, so SQLite's date functions can read them.
const errorLogSchema = `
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

// openErrorLog opens the audit log in the same way that Open opens the main
// database. The parent directory is created. A fresh file takes its on-disk
// settings from the profile before the pool opens. Every connection in the
// pool carries qwr's default DSN parameters and the profile's PRAGMAs. Opening
// the log with a plain sql.Open would lose the page size on a fresh file, apply
// the PRAGMAs to one connection only, and write timestamps in a format SQLite
// cannot parse.
func openErrorLog(path string, logger *slog.Logger) (*sql.DB, error) {
	params, err := resolveDSNParams(path, nil)
	if err != nil {
		return nil, err
	}
	if err := createDatabaseDir(path, params); err != nil {
		return nil, err
	}

	p := errorLogProfile()
	if err := initializeDatabase(path, p, params, logger); err != nil {
		return nil, fmt.Errorf("failed to initialise database: %w", err)
	}
	db, _, err := openWithConnector(path, p, params, nil, logger)
	if err != nil {
		return nil, err
	}

	if _, err := db.Exec(errorLogSchema); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to create error_log table: %w", err), db.Close())
	}
	return db, nil
}
