package qwr

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Error constants
var (
	ErrManagerClosed            = errors.New("manager is closed")
	ErrReaderDisabled           = errors.New("reader is disabled")
	ErrWriterDisabled           = errors.New("writer is disabled")
	ErrInvalidResult            = errors.New("invalid result type")
	ErrErrorQueueDisabled       = errors.New("error queue is disabled")
	ErrJobNotFound              = errors.New("job not found in error queue")
	ErrWorkerNotRunning         = errors.New("worker pool is not running")
	ErrQueueTimeout             = errors.New("timeout waiting for queue to accept submission")
	ErrRetrySubmissionFailed    = errors.New("failed to resubmit job for retry")
	ErrInvalidQuery             = errors.New("query is invalid")
	ErrJobPanicked              = errors.New("job panicked during execution")
	ErrFailedToPrepareStatement = errors.New("failed to prepare statement")
	ErrCacheClosed              = errors.New("statement cache is closed")
	ErrBackupDestinationExists  = errors.New("backup destination already exists")
	ErrBackupDriverUnsupported  = errors.New("driver does not support backup API")
	ErrBackupFailed             = errors.New("backup failed")
	ErrBackupInit               = errors.New("failed to initialise backup")
	ErrBackupStep               = errors.New("backup step failed")
	ErrBackupConnection         = errors.New("failed to get connection for backup")
	ErrBackupInvalidMethod      = errors.New("unknown backup method")
	ErrQueueFull                = errors.New("worker queue is full")
	ErrSubmitStalled            = errors.New("retry submission stalled: queue saturated past the stall deadline")
	ErrDiscarded                = errors.New("batch entry discarded before flush")
	ErrMemoryPath               = errors.New(":memory: databases are per-connection and cannot be shared across the pool - use file::memory:?cache=shared instead")
	ErrBuilderConsumed          = errors.New("builder already used: create a new one with New or NewSQL")
	ErrSharedConnection         = errors.New("NewSQL requires distinct reader and writer connections; pass one *sql.DB and nil the other side to disable it")
	ErrBatchContextNotSupported = errors.New("batch does not support a per-query context: batch execution runs on the bare path and cannot be cancelled; use Exec, Async, or Submit for context control")
	ErrDSNParamKeyEmpty         = errors.New("DSN parameter key cannot be empty")
	ErrDSNParamConflict         = errors.New("DSN parameter is set both on the builder and in the database path's own query string: qwr will not guess which one you meant, so remove one of them")
	ErrDSNParamsNotSupported    = errors.New("NewSQL builds no connection string: TxLock, Immutable, VFS and Param have no DSN to apply to; set these parameters on the *sql.DB you pass in")
	ErrDSNPathFragment          = errors.New("database path contains '#', which SQLite reads as a URI fragment: it would truncate the filename and discard every parameter after it")
	ErrEmptyPath                = errors.New("database path cannot be empty when not using NewSQL")
	ErrReaderResetNotSupported  = errors.New("ResetReaderPool is not supported with NewSQL - manage reader connections yourself")
	ErrInvalidSchema            = errors.New("invalid schema name")
)

// ErrorCategory provides granular error classification for better handling.
type ErrorCategory int

const (
	// ErrorCategoryNone is the zero value, used when no error occurred.
	ErrorCategoryNone ErrorCategory = iota
	// ErrorCategoryConnection indicates connection-related errors.
	ErrorCategoryConnection
	// ErrorCategoryLock indicates database locking/concurrency errors
	ErrorCategoryLock
	// ErrorCategoryConstraint indicates constraint violation errors
	ErrorCategoryConstraint
	// ErrorCategorySchema indicates schema-related errors
	ErrorCategorySchema
	// ErrorCategoryResource indicates resource exhaustion errors
	ErrorCategoryResource
	// ErrorCategoryTimeout indicates timeout/deadline errors
	ErrorCategoryTimeout
	// ErrorCategoryPermission indicates access control errors
	ErrorCategoryPermission
	// ErrorCategoryInternal indicates internal QWR errors
	ErrorCategoryInternal
	// ErrorCategoryCanceled indicates the job's context was cancelled by the
	// caller. Spelled with one l to match context.Canceled.
	ErrorCategoryCanceled
	// ErrorCategoryUnknown indicates unclassified errors
	ErrorCategoryUnknown
)

// String returns the string representation of ErrorCategory
func (ec ErrorCategory) String() string {
	switch ec {
	case ErrorCategoryNone:
		return "none"
	case ErrorCategoryConnection:
		return "connection"
	case ErrorCategoryLock:
		return "lock"
	case ErrorCategoryConstraint:
		return "constraint"
	case ErrorCategorySchema:
		return "schema"
	case ErrorCategoryResource:
		return "resource"
	case ErrorCategoryTimeout:
		return "timeout"
	case ErrorCategoryPermission:
		return "permission"
	case ErrorCategoryInternal:
		return "internal"
	case ErrorCategoryCanceled:
		return "canceled"
	case ErrorCategoryUnknown:
		return "unknown"
	default:
		return "unknown"
	}
}

// RetryStrategy defines how errors should be retried
type RetryStrategy int

const (
	// RetryStrategyNone indicates no retry should be attempted
	RetryStrategyNone RetryStrategy = iota
	// RetryStrategyImmediate indicates immediate retry with no delay
	RetryStrategyImmediate
	// RetryStrategyExponential indicates exponential backoff retry
	RetryStrategyExponential
	// RetryStrategyLinear indicates linear backoff retry
	RetryStrategyLinear
)

// String returns the string representation of RetryStrategy
func (rs RetryStrategy) String() string {
	switch rs {
	case RetryStrategyNone:
		return "none"
	case RetryStrategyImmediate:
		return "immediate"
	case RetryStrategyExponential:
		return "exponential"
	case RetryStrategyLinear:
		return "linear"
	default:
		return "unknown"
	}
}

// ClassifiedError provides structured error information with categorisation
// and a retry strategy.
type ClassifiedError struct {
	// Original error from the underlying operation.
	Original error
	// Category of the error for granular handling.
	Category ErrorCategory
	// Strategy for retrying this error.
	Strategy RetryStrategy
	// Context provides additional information about the error.
	Context map[string]any
	// Timestamp when the error occurred.
	Timestamp time.Time
	// Operation that caused the error (query, transaction, etc.).
	Operation string
}

// Error implements the error interface.
func (e *ClassifiedError) Error() string {
	if e.Original != nil {
		return e.Original.Error()
	}
	return "unknown qwr error"
}

// Unwrap allows error unwrapping for errors.Is and errors.As.
func (e *ClassifiedError) Unwrap() error {
	return e.Original
}

// IsRetriable reports whether the error should be retried.
func (e *ClassifiedError) IsRetriable() bool {
	return e.Strategy != RetryStrategyNone
}

// newClassifiedError creates a new structured error classification.
func newClassifiedError(original error, category ErrorCategory, strategy RetryStrategy, operation string) *ClassifiedError {
	return &ClassifiedError{
		Original:  original,
		Category:  category,
		Strategy:  strategy,
		Context:   make(map[string]any),
		Timestamp: time.Now(),
		Operation: operation,
	}
}

// WithContext adds context information to the classified error.
func (e *ClassifiedError) WithContext(key string, value any) *ClassifiedError {
	if e.Context == nil {
		e.Context = make(map[string]any)
	}
	e.Context[key] = value
	return e
}

// sqliteErrorCode is satisfied by SQLite driver error types that expose the
// underlying result code (e.g. modernc.org/sqlite.Error, mattn/go-sqlite3.Error).
// This keeps classification driver-agnostic - no driver imports needed.
type sqliteErrorCode interface {
	error
	Code() int
}

// SQLite primary result codes used for error classification.
// These are stable across all SQLite versions and drivers.
const (
	sqliteError      = 1  // SQLITE_ERROR - generic error
	sqlitePerm       = 3  // SQLITE_PERM - access permission denied
	sqliteBusy       = 5  // SQLITE_BUSY - database file is locked
	sqliteLocked     = 6  // SQLITE_LOCKED - table in the database is locked
	sqliteNoMem      = 7  // SQLITE_NOMEM - malloc failed
	sqliteReadOnly   = 8  // SQLITE_READONLY - attempt to write a readonly database
	sqliteInterrupt  = 9  // SQLITE_INTERRUPT - operation terminated by sqlite3_interrupt
	sqliteIOErr      = 10 // SQLITE_IOERR - disk I/O error
	sqliteCorrupt    = 11 // SQLITE_CORRUPT - database disk image is malformed
	sqliteFull       = 13 // SQLITE_FULL - database is full
	sqliteCantOpen   = 14 // SQLITE_CANTOPEN - unable to open the database file
	sqliteTooBig     = 18 // SQLITE_TOOBIG - string or BLOB exceeds size limit
	sqliteConstraint = 19 // SQLITE_CONSTRAINT - constraint violation
	sqliteAuth       = 23 // SQLITE_AUTH - authorisation denied
	sqliteNotADB     = 26 // SQLITE_NOTADB - not a database file
)

// ClassifyError classifies err into an ErrorCategory and RetryStrategy.
// If the error implements sqliteErrorCode (exposes Code() int), classification
// uses the structured SQLite result code; otherwise it falls back to matching
// the error message.
func ClassifyError(err error, operation string) *ClassifiedError {
	if err == nil {
		return newClassifiedError(nil, ErrorCategoryNone, RetryStrategyNone, operation)
	}

	// Check for known internal qwr errors first - these are never from SQLite.
	// Every sentinel that can reach a JobError is here, so a caller triaging
	// Errors() can tell "qwr refused or interrupted this" from a genuinely
	// unclassifiable database failure.
	for _, sentinel := range []error{
		ErrReaderDisabled, ErrWriterDisabled, ErrWorkerNotRunning,
		ErrErrorQueueDisabled, ErrManagerClosed, ErrQueueTimeout,
		ErrQueueFull, ErrSubmitStalled, ErrDiscarded,
		ErrInvalidQuery, ErrCacheClosed,
	} {
		if errors.Is(err, sentinel) {
			return newClassifiedError(err, ErrorCategoryInternal, RetryStrategyNone, operation).
				WithContext("internal_error", true)
		}
	}

	// A recovered panic leaves the interrupted statement in an unknown state:
	// it may already have applied, so auto-retrying could double-apply (the
	// same reasoning as SQLITE_INTERRUPT). Checked by sentinel because the
	// panic text is arbitrary; message matching could otherwise classify a
	// panic that happens to mention a lock as retriable.
	if errors.Is(err, ErrJobPanicked) {
		return newClassifiedError(err, ErrorCategoryInternal, RetryStrategyNone, operation)
	}

	// Context sentinels are caller decisions, not database failures, so they
	// classify before driver codes. Both are terminal by design: the
	// interrupted write may already have applied, so auto-retrying could
	// double-apply (the same reasoning as SQLITE_INTERRUPT).
	if errors.Is(err, context.Canceled) {
		return newClassifiedError(err, ErrorCategoryCanceled, RetryStrategyNone, operation)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newClassifiedError(err, ErrorCategoryTimeout, RetryStrategyNone, operation)
	}

	// Try structured classification via SQLite error code.
	if coded, ok := errors.AsType[sqliteErrorCode](err); ok {
		return classifySQLiteCode(coded.Code(), err, operation)
	}

	// Fallback to string matching for drivers that don't expose error codes.
	return classifyByMessage(err, operation)
}

// classifySQLiteCode maps a SQLite result code to an error category and retry
// strategy. Extended error codes encode the primary code in the lower byte,
// so masking with 0xFF gives us the base category.
func classifySQLiteCode(code int, err error, operation string) *ClassifiedError {
	primary := code & 0xFF

	switch primary {
	case sqliteBusy, sqliteLocked:
		return newClassifiedError(err, ErrorCategoryLock, RetryStrategyExponential, operation).
			WithContext("sqlite_code", code)

	case sqliteIOErr, sqliteCantOpen:
		return newClassifiedError(err, ErrorCategoryConnection, RetryStrategyLinear, operation).
			WithContext("sqlite_code", code)

	case sqliteConstraint:
		return newClassifiedError(err, ErrorCategoryConstraint, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	case sqliteReadOnly, sqlitePerm, sqliteAuth:
		return newClassifiedError(err, ErrorCategoryPermission, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	case sqliteFull, sqliteNoMem:
		return newClassifiedError(err, ErrorCategoryResource, RetryStrategyLinear, operation).
			WithContext("sqlite_code", code)

	case sqliteTooBig:
		// A string, BLOB or statement over a compile-time limit is a resource
		// failure, but unlike a full disk it never clears: the same statement
		// fails the same way every time, so it is not retried.
		return newClassifiedError(err, ErrorCategoryResource, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	case sqliteInterrupt:
		// Ambiguous outcome: an interrupted statement may already have
		// committed, so auto-retrying it could double-apply. Not retriable.
		return newClassifiedError(err, ErrorCategoryTimeout, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	case sqliteError:
		// The generic SQLITE_ERROR covers SQL-level mistakes: missing tables
		// and columns, syntax errors. Classifying it as schema matches what
		// the message fallback concludes for the same errors, so the category
		// no longer depends on whether the driver exposes a code.
		return newClassifiedError(err, ErrorCategorySchema, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	case sqliteCorrupt, sqliteNotADB:
		return newClassifiedError(err, ErrorCategorySchema, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)

	default:
		return newClassifiedError(err, ErrorCategoryUnknown, RetryStrategyNone, operation).
			WithContext("sqlite_code", code)
	}
}

// classifyByMessage uses string matching as a fallback for drivers that don't
// expose structured error codes. This path is less precise but ensures
// reasonable classification regardless of the underlying driver.
func classifyByMessage(err error, operation string) *ClassifiedError {
	errMsg := strings.ToLower(err.Error())

	// Database locking errors
	if strings.Contains(errMsg, "database is locked") ||
		strings.Contains(errMsg, "database locked") {
		return newClassifiedError(err, ErrorCategoryLock, RetryStrategyExponential, operation)
	}

	// Context cancellation and timeout errors, for drivers that stringify the
	// sentinel rather than wrapping it. Ambiguous outcome either way: the
	// interrupted write may already have committed, so auto-retrying it could
	// double-apply. Not retriable.
	if strings.Contains(errMsg, "context") {
		if strings.Contains(errMsg, "canceled") || strings.Contains(errMsg, "cancelled") {
			return newClassifiedError(err, ErrorCategoryCanceled, RetryStrategyNone, operation)
		}
		if strings.Contains(errMsg, "deadline exceeded") || strings.Contains(errMsg, "timeout") {
			return newClassifiedError(err, ErrorCategoryTimeout, RetryStrategyNone, operation)
		}
	}

	// File I/O errors
	if strings.Contains(errMsg, "i/o error") ||
		strings.Contains(errMsg, "broken pipe") {
		return newClassifiedError(err, ErrorCategoryConnection, RetryStrategyLinear, operation)
	}

	// Resource exhaustion errors
	if strings.Contains(errMsg, "disk full") ||
		strings.Contains(errMsg, "no space left") ||
		strings.Contains(errMsg, "out of memory") {
		return newClassifiedError(err, ErrorCategoryResource, RetryStrategyLinear, operation)
	}

	// Constraint violation errors
	if strings.Contains(errMsg, "constraint") ||
		strings.Contains(errMsg, "unique") ||
		strings.Contains(errMsg, "foreign key") ||
		strings.Contains(errMsg, "not null") ||
		strings.Contains(errMsg, "primary key") {
		return newClassifiedError(err, ErrorCategoryConstraint, RetryStrategyNone, operation)
	}

	// Schema-related errors
	if strings.Contains(errMsg, "no such table") ||
		strings.Contains(errMsg, "no such column") ||
		strings.Contains(errMsg, "syntax error") {
		return newClassifiedError(err, ErrorCategorySchema, RetryStrategyNone, operation)
	}

	// Permission/access errors
	if strings.Contains(errMsg, "permission denied") ||
		strings.Contains(errMsg, "access denied") ||
		strings.Contains(errMsg, "readonly") ||
		strings.Contains(errMsg, "read-only") {
		return newClassifiedError(err, ErrorCategoryPermission, RetryStrategyNone, operation)
	}

	return newClassifiedError(err, ErrorCategoryUnknown, RetryStrategyNone, operation)
}
