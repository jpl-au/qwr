package qwr

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jpl-au/qwr/backup"
)

// testSQLiteError implements sqliteErrorCode for testing without importing a driver.
type testSQLiteError struct {
	code int
	msg  string
}

func (e *testSQLiteError) Error() string { return e.msg }
func (e *testSQLiteError) Code() int     { return e.code }

func TestClassifyError_SQLiteCode(t *testing.T) {
	tests := []struct {
		name     string
		code     int
		category ErrorCategory
		retry    RetryStrategy
	}{
		{"BUSY", 5, ErrorCategoryLock, RetryStrategyExponential},
		{"LOCKED", 6, ErrorCategoryLock, RetryStrategyExponential},
		{"IOERR", 10, ErrorCategoryConnection, RetryStrategyLinear},
		{"CANTOPEN", 14, ErrorCategoryConnection, RetryStrategyLinear},
		{"CONSTRAINT", 19, ErrorCategoryConstraint, RetryStrategyNone},
		{"READONLY", 8, ErrorCategoryPermission, RetryStrategyNone},
		{"PERM", 3, ErrorCategoryPermission, RetryStrategyNone},
		{"AUTH", 23, ErrorCategoryPermission, RetryStrategyNone},
		{"FULL", 13, ErrorCategoryResource, RetryStrategyLinear},
		{"NOMEM", 7, ErrorCategoryResource, RetryStrategyLinear},
		// TOOBIG is a compile-time limit, not a transient shortage: the same
		// statement fails the same way every time, so it is never retried.
		{"TOOBIG", 18, ErrorCategoryResource, RetryStrategyNone},
		{"INTERRUPT", 9, ErrorCategoryTimeout, RetryStrategyNone},
		{"CORRUPT", 11, ErrorCategorySchema, RetryStrategyNone},
		{"NOTADB", 26, ErrorCategorySchema, RetryStrategyNone},
		// SQLITE_ERROR is the code behind "no such table", "no such column"
		// and syntax errors, so it must agree with the message fallback's
		// schema classification.
		{"ERROR", 1, ErrorCategorySchema, RetryStrategyNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &testSQLiteError{code: tt.code, msg: "test"}
			result := ClassifyError(err, "test")
			if result.Category != tt.category {
				t.Errorf("code %d: got category %s, want %s", tt.code, result.Category, tt.category)
			}
			if result.Strategy != tt.retry {
				t.Errorf("code %d: got strategy %s, want %s", tt.code, result.Strategy, tt.retry)
			}
		})
	}
}

func TestClassifyError_ExtendedCodes(t *testing.T) {
	// Extended codes encode the primary code in the lower byte.
	// SQLITE_CONSTRAINT_UNIQUE = 2067 (19 | 8<<8)
	// SQLITE_BUSY_RECOVERY = 261 (5 | 1<<8)
	tests := []struct {
		name     string
		code     int
		category ErrorCategory
	}{
		{"CONSTRAINT_UNIQUE", 2067, ErrorCategoryConstraint},
		{"CONSTRAINT_FOREIGNKEY", 787, ErrorCategoryConstraint},
		{"CONSTRAINT_NOTNULL", 1299, ErrorCategoryConstraint},
		{"BUSY_RECOVERY", 261, ErrorCategoryLock},
		{"BUSY_SNAPSHOT", 517, ErrorCategoryLock},
		{"IOERR_READ", 266, ErrorCategoryConnection},
		{"READONLY_CANTINIT", 1288, ErrorCategoryPermission},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &testSQLiteError{code: tt.code, msg: "test"}
			result := ClassifyError(err, "test")
			if result.Category != tt.category {
				t.Errorf("extended code %d: got category %s, want %s", tt.code, result.Category, tt.category)
			}
		})
	}
}

func TestClassifyError_WrappedSQLiteError(t *testing.T) {
	// errors.As traverses the wrap chain
	inner := &testSQLiteError{code: 5, msg: "database is locked"}
	wrapped := fmt.Errorf("exec failed: %w", inner)

	result := ClassifyError(wrapped, "test")
	if result.Category != ErrorCategoryLock {
		t.Errorf("wrapped BUSY: got category %s, want lock", result.Category)
	}
}

func TestClassifyError_StringFallback(t *testing.T) {
	tests := []struct {
		name     string
		msg      string
		category ErrorCategory
		retry    RetryStrategy
	}{
		{"locked", "database is locked", ErrorCategoryLock, RetryStrategyExponential},
		{"context timeout", "context deadline exceeded", ErrorCategoryTimeout, RetryStrategyNone},
		{"context canceled", "context canceled", ErrorCategoryCanceled, RetryStrategyNone},
		{"context cancelled british", "context cancelled", ErrorCategoryCanceled, RetryStrategyNone},
		{"io error", "i/o error occurred", ErrorCategoryConnection, RetryStrategyLinear},
		{"disk full", "disk full", ErrorCategoryResource, RetryStrategyLinear},
		{"constraint", "UNIQUE constraint failed", ErrorCategoryConstraint, RetryStrategyNone},
		{"no such table", "no such table: users", ErrorCategorySchema, RetryStrategyNone},
		{"permission", "permission denied", ErrorCategoryPermission, RetryStrategyNone},
		{"unknown", "something unexpected", ErrorCategoryUnknown, RetryStrategyNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := errors.New(tt.msg)
			result := ClassifyError(err, "test")
			if result.Category != tt.category {
				t.Errorf("%q: got category %s, want %s", tt.msg, result.Category, tt.category)
			}
			if result.Strategy != tt.retry {
				t.Errorf("%q: got strategy %s, want %s", tt.msg, result.Strategy, tt.retry)
			}
		})
	}
}

func TestClassifyError_InternalErrors(t *testing.T) {
	// Every qwr sentinel that can reach a JobError classifies as internal, so
	// a caller triaging Errors() can tell "qwr refused or interrupted this"
	// from a genuinely unclassifiable database failure.
	for _, err := range []error{
		ErrReaderDisabled, ErrWriterDisabled, ErrWorkerNotRunning,
		ErrErrorQueueDisabled, ErrManagerClosed, ErrQueueTimeout,
		ErrQueueFull, ErrSubmitStalled, ErrDiscarded,
	} {
		result := ClassifyError(err, "test")
		if result.Category != ErrorCategoryInternal {
			t.Errorf("%v: got category %s, want internal", err, result.Category)
		}
	}
}

func TestClassifyError_Nil(t *testing.T) {
	result := ClassifyError(nil, "test")
	if result.Category != ErrorCategoryNone {
		t.Errorf("nil: got category %s, want none", result.Category)
	}
}

// TestClassifyError_ContextSentinels verifies the context sentinels classify
// deliberately via errors.Is rather than falling through to the string
// fallback: cancellation is a caller decision with its own category, and both
// sentinels are terminal because the interrupted write may already have
// applied.
func TestClassifyError_ContextSentinels(t *testing.T) {
	canceled := ClassifyError(fmt.Errorf("exec: %w", context.Canceled), "test")
	if canceled.Category != ErrorCategoryCanceled {
		t.Errorf("context.Canceled: got category %s, want %s", canceled.Category, ErrorCategoryCanceled)
	}
	if canceled.IsRetriable() {
		t.Error("context.Canceled classified retriable; a cancelled write may already have applied")
	}

	deadline := ClassifyError(fmt.Errorf("exec: %w", context.DeadlineExceeded), "test")
	if deadline.Category != ErrorCategoryTimeout {
		t.Errorf("context.DeadlineExceeded: got category %s, want %s", deadline.Category, ErrorCategoryTimeout)
	}
	if deadline.IsRetriable() {
		t.Error("context.DeadlineExceeded classified retriable; a timed-out write may already have applied")
	}
}

func TestClassifyError_SQLiteCodeContext(t *testing.T) {
	// Verify the sqlite_code is stored in context for code-based classification
	err := &testSQLiteError{code: 2067, msg: "UNIQUE constraint failed"}
	result := ClassifyError(err, "test")
	code, ok := result.Context["sqlite_code"]
	if !ok {
		t.Fatal("expected sqlite_code in context")
	}
	if code != 2067 {
		t.Errorf("got sqlite_code %v, want 2067", code)
	}
}

// TestClassifyPanicIsTerminal: a recovered panic is classified by sentinel,
// not by message text: the interrupted statement may already have applied, so
// a panic whose text happens to mention a lock must not classify as retriable.
func TestClassifyPanicIsTerminal(t *testing.T) {
	err := fmt.Errorf("%w: %v", ErrJobPanicked, "database is locked")
	qe := ClassifyError(err, "test")
	if qe.IsRetriable() {
		t.Errorf("panic classified as retriable (category %v): auto-retrying could double-apply the interrupted statement", qe.Category)
	}
	if qe.Category != ErrorCategoryInternal {
		t.Errorf("category = %v, want %v", qe.Category, ErrorCategoryInternal)
	}
}

// TestBackupErrorsPreserveDriverCode: backup failures must wrap the driver
// error with %w, so structured classification and errors.As still see the
// SQLite error code through the sentinel wrapping. A %v there flattens the
// chain to text, and (for example) a disk-full backup classifies as unknown
// instead of resource.
func TestBackupErrorsPreserveDriverCode(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	err := mgr.Backup(t.TempDir()+"/no/such/dir/backup.db", backup.Vacuum).Write()
	if err == nil {
		t.Fatal("backup into a nonexistent directory succeeded")
	}

	var coded interface{ Code() int }
	if !errors.As(err, &coded) {
		t.Errorf("errors.As cannot reach the driver's error code through %v: the backup wrapping flattened the error chain", err)
	}
}

func TestEnumStringsAndFilters(t *testing.T) {
	if got := EventType(-1).String(); got != "EventType(-1)" {
		t.Errorf("EventType(-1).String() = %q, want EventType(-1)", got)
	}

	if got := ErrorCategoryNone.String(); got != "none" {
		t.Errorf("ErrorCategoryNone.String() = %q, want none", got)
	}
	var zero Event
	if zero.ErrCategory != ErrorCategoryNone {
		t.Errorf("zero Event.ErrCategory = %v, want ErrorCategoryNone", zero.ErrCategory)
	}

	filter := ErrorEvents()
	if !filter(EventErrorPersistFailed) {
		t.Error("ErrorEvents() should match EventErrorPersistFailed")
	}
	if filter(EventErrorPersisted) {
		t.Error("ErrorEvents() should not match EventErrorPersisted")
	}

	wantJobTypes := map[JobType]string{
		JobTypeQuery:           "query",
		JobTypeTransaction:     "transaction",
		JobTypeBatch:           "batch",
		JobTypeTransactionFunc: "transaction_func",
		JobTypeOperation:       "operation",
		JobType(99):            "unknown",
	}
	for jt, want := range wantJobTypes {
		if got := jt.String(); got != want {
			t.Errorf("JobType(%d).String() = %q, want %q", jt, got, want)
		}
	}
}
