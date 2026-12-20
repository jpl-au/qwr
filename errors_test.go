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

func TestClassifyError(t *testing.T) {
	t.Run("sqlite primary codes", func(t *testing.T) {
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
			{"TOOBIG", 18, ErrorCategoryResource, RetryStrategyNone},
			{"INTERRUPT", 9, ErrorCategoryTimeout, RetryStrategyNone},
			{"CORRUPT", 11, ErrorCategorySchema, RetryStrategyNone},
			{"NOTADB", 26, ErrorCategorySchema, RetryStrategyNone},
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
	})

	t.Run("sqlite extended codes", func(t *testing.T) {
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
	})

	t.Run("message fallback", func(t *testing.T) {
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
				result := ClassifyError(errors.New(tt.msg), "test")
				if result.Category != tt.category {
					t.Errorf("%q: got category %s, want %s", tt.msg, result.Category, tt.category)
				}
				if result.Strategy != tt.retry {
					t.Errorf("%q: got strategy %s, want %s", tt.msg, result.Strategy, tt.retry)
				}
			})
		}
	})

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "wrapped sqlite error",
			run: func(t *testing.T) {
				inner := &testSQLiteError{code: 5, msg: "database is locked"}
				wrapped := fmt.Errorf("exec failed: %w", inner)
				result := ClassifyError(wrapped, "test")
				if result.Category != ErrorCategoryLock {
					t.Errorf("wrapped BUSY: got category %s, want lock", result.Category)
				}
			},
		},
		{
			name: "internal sentinel errors",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "nil error",
			run: func(t *testing.T) {
				result := ClassifyError(nil, "test")
				if result.Category != ErrorCategoryNone {
					t.Errorf("nil: got category %s, want none", result.Category)
				}
			},
		},
		{
			name: "context sentinels",
			run: func(t *testing.T) {
				canceled := ClassifyError(fmt.Errorf("exec: %w", context.Canceled), "test")
				if canceled.Category != ErrorCategoryCanceled {
					t.Errorf("context.Canceled: got category %s, want %s", canceled.Category, ErrorCategoryCanceled)
				}
				if canceled.Retryable() {
					t.Error("context.Canceled classified retryable")
				}

				deadline := ClassifyError(fmt.Errorf("exec: %w", context.DeadlineExceeded), "test")
				if deadline.Category != ErrorCategoryTimeout {
					t.Errorf("context.DeadlineExceeded: got category %s, want %s", deadline.Category, ErrorCategoryTimeout)
				}
				if deadline.Retryable() {
					t.Error("context.DeadlineExceeded classified retryable")
				}
			},
		},
		{
			name: "records sqlite_code in context",
			run: func(t *testing.T) {
				err := &testSQLiteError{code: 2067, msg: "UNIQUE constraint failed"}
				result := ClassifyError(err, "test")
				code, ok := result.Context["sqlite_code"]
				if !ok {
					t.Fatal("expected sqlite_code in context")
				}
				if code != 2067 {
					t.Errorf("got sqlite_code %v, want 2067", code)
				}
			},
		},
		{
			name: "panic sentinel is terminal",
			run: func(t *testing.T) {
				err := fmt.Errorf("%w: %v", ErrJobPanicked, "database is locked")
				qe := ClassifyError(err, "test")
				if qe.Retryable() {
					t.Errorf("panic classified as retryable (category %v)", qe.Category)
				}
				if qe.Category != ErrorCategoryInternal {
					t.Errorf("category = %v, want %v", qe.Category, ErrorCategoryInternal)
				}
			},
		},
		{
			name: "backup error preserves driver code through wrapping",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				err := manager.Backup(t.TempDir()+"/no/such/dir/backup.db", backup.Vacuum).Write()
				if err == nil {
					t.Fatal("backup into a nonexistent directory succeeded")
				}

				var coded interface{ Code() int }
				if !errors.As(err, &coded) {
					t.Errorf("errors.As cannot reach the driver's error code through %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

func TestErrorCategory(t *testing.T) {
	if got := ErrorCategoryNone.String(); got != "none" {
		t.Errorf("ErrorCategoryNone.String() = %q, want none", got)
	}
	var zero Event
	if zero.ErrCategory != ErrorCategoryNone {
		t.Errorf("zero Event.ErrCategory = %v, want ErrorCategoryNone", zero.ErrCategory)
	}
}

func TestClassifiedError(t *testing.T) {
	sentinel := errors.New("database is locked")
	ce := ClassifyError(sentinel, "exec")

	if !errors.Is(ce, sentinel) {
		t.Errorf("errors.Is(ce, sentinel) = false, want true")
	}
	if !errors.Is(ce.Unwrap(), sentinel) {
		t.Errorf("Unwrap() = %v, want %v", ce.Unwrap(), sentinel)
	}
	if got := ce.Error(); got != sentinel.Error() {
		t.Errorf("ClassifiedError.Error() = %q, want %q", got, sentinel.Error())
	}
	if got := (&ClassifiedError{}).Error(); got != "unknown qwr error" {
		t.Errorf("empty ClassifiedError.Error() = %q, want %q", got, "unknown qwr error")
	}
}

func TestEventFilter(t *testing.T) {
	tests := []struct {
		name    string
		filter  EventFilter
		match   []EventType
		noMatch []EventType
	}{
		{
			name:    "ErrorEvents",
			filter:  ErrorEvents(),
			match:   []EventType{EventJobFailed, EventErrorPersistFailed, EventErrorQueueOverflow},
			noMatch: []EventType{EventErrorPersisted, EventJobCompleted},
		},
		{
			name:    "CacheEvents",
			filter:  CacheEvents(),
			match:   []EventType{EventCacheHit, EventCacheMiss, EventCacheEvicted, EventCachePrepError},
			noMatch: []EventType{EventJobCompleted, EventManagerOpened},
		},
		{
			name:    "WriteEvents",
			filter:  WriteEvents(),
			match:   []EventType{EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed, EventDirectWriteCompleted, EventDirectWriteFailed},
			noMatch: []EventType{EventReaderQueryCompleted, EventCacheHit},
		},
		{
			name:    "LifecycleEvents",
			filter:  LifecycleEvents(),
			match:   []EventType{EventManagerOpened, EventShutdownStarted, EventShutdownComplete, EventShutdownAborted, EventWorkerStarted, EventWorkerStopped, EventUncancellableWork},
			noMatch: []EventType{EventJobCompleted, EventCacheMiss},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, et := range tt.match {
				if !tt.filter(et) {
					t.Errorf("%s should match %s", tt.name, et)
				}
			}
			for _, et := range tt.noMatch {
				if tt.filter(et) {
					t.Errorf("%s should not match %s", tt.name, et)
				}
			}
		})
	}
}

func TestDispatchMode(t *testing.T) {
	tests := []struct {
		mode DispatchMode
		want string
	}{
		{DispatchSync, "sync"},
		{DispatchAsync, "async"},
		{DispatchDirect, "direct"},
		{DispatchMode(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.mode.String(); got != tt.want {
				t.Errorf("DispatchMode(%d).String() = %q, want %q", tt.mode, got, tt.want)
			}
		})
	}
}

func TestJobType(t *testing.T) {
	tests := []struct {
		jobType JobType
		want    string
	}{
		{JobTypeQuery, "query"},
		{JobTypeTransaction, "transaction"},
		{JobTypeBatch, "batch"},
		{JobTypeTransactionFunc, "transaction_func"},
		{JobTypeOperation, "operation"},
		{JobType(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.jobType.String(); got != tt.want {
				t.Errorf("JobType(%d).String() = %q, want %q", tt.jobType, got, tt.want)
			}
		})
	}
}
