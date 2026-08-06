package qwr

import (
	"database/sql"
	"fmt"
	"time"
)

// EventType identifies the kind of event emitted by the qwr system.
//
// Event uses a single flat struct rather than per-type structs. This avoids
// type assertions and interface hierarchies. The trade-off is that most fields
// are zero-valued for any given event. Each constant below documents exactly
// which Event fields are populated, so you never need to read the emitting
// code to know what data is available.
type EventType int

const (
	// --- Manager lifecycle ---
	// These events carry no extra fields beyond Type and Timestamp.
	// Filter: LifecycleEvents()

	// EventManagerOpened is emitted after Open() completes successfully.
	EventManagerOpened EventType = iota
	// EventShutdownStarted is emitted at the start of the shutdown sequence
	// (Close, CloseContext, or Abort), once new submissions are rejected.
	EventShutdownStarted
	// EventShutdownDraining is emitted while the actor's queue is draining,
	// carrying the count of jobs still pending.
	// Fields: PendingCount.
	EventShutdownDraining
	// EventShutdownItemsRouted is emitted when the drain deadline expires (or on
	// Abort) and the remaining queued jobs are routed to the dead-letter queue.
	// Fields: RoutedCount.
	EventShutdownItemsRouted
	// EventShutdownComplete is emitted at the end of a clean shutdown, just
	// before the EventBus itself is closed. This is the last event emitted by a
	// Manager that drained cleanly; no events will follow it.
	EventShutdownComplete
	// EventShutdownAborted is emitted at the end of an Abort(), just before the
	// EventBus is closed. It is the last event on the Abort path.
	EventShutdownAborted

	// --- Job lifecycle (worker queue) ---
	// Filters: JobEvents(), WriteEvents(). EventJobFailed is also in ErrorEvents().

	// EventJobQueued is emitted when a job enters the worker queue.
	// Fields: JobID, JobType, Dispatch, QueueDepthAtSubmit, InFlightAtSubmit.
	EventJobQueued
	// EventJobStarted is emitted when the worker begins executing a job.
	// Fields: JobID, JobType, QueueWait.
	EventJobStarted
	// EventJobCompleted is emitted when a job finishes successfully.
	// Fields: JobID, JobType, QueueWait, ExecTime.
	// Query jobs also set: SQL, Attempt.
	EventJobCompleted
	// EventJobFailed is emitted when a job finishes with an error.
	// Fields: JobID, JobType, Dispatch, QueueWait, ExecTime, Err, ErrCategory,
	// RetryStrategy. Query jobs also set: SQL, Attempt.
	EventJobFailed

	// --- Queue backpressure (writer side) ---
	// State-edge events: each fires once when the queue depth crosses a
	// threshold, not per submission (refactor §2.4). Filter: QueueEvents().

	// EventQueueDepthWarn is emitted when the queue depth first rises to the warn
	// threshold (WarnQueueDepthPct of WorkerQueueDepth).
	// Fields: Depth, Capacity.
	EventQueueDepthWarn
	// EventQueueDepthCritical is emitted when the queue depth first rises to the
	// critical threshold (CriticalQueueDepthPct of WorkerQueueDepth).
	// Fields: Depth, Capacity.
	EventQueueDepthCritical
	// EventQueueFull is emitted when a submission cannot get onto the queue within
	// QueueSubmitTimeout because it is at capacity, and so is rejected.
	// Fields: Depth, Capacity.
	EventQueueFull
	// EventQueueDrained is emitted when the queue depth falls back below the warn
	// threshold after having crossed it.
	// Fields: Depth, Capacity.
	EventQueueDrained

	// --- Direct writes (bypass queue) ---
	// Filter: WriteEvents(). EventDirectWriteFailed is also in ErrorEvents().

	// EventDirectWriteCompleted is emitted after a direct Write() or
	// Transaction.Write() succeeds.
	// Fields: JobID, ExecTime. Query writes also set SQL and Result.
	EventDirectWriteCompleted
	// EventDirectWriteFailed is emitted after a direct Write() or
	// Transaction.Write() fails.
	// Fields: JobID, ExecTime, Err. Query writes also set SQL.
	EventDirectWriteFailed

	// --- Batch lifecycle ---
	// Filter: BatchEvents()

	// EventBatchQueryAdded is emitted when a query is added to the batch.
	// Fields: BatchSize (current count after adding).
	EventBatchQueryAdded
	// EventBatchFlushed is emitted when a batch is flushed for execution.
	// Fields: BatchID, BatchSize, BatchReason ("size_limit"|"timeout"|"close").
	EventBatchFlushed
	// EventBatchInlineOptimised is emitted when inline INSERT combining
	// reduces the number of queries in a batch.
	// Fields: BatchID, OriginalCount, CombinedCount.
	EventBatchInlineOptimised
	// EventBatchInlineFallback is emitted when an inlined INSERT group fails
	// terminally and the router resubmits the original statements individually.
	// Fields: OriginalCount, Err, ErrCategory.
	EventBatchInlineFallback
	// EventBatchSubmitted is emitted after a batch is placed on the worker queue.
	// Fields: BatchID, BatchSize.
	EventBatchSubmitted
	// EventBatchSubmitFailed is emitted when a batch cannot be queued.
	// Fields: BatchID, BatchReason ("worker_not_running"|"queue_full").
	EventBatchSubmitFailed
	// EventBatchDiscarded is emitted when DiscardBatch drops the auto-batcher's
	// pending buffer. Fields: DiscardedCount.
	EventBatchDiscarded

	// --- Error lifecycle ---
	// Filter: ErrorEvents() (which also includes EventJobFailed,
	// EventDirectWriteFailed, and EventRetryExhausted from other categories).

	// EventErrorStored is emitted when a failure is added to a failure queue
	// (the retry backlog or the dead-letter queue).
	// Fields: JobID, Err.
	EventErrorStored
	// EventErrorRemoved is emitted when an error is removed from a failure
	// queue. Fields: JobID.
	EventErrorRemoved
	// EventErrorQueueCleared is emitted when a failure queue is cleared
	// (ClearErrors or ClearRetryable). No extra fields.
	EventErrorQueueCleared
	// EventErrorQueueOverflow is emitted when the queue exceeds max size
	// and oldest entries are evicted.
	// Fields: EvictedCount.
	EventErrorQueueOverflow
	// EventErrorPersisted is emitted when an error is written to the
	// persistent error log database.
	// Fields: JobID.
	EventErrorPersisted
	// EventErrorPersistFailed is emitted when writing to the error log
	// database fails.
	// Fields: JobID, Err.
	EventErrorPersistFailed

	// --- Retry lifecycle ---
	// Filter: RetryEvents(). EventRetryExhausted is also in ErrorEvents().

	// EventRetryScheduled is emitted when a retry is scheduled after a
	// retriable failure.
	// Fields: JobID, Attempt, NextRetry.
	EventRetryScheduled
	// EventRetryStarted is emitted when a scheduled retry begins execution.
	// Fields: JobID, Attempt.
	EventRetryStarted
	// EventRetryExhausted is emitted when all retry attempts are used up.
	// Fields: JobID, Err, Attempt.
	EventRetryExhausted

	// --- Statement cache ---
	// Filter: CacheEvents()

	// EventCacheHit is emitted when a prepared statement is found in cache.
	// Fields: CacheQuery.
	EventCacheHit
	// EventCacheMiss is emitted when a statement is not cached and must be
	// prepared. Emitted after successful preparation.
	// Fields: CacheQuery, CachePrepTime.
	EventCacheMiss
	// EventCacheEvicted is emitted when a statement is evicted from cache.
	// No extra fields.
	EventCacheEvicted
	// EventCachePrepError is emitted when statement preparation fails.
	// Fields: CacheQuery, Err.
	EventCachePrepError

	// --- Backup ---
	// Filter: BackupEvents()

	// EventBackupStarted is emitted when a backup operation begins.
	// Fields: BackupMethod ("api"|"vacuum"), BackupDest.
	EventBackupStarted
	// EventBackupCompleted is emitted when a backup finishes successfully.
	// Fields: BackupMethod, BackupDest.
	EventBackupCompleted
	// EventBackupFailed is emitted when a backup fails.
	// Fields: BackupMethod, BackupDest, Err.
	EventBackupFailed
	// EventBackupFallback is emitted when the backup API is unsupported
	// and qwr falls back to VACUUM INTO.
	// Fields: BackupDest.
	EventBackupFallback

	// --- Maintenance ---
	// No predefined filter; use a custom EventFilter if needed.

	// EventVacuumStarted is emitted before a VACUUM or incremental VACUUM.
	// No extra fields.
	EventVacuumStarted
	// EventVacuumCompleted is emitted after a successful VACUUM.
	// No extra fields.
	EventVacuumCompleted
	// EventVacuumFailed is emitted when a VACUUM fails.
	// Fields: Err.
	EventVacuumFailed
	// EventCheckpointStarted is emitted before a WAL checkpoint.
	// Fields: CheckpointMode.
	EventCheckpointStarted
	// EventCheckpointCompleted is emitted after a successful checkpoint.
	// Fields: CheckpointMode.
	EventCheckpointCompleted
	// EventCheckpointFailed is emitted when a WAL checkpoint fails.
	// Fields: CheckpointMode, Err.
	EventCheckpointFailed

	// --- Worker ---
	// Filter: LifecycleEvents()

	// EventWorkerStarted is emitted when the write worker goroutine starts.
	// No extra fields.
	EventWorkerStarted
	// EventWorkerStopped is emitted when the write worker goroutine exits.
	// No extra fields.
	EventWorkerStopped
	// EventUncancellableWork is emitted once when a manager-level context is
	// cancelled while work is still queued or executing. That work continues:
	// cancelling a context never tears the engine down, ctx-tier jobs among it
	// cancel themselves, and bare (non-context) jobs have no cancellation
	// lever and run to completion (see the Two Execution Paths section of the
	// package docs). Fields: Depth (jobs queued or executing at cancellation),
	// Err (the context's error).
	EventUncancellableWork

	// --- Reader ---
	// Filter: ReadEvents()

	// EventReaderQueryCompleted is emitted after a synchronous Read(), ReadRow(),
	// or ReadClose() succeeds.
	// Fields: SQL, ExecTime.
	EventReaderQueryCompleted
	// EventReaderQueryFailed is emitted when a reader operation fails.
	// Fields: SQL, ExecTime, Err, ErrCategory.
	EventReaderQueryFailed
	// EventReaderTransactionCompleted is emitted after a ReadTransaction
	// callback returns successfully.
	// Fields: ExecTime. (No SQL: a transaction has no single statement.)
	EventReaderTransactionCompleted
	// EventReaderTransactionFailed is emitted when a ReadTransaction callback
	// returns an error (or the connection cannot be acquired).
	// Fields: ExecTime, Err, ErrCategory.
	EventReaderTransactionFailed

	// EventRetrySubmitFailed is emitted when a background retry cannot be
	// placed on the worker queue.
	// Fields: JobID, Err.
	EventRetrySubmitFailed
)

// String returns the name of the event type (e.g. "EventJobCompleted").
// This makes test failures and log output readable instead of printing raw ints.
func (t EventType) String() string {
	if int(t) < len(eventTypeNames) {
		return eventTypeNames[t]
	}
	return fmt.Sprintf("EventType(%d)", t)
}

// eventTypeNames maps each EventType to its constant name. The order must
// match the iota declaration above.
var eventTypeNames = [...]string{
	EventManagerOpened:              "EventManagerOpened",
	EventShutdownStarted:            "EventShutdownStarted",
	EventShutdownDraining:           "EventShutdownDraining",
	EventShutdownItemsRouted:        "EventShutdownItemsRouted",
	EventShutdownComplete:           "EventShutdownComplete",
	EventShutdownAborted:            "EventShutdownAborted",
	EventJobQueued:                  "EventJobQueued",
	EventJobStarted:                 "EventJobStarted",
	EventJobCompleted:               "EventJobCompleted",
	EventJobFailed:                  "EventJobFailed",
	EventQueueDepthWarn:             "EventQueueDepthWarn",
	EventQueueDepthCritical:         "EventQueueDepthCritical",
	EventQueueFull:                  "EventQueueFull",
	EventQueueDrained:               "EventQueueDrained",
	EventDirectWriteCompleted:       "EventDirectWriteCompleted",
	EventDirectWriteFailed:          "EventDirectWriteFailed",
	EventBatchQueryAdded:            "EventBatchQueryAdded",
	EventBatchFlushed:               "EventBatchFlushed",
	EventBatchInlineOptimised:       "EventBatchInlineOptimised",
	EventBatchInlineFallback:        "EventBatchInlineFallback",
	EventBatchSubmitted:             "EventBatchSubmitted",
	EventBatchSubmitFailed:          "EventBatchSubmitFailed",
	EventBatchDiscarded:             "EventBatchDiscarded",
	EventErrorStored:                "EventErrorStored",
	EventErrorRemoved:               "EventErrorRemoved",
	EventErrorQueueCleared:          "EventErrorQueueCleared",
	EventErrorQueueOverflow:         "EventErrorQueueOverflow",
	EventErrorPersisted:             "EventErrorPersisted",
	EventErrorPersistFailed:         "EventErrorPersistFailed",
	EventRetryScheduled:             "EventRetryScheduled",
	EventRetryStarted:               "EventRetryStarted",
	EventRetryExhausted:             "EventRetryExhausted",
	EventCacheHit:                   "EventCacheHit",
	EventCacheMiss:                  "EventCacheMiss",
	EventCacheEvicted:               "EventCacheEvicted",
	EventCachePrepError:             "EventCachePrepError",
	EventBackupStarted:              "EventBackupStarted",
	EventBackupCompleted:            "EventBackupCompleted",
	EventBackupFailed:               "EventBackupFailed",
	EventBackupFallback:             "EventBackupFallback",
	EventVacuumStarted:              "EventVacuumStarted",
	EventVacuumCompleted:            "EventVacuumCompleted",
	EventVacuumFailed:               "EventVacuumFailed",
	EventCheckpointStarted:          "EventCheckpointStarted",
	EventCheckpointCompleted:        "EventCheckpointCompleted",
	EventCheckpointFailed:           "EventCheckpointFailed",
	EventWorkerStarted:              "EventWorkerStarted",
	EventWorkerStopped:              "EventWorkerStopped",
	EventUncancellableWork:          "EventUncancellableWork",
	EventReaderQueryCompleted:       "EventReaderQueryCompleted",
	EventReaderQueryFailed:          "EventReaderQueryFailed",
	EventReaderTransactionCompleted: "EventReaderTransactionCompleted",
	EventReaderTransactionFailed:    "EventReaderTransactionFailed",
	EventRetrySubmitFailed:          "EventRetrySubmitFailed",
}

// Event carries data for a single occurrence in the qwr system.
//
// This is a flat struct: all event types share the same fields, and each event
// type only populates the fields listed in its EventType documentation. Fields
// not listed for a given event type will be zero-valued. Always check the Type
// field first to know which other fields are meaningful.
//
// Delivery is eventually consistent, not a strictly ordered log: the worker and
// submitting goroutines emit independently, so per-job order is not guaranteed
// (EventJobQueued may arrive after that job's Started/Completed) and backpressure
// zone events may momentarily arrive out of order. Each event's own fields are
// accurate for that occurrence; rely on them rather than on arrival order.
//
// Example handler:
//
//	func(e qwr.Event) {
//	    switch e.Type {
//	    case qwr.EventJobCompleted:
//	        log.Printf("job %s completed in %v: %s", e.JobID, e.ExecTime, e.SQL)
//	    case qwr.EventJobFailed:
//	        log.Printf("job %s failed (attempt %d): %v", e.JobID, e.Attempt, e.Err)
//	    }
//	}
type Event struct {
	// Type identifies the kind of event. All events have a Type and Timestamp.
	Type      EventType
	Timestamp time.Time

	// --- Job context ---
	// Set by: Job lifecycle, Direct write, and Retry events.
	JobID   JobID
	JobType JobType
	SQL     string
	// Dispatch records how the job was submitted (sync, async, or direct).
	// Set by job lifecycle events. Only async failures are captured in the
	// error queue and eligible for retry.
	Dispatch DispatchMode

	// --- Per-submission state ---
	// Set by EventJobQueued: the actor's queue depth and in-flight count observed
	// just after the job entered the queue (refactor §2.5). They let a consumer
	// reconstruct submit-time pressure without sampling the pools separately.
	QueueDepthAtSubmit int
	InFlightAtSubmit   int

	// --- Queue backpressure ---
	// Set by the queue state-edge events (EventQueueDepthWarn,
	// EventQueueDepthCritical, EventQueueFull, EventQueueDrained): the queue depth
	// at the crossing and the queue's total capacity (refactor §2.4).
	Depth    int
	Capacity int

	// --- Timing ---
	// Set by: EventJobStarted (QueueWait only), EventJobCompleted, EventJobFailed,
	// EventDirectWriteCompleted, EventDirectWriteFailed.
	QueueWait time.Duration
	ExecTime  time.Duration

	// --- Error context ---
	// Err is set by all "Failed" and error-related events.
	Err error
	// ErrCategory is the classified category of Err (lock, constraint, schema,
	// connection, ...). Set alongside Err by EventJobFailed and the reader
	// failure events so consumers can build error dashboards without
	// re-classifying. Zero-valued (ErrorCategoryConnection) when Err is nil;
	// always read Err first.
	ErrCategory ErrorCategory
	// EvictedCount is set by EventErrorQueueOverflow: the number of oldest
	// entries removed to bring the queue back within its max size.
	EvictedCount int

	// --- Shutdown context ---
	// PendingCount is set by EventShutdownDraining: jobs still on the actor's
	// queue. RoutedCount is set by EventShutdownItemsRouted: jobs routed to the
	// dead-letter queue because the drain deadline expired or Abort was called.
	PendingCount int
	RoutedCount  int

	// --- Retry context ---
	// Set by: EventJobCompleted, EventJobFailed (query jobs only),
	// EventRetryScheduled, EventRetryStarted, EventRetryExhausted.
	// Attempt is the zero-based retry count: 0 means the first execution,
	// 1 means the first retry, etc.
	Attempt   int
	NextRetry time.Time
	// RetryStrategy is the classified retry strategy for a failure (none,
	// immediate, exponential, linear). Set alongside Err and ErrCategory by
	// EventJobFailed so a consumer can see how a failure will be retried without
	// re-classifying it (refactor §2.5). Zero-valued (RetryStrategyNone) for
	// successes and non-retriable failures.
	RetryStrategy RetryStrategy

	// --- Batch context ---
	// Set by: Batch lifecycle events.
	BatchID        JobID
	BatchSize      int
	BatchReason    string // "size_limit", "timeout", "close"
	OriginalCount  int
	CombinedCount  int
	DiscardedCount int // number of pending queries dropped by DiscardBatch

	// --- Cache context ---
	// Set by: EventCacheHit, EventCacheMiss, EventCachePrepError.
	CacheQuery    string
	CachePrepTime time.Duration

	// --- Backup/maintenance context ---
	// Set by: Backup and Checkpoint events.
	BackupMethod   string
	BackupDest     string
	CheckpointMode string // "PASSIVE", "FULL", "RESTART", "TRUNCATE"

	// --- Result ---
	// Set by: EventDirectWriteCompleted.
	Result sql.Result
}
