package qwr

// JobEvents returns a filter matching job lifecycle events:
// EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed.
func JobEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed:
			return true
		}
		return false
	}
}

// ErrorEvents returns a filter matching the job and failure-queue error
// events. It covers job failures (EventJobFailed, EventDirectWriteFailed),
// reader failures, and failure-queue error events; subsystem-specific failures
// (cache prep, batch submit, maintenance, backup) are matched by their own
// category filters instead.
//
// Matches: EventJobFailed, EventDirectWriteFailed, EventReaderQueryFailed,
// EventReaderTransactionFailed, EventRetrySubmitFailed, EventErrorStored,
// EventErrorPersistFailed, EventErrorQueueOverflow, EventRetryExhausted.
func ErrorEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventJobFailed, EventDirectWriteFailed, EventReaderQueryFailed,
			EventReaderTransactionFailed, EventRetrySubmitFailed, EventErrorStored,
			EventErrorPersistFailed, EventErrorQueueOverflow, EventRetryExhausted:
			return true
		}
		return false
	}
}

// ReadEvents returns a filter matching reader-side events:
// EventReaderQueryCompleted, EventReaderQueryFailed,
// EventReaderTransactionCompleted, EventReaderTransactionFailed.
func ReadEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventReaderQueryCompleted, EventReaderQueryFailed,
			EventReaderTransactionCompleted, EventReaderTransactionFailed:
			return true
		}
		return false
	}
}

// CacheEvents returns a filter matching statement cache events:
// EventCacheHit, EventCacheMiss, EventCacheEvicted, EventCachePrepError.
func CacheEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventCacheHit, EventCacheMiss, EventCacheEvicted, EventCachePrepError:
			return true
		}
		return false
	}
}

// RetryEvents returns a filter matching retry lifecycle events:
// EventRetryScheduled, EventRetryStarted, EventRetryExhausted, EventRetrySubmitFailed.
func RetryEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventRetryScheduled, EventRetryStarted, EventRetryExhausted, EventRetrySubmitFailed:
			return true
		}
		return false
	}
}

// WriteEvents returns a filter matching all write-related events, both
// queued (job lifecycle) and direct:
// EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed,
// EventDirectWriteCompleted, EventDirectWriteFailed.
func WriteEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventJobQueued, EventJobStarted, EventJobCompleted, EventJobFailed,
			EventDirectWriteCompleted, EventDirectWriteFailed:
			return true
		}
		return false
	}
}

// QueueEvents returns a filter matching the writer-side queue backpressure
// state-edge events: EventQueueDepthWarn, EventQueueDepthCritical,
// EventQueueFull, EventQueueDrained.
func QueueEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventQueueDepthWarn, EventQueueDepthCritical, EventQueueFull, EventQueueDrained:
			return true
		}
		return false
	}
}

// BatchEvents returns a filter matching batch lifecycle events:
// EventBatchQueryAdded, EventBatchFlushed, EventBatchInlineOptimised,
// EventBatchInlineFallback, EventBatchSubmitted, EventBatchSubmitFailed,
// EventBatchDiscarded.
func BatchEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventBatchQueryAdded, EventBatchFlushed, EventBatchInlineOptimised,
			EventBatchInlineFallback, EventBatchSubmitted, EventBatchSubmitFailed,
			EventBatchDiscarded:
			return true
		}
		return false
	}
}

// BackupEvents returns a filter matching backup events:
// EventBackupStarted, EventBackupCompleted, EventBackupFailed, EventBackupFallback.
func BackupEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventBackupStarted, EventBackupCompleted, EventBackupFailed, EventBackupFallback:
			return true
		}
		return false
	}
}

// LifecycleEvents returns a filter matching manager and worker lifecycle events:
// EventManagerOpened, the EventShutdown* family, EventWorkerStarted,
// EventWorkerStopped, and EventUncancellableWork.
func LifecycleEvents() EventFilter {
	return func(t EventType) bool {
		switch t {
		case EventManagerOpened,
			EventShutdownStarted, EventShutdownDraining, EventShutdownItemsRouted,
			EventShutdownComplete, EventShutdownAborted,
			EventWorkerStarted, EventWorkerStopped,
			EventUncancellableWork:
			return true
		}
		return false
	}
}
