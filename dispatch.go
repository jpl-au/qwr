package qwr

// DispatchMode describes how a write was submitted, which determines how a
// failure is handled. It is orthogonal to JobType: JobType is the shape of the
// work (query, transaction, batch), while DispatchMode is the delivery path.
type DispatchMode int

const (
	// DispatchSync is a blocking submission (Exec). The error is returned to
	// the caller, who owns handling and retrying it, so it never enters the
	// error queue.
	DispatchSync DispatchMode = iota

	// DispatchAsync is a fire-and-forget submission (Async). The caller gets no
	// error back, so failures are captured in the failure queues and retried
	// when RetryQueueConfig.AutoRetry is set.
	DispatchAsync

	// DispatchDirect is a direct write (Write) that bypasses the queue. The
	// error is returned to the caller and never enters the error queue.
	DispatchDirect
)

// String returns the name of the dispatch mode.
func (d DispatchMode) String() string {
	switch d {
	case DispatchSync:
		return "sync"
	case DispatchAsync:
		return "async"
	case DispatchDirect:
		return "direct"
	default:
		return "unknown"
	}
}
