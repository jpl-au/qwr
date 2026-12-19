package qwr

import "time"

// QueueConfig configures one async-failure queue: its in-memory bound and
// optional persistence. The zero value disables the queue.
type QueueConfig struct {
	// MaxSize bounds the in-memory queue. 0 disables it entirely: matching
	// failures surface via EventJobFailed and are not retained.
	MaxSize int

	// DBPath names a SQLite file used as the queue's audit log. Entries evicted
	// on overflow and entries still held at shutdown are appended to it; qwr
	// never reads it back. Empty keeps the queue in-memory only.
	DBPath string
}

// RetryQueueConfig configures the queue of retryable async failures (the retry
// backlog), including whether and how they are automatically resubmitted.
type RetryQueueConfig struct {
	// MaxSize bounds the in-memory retry backlog. 0 disables it: retryable
	// failures surface via EventJobFailed but are neither retained nor retried.
	MaxSize int

	// DBPath names a SQLite file used as the backlog's audit log, as for
	// QueueConfig.DBPath. Empty keeps the backlog in-memory only.
	DBPath string

	// AutoRetry resubmits retryable failures automatically with exponential
	// backoff. When false, failures are still captured for manual RetryJob.
	AutoRetry bool

	// MaxRetries caps automatic resubmissions before a failure is moved to the
	// dead-letter queue. Only applies when AutoRetry is true. Default: 3.
	MaxRetries int

	// BaseDelay is the base for exponential backoff between retries. Only
	// applies when AutoRetry is true. Default: 30s.
	BaseDelay time.Duration
}
