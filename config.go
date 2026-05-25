package qwr

import "time"

// QueueConfig configures one async-failure queue: its in-memory bound and
// optional persistence. The zero value disables the queue.
type QueueConfig struct {
	// MaxSize bounds the in-memory queue. 0 disables it entirely: matching
	// failures surface via EventJobFailed and are not retained.
	MaxSize int

	// DBPath persists the queue to a SQLite file at this path. Empty keeps the
	// queue in-memory only. Overflow and shutdown entries are written to it.
	DBPath string
}

// RetryQueueConfig configures the queue of retriable async failures (the retry
// backlog), including whether and how they are automatically resubmitted.
type RetryQueueConfig struct {
	// MaxSize bounds the in-memory retry backlog. 0 disables it: retriable
	// failures surface via EventJobFailed but are neither retained nor retried.
	MaxSize int

	// DBPath persists the retry backlog to a SQLite file. Empty = in-memory.
	DBPath string

	// AutoRetry resubmits retriable failures automatically with exponential
	// backoff. When false, failures are still captured for manual RetryJob.
	AutoRetry bool

	// MaxRetries caps automatic resubmissions before a failure is moved to the
	// dead-letter queue. Only applies when AutoRetry is true. Default: 3.
	MaxRetries int

	// BaseDelay is the base for exponential backoff between retries. Only
	// applies when AutoRetry is true. Default: 30s.
	BaseDelay time.Duration
}
