package qwr

import (
	"fmt"
	"time"
)

// InlineMode controls the auto-batcher's INSERT inlining (refactor §2.10). The
// zero value is unset, so the builder applies the InlineOn default.
type InlineMode int

const (
	// InlineOn combines compatible INSERTs into multi-row statements. Default.
	InlineOn InlineMode = iota + 1
	// InlineOff disables combining; each batched statement is its own job.
	InlineOff
)

// Options holds configuration for the qwr manager's internal behaviour.
//
// Options are immutable after manager startup. They can only be set
// during manager construction via New() and cannot be modified at runtime.
// To change options, stop the application, create a new manager with
// different options, and restart.
type Options struct {
	// WorkerQueueDepth sets the buffer size for the serialised write queue.
	// A deeper queue absorbs bursts without blocking callers but uses more
	// memory. Too shallow and Exec/Async calls block waiting for space.
	// Default: 1000.
	WorkerQueueDepth int

	// EnableReader creates the reader connection pool. Disable for
	// write-only applications to avoid opening unused connections.
	// Default: true.
	EnableReader bool

	// EnableWriter creates the writer connection and serialised worker.
	// Disable for read-only applications. Without a writer, all write
	// methods (Write, Exec, Async, Batch) return ErrWriterDisabled.
	// Default: true.
	EnableWriter bool

	// BatchSize is the number of queries collected before the batch
	// collector flushes automatically. Larger batches amortise the
	// per-transaction cost across more rows but increase latency for
	// individual writes and memory held by the collector.
	// Default: 200.
	BatchSize int

	// BatchTimeout is the maximum time the collector waits before
	// flushing a partial batch. Prevents stale writes sitting in the
	// buffer when write volume is too low to trigger a size-based flush.
	// Default: 1s.
	BatchTimeout time.Duration

	// Inline controls whether the auto-batcher combines identically-structured
	// INSERT statements within a batch into a single multi-row INSERT
	// (refactor §2.10). Combining saves round-trips on the happy path; a
	// combined group that fails terminally falls back to per-statement
	// resubmission, so inlining is a latency optimisation, not a change to
	// which rows the caller sees fail. Default: InlineOn.
	Inline InlineMode

	// UseContexts makes all operations use context-aware database methods
	// by default. When false, context methods are only used when the caller
	// explicitly calls WithContext(). The non-context path avoids the
	// overhead of context propagation for applications that don't need
	// cancellation or deadlines; it also means those jobs cannot be
	// cancelled or time-bounded at all (see the package documentation's
	// Two Execution Paths section for the full contract of each path).
	// Default: false.
	UseContexts bool

	// StmtCacheMaxSize caps the number of prepared statements held in
	// cache. Eviction is LRU. Raise this for applications with many
	// distinct queries; lower it to reduce memory under constrained
	// environments. Each cached statement holds a database-side resource.
	// Set to 0 (or negative) to disable the cache entirely: .Prepared()
	// queries then execute directly, without caching.
	// Default: 1000.
	StmtCacheMaxSize int

	// JobTimeout is the deadline applied to individual query execution
	// when context is available. Does not apply to transactions (see
	// TransactionTimeout).
	// Default: 30s.
	JobTimeout time.Duration

	// TransactionTimeout is the deadline applied to the entire transaction
	// lifecycle (begin through commit) when context is available. Should
	// be at least as long as JobTimeout since transactions typically
	// contain multiple operations.
	// Default: 30s.
	TransactionTimeout time.Duration

	// QueueSubmitTimeout caps how long a submission waits for queue space
	// before returning ErrQueueTimeout. It bounds the submit step for every
	// queued verb, including the retry scheduler's resubmissions (which no
	// longer have a separate timeout).
	// Default: 10s.
	QueueSubmitTimeout time.Duration

	// WarnQueueDepthPct is the percentage of WorkerQueueDepth at which the
	// actor emits EventQueueDepthWarn (and EventQueueDrained when depth falls
	// back below it). It is a state-edge event, emitted once per crossing rather
	// than per submission (refactor §2.4). Set to a negative value to disable the
	// warn / drained events.
	// Default: 75.
	WarnQueueDepthPct int

	// CriticalQueueDepthPct is the percentage of WorkerQueueDepth at which the
	// actor emits EventQueueDepthCritical. Like the warn threshold it is emitted
	// once per crossing (refactor §2.4). Set to a negative value to disable the
	// critical event.
	// Default: 95.
	CriticalQueueDepthPct int

	// MaxSubmitStallDuration bounds how long the retry scheduler keeps
	// re-arming an entry whose resubmission cannot get onto a saturated
	// queue. Once an entry has been stalled this long, it is routed to the
	// dead-letter queue with ErrSubmitStalled rather than cycling forever.
	// Set negative to disable the bound (re-arm indefinitely).
	// Default: 5m.
	MaxSubmitStallDuration time.Duration

	// CloseDeadline bounds how long Close() waits for the actor's queue to
	// drain. When it expires, the jobs still queued are routed to the
	// dead-letter queue rather than run, and Close returns. A job already
	// executing always runs to completion. Set negative to wait indefinitely.
	// Default: 30s.
	CloseDeadline time.Duration

	// UsePreparedStatements makes all queries use cached prepared
	// statements by default, avoiding repeated SQL parsing. Individual
	// queries can still override via Prepared(). Most beneficial when
	// the same queries execute repeatedly with different parameters.
	// Default: false.
	UsePreparedStatements bool
}

// Validate validates and sets defaults for all options.
func (o *Options) Validate() error {
	o.SetDefaults()

	if o.WorkerQueueDepth < 0 {
		o.WorkerQueueDepth = 1000
	}

	if o.BatchSize < 0 {
		o.BatchSize = 200
	}

	// Queue-depth thresholds are percentages of WorkerQueueDepth. A value above
	// 100 places the threshold beyond the queue's capacity so its event can
	// never fire, and a warn threshold above the critical one means the queue
	// jumps straight to critical and the warn band is never entered. Reject
	// both so the misconfiguration surfaces at Open instead of silently
	// disabling backpressure monitoring. (Negative means "disabled" and is
	// preserved, so guard the ordering check on positive values.)
	if o.WarnQueueDepthPct > 100 {
		return fmt.Errorf("WarnQueueDepthPct %d exceeds 100", o.WarnQueueDepthPct)
	}
	if o.CriticalQueueDepthPct > 100 {
		return fmt.Errorf("CriticalQueueDepthPct %d exceeds 100", o.CriticalQueueDepthPct)
	}
	if o.WarnQueueDepthPct > 0 && o.CriticalQueueDepthPct > 0 && o.WarnQueueDepthPct > o.CriticalQueueDepthPct {
		return fmt.Errorf("WarnQueueDepthPct %d exceeds CriticalQueueDepthPct %d", o.WarnQueueDepthPct, o.CriticalQueueDepthPct)
	}

	return nil
}

// SetDefaults applies default values for any option left at its zero value.
func (o *Options) SetDefaults() {
	if o.WorkerQueueDepth <= 0 {
		o.WorkerQueueDepth = 1000
	}

	if !o.EnableReader && !o.EnableWriter {
		o.EnableReader = true
		o.EnableWriter = true
	}

	if o.BatchSize <= 0 {
		o.BatchSize = 200
	}
	if o.BatchTimeout <= 0 {
		o.BatchTimeout = 1 * time.Second
	}

	if o.JobTimeout <= 0 {
		o.JobTimeout = 30 * time.Second
	}
	if o.TransactionTimeout <= 0 {
		o.TransactionTimeout = 30 * time.Second
	}
	if o.QueueSubmitTimeout <= 0 {
		o.QueueSubmitTimeout = 10 * time.Second
	}
	// MaxSubmitStallDuration defaults to 5m; a negative value is treated as
	// "disabled" (zero), so only normalise the negative case.
	if o.MaxSubmitStallDuration < 0 {
		o.MaxSubmitStallDuration = 0
	} else if o.MaxSubmitStallDuration == 0 {
		o.MaxSubmitStallDuration = 5 * time.Minute
	}
	// CloseDeadline defaults to 30s; a negative value means "wait indefinitely"
	// and is preserved, so only the unset (zero) case is normalised.
	if o.CloseDeadline == 0 {
		o.CloseDeadline = 30 * time.Second
	}

	// Inline is an iota+1 enum, so the zero value is unset: apply the default.
	if o.Inline == 0 {
		o.Inline = InlineOn
	}

	// Queue-depth thresholds: the zero value is unset, so apply the default; a
	// negative value means "disabled" and is preserved.
	if o.WarnQueueDepthPct == 0 {
		o.WarnQueueDepthPct = 75
	}
	if o.CriticalQueueDepthPct == 0 {
		o.CriticalQueueDepthPct = 95
	}

	// Boolean defaults (UseContexts, etc.) cannot be distinguished from
	// explicitly-set false, so they are handled by DefaultOptions at
	// construction time rather than here.
}

// DefaultOptions provides sensible defaults suitable for most applications.
// WorkerQueueDepth is set conservatively at 1000 to avoid excessive memory use
// by default; raise it for high-throughput workloads.
var DefaultOptions = Options{
	WorkerQueueDepth:       1000,
	EnableReader:           true,
	EnableWriter:           true,
	BatchSize:              200,
	BatchTimeout:           1 * time.Second,
	Inline:                 InlineOn,
	UseContexts:            false,
	StmtCacheMaxSize:       1000,
	JobTimeout:             30 * time.Second,
	TransactionTimeout:     30 * time.Second,
	QueueSubmitTimeout:     10 * time.Second,
	WarnQueueDepthPct:      75,
	CriticalQueueDepthPct:  95,
	MaxSubmitStallDuration: 5 * time.Minute,
	CloseDeadline:          30 * time.Second,
}
