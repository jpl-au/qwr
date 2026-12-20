package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

// Builder provides a fluent API for configuring and opening a Manager.
type Builder struct {
	// m is the Manager under construction. The builder holds it as a named field
	// rather than embedding it, so the builder is a distinct type that does not
	// expose the Manager's runtime methods on itself.
	m *Manager

	// Builder-specific fields
	path             string
	pendingObservers []EventHandler
	attachments      []attachment
	attachErrs       []error    // deferred validation errors from Attach()
	dsnParams        []dsnParam // DSN parameters set explicitly on the builder
	dsnErrs          []error    // deferred validation errors from Param()
	isSQL            bool       // true when created via NewSQL

	retryQueueConfig RetryQueueConfig
	errorQueueConfig QueueConfig
	retryQueueSet    bool
	errorQueueSet    bool
	opened           bool  // set on the first Open call; the builder is single-use
	constructErr     error // deferred error from New/NewSQL, surfaced at Open
}

// New creates a new qwr Manager instance builder
//
// Options are immutable after construction. They can only be set here during
// manager creation and cannot be modified at runtime. If no options are provided,
// DefaultOptions will be used.
//
// To change options, you must stop the application, create a new manager with
// different options, and restart.
func New(path string, opts ...Options) *Builder {
	manager := &Manager{
		options: DefaultOptions,
		path:    path,
	}
	if len(opts) > 0 {
		manager.options = opts[0]
	}

	// Set defaults for options (Open runs full validation)
	manager.options.SetDefaults()

	// Create the builder holding the manager under construction
	b := &Builder{
		m:    manager,
		path: path,
	}
	// opts is variadic only so it can be omitted; more than one is a mistake
	// (only opts[0] would be used). Reject it rather than silently dropping the
	// rest.
	if len(opts) > 1 {
		b.constructErr = fmt.Errorf("New accepts at most one Options, got %d", len(opts))
	}
	return b
}

// NewSQL creates a new qwr Manager instance builder using user-provided database connections.
// This allows you to bring your own SQLite driver (e.g., mattn/go-sqlite3 instead of modernc.org/sqlite).
//
// Parameters:
//   - reader: Database connection for read operations (pass nil to disable reader)
//   - writer: Database connection for write operations (pass nil to disable writer)
//   - opts: Optional configuration options (variadic). If not provided, DefaultOptions will be used.
//
// Important notes:
//   - Passing nil for reader/writer automatically disables that connection (sets EnableReader/EnableWriter to false)
//   - The Manager takes full ownership of the provided database connections
//   - Calling Manager.Close() will close these database connections
//   - You should not use these connections directly after passing them to NewSQL()
//   - Profiles will be applied to your connections (including SQLite PRAGMAs)
//   - If you provide a non-SQLite database, PRAGMA errors are your responsibility
//   - Use RetryQueue()/ErrorQueue() with a QueueConfig.DBPath to persist failures to disk
//   - Attach() is not supported with NewSQL - manage ATTACH statements on your own connections
//
// Example with mattn/go-sqlite3:
//
//	import _ "github.com/mattn/go-sqlite3"
//
//	readerDB, _ := sql.Open("sqlite3", "mydb.db")
//	writerDB, _ := sql.Open("sqlite3", "mydb.db")
//	manager, err := qwr.NewSQL(readerDB, writerDB).
//	    Reader(profile.ReadBalanced()).
//	    Writer(profile.WriteBalanced()).
//	    ErrorQueue(qwr.QueueConfig{DBPath: "errors.db"}). // optional: persist failures
//	    Open()
func NewSQL(reader, writer *sql.DB, opts ...Options) *Builder {
	manager := &Manager{
		options: DefaultOptions,
		reader:  reader,
		writer:  writer,
	}
	if len(opts) > 0 {
		manager.options = opts[0]
	}

	// Set defaults for options (Open runs full validation)
	manager.options.SetDefaults()

	// Automatically disable reader/writer if nil connections are provided.
	// Applied after Validate so the "both flags unset -> enable both" default
	// cannot resurrect a side the caller disabled by passing nil.
	if reader == nil {
		manager.options.EnableReader = false
	}
	if writer == nil {
		manager.options.EnableWriter = false
	}

	// Create the builder holding the manager under construction
	b := &Builder{
		m:     manager,
		isSQL: true,
	}
	if len(opts) > 1 {
		b.constructErr = fmt.Errorf("NewSQL accepts at most one Options, got %d", len(opts))
	}
	// The same *sql.DB for both sides is a mistake: qwr forces the writer pool
	// to a single connection, which would then serialise every read behind the
	// writer, and Close would close the shared handle twice. Pass one side as
	// the connection and disable the other with nil if you truly have one DB.
	if reader != nil && reader == writer {
		b.constructErr = ErrSharedConnection
	}
	return b
}

// WithContext sets the manager-level context: the default context for submitted
// work that supplies none of its own. Handing qwr a context is enough on its own
// to put that work on the context path; it does not touch UseContexts, which
// only decides the default for a manager that was given no context at all. The
// two are independent, so they cannot contradict each other whatever order they
// are called in.
//
// It deliberately does not touch the auto-batcher: a batch flush executes
// without a context, with its submit step bounded by a private background
// context, so cancelling the user's context cannot kill an in-flight flush
// mid-write. The user's context governs only the work they submit, never qwr's
// own housekeeping.
func (mb *Builder) WithContext(ctx context.Context) *Builder {
	mb.m.ctx = ctx
	return mb
}

// Reader sets the reader profile
func (mb *Builder) Reader(p *profile.Profile) *Builder {
	mb.m.readerProfile = p
	return mb
}

// Writer sets the writer profile
func (mb *Builder) Writer(p *profile.Profile) *Builder {
	mb.m.writerProfile = p
	return mb
}

// The methods below set individual Options fields fluently, as an alternative
// to passing an Options struct to New/NewSQL. They override whatever the struct
// (or the defaults) provided, so the two styles can be mixed: pass a struct for
// bulk configuration, then tweak individual fields by chaining. Open validates
// the final set of options.

// WorkerQueueDepth sets the buffer size for the serialised write queue.
func (mb *Builder) WorkerQueueDepth(depth int) *Builder {
	mb.m.options.WorkerQueueDepth = depth
	return mb
}

// EnableReader toggles creation of the reader connection pool.
func (mb *Builder) EnableReader(enable bool) *Builder {
	mb.m.options.EnableReader = enable
	return mb
}

// EnableWriter toggles creation of the writer connection and serialised worker.
func (mb *Builder) EnableWriter(enable bool) *Builder {
	mb.m.options.EnableWriter = enable
	return mb
}

// BatchSize sets the number of queries the auto-batcher collects before it
// flushes automatically.
func (mb *Builder) BatchSize(size int) *Builder {
	mb.m.options.BatchSize = size
	return mb
}

// BatchTimeout sets the maximum time the auto-batcher waits before flushing a
// partial batch.
func (mb *Builder) BatchTimeout(d time.Duration) *Builder {
	mb.m.options.BatchTimeout = d
	return mb
}

// Inline sets whether the auto-batcher combines identically-structured INSERTs
// within a batch into a single multi-row INSERT (InlineOn, the default, or
// InlineOff).
func (mb *Builder) Inline(mode InlineMode) *Builder {
	mb.m.options.Inline = mode
	return mb
}

// UseContexts puts work that supplies no context of its own onto the context
// path, with a background context, so the job type's timeout still applies. It is
// independent of WithContext: a context supplied there, or per call, is used
// whether or not this is set (see Manager.resolveCtx).
func (mb *Builder) UseContexts(enable bool) *Builder {
	mb.m.options.UseContexts = enable
	return mb
}

// StmtCacheMaxSize caps the number of prepared statements held in cache.
// Set negative to disable the cache (0 uses the default of 1000).
func (mb *Builder) StmtCacheMaxSize(size int) *Builder {
	mb.m.options.StmtCacheMaxSize = size
	return mb
}

// JobTimeout sets the deadline applied to individual query execution when a
// context is in use.
func (mb *Builder) JobTimeout(d time.Duration) *Builder {
	mb.m.options.JobTimeout = d
	return mb
}

// TransactionTimeout sets the deadline applied to the whole transaction
// lifecycle when a context is in use.
func (mb *Builder) TransactionTimeout(d time.Duration) *Builder {
	mb.m.options.TransactionTimeout = d
	return mb
}

// QueueSubmitTimeout caps how long a submission waits for queue space before
// returning ErrQueueTimeout.
func (mb *Builder) QueueSubmitTimeout(d time.Duration) *Builder {
	mb.m.options.QueueSubmitTimeout = d
	return mb
}

// WarnQueueDepthPercent sets the percentage of the queue depth at which
// EventQueueDepthWarn fires (and EventQueueDrained when depth falls back below
// it). Set negative to disable. Default: 75.
func (mb *Builder) WarnQueueDepthPercent(percent int) *Builder {
	mb.m.options.WarnQueueDepthPercent = percent
	return mb
}

// CriticalQueueDepthPercent sets the percentage of the queue depth at which
// EventQueueDepthCritical fires. Set negative to disable. Default: 95.
func (mb *Builder) CriticalQueueDepthPercent(percent int) *Builder {
	mb.m.options.CriticalQueueDepthPercent = percent
	return mb
}

// MaxSubmitStallDuration bounds how long the retry scheduler re-arms an entry
// that cannot get onto a saturated queue before routing it to the dead-letter
// queue with ErrSubmitStalled. Set negative to disable the bound.
func (mb *Builder) MaxSubmitStallDuration(d time.Duration) *Builder {
	mb.m.options.MaxSubmitStallDuration = d
	return mb
}

// CloseDeadline bounds how long Close() waits for the actor's queue to drain
// before routing the remaining jobs to the dead-letter queue. Set negative to
// wait indefinitely.
func (mb *Builder) CloseDeadline(d time.Duration) *Builder {
	mb.m.options.CloseDeadline = d
	return mb
}

// UsePreparedStatements toggles using cached prepared statements for all queries
// by default.
func (mb *Builder) UsePreparedStatements(enable bool) *Builder {
	mb.m.options.UsePreparedStatements = enable
	return mb
}

// Logger sets the logger qwr logs to. See Options.Logger.
func (mb *Builder) Logger(l *slog.Logger) *Builder {
	mb.m.options.Logger = l
	return mb
}

// The methods below set modernc.org/sqlite DSN parameters on the connection
// strings qwr builds, on top of the defaults it always sets (see
// [TxLockMode] and the package docs). They apply to the reader, the writer and
// the short-lived connection that initialises a fresh database file, so all
// three open the same file the same way. They are not available with NewSQL,
// which supplies its own already-opened *sql.DB: Open returns
// ErrDSNParamsNotSupported rather than applying them to nothing. A parameter
// the database path's own query string already sets cannot also be set here;
// Open returns ErrDSNParamConflict.

// TxLock sets the locking behaviour SQLite uses when a write transaction
// begins (TxLockDeferred, TxLockImmediate - qwr's default - or
// TxLockExclusive). Read transactions are unaffected, since the driver applies
// the mode only to transactions that are not read-only. An empty mode clears
// an earlier call, restoring qwr's default: the driver reads an empty _txlock
// as no locking mode at all, which would silently downgrade to deferred.
func (mb *Builder) TxLock(mode TxLockMode) *Builder {
	if mode == "" {
		return mb.clearDSNParam("_txlock")
	}
	return mb.setDSNParam("_txlock", string(mode))
}

// Immutable declares the database file and its journal as never changing, so
// SQLite skips all locking and change detection. It is a reader-only setting:
// every write fails with "attempt to write a readonly database", including the
// journal_mode a write profile applies before the pools open. Pair it with
// EnableWriter(false) and [profile.ReadOnly].
func (mb *Builder) Immutable(enable bool) *Builder {
	value := "0"
	if enable {
		value = "1"
	}
	return mb.setDSNParam("immutable", value)
}

// VFS opens the database through the named SQLite VFS, such as one returned by
// modernc.org/sqlite/vfs.New. The name must already be registered with SQLite,
// otherwise the first connection fails. An empty name clears an earlier call
// and selects the default VFS: SQLite matches no VFS to the empty string, so
// emitting one would fail every connection with "no such vfs: ".
//
// With a VFS set, the database path is passed to it verbatim rather than
// resolved against the working directory, since the VFS decides what a path
// means. modernc.org/sqlite/vfs looks it up in an fs.FS, so the path is the
// name of an entry in that filesystem:
//
//	name, fs, _ := vfs.New(embedded)
//	manager, err := qwr.New("data/app.db").VFS(name).Immutable(true).
//	    EnableWriter(false).Reader(profile.ReadOnly()).Open()
func (mb *Builder) VFS(name string) *Builder {
	if name == "" {
		return mb.clearDSNParam("vfs")
	}
	return mb.setDSNParam("vfs", name)
}

// Param sets any other DSN parameter, mirroring [profile.Profile.Custom] for
// the parameters that are not PRAGMAs. The driver ignores a key it does not
// recognise, so a misspelled key is silently inert; the typed methods above
// are safer where they apply. An empty key is rejected by Open.
//
// Example:
//
//	qwr.New("foreign.db").Param("mode", "ro").EnableWriter(false)
func (mb *Builder) Param(key, value string) *Builder {
	if key == "" {
		mb.dsnErrs = append(mb.dsnErrs, ErrDSNParamKeyEmpty)
		return mb
	}
	return mb.setDSNParam(key, value)
}

// setDSNParam records an explicitly set DSN parameter, replacing any earlier
// value for the same key so the last call wins, as with every other setter.
func (mb *Builder) setDSNParam(key, value string) *Builder {
	for i, p := range mb.dsnParams {
		if p.key == key {
			mb.dsnParams[i].value = value
			return mb
		}
	}
	mb.dsnParams = append(mb.dsnParams, dsnParam{key: key, value: value})
	return mb
}

// clearDSNParam drops any explicitly set value for key, so the key falls back
// to qwr's default (or to nothing, if qwr sets no default for it). The typed
// setters use this for an empty value, where emitting "key=" would mean
// something quite different to the driver than leaving the key out.
func (mb *Builder) clearDSNParam(key string) *Builder {
	mb.dsnParams = slices.DeleteFunc(mb.dsnParams, func(p dsnParam) bool {
		return p.key == key
	})
	return mb
}

// Attach registers a database to be attached on every connection. The alias
// is the schema name used to reference the attached database in SQL queries
// (e.g. SELECT * FROM analytics.events). The path is the database file path,
// resolved relative to the main database's directory if not absolute.
//
// An optional profile configures per-schema PRAGMAs for the attached database.
// Only PRAGMA settings from the profile are used - pool parameters are ignored
// since attached databases share the main connection pool.
//
// Attach is not supported with NewSQL - Open will return an error.
//
// Example:
//
//	manager, err := qwr.New("main.db").
//	    Reader(profile.ReadBalanced()).
//	    Writer(profile.WriteBalanced()).
//	    Attach("analytics", "analytics.db", profile.Attached().
//	        WithJournalMode(profile.JournalWal).
//	        WithCacheSize(-30720)).
//	    Attach("cache", "file::memory:?cache=shared").
//	    Open()
func (mb *Builder) Attach(alias, path string, p ...*profile.Profile) *Builder {
	var prof *profile.Profile
	if len(p) > 0 {
		prof = p[0]
	}
	att, err := newAttachment(alias, path, mb.path, prof)
	if err != nil {
		mb.attachErrs = append(mb.attachErrs, fmt.Errorf("attachment %q: %w", alias, err))
		return mb
	}
	mb.attachments = append(mb.attachments, att)
	return mb
}

// RetryQueue configures the queue of retryable async failures (the retry
// backlog), including whether they are automatically resubmitted. A zero
// MaxSize disables it. Omit to use the default: in-memory, bounded, no
// auto-retry. Works with both New() and NewSQL().
func (mb *Builder) RetryQueue(c RetryQueueConfig) *Builder {
	mb.retryQueueConfig = c
	mb.retryQueueSet = true
	return mb
}

// ErrorQueue configures the dead-letter queue of terminal async failures
// (non-retryable, or retries exhausted). A zero MaxSize disables it. Omit to
// use the default: in-memory, bounded. Works with both New() and NewSQL().
func (mb *Builder) ErrorQueue(c QueueConfig) *Builder {
	mb.errorQueueConfig = c
	mb.errorQueueSet = true
	return mb
}

// Subscribe registers an event handler that will receive events from the moment
// the manager is opened, so it captures EventManagerOpened. It mirrors the
// runtime Manager.Subscribe; the builder form is the pre-registration variant.
func (mb *Builder) Subscribe(handler EventHandler) *Builder {
	mb.pendingObservers = append(mb.pendingObservers, handler)
	return mb
}

// Checkpoint sets the WAL checkpoint mode to run automatically on Close().
// This ensures the WAL is properly checkpointed when shutting down.
//
// Available modes:
//   - checkpoint.None: No checkpoint on close (default)
//   - checkpoint.Passive: Non-blocking, best-effort checkpoint
//   - checkpoint.Full: Wait for writers, checkpoint all frames
//   - checkpoint.Restart: Full + restart WAL from beginning
//   - checkpoint.Truncate: Restart + truncate WAL to zero bytes
func (mb *Builder) Checkpoint(mode checkpoint.Mode) *Builder {
	mb.m.checkpoint = mode
	return mb
}
