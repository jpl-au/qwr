package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
// It deliberately does not touch the auto-batcher: a batch flush executes on the
// bare path, with its submit step bounded by a private background context, so
// cancelling the user's context cannot kill an in-flight flush mid-write. The
// user's context governs only the work they submit, never qwr's own
// housekeeping.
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
// path, with a background context, so the shape's timeout still applies. It is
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

// defaultQueueMaxSize is the in-memory bound applied to a failure queue when
// its config is omitted.
const defaultQueueMaxSize = 1000

// initFailureQueues creates the retry and dead-letter queues from their
// configs, applying defaults when a config was not supplied. A queue with
// MaxSize <= 0 is left nil (disabled).
func (mb *Builder) initFailureQueues() {
	retry := mb.retryQueueConfig
	if !mb.retryQueueSet {
		retry = RetryQueueConfig{MaxSize: defaultQueueMaxSize}
	}
	if retry.MaxSize <= 0 {
		// MaxSize <= 0 disables the retry backlog entirely, including auto-retry.
		retry.AutoRetry = false
	} else if retry.AutoRetry {
		if retry.MaxRetries <= 0 {
			retry.MaxRetries = 3
		}
		if retry.BaseDelay <= 0 {
			retry.BaseDelay = 30 * time.Second
		}
	}

	errQ := mb.errorQueueConfig
	if !mb.errorQueueSet {
		errQ = QueueConfig{MaxSize: defaultQueueMaxSize}
	}

	if retry.MaxSize > 0 {
		mb.m.retryQueue = newErrorQueue(mb.m.events, mb.m.options.Logger, "retry", retry.MaxSize, retry.DBPath)
	}
	if errQ.MaxSize > 0 {
		mb.m.errorQueue = newErrorQueue(mb.m.events, mb.m.options.Logger, "error", errQ.MaxSize, errQ.DBPath)
	}

	// An entry evicted from the retry backlog on overflow must not vanish: its
	// scheduled resubmission reads a missing backlog entry as "claimed by a
	// manual retry" and skips it. Dead-letter evicted entries instead, so the
	// failure stays inspectable somewhere (the dead-letter-queue invariant:
	// nothing leaves the pipeline silently).
	if mb.m.retryQueue != nil {
		manager := mb.m
		mb.m.retryQueue.onEvict = func(evicted []JobError) {
			for _, je := range evicted {
				manager.deadLetter(je)
			}
		}
	}
	mb.m.retryConfig = retry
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

// Open initialises and opens database connections.
//
// After Open() is called, all options become immutable and cannot be changed.
// The manager must be closed and recreated to modify configuration.
func (mb *Builder) Open() (*Manager, error) {
	// The builder is single-use. A second Open would overwrite the manager's
	// actor/batcher/event bus while the first generation's goroutines keep
	// running (a leak), and a retry after a failed Open would reuse
	// half-closed connections. Reject any call after the first; create a fresh
	// builder with New/NewSQL instead.
	if mb.opened {
		return nil, ErrBuilderConsumed
	}
	mb.opened = true

	// cleanup closes everything allocated so far during Open, including any
	// NewSQL-provided connections: the manager owns those from the moment they
	// are handed over, so every failed Open leaves them closed. All fields are
	// nil-guarded, so it is safe from the earliest failure path.
	cleanup := func() {
		if mb.m.readStmtCache != nil {
			mb.m.readStmtCache.Close()
		}
		if mb.m.reader != nil {
			if err := mb.m.reader.Close(); err != nil {
				loggerOrDefault(mb.m.options.Logger).Warn("qwr: failed to close the reader pool after a failed Open", "error", err)
			}
		}
		if mb.m.writeStmtCache != nil {
			mb.m.writeStmtCache.Close()
		}
		if mb.m.writer != nil {
			if err := mb.m.writer.Close(); err != nil {
				loggerOrDefault(mb.m.options.Logger).Warn("qwr: failed to close the writer pool after a failed Open", "error", err)
			}
		}
		if mb.m.events != nil {
			mb.m.events.close()
		}
	}

	// Surface any error deferred from New/NewSQL (too many Options, shared
	// connection).
	if mb.constructErr != nil {
		cleanup()
		return nil, mb.constructErr
	}

	// Re-validate: the fluent setters may have changed option fields since New
	// applied defaults, so normalise the final set before anything reads it.
	// This is where option range errors (e.g. queue-depth thresholds) surface.
	if err := mb.m.options.Validate(); err != nil {
		cleanup()
		return nil, err
	}

	// NewSQL's nil-disables must also survive this second Validate: the
	// "both flags unset -> enable both" default would otherwise resurrect a
	// side the caller disabled by passing nil.
	if mb.isSQL {
		if mb.m.reader == nil {
			mb.m.options.EnableReader = false
		}
		if mb.m.writer == nil {
			mb.m.options.EnableWriter = false
		}
	}

	// Reject Attach with NewSQL
	if mb.isSQL && (len(mb.attachments) > 0 || len(mb.attachErrs) > 0) {
		cleanup()
		return nil, ErrAttachNotSupported
	}

	// Reject the DSN parameter methods with NewSQL for the same reason: those
	// connections arrive already open, so there is no connection string left
	// for qwr to put the parameters on. Refuse rather than accept and silently
	// ignore them.
	if mb.isSQL && (len(mb.dsnParams) > 0 || len(mb.dsnErrs) > 0) {
		cleanup()
		return nil, ErrDSNParamsNotSupported
	}

	// Validate checkpoint mode
	if !mb.m.checkpoint.Valid() {
		cleanup()
		return nil, fmt.Errorf("%w: %q", checkpoint.ErrInvalidMode, mb.m.checkpoint)
	}

	// Validate path only if we need to open databases ourselves
	if mb.m.reader == nil && mb.m.writer == nil && mb.path == "" {
		cleanup()
		return nil, ErrEmptyPath
	}

	// Surface any deferred DSN parameter validation errors from Param().
	if len(mb.dsnErrs) > 0 {
		cleanup()
		return nil, errors.Join(mb.dsnErrs...)
	}

	// Resolve the DSN parameters once, here: they belong to the path, not to a
	// profile, and the reader pool, the writer pool and the initialisation step
	// must all open the same file the same way.
	params, err := resolveDSNParams(mb.path, mb.dsnParams)
	if err != nil {
		cleanup()
		return nil, err
	}

	// Reject private in-memory databases (bare :memory: and its URI forms) for
	// the same reason attachments do: every pooled connection gets its own
	// private database, so reads never see writes and data vanishes whenever a
	// pooled connection is recycled. The resolved parameters are consulted too,
	// since Param can name the memory mode without it appearing in the path.
	if !mb.isSQL && privateMemoryDSN(mb.path, params) {
		cleanup()
		return nil, ErrMemoryPath
	}

	// Surface any deferred attachment validation errors
	if len(mb.attachErrs) > 0 {
		cleanup()
		return nil, errors.Join(mb.attachErrs...)
	}

	// Check for duplicate aliases. SQLite schema names are case-insensitive, so
	// compare case-folded: Attach("Cache") and Attach("cache") collide and must
	// be rejected here with ErrAttachDuplicateAlias, not later inside the
	// connector with a raw driver error.
	seen := make(map[string]bool, len(mb.attachments))
	for _, att := range mb.attachments {
		key := strings.ToLower(att.alias)
		if seen[key] {
			cleanup()
			return nil, fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, att.alias)
		}
		seen[key] = true
	}

	// Ensure internalCtx is never nil - required by batchCollector
	if mb.m.internalCtx == nil {
		mb.m.internalCtx = context.Background()
	}

	// Only the file-based constructor has a directory to create.
	if err := createDatabaseDir(mb.path, params); err != nil {
		cleanup()
		return nil, err
	}

	// Create eventBus early so it's available for all components
	mb.m.events = newEventBus(mb.m.options.Logger)

	// Register any pending observers from the builder's Subscribe()
	for _, handler := range mb.pendingObservers {
		mb.m.events.subscribe(handler)
	}

	// Store attachments and SQL flag on manager for runtime access
	mb.m.attachments = mb.attachments
	mb.m.isSQL = mb.isSQL

	// Open the writer database before the reader: when the target file does
	// not yet exist, the first connection initialises it, and the on-disk
	// parameters (page_size, auto_vacuum) must come from the writer profile,
	// not the reader's.
	if mb.m.options.EnableWriter {
		if mb.m.writerProfile == nil {
			mb.m.writerProfile = profile.WriteBalanced()
		}

		// Open database if not already provided by user
		if mb.m.writer == nil {
			// A fresh database file must take its on-disk parameters from
			// the writer profile; the DSN alone cannot guarantee that.
			if err := initialiseDatabase(mb.path, mb.m.writerProfile, params); err != nil {
				cleanup()
				return nil, fmt.Errorf("failed to initialise database: %w", err)
			}
			mb.m.writer, mb.m.writerConnector, err = openWithConnector(mb.path, mb.m.writerProfile, params, mb.attachments, mb.m.options.Logger)
			if err != nil {
				cleanup()
				return nil, err
			}
		} else {
			// Apply profile to user-provided database
			if err := mb.m.writerProfile.Apply(mb.m.writer); err != nil {
				cleanup()
				return nil, fmt.Errorf("failed to apply writer profile: %w", err)
			}
		}

		// SQLite only supports one concurrent writer per database file.
		// The write serialiser depends on this - enforce it regardless
		// of what the profile requests.
		mb.m.writer.SetMaxOpenConns(1)
	}

	// Initialise reader if enabled
	if mb.m.options.EnableReader {
		if mb.m.readerProfile == nil {
			mb.m.readerProfile = profile.ReadBalanced()
		}

		// Open database if not already provided by user
		if mb.m.reader == nil {
			// With no writer, the reader profile owns a fresh database
			// file's on-disk parameters.
			if !mb.m.options.EnableWriter {
				if err := initialiseDatabase(mb.path, mb.m.readerProfile, params); err != nil {
					cleanup()
					return nil, fmt.Errorf("failed to initialise database: %w", err)
				}
			}
			mb.m.reader, mb.m.readerConnector, err = openWithConnector(mb.path, mb.m.readerProfile, params, mb.attachments, mb.m.options.Logger)
			if err != nil {
				cleanup()
				return nil, err
			}
		} else {
			// Apply profile to user-provided database
			if err := mb.m.readerProfile.Apply(mb.m.reader); err != nil {
				cleanup()
				return nil, fmt.Errorf("failed to apply reader profile: %w", err)
			}
		}

		// Initialise reader statement cache
		var err error
		mb.m.readStmtCache, err = newStmtCache(mb.m.events, mb.m.options)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("failed to create reader statement cache: %w", err)
		}
	}

	// Initialise the writer's components if enabled (the database itself was
	// opened above, before the reader)
	if mb.m.options.EnableWriter {
		var err error

		// Initialise writer statement cache
		mb.m.writeStmtCache, err = newStmtCache(mb.m.events, mb.m.options)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("failed to create writer statement cache: %w", err)
		}

		// Create the actor (the ordered write path).
		mb.m.actor = newActor(
			mb.m.writer,
			mb.m.options.WorkerQueueDepth,
			mb.m.events,
			mb.m.writeStmtCache,
			mb.m.options,
		)

		// Initialise the retry and dead-letter queues from their configs.
		mb.initFailureQueues()

		// Start the actor. Quit is its sole shutdown signal; a manager-level
		// context never governs its lifecycle.
		mb.m.actor.Start()

		// A cancelled manager-level context does not stop accepted work (see
		// Two Execution Paths in the package docs): bare jobs have no
		// cancellation lever at all. Rather than ignoring the cancellation
		// silently, surface the moment once: how much work remains that will
		// keep running or cancel itself. Subscription-gated like every event,
		// so it costs nothing unless someone listens.
		if mb.m.ctx != nil {
			manager := mb.m
			go func() {
				select {
				case <-manager.ctx.Done():
					depth := len(manager.actor.queue) + int(manager.actor.inFlight.Load())
					if depth > 0 && !manager.closed.Load() {
						manager.events.emit(Event{Type: EventUncancellableWork, Depth: depth, Err: manager.ctx.Err()})
					}
				case <-manager.actor.quit:
				}
			}()
		}

		// The retry scheduler only exists when the retry backlog and auto-retry
		// are both enabled; the router always runs to drain the actor's failure
		// channel and route captures to the backlog / dead-letter queue.
		if mb.m.retryQueue != nil && mb.m.retryConfig.AutoRetry {
			mb.m.scheduler = newScheduler(
				mb.m.actor,
				mb.m.events,
				mb.m.retryQueue,
				mb.m.errorQueue,
				mb.m.retryConfig,
				mb.m.options,
			)
			mb.m.scheduler.start()
		}

		mb.m.routerWg.Add(1)
		go mb.m.routeFailures()

		// Initialise batch collector
		mb.m.batcher = newBatchCollector(
			mb.m.internalCtx,
			mb.m.actor,
			mb.m.events,
			mb.m.options,
		)

		// A flush that cannot reach a saturated queue routes its queries to the
		// dead-letter queue rather than dropping them.
		mb.m.batcher.dropToDLQ = mb.m.deadLetterQueries
	}

	mb.m.events.emit(Event{Type: EventManagerOpened})
	return mb.m, nil
}

// openWithConnector opens a database using a custom connector that handles
// per-connection PRAGMA application via DSN parameters and ATTACH statements.
// Returns the *sql.DB and the connector for later runtime attachment updates.
func openWithConnector(path string, p *profile.Profile, params []dsnParam, attachments []attachment, logger *slog.Logger) (*sql.DB, *connInit, error) {
	drv, err := sqliteDriver(logger)
	if err != nil {
		return nil, nil, err
	}

	dsn := buildDSN(path, p, params)
	connector := &connInit{
		drv:         drv,
		dsn:         dsn,
		attachments: attachments,
	}

	db := sql.OpenDB(connector)
	p.ApplyPool(db)

	// Verify the connection works (this also triggers the first ATTACH)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, nil, fmt.Errorf("failed to open database: %w", err)
	}

	return db, connector, nil
}

// privateMemoryDSN reports whether path names an in-memory database without
// shared cache: bare :memory:, file::memory:, or any mode=memory URI. Each
// pooled connection to such a database gets its own private copy, so reads
// never see writes; only the cache=shared forms are usable behind a pool.
func privateMemoryDSN(path string, params []dsnParam) bool {
	if !memoryDSN(path, params) {
		return false
	}
	if cache, ok := paramValue(params, "cache"); ok {
		return cache != "shared"
	}
	return !strings.Contains(path, "cache=shared")
}

// memoryDSN reports whether path names an in-memory database, shared cache or
// not. The resolved parameters are consulted as well as the path itself,
// because Param("mode", "memory") never appears in the path.
func memoryDSN(path string, params []dsnParam) bool {
	if mode, ok := paramValue(params, "mode"); ok && mode == "memory" {
		return true
	}
	return path == ":memory:" ||
		strings.HasPrefix(path, "file::memory:") ||
		strings.Contains(path, "mode=memory")
}

// createDatabaseDir creates the directory the database at path lives in, when
// there is one to create. file: URIs are resolved to their filesystem path
// first: treating the URI itself as a path would create a junk directory named
// after the scheme and miss the real parent.
func createDatabaseDir(path string, params []dsnParam) error {
	dir := databaseDir(path, params)
	if dir == "" || dir == "." {
		return nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("failed to create directory for database: %w", err)
	}
	return nil
}

// databaseDir returns the directory that must exist for the database at path,
// or "" when there is nothing to create (empty path, memory databases,
// unparsable URIs). file: URIs are resolved to their filesystem path first.
// The resolved parameters are consulted as well as the path, so that
// Param("mode", "memory") suppresses the directory exactly as the equivalent
// mode=memory in the path does.
func databaseDir(path string, params []dsnParam) string {
	if path == "" || memoryDSN(path, params) {
		return ""
	}
	// A custom VFS need not be backed by the filesystem at all, so the path is
	// its to interpret and there is no parent directory to create.
	if _, ok := paramValue(params, "vfs"); ok {
		return ""
	}
	if strings.HasPrefix(path, "file:") {
		u, err := url.Parse(path)
		if err != nil {
			return ""
		}
		p := u.Path
		if p == "" {
			p = u.Opaque
		}
		if p == "" {
			return ""
		}
		return filepath.Dir(p)
	}
	return filepath.Dir(path)
}

// fileURI converts a database path into modernc.org/sqlite file: URI form,
// leaving existing file: DSNs untouched. Relative paths must be resolved to
// absolute before building the URI, otherwise url.URL produces an invalid
// authority component.
func fileURI(path string, params []dsnParam) string {
	if strings.HasPrefix(path, "file:") {
		return path
	}
	if path == ":memory:" {
		return "file::memory:"
	}
	// A custom VFS resolves the path itself, so it is a name rather than a
	// filesystem path: modernc.org/sqlite/vfs looks it up in an fs.FS, where
	// "db" and "/home/user/db" are different entries. Absolutising it would
	// ask the VFS for a name it does not have. The characters with meaning
	// inside a URI must still be encoded, though: a '?' would truncate the
	// filename into a bogus query string, a '#' would additionally discard
	// every parameter after it (the vfs parameter itself included), and a '%'
	// starting a valid escape would be corrupted by SQLite's percent-decoding
	// of the filename. That same decoding is what makes encoding safe: the
	// VFS receives the name decoded back to its original form.
	if _, ok := paramValue(params, "vfs"); ok {
		name := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(path)
		return (&url.URL{Scheme: "file", Opaque: name}).String()
	}
	p := path
	if !filepath.IsAbs(p) {
		if abs, err := filepath.Abs(p); err == nil {
			p = abs
		}
	}
	u := &url.URL{Scheme: "file", Path: fileURIPath(p)}
	return u.String()
}

// initialiseDatabase applies the profile's initialisation-sensitive pragmas
// (page_size, auto_vacuum, journal_mode, in order) on a short-lived plain
// connection before the pools open. A WAL profile's journal_mode pragma
// initialises a fresh database file the moment it runs, and the modernc
// driver applies DSN _pragma parameters in sorted order (journal_mode before
// page_size), so without this step a fresh file is always created with the
// default 4096 page size no matter how the DSN is arranged. On an existing
// database qwr owns, the statements are harmless; on a database it does not
// own they rewrite the journal mode, so use a profile with no
// initialisation-sensitive pragmas ([profile.ReadOnly]) for those. Memory
// databases are skipped: they are per-connection and have no file to
// initialise.
//
// It opens with the same resolved DSN parameters as the pools, minus the
// profile's _pragma entries (which are the whole reason this step exists).
// Passing everything else rather than a hand-picked subset is what keeps the
// two sides on the same file: vfs, mode and immutable decide which file is
// opened and whether it can be written, so omitting any one of them would
// initialise a different file, or write to a file the pools then open
// read-only. The rest (_txlock, the _time_* family) is inert here, since this
// step only execs PRAGMA statements with no bind arguments and never begins an
// explicit transaction, but a hand-picked subset drifts the first time a
// parameter is added.
//
// busy_timeout is the one pragma this connection does carry, and it is qwr's
// own rather than the profile's. It is not initialisation-sensitive, so adding
// it cannot disturb the ordering above.
func initialiseDatabase(path string, p *profile.Profile, params []dsnParam) error {
	if memoryDSN(path, params) {
		return nil
	}
	stmts := p.InitStatements()
	if len(stmts) == 0 {
		return nil
	}

	// Wait for the lock rather than be turned away. The statements below take an
	// exclusive lock on a database being created, so when several processes
	// start at once only one can proceed and the rest must queue behind it. With
	// no busy handler they are refused instantly with SQLITE_BUSY, which fails a
	// first run on a new machine for every process but the winner. A warm start
	// hides it completely: on a database already in WAL the statements take no
	// lock, so nothing has to wait and every opener succeeds.
	db, err := sql.Open("sqlite", buildDSN(path, profile.New().WithBusyTimeout(initLockWait), params))
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	stmt, err := execInitStatements(db, stmts)
	if err != nil {
		// Name the statement and the way out: the most common cause is
		// pointing a WAL profile at a database qwr does not own, where
		// the bare driver error gives no hint that a profile choice,
		// not the database, is the problem.
		return fmt.Errorf("%s: %w (qwr applies page_size, auto_vacuum and journal_mode to the "+
			"file before its pools open; use profile.ReadOnly(), or any profile omitting those "+
			"three pragmas, for a database qwr does not own)", stmt, err)
	}
	return nil
}

// initLockWait is how long, in milliseconds, the connection that creates a
// database file waits for the lock the creation itself takes.
//
// It is qwr's own value rather than the profile's busy_timeout. The two answer
// different questions: the profile's setting is how patient the caller wants to
// be with contended queries, while this is how long qwr waits for another
// process to finish creating the same file, which is a few statements and over
// in moments. A caller who wants no patience for contended queries still needs
// their first run to succeed.
const initLockWait = 5000

// execInitStatements runs the initialisation pragmas, retrying the whole
// sequence while another process holds the database locked. It returns the
// statement that failed along with the error, so the caller can name it.
//
// busy_timeout alone is not enough. Switching a fresh database to WAL must
// promote a shared lock to an exclusive one, and while another connection holds
// a shared lock SQLite returns SQLITE_BUSY without invoking the busy handler,
// since waiting there could deadlock. The wait therefore has to happen here.
//
// Replaying the whole sequence is safe: once any process has created the file,
// page_size and auto_vacuum no longer apply and journal_mode re-states the mode
// already set, so a losing process adopts the file the winner created.
func execInitStatements(db *sql.DB, stmts []string) (string, error) {
	deadline := time.Now().Add(initLockWait * time.Millisecond)

	for attempt := 0; ; attempt++ {
		failed, err := execAll(db, stmts)
		if err == nil {
			return "", nil
		}
		if !isLockError(err) || time.Now().After(deadline) {
			return failed, err
		}

		// Back off a little so the contenders do not all wake together, and
		// keep it short: the winner only has these same few statements to run.
		time.Sleep(min(time.Duration(attempt+1)*time.Millisecond, 25*time.Millisecond))
	}
}

// execAll runs every statement in order, returning the first one to fail.
func execAll(db *sql.DB, stmts []string) (string, error) {
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			return stmt, err
		}
	}
	return "", nil
}

// isLockError reports whether err is SQLite telling us the database is held by
// someone else, which is the one condition worth retrying here.
func isLockError(err error) bool {
	return ClassifyError(err, "initialise").Category == ErrorCategoryLock
}

// buildDSN constructs a modernc.org/sqlite DSN from the resolved DSN
// parameters and the profile's _pragma parameters, so both are applied on
// every new connection. A nil profile contributes no pragmas, which is how
// initialiseDatabase reuses this for its own connection.
//
// The path is always URI-encoded, even with nothing to append: initialiseDatabase
// encodes via fileURI, and returning the raw path here would let the driver
// split a path containing '?' into a different filename plus bogus DSN
// parameters, silently targeting a file the init step never touched.
func buildDSN(path string, p *profile.Profile, params []dsnParam) string {
	var b strings.Builder
	b.WriteString(fileURI(path, params))

	// Use & once the DSN has a query string, ? for the first parameter. The
	// starting point is the built URI, not the original path: a plain path's
	// "?" is percent-encoded into the file URI above, so testing the original
	// path would wrongly start with "&" and splice the rest of the path into
	// live DSN parameters. One writer for both parameter sources, so the two
	// cannot disagree about the separator.
	hasQuery := strings.Contains(b.String(), "?")
	write := func(key, value string) {
		if hasQuery {
			b.WriteByte('&')
		} else {
			b.WriteByte('?')
			hasQuery = true
		}
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(url.QueryEscape(value))
	}

	for _, param := range params {
		// Unlike the fixed _pragma key, a Param key is user input: escape it
		// too, or a key containing & or = would inject further parameters.
		write(url.QueryEscape(param.key), param.value)
	}

	if p == nil {
		return b.String()
	}
	for _, pragma := range p.DSNPragmas() {
		// The _pragma values use parentheses, not =, so only the value
		// portion after the = sign is encoded.
		key, value, _ := strings.Cut(pragma, "=")
		write(key, value)
	}

	return b.String()
}
