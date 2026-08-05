package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

// qwrBuilder provides a fluent API for building a Manager
type qwrBuilder struct {
	// m is the Manager under construction. The builder holds it as a named field
	// rather than embedding it, so the builder is a distinct type that does not
	// expose the Manager's runtime methods on itself.
	m *Manager

	// Builder-specific fields
	path             string
	pendingObservers []EventHandler
	attachments      []attachment
	attachErrs       []error // deferred validation errors from Attach()
	isSQL            bool    // true when created via NewSQL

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
func New(path string, opts ...Options) *qwrBuilder {
	// Create a manager with base configuration
	manager := &Manager{
		options: DefaultOptions, // Always start with defaults
		path:    path,           // Store database path for logging context
	}

	// Override with user options if provided
	if len(opts) > 0 {
		manager.options = opts[0]
	} else {
		manager.options = DefaultOptions
	}

	// Validate and set defaults for options
	manager.options.Validate()

	// Create the builder holding the manager under construction
	b := &qwrBuilder{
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
func NewSQL(reader, writer *sql.DB, opts ...Options) *qwrBuilder {
	// Create a manager with base configuration
	manager := &Manager{
		options: DefaultOptions,
		reader:  reader,
		writer:  writer,
	}

	// Override with user options if provided
	if len(opts) > 0 {
		manager.options = opts[0]
	} else {
		manager.options = DefaultOptions
	}

	// Validate and set defaults for options
	manager.options.Validate()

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
	b := &qwrBuilder{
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

// WithContext sets the manager-level context (the default per-call context for
// submitted work) and enables context usage. It deliberately does not touch
// the auto-batcher: a batch flush executes on the bare path, with its submit
// step bounded by a private background context, so cancelling the user's
// context cannot kill an in-flight flush mid-write. The user's context governs
// only the work they submit, never qwr's own housekeeping.
func (mb *qwrBuilder) WithContext(ctx context.Context) *qwrBuilder {
	mb.m.ctx = ctx
	mb.m.options.UseContexts = true
	return mb
}

// Reader sets the reader profile
func (mb *qwrBuilder) Reader(p *profile.Profile) *qwrBuilder {
	mb.m.readerProfile = p
	return mb
}

// Writer sets the writer profile
func (mb *qwrBuilder) Writer(p *profile.Profile) *qwrBuilder {
	mb.m.writerProfile = p
	return mb
}

// The methods below set individual Options fields fluently, as an alternative
// to passing an Options struct to New/NewSQL. They override whatever the struct
// (or the defaults) provided, so the two styles can be mixed: pass a struct for
// bulk configuration, then tweak individual fields by chaining. Open validates
// the final set of options.

// WorkerQueueDepth sets the buffer size for the serialised write queue.
func (mb *qwrBuilder) WorkerQueueDepth(depth int) *qwrBuilder {
	mb.m.options.WorkerQueueDepth = depth
	return mb
}

// EnableReader toggles creation of the reader connection pool.
func (mb *qwrBuilder) EnableReader(enable bool) *qwrBuilder {
	mb.m.options.EnableReader = enable
	return mb
}

// EnableWriter toggles creation of the writer connection and serialised worker.
func (mb *qwrBuilder) EnableWriter(enable bool) *qwrBuilder {
	mb.m.options.EnableWriter = enable
	return mb
}

// BatchSize sets the number of queries the auto-batcher collects before it
// flushes automatically.
func (mb *qwrBuilder) BatchSize(size int) *qwrBuilder {
	mb.m.options.BatchSize = size
	return mb
}

// BatchTimeout sets the maximum time the auto-batcher waits before flushing a
// partial batch.
func (mb *qwrBuilder) BatchTimeout(d time.Duration) *qwrBuilder {
	mb.m.options.BatchTimeout = d
	return mb
}

// Inline sets whether the auto-batcher combines identically-structured INSERTs
// within a batch into a single multi-row INSERT (InlineOn, the default, or
// InlineOff).
func (mb *qwrBuilder) Inline(mode InlineMode) *qwrBuilder {
	mb.m.options.Inline = mode
	return mb
}

// UseContexts toggles using context-aware database methods by default. Setting a
// manager-level context via Context/WithContext enables this implicitly.
func (mb *qwrBuilder) UseContexts(enable bool) *qwrBuilder {
	mb.m.options.UseContexts = enable
	return mb
}

// StmtCacheMaxSize caps the number of prepared statements held in cache. Zero or
// negative disables the cache.
func (mb *qwrBuilder) StmtCacheMaxSize(size int) *qwrBuilder {
	mb.m.options.StmtCacheMaxSize = size
	return mb
}

// JobTimeout sets the deadline applied to individual query execution when a
// context is in use.
func (mb *qwrBuilder) JobTimeout(d time.Duration) *qwrBuilder {
	mb.m.options.JobTimeout = d
	return mb
}

// TransactionTimeout sets the deadline applied to the whole transaction
// lifecycle when a context is in use.
func (mb *qwrBuilder) TransactionTimeout(d time.Duration) *qwrBuilder {
	mb.m.options.TransactionTimeout = d
	return mb
}

// QueueSubmitTimeout caps how long a submission waits for queue space before
// returning ErrQueueTimeout.
func (mb *qwrBuilder) QueueSubmitTimeout(d time.Duration) *qwrBuilder {
	mb.m.options.QueueSubmitTimeout = d
	return mb
}

// WarnQueueDepthPct sets the percentage of the queue depth at which
// EventQueueDepthWarn fires (and EventQueueDrained when depth falls back below
// it). Set negative to disable. Default: 75.
func (mb *qwrBuilder) WarnQueueDepthPct(pct int) *qwrBuilder {
	mb.m.options.WarnQueueDepthPct = pct
	return mb
}

// CriticalQueueDepthPct sets the percentage of the queue depth at which
// EventQueueDepthCritical fires. Set negative to disable. Default: 95.
func (mb *qwrBuilder) CriticalQueueDepthPct(pct int) *qwrBuilder {
	mb.m.options.CriticalQueueDepthPct = pct
	return mb
}

// MaxSubmitStallDuration bounds how long the retry scheduler re-arms an entry
// that cannot get onto a saturated queue before routing it to the dead-letter
// queue with ErrSubmitStalled. Set negative to disable the bound.
func (mb *qwrBuilder) MaxSubmitStallDuration(d time.Duration) *qwrBuilder {
	mb.m.options.MaxSubmitStallDuration = d
	return mb
}

// CloseDeadline bounds how long Close() waits for the actor's queue to drain
// before routing the remaining jobs to the dead-letter queue. Set negative to
// wait indefinitely.
func (mb *qwrBuilder) CloseDeadline(d time.Duration) *qwrBuilder {
	mb.m.options.CloseDeadline = d
	return mb
}

// UsePreparedStatements toggles using cached prepared statements for all queries
// by default.
func (mb *qwrBuilder) UsePreparedStatements(enable bool) *qwrBuilder {
	mb.m.options.UsePreparedStatements = enable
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
func (mb *qwrBuilder) Attach(alias, path string, p ...*profile.Profile) *qwrBuilder {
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

// RetryQueue configures the queue of retriable async failures (the retry
// backlog), including whether they are automatically resubmitted. A zero
// MaxSize disables it. Omit to use the default: in-memory, bounded, no
// auto-retry. Works with both New() and NewSQL().
func (mb *qwrBuilder) RetryQueue(c RetryQueueConfig) *qwrBuilder {
	mb.retryQueueConfig = c
	mb.retryQueueSet = true
	return mb
}

// ErrorQueue configures the dead-letter queue of terminal async failures
// (non-retriable, or retries exhausted). A zero MaxSize disables it. Omit to
// use the default: in-memory, bounded. Works with both New() and NewSQL().
func (mb *qwrBuilder) ErrorQueue(c QueueConfig) *qwrBuilder {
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
func (mb *qwrBuilder) initFailureQueues() {
	retry := mb.retryQueueConfig
	if !mb.retryQueueSet {
		retry = RetryQueueConfig{MaxSize: defaultQueueMaxSize}
	}
	if retry.AutoRetry {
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
		mb.m.retryQueue = NewErrorQueue(mb.m.events, "retry", retry.MaxSize, retry.DBPath)
	}
	if errQ.MaxSize > 0 {
		mb.m.errorQueue = NewErrorQueue(mb.m.events, "error", errQ.MaxSize, errQ.DBPath)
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
// runtime Manager.Subscribe; the builder form is the pre-registration variant
// (refactor §2.9).
func (mb *qwrBuilder) Subscribe(handler EventHandler) *qwrBuilder {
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
func (mb *qwrBuilder) Checkpoint(mode checkpoint.Mode) *qwrBuilder {
	mb.m.checkpoint = mode
	return mb
}

// Open initialises and opens database connections.
//
// After Open() is called, all options become immutable and cannot be changed.
// The manager must be closed and recreated to modify configuration.
func (mb *qwrBuilder) Open() (*Manager, error) {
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
			_ = mb.m.reader.Close()
		}
		if mb.m.writeStmtCache != nil {
			mb.m.writeStmtCache.Close()
		}
		if mb.m.writer != nil {
			_ = mb.m.writer.Close()
		}
		if mb.m.events != nil {
			mb.m.events.Close()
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

	// Validate checkpoint mode
	if !mb.m.checkpoint.Valid() {
		cleanup()
		return nil, fmt.Errorf("%w: %q", checkpoint.ErrInvalidMode, mb.m.checkpoint)
	}

	// Validate path only if we need to open databases ourselves
	if mb.m.reader == nil && mb.m.writer == nil && mb.path == "" {
		cleanup()
		return nil, errors.New("database path cannot be empty when not using NewSQL()")
	}

	// Reject private in-memory databases (bare :memory: and its URI forms) for
	// the same reason attachments do: every pooled connection gets its own
	// private database, so reads never see writes and data vanishes whenever a
	// pooled connection is recycled.
	if !mb.isSQL && privateMemoryDSN(mb.path) {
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

	// Create the directory for the database file if it doesn't exist (only for
	// the file-based constructor). file: URIs are resolved to their filesystem
	// path first: treating the URI itself as a path would create a junk
	// directory named after the scheme and miss the real parent.
	if dir := databaseDir(mb.path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0700); err != nil {
			cleanup()
			return nil, fmt.Errorf("failed to create directory for database: %w", err)
		}
	}

	// Create EventBus early so it's available for all components
	mb.m.events = NewEventBus()

	// Register any pending observers from the builder's Subscribe()
	for _, handler := range mb.pendingObservers {
		mb.m.events.Subscribe(handler)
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
			if err := initialiseDatabase(mb.path, mb.m.writerProfile); err != nil {
				cleanup()
				return nil, fmt.Errorf("failed to initialise database: %w", err)
			}
			var err error
			mb.m.writer, mb.m.writerConnector, err = openWithConnector(mb.path, mb.m.writerProfile, mb.attachments)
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
				if err := initialiseDatabase(mb.path, mb.m.readerProfile); err != nil {
					cleanup()
					return nil, fmt.Errorf("failed to initialise database: %w", err)
				}
			}
			var err error
			mb.m.reader, mb.m.readerConnector, err = openWithConnector(mb.path, mb.m.readerProfile, mb.attachments)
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
		// context never governs its lifecycle (refactor §2.3).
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
						manager.events.Emit(Event{Type: EventUncancellableWork, Depth: depth, Err: manager.ctx.Err()})
					}
				case <-manager.actor.quit:
				}
			}()
		}

		// The retry scheduler only exists when auto-retry is enabled; the
		// router always runs to drain the actor's failure channel and route
		// captures to the backlog / dead-letter queue (refactor §2.12).
		if mb.m.retryConfig.AutoRetry {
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
			mb.path,
		)

		// A flush that cannot reach a saturated queue routes its queries to the
		// dead-letter queue rather than dropping them (refactor §2.4). A
		// combined inlined INSERT group expands back to its original per-row
		// queries (matching deadLetterAbandoned), so callers can look up the
		// job IDs they were given by Batch(), not the combiner's synthetic ID.
		manager := mb.m
		mb.m.batcher.dropToDLQ = func(queries []Query, err error) {
			for _, q := range queries {
				if len(q.inlined) > 0 {
					for _, orig := range q.inlined {
						manager.deadLetter(queryJobError(orig, err, 0))
					}
					continue
				}
				manager.deadLetter(queryJobError(q, err, 0))
			}
		}
	}

	mb.m.events.Emit(Event{Type: EventManagerOpened})
	return mb.m, nil
}

// openWithConnector opens a database using a custom connector that handles
// per-connection PRAGMA application via DSN parameters and ATTACH statements.
// Returns the *sql.DB and the connector for later runtime attachment updates.
func openWithConnector(path string, p *profile.Profile, attachments []attachment) (*sql.DB, *connInit, error) {
	drv, err := sqliteDriver()
	if err != nil {
		return nil, nil, err
	}

	dsn := buildDSN(path, p)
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
func privateMemoryDSN(path string) bool {
	if strings.Contains(path, "cache=shared") {
		return false
	}
	return path == ":memory:" ||
		strings.HasPrefix(path, "file::memory:") ||
		strings.Contains(path, "mode=memory")
}

// databaseDir returns the directory that must exist for the database at path,
// or "" when there is nothing to create (empty path, memory databases,
// unparsable URIs). file: URIs are resolved to their filesystem path first.
func databaseDir(path string) string {
	if path == "" || path == ":memory:" {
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
		if p == "" || p == ":memory:" || u.Query().Get("mode") == "memory" {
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
func fileURI(path string) string {
	if strings.HasPrefix(path, "file:") {
		return path
	}
	if path == ":memory:" {
		return "file::memory:"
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
func initialiseDatabase(path string, p *profile.Profile) error {
	if path == ":memory:" || strings.Contains(path, "mode=memory") {
		return nil
	}
	stmts := p.InitStatements()
	if len(stmts) == 0 {
		return nil
	}

	db, err := sql.Open("sqlite", fileURI(path))
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			// Name the statement and the way out: the most common cause is
			// pointing a WAL profile at a database qwr does not own, where
			// the bare driver error gives no hint that a profile choice,
			// not the database, is the problem.
			return fmt.Errorf("%s: %w (qwr applies page_size, auto_vacuum and journal_mode to the "+
				"file before its pools open; use profile.ReadOnly(), or any profile omitting those "+
				"three pragmas, for a database qwr does not own)", stmt, err)
		}
	}
	return nil
}

// buildDSN constructs a modernc.org/sqlite DSN with _pragma parameters
// from the profile. This ensures PRAGMAs are applied on every new connection.
func buildDSN(path string, p *profile.Profile) string {
	// Always URI-encode, even with no pragmas to append: initialiseDatabase
	// encodes via fileURI, and returning the raw path here would let the
	// driver split a path containing '?' into a different filename plus bogus
	// DSN parameters, silently targeting a file the init step never touched.
	if p == nil {
		return fileURI(path)
	}

	params := p.DSNPragmas()
	if len(params) == 0 {
		return fileURI(path)
	}

	var b strings.Builder
	b.WriteString(fileURI(path))

	// Use & if the DSN built so far already has a query string, ? otherwise.
	// This checks the built string, not the original path: a plain path's "?"
	// is percent-encoded into the file URI above, so testing the original path
	// here would wrongly append "&" and splice the rest of the path into live
	// DSN parameters.
	if strings.Contains(b.String(), "?") {
		b.WriteByte('&')
	} else {
		b.WriteByte('?')
	}

	for i, param := range params {
		if i > 0 {
			b.WriteByte('&')
		}
		// The _pragma values use parentheses, not =, so we need to
		// encode only the value portion after the = sign.
		parts := strings.SplitN(param, "=", 2)
		b.WriteString(parts[0])
		b.WriteByte('=')
		b.WriteString(url.QueryEscape(parts[1]))
	}

	return b.String()
}
