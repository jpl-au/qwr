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
	"strings"
	"time"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

// defaultQueueMaxSize is the in-memory bound applied to a failure queue when
// its config is omitted.
const defaultQueueMaxSize = 1000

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

	params, err := mb.validateOpen()
	if err != nil {
		mb.cleanupOpen()
		return nil, err
	}

	// Ensure internalCtx is never nil - required by batchCollector.
	if mb.m.internalCtx == nil {
		mb.m.internalCtx = context.Background()
	}

	// Only the file-based constructor has a directory to create.
	if err := createDatabaseDir(mb.path, params); err != nil {
		mb.cleanupOpen()
		return nil, err
	}

	// Create eventBus early so it is available for all components, and register
	// any pending observers from the builder's Subscribe().
	mb.m.events = newEventBus(mb.m.options.Logger)
	for _, handler := range mb.pendingObservers {
		mb.m.events.subscribe(handler)
	}

	mb.m.attachments = mb.attachments
	mb.m.isSQL = mb.isSQL

	// Open the writer database before the reader: when the target file does
	// not yet exist, the first connection initialises it, and the on-disk
	// parameters (page_size, auto_vacuum) must come from the writer profile,
	// not the reader's.
	if err := mb.openWriter(params); err != nil {
		mb.cleanupOpen()
		return nil, err
	}

	if err := mb.openReader(params); err != nil {
		mb.cleanupOpen()
		return nil, err
	}

	if err := mb.startWriterComponents(); err != nil {
		mb.cleanupOpen()
		return nil, err
	}

	mb.m.events.emit(Event{Type: EventManagerOpened})
	return mb.m, nil
}

// cleanupOpen closes everything allocated so far during Open, including any
// NewSQL-provided connections: the manager owns those from the moment they are
// handed over, so every failed Open leaves them closed. All fields are
// nil-guarded, so it is safe from the earliest failure path.
func (mb *Builder) cleanupOpen() {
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

// validateOpen validates builder state, options, DSN parameters, and
// attachments, returning the resolved DSN parameters.
func (mb *Builder) validateOpen() ([]dsnParam, error) {
	if mb.constructErr != nil {
		return nil, mb.constructErr
	}

	// Re-validate: the fluent setters may have changed option fields since New
	// applied defaults, so normalise the final set before anything reads it.
	if err := mb.m.options.Validate(); err != nil {
		return nil, err
	}

	// NewSQL's nil-disables must survive Validate: the "both flags unset ->
	// enable both" default would otherwise resurrect a side disabled by nil.
	if mb.isSQL {
		if mb.m.reader == nil {
			mb.m.options.EnableReader = false
		}
		if mb.m.writer == nil {
			mb.m.options.EnableWriter = false
		}
		if len(mb.attachments) > 0 || len(mb.attachErrs) > 0 {
			return nil, ErrAttachNotSupported
		}
		if len(mb.dsnParams) > 0 || len(mb.dsnErrs) > 0 {
			return nil, ErrDSNParamsNotSupported
		}
	}

	if !mb.m.checkpoint.Valid() {
		return nil, fmt.Errorf("%w: %q", checkpoint.ErrInvalidMode, mb.m.checkpoint)
	}
	if mb.m.reader == nil && mb.m.writer == nil && mb.path == "" {
		return nil, ErrEmptyPath
	}
	if len(mb.dsnErrs) > 0 {
		return nil, errors.Join(mb.dsnErrs...)
	}

	params, err := resolveDSNParams(mb.path, mb.dsnParams)
	if err != nil {
		return nil, err
	}

	// Reject private in-memory databases: every pooled connection would get its
	// own private copy, so reads never see writes.
	if !mb.isSQL && privateMemoryDSN(mb.path, params) {
		return nil, ErrMemoryPath
	}
	if len(mb.attachErrs) > 0 {
		return nil, errors.Join(mb.attachErrs...)
	}

	// SQLite schema names are case-insensitive, so reject case-folded duplicates.
	seen := make(map[string]bool, len(mb.attachments))
	for _, att := range mb.attachments {
		key := strings.ToLower(att.alias)
		if seen[key] {
			return nil, fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, att.alias)
		}
		seen[key] = true
	}

	return params, nil
}

// openWriter opens (or applies the writer profile to) the writer connection.
func (mb *Builder) openWriter(params []dsnParam) error {
	if !mb.m.options.EnableWriter {
		return nil
	}
	if mb.m.writerProfile == nil {
		mb.m.writerProfile = profile.WriteBalanced()
	}

	if mb.m.writer == nil {
		if err := initializeDatabase(mb.path, mb.m.writerProfile, params, mb.m.options.Logger); err != nil {
			return fmt.Errorf("failed to initialise database: %w", err)
		}
		var err error
		mb.m.writer, mb.m.writerConnector, err = openWithConnector(mb.path, mb.m.writerProfile, params, mb.attachments, mb.m.options.Logger)
		if err != nil {
			return err
		}
	} else {
		if err := mb.m.writerProfile.Apply(mb.m.writer); err != nil {
			return fmt.Errorf("failed to apply writer profile: %w", err)
		}
	}

	// SQLite only supports one concurrent writer per database file.
	// The write serialiser depends on this - enforce it regardless of profile.
	mb.m.writer.SetMaxOpenConns(1)
	return nil
}

// openReader opens (or applies the reader profile to) the reader pool and
// initialises the reader statement cache.
func (mb *Builder) openReader(params []dsnParam) error {
	if !mb.m.options.EnableReader {
		return nil
	}
	if mb.m.readerProfile == nil {
		mb.m.readerProfile = profile.ReadBalanced()
	}

	if mb.m.reader == nil {
		// With no writer, the reader profile owns a fresh file's on-disk parameters.
		if !mb.m.options.EnableWriter {
			if err := initializeDatabase(mb.path, mb.m.readerProfile, params, mb.m.options.Logger); err != nil {
				return fmt.Errorf("failed to initialise database: %w", err)
			}
		}
		var err error
		mb.m.reader, mb.m.readerConnector, err = openWithConnector(mb.path, mb.m.readerProfile, params, mb.attachments, mb.m.options.Logger)
		if err != nil {
			return err
		}
	} else {
		if err := mb.m.readerProfile.Apply(mb.m.reader); err != nil {
			return fmt.Errorf("failed to apply reader profile: %w", err)
		}
	}

	var err error
	mb.m.readStmtCache, err = newStmtCache(mb.m.events, mb.m.options)
	if err != nil {
		return fmt.Errorf("failed to create reader statement cache: %w", err)
	}
	return nil
}

// startWriterComponents initialises the writer statement cache, actor, failure
// queues, retry scheduler, failure router, and batch collector.
func (mb *Builder) startWriterComponents() error {
	if !mb.m.options.EnableWriter {
		return nil
	}

	var err error
	mb.m.writeStmtCache, err = newStmtCache(mb.m.events, mb.m.options)
	if err != nil {
		return fmt.Errorf("failed to create writer statement cache: %w", err)
	}

	mb.m.actor = newActor(
		mb.m.writer,
		mb.m.options.WorkerQueueDepth,
		mb.m.events,
		mb.m.writeStmtCache,
		mb.m.options,
	)

	mb.initFailureQueues()
	mb.m.actor.Start()

	// Surface cancellation of a manager-level context once if work remains
	// queued or executing, since jobs without a context cannot be cancelled.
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

	mb.m.routerWg.Go(mb.m.routeFailures)

	mb.m.batcher = newBatchCollector(
		mb.m.internalCtx,
		mb.m.actor,
		mb.m.events,
		mb.m.options,
	)
	mb.m.batcher.dropToDLQ = mb.m.deadLetterQueries
	return nil
}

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

	// Dead-letter entries evicted from the retry backlog on overflow so nothing
	// leaves the pipeline silently.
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

	// Verify the connection works (this also triggers the first ATTACH).
	if err := db.Ping(); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			loggerOrDefault(logger).Warn("qwr: failed to close database after ping error", "error", closeErr)
		}
		return nil, nil, fmt.Errorf("failed to open database: %w", err)
	}

	return db, connector, nil
}

// privateMemoryDSN reports whether path names an in-memory database without
// shared cache: bare :memory:, file::memory:, or any mode=memory URI.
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
// not. The resolved parameters are consulted as well as the path itself.
func memoryDSN(path string, params []dsnParam) bool {
	if mode, ok := paramValue(params, "mode"); ok && mode == "memory" {
		return true
	}
	return path == ":memory:" ||
		strings.HasPrefix(path, "file::memory:") ||
		strings.Contains(path, "mode=memory")
}

// createDatabaseDir creates the directory the database at path lives in, when
// there is one to create.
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
// or "" when there is nothing to create (empty path, memory databases, custom
// VFS, or unparsable URIs).
func databaseDir(path string, params []dsnParam) string {
	if path == "" || memoryDSN(path, params) {
		return ""
	}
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
// leaving existing file: DSNs untouched.
func fileURI(path string, params []dsnParam) string {
	if strings.HasPrefix(path, "file:") {
		return path
	}
	if path == ":memory:" {
		return "file::memory:"
	}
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

// initializeDatabase applies the profile's initialisation-sensitive pragmas
// (page_size, auto_vacuum, journal_mode, in order) on a short-lived plain
// connection before the pools open.
func initializeDatabase(path string, p *profile.Profile, params []dsnParam, logger *slog.Logger) error {
	if memoryDSN(path, params) {
		return nil
	}
	statements := p.InitStatements()
	if len(statements) == 0 {
		return nil
	}

	db, err := sql.Open("sqlite", buildDSN(path, profile.New().WithBusyTimeout(initLockWait), params))
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			loggerOrDefault(logger).Warn("qwr: failed to close initialisation connection", "error", closeErr)
		}
	}()
	db.SetMaxOpenConns(1)

	stmt, err := execInitStatements(db, statements)
	if err != nil {
		return fmt.Errorf("%s: %w (qwr applies page_size, auto_vacuum and journal_mode to the "+
			"file before its pools open; use profile.ReadOnly(), or any profile omitting those "+
			"three pragmas, for a database qwr does not own)", stmt, err)
	}
	return nil
}

// execInitStatements runs the initialisation pragmas, retrying the whole
// sequence while another process holds the database locked.
func execInitStatements(db *sql.DB, statements []string) (string, error) {
	deadline := time.Now().Add(initLockWait * time.Millisecond)

	for attempt := 0; ; attempt++ {
		failed, err := execAll(db, statements)
		if err == nil {
			return "", nil
		}
		if !isLockError(err) || time.Now().After(deadline) {
			return failed, err
		}

		time.Sleep(min(time.Duration(attempt+1)*time.Millisecond, 25*time.Millisecond))
	}
}

// execAll runs every statement in order, returning the first one to fail.
func execAll(db *sql.DB, statements []string) (string, error) {
	for _, stmt := range statements {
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
// parameters and the profile's _pragma parameters.
func buildDSN(path string, p *profile.Profile, params []dsnParam) string {
	var b strings.Builder
	b.WriteString(fileURI(path, params))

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
		write(url.QueryEscape(param.key), param.value)
	}

	if p == nil {
		return b.String()
	}
	for _, pragma := range p.DSNPragmas() {
		key, value, _ := strings.Cut(pragma, "=")
		write(key, value)
	}

	return b.String()
}
