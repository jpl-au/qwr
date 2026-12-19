// Package qwr provides serialised writes and concurrent reads for SQLite databases.
//
// qwr (Query Write Reader) uses a worker pool pattern with a single writer to
// sequentially queue writes to SQLite while allowing concurrent read operations
// through a configurable connection pool.
//
// # Quick Start
//
//	manager, err := qwr.New("app.db").
//		Reader(profile.ReadBalanced()).
//		Writer(profile.WriteBalanced()).
//		Open()
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer manager.Close()
//
// # Write Operations
//
// qwr provides several write modes:
//
//   - Direct Write: Escape hatch that runs directly on the writer, bypassing
//     the serialisation queue (not ordered relative to queued writes)
//   - Synchronous Write: Uses the worker pool, blocks until complete
//   - Async Write: Non-blocking, failures captured in the retry/dead-letter queues
//   - Submit: Non-blocking, returns a typed *AsyncResult handle to observe one job
//   - Batch Write: Best-effort grouping; each statement runs in its own implicit
//     transaction, so a failing statement isolates rather than rolling back its
//     peers. Batching is unordered: statements within and across flush windows
//     may execute in any order (inlining groups identical INSERTs together, and
//     a size-triggered flush can overtake a timer flush), so statements whose
//     order matters belong in one Transaction, not a batch
//   - Transactions: Multi-statement atomic operations (the caller chooses the group)
//
// Example writes:
//
//	// Direct write: escape hatch, not serialised (bypasses the queue)
//	result, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Write()
//
//	// Synchronous write (queued, blocks)
//	result, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Exec()
//
//	// Async write (queued, non-blocking)
//	jobID, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Charlie").Async()
//
//	// Submit (queued, non-blocking, returns a handle)
//	handle := manager.Query("INSERT INTO users (name) VALUES (?)", "Dave").Submit()
//	result, err := handle.Wait()
//
// # Two Execution Paths
//
// Every job runs on one of two paths, chosen by the caller: the bare
// (non-context) path and the context-aware path. The split is deliberate and
// both paths are first-class. It exists because cancelling a write is a
// correctness decision only the caller can make: interrupting a statement
// mid-flight has an ambiguous outcome (the write may or may not have
// applied), so qwr never imposes cancellation on a job that did not opt in.
//
// The bare path is the default. A bare job, once accepted onto the queue, is
// a promise: it cannot be cancelled, is not subject to JobTimeout or
// TransactionTimeout, and always runs to completion, even during Close. That
// makes the queue deterministic (accepted work is applied work) and avoids
// context plumbing for applications that do not need deadlines. There is no
// lever to stop a bare job; needing one is the signal to use the context
// path.
//
// The context path is opted into per call (WithContext) or manager-wide
// (Options.UseContexts). A ctx job gains cancellation (a cancelled context
// interrupts a running statement via sqlite3_interrupt; a still-queued job
// resolves with context.Canceled) and the JobTimeout / TransactionTimeout
// bounds. A retry of a ctx job, scheduled or manually replayed via RetryJob,
// stays on the context path, keeping its timeout, but detaches from the
// submitting request's context: that request is usually gone by the time the
// backoff fires, and a dead context would burn the retry budget without one
// real re-execution.
//
// There are two ways onto the context path and they are independent. Supplying
// a context, per call or manager-wide, is itself the request: the most specific
// one wins and is used. UseContexts answers a different question, namely what
// to do for work that supplies no context at all, and setting it puts that work
// on the context path with a background context so the shape's timeout still
// applies. Because the two settings answer different questions, no combination
// of them contradicts, and the order they are configured in does not matter.
//
// Every execution shape follows the same rule: queries, both transaction
// shapes, read transactions, maintenance operations and backups.
//
// What opting in grants is cancellation, not a deadline. Which deadline the
// context path imposes is the shape's own business: JobTimeout for a query,
// TransactionTimeout for either transaction shape, and none at all for a
// heavyweight one-shot such as VACUUM, a checkpoint or a backup, whose runtime
// is a property of the database rather than of the caller's request and which
// must not be cut off part-way by a bound the caller never chose. Enabling the
// option therefore changes nothing observable for those operations: they move
// onto the context path but receive a context that never cancels unless one is
// supplied. This is deliberate, and Manager.resolveCtx is the single place the
// tier is decided, so a new shape cannot quietly answer the question
// differently.
//
// Two boundaries follow from the split. Batch always executes on the bare
// path, never on a per-query context: batching decouples submission from
// execution, so by the time a flush runs the submitting contexts may be
// long dead. A per-call WithContext followed by Batch is therefore refused
// with ErrBatchContextNotSupported rather than silently ignored (the
// manager-wide UseContexts default does not trip the refusal; batch simply
// runs bare under it). And shutdown honours both tiers: jobs still
// queued when the drain deadline expires are dead-lettered, but the job
// currently executing (bare or ctx) always runs to completion, and Close
// never cancels a caller's context.
//
// # Read Operations
//
// Reads use the connection pool and can be executed concurrently:
//
//	rows, err := manager.Query("SELECT * FROM users").Read()
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer rows.Close()
//
// For several reads that must see one consistent snapshot, use
// [Manager.ReadTransaction]. It pins a single reader connection for the
// callback's lifetime and bypasses the writer entirely, so it runs
// concurrently with writes and never queues:
//
//	err := manager.ReadTransaction(func(tx *sql.Tx) error {
//		// every statement here sees the same snapshot
//		return nil
//	}).Run()
//
// # Attached Databases
//
// qwr supports SQLite's ATTACH DATABASE for working with multiple database
// files through a single manager. Attached databases share the main connection
// pool and write serialiser, enabling cross-database queries and atomic
// transactions across databases.
//
// Attach databases at construction time via the builder:
//
//	manager, err := qwr.New("main.db").
//		Reader(profile.ReadBalanced()).
//		Writer(profile.WriteBalanced()).
//		Attach("analytics", "analytics.db", profile.Attached().
//			WithJournalMode(profile.JournalWal)).
//		Open()
//
// Or at runtime via the manager:
//
//	manager.Attach("logs", "logs.db")
//	manager.ResetReaderPool() // force immediate reader access
//
// Queries reference attached databases using the schema-qualified syntax:
//
//	// Cross-database query
//	rows, _ := manager.Query("SELECT u.name FROM users u JOIN analytics.events e ON ...").Read()
//
//	// Write to attached database
//	manager.Query("INSERT INTO analytics.events (action) VALUES (?)", "login").Exec()
//
// Always use schema-qualified table names for attached databases
// (e.g. analytics.events, not just events). Unqualified names resolve to
// the main database.
//
// Bare :memory: paths are rejected because each pooled connection would get
// its own isolated in-memory database. Use file::memory:?cache=shared for a
// shared in-memory attached database.
//
// Do not use [QueryBuilder.Prepared] for schema-qualified queries before the
// schema is attached - the preparation will fail on every call until the
// schema exists.
//
// For parallel writes to independent databases, use separate [Manager]
// instances rather than ATTACH. Attached databases share a single serialised
// writer, which is correct for cross-database transactions but does not offer
// write parallelism.
//
// Attach is not supported with [NewSQL] because qwr cannot control connection
// creation for user-provided database handles.
//
// # Observing Events
//
// qwr emits structured events for all significant operations. Subscribe to
// receive events for logging, metrics, tracing, or alerting:
//
//	manager.Subscribe(func(e qwr.Event) {
//		fmt.Printf("event: %d at %v\n", e.Type, e.Timestamp)
//	})
//
// Use filters to receive only specific event types:
//
//	manager.SubscribeFiltered(func(e qwr.Event) {
//		fmt.Printf("error: %v\n", e.Err)
//	}, qwr.ErrorEvents())
//
// Events are eventually consistent, not a strictly ordered log. The worker
// goroutine and submitting goroutines emit independently, so per-job order is
// not guaranteed: for a fast job on an empty queue, EventJobCompleted can be
// delivered before that job's EventJobQueued. Backpressure zone events
// (EventQueueDepthWarn, EventQueueDepthCritical, EventQueueDrained) are
// state-edge signals that can momentarily arrive out of order under
// concurrency. Every event's own fields (Depth, Capacity, InFlightAtSubmit,
// ExecTime, ...) are accurate for that occurrence; read those rather than
// inferring state from the arrival order of events.
//
// # Profiles
//
// Database profiles configure connection pools and SQLite PRAGMA settings.
// Pre-configured profiles are available in the profile subpackage:
//
//   - profile.ReadLight(), ReadBalanced(), ReadHeavy()
//   - profile.WriteLight(), WriteBalanced(), WriteHeavy()
//   - profile.Attached() for per-schema PRAGMAs on attached databases
//
// # DSN Parameters
//
// PRAGMAs are only half of what shapes a connection. The driver also accepts
// DSN parameters, and qwr sets four of them on every connection string it
// builds - the reader, the writer, and the short-lived connection that
// initialises a fresh database file, so all three open the same file the same
// way:
//
//   - _time_format=sqlite, so time values are written in a format SQLite's own
//     date functions can read. The driver otherwise writes Go's String()
//     format, which date() returns null for. Rows written by earlier versions
//     of qwr carry the old format.
//   - _dqs=false, so an unresolvable double-quoted identifier is a parse error
//     rather than being silently re-read as a string literal.
//   - _error_rc=true, so a synthesised error string does not carry an errmsg
//     belonging to a different operation.
//   - _txlock=immediate, so a read-then-write transaction cannot fail with
//     SQLITE_BUSY_SNAPSHOT (a failure that bypasses the busy handler) after
//     another process has written. Read transactions are unaffected: the mode
//     applies only to transactions that are not read-only.
//
// The builder's TxLock, Immutable, VFS and Param methods set these and any
// other DSN parameter. Precedence runs in one direction: the defaults are the base, a builder method overrides a
// default, and a key the database path's own query string already carries wins
// over a default (which is what makes the defaults configurable). Setting the
// same key both ways is refused with ErrDSNParamConflict rather than resolved
// silently. Only a file: path can carry parameters at all, since a plain
// path's '?' is percent-encoded into the filename.
//
// None of this applies to [NewSQL], which supplies its own already-opened
// connections: there is no connection string for qwr to build, so the four
// methods return ErrDSNParamsNotSupported at Open rather than doing nothing.
//
// # Maintenance
//
// Maintenance operations are fluent chains that run through the writer, ordered
// against other writes. [Manager.Vacuum], [Manager.IncrementalVacuum], and
// [Manager.Checkpoint] end in a queued verb (Exec, Async, or Submit);
// [Manager.Backup] ends in a direct Write (or Async/Submit).
// [Manager.SetSecureDelete] toggles the secure_delete PRAGMA through the same
// ordered path:
//
//	err := manager.Vacuum().Exec()
//	err = manager.Checkpoint(checkpoint.Truncate).Exec()
//	err = manager.SetSecureDelete(true)
//
// # Health Checks
//
// [Manager.Ping] reports whether each pool can produce a working connection,
// returning an independent error per pool. [Manager.ReaderStats] and
// [Manager.WriterStats] expose the underlying sql.DBStats for pool saturation,
// and [Manager.WaitForIdle] blocks until all queued and batched writes drain.
//
//	if writerErr, _ := manager.Ping(); writerErr != nil {
//		log.Printf("writer unreachable: %v", writerErr)
//	}
//
// # Error Handling
//
// Failed async writes are captured in two queues: retryable failures in the
// retry queue (resubmitted automatically when AutoRetry is set, or replayed
// manually via RetryJob) and terminal failures in the dead-letter queue.
// Configure them with RetryQueue and ErrorQueue; both are in-memory and bounded
// by default, with an optional per-queue audit log on disk via DBPath.
//
// Inspect a specific job with [Manager.ErrorByID] or [Manager.RetryByID], query
// its state with [Manager.JobStatus] ([JobStatusRetrying], [JobStatusFailed],
// or [JobStatusUnknown]), and drop a handled entry with [Manager.RemoveError]:
//
//	switch status, _ := manager.JobStatus(jobID); status {
//	case qwr.JobStatusFailed:
//		if jobErr, found := manager.ErrorByID(jobID); found {
//			log.Printf("job %s failed: %v", jobID, jobErr.Err)
//		}
//		manager.RemoveError(jobID) // stop tracking it once handled
//	}
//
// # Custom SQLite Drivers
//
// qwr uses modernc.org/sqlite by default. Use [NewSQL] to provide your own
// database connections with a different driver. Note that [NewSQL] does not
// support Attach - manage ATTACH statements on your own connections.
package qwr
