// Package qwr provides serialised writes and concurrent reads for SQLite databases.
//
// qwr (Query Write Reader) uses a single-worker actor to sequentially queue
// writes to SQLite while allowing concurrent read operations through a
// configurable connection pool.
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
//	defer func() {
//		if err := manager.Close(); err != nil {
//			log.Printf("close manager: %v", err)
//		}
//	}()
//
// # Write Operations
//
// qwr provides five write verbs on [QueryBuilder]:
//
//   - [QueryBuilder.Exec] runs through the worker queue and blocks until
//     complete (the default synchronous write)
//   - [QueryBuilder.Async] queues the write without blocking; execution
//     failures are captured in the retry and dead-letter queues
//   - [QueryBuilder.Submit] queues the write without blocking and returns a
//     typed [*AsyncResult] handle to observe that job
//   - [QueryBuilder.Batch] groups writes best-effort and unordered; each
//     statement runs in its own implicit transaction, and identical INSERTs are
//     inlined by default ([Options.Inline]). Use [Manager.Transaction] when
//     ordering or atomicity across statements matters
//   - [QueryBuilder.Write] is the direct escape hatch on the writer connection,
//     bypassing the serialisation queue (not ordered relative to queued writes)
//
// Multi-statement atomic operations use [Manager.Transaction] (declarative) or
// [Manager.TransactionFunc] (callback with *sql.Tx).
//
// # Two Execution Paths
//
// Every job runs on one of two paths, chosen by the caller: the default path
// (without a context) and the opt-in context path. The split is deliberate and
// both paths are first-class. Interrupting a SQLite write mid-flight has an
// ambiguous outcome (the write may or may not have applied), so qwr never
// imposes cancellation on a job that did not opt in.
//
// Running without a context is the default. A job on the default path, once
// accepted onto the queue, is a promise: it cannot be cancelled, is not
// subject to [Options.JobTimeout] or [Options.TransactionTimeout], and always
// runs to completion, even during [Manager.Close].
//
// The context path is opted into per call (WithContext), manager-wide
// ([Builder.WithContext]), or via [Options.UseContexts]. A context job gains
// cancellation (sqlite3_interrupt when running; context.Canceled when queued)
// and the job type's timeout ([Options.JobTimeout] for queries,
// [Options.TransactionTimeout] for transactions; heavyweight one-shots such as
// VACUUM, checkpoints, and backups impose no timeout of their own). Retries of
// a context job keep their timeout but detach from the submitting request's
// context so a completed request never burns the retry budget.
//
// Supplying a context and setting [Options.UseContexts] are independent: a
// supplied context is always used (most specific wins), while UseContexts puts
// calls with no context onto the context path with a background context so
// timeouts apply. [QueryBuilder.Batch] always runs without a context and
// refuses a per-call WithContext with [ErrBatchContextNotSupported].
//
// # Read Operations
//
// Reads run concurrently on the reader pool via [QueryBuilder.Read],
// [QueryBuilder.ReadClose], [QueryBuilder.ReadRow], or [Manager.ReadTransaction]
// for a consistent multi-statement snapshot.
//
// # Logging
//
// Internal diagnostics (recovered panics in jobs, callbacks, or event handlers,
// slow event handlers, and failed clean-ups such as closing a connection or
// rolling back a transaction) are logged with Go's standard [log/slog].
// By default qwr writes to [slog.Default]; pass a custom logger with
// [Builder.Logger] or [Options.Logger] (or slog.New(slog.DiscardHandler) to
// silence internal logs).
//
// # Profiles and DSN Parameters
//
// Connection pools and SQLite PRAGMAs are configured with [profile.Profile]
// presets in the profile subpackage: ReadLight, ReadBalanced, ReadHeavy,
// ReadOnly (for databases qwr does not own; writes no file-level PRAGMAs),
// WriteLight, WriteBalanced, WriteHeavy, and Attached.
//
// Beyond PRAGMAs, qwr sets four driver DSN parameters on every connection
// string it builds (reader, writer, and file initialisation):
//
//   - _time_format=sqlite: stores timestamps in a format SQLite date functions parse
//   - _dqs=false: rejects mistyped double-quoted identifiers as parse errors
//   - _error_rc=true: prevents mismatched errmsg text on synthesised errors
//   - _txlock=immediate: acquires the write lock at BEGIN on write transactions,
//     avoiding SQLITE_BUSY_SNAPSHOT upgrades (read-only transactions are unaffected)
//
// Override these or add parameters with [Builder.TxLock], [Builder.Immutable],
// [Builder.VFS], [Builder.Param], or a file: URI query string. Setting the same
// key in both the URI and a builder method returns [ErrDSNParamConflict].
//
// # Attached Databases
//
// Attach additional SQLite files at construction via [Builder.Attach] or at
// runtime via [Manager.Attach] (followed by [Manager.ResetReaderPool] for
// immediate reader visibility). Always qualify table names with the schema
// alias (e.g. analytics.events). Bare :memory: paths are rejected; use
// file::memory:?cache=shared for shared in-memory databases. Attach is not
// supported with [NewSQL].
//
// # Observing Events
//
// Subscribe to structured lifecycle, job, read, cache, batch, queue-backpressure,
// backup, and error events with [Manager.Subscribe], [Manager.SubscribeFiltered],
// or [Builder.Subscribe] (to capture [EventManagerOpened]). Handlers run
// synchronously on the emitting goroutine and should stay fast. Events are
// eventually consistent across goroutines; inspect each event's fields rather
// than relying on arrival order.
//
// # Error Handling and Retry
//
// Failed async writes are captured in two bounded in-memory queues (default
// 1,000 entries each), configured via [Builder.RetryQueue] and
// [Builder.ErrorQueue]: retryable failures (locks with exponential backoff,
// connection/resource errors with linear backoff) in the retry backlog, and
// terminal or exhausted failures in the dead-letter queue. Set DBPath on either
// queue for a write-only SQLite audit log of evicted and close-time entries.
// Inspect and replay entries with [Manager.Errors], [Manager.ErrorByID],
// [Manager.RemoveError], [Manager.Retryable], [Manager.RetryByID],
// [Manager.JobStatus], and [Manager.RetryJob].
//
// # Maintenance, Health Checks, and Shutdown
//
// Run [Manager.Vacuum], [Manager.IncrementalVacuum], [Manager.Checkpoint], and
// [Manager.SetSecureDelete] through the ordered writer queue, and take online
// snapshots with [Manager.Backup]. Check pool health with [Manager.Ping],
// [Manager.ReaderStats], [Manager.WriterStats], and [Manager.WaitForIdle].
//
// [Manager.Close] flushes the pending batch, runs any configured close-time
// [Builder.Checkpoint], and drains the queue up to [Options.CloseDeadline]
// before dead-lettering remaining queued items. [Manager.CloseContext] bounds
// the drain by a caller context, and [Manager.Abort] skips the drain.
//
// # Custom SQLite Drivers
//
// Use [NewSQL] to wrap existing *sql.DB handles from another SQLite driver.
// qwr takes ownership of the handles and closes them on [Manager.Close].
// [Builder.Attach] and the builder DSN parameter methods are not supported with
// [NewSQL].
package qwr
