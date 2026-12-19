# qwr - Query Write Reader

A Go library for SQLite that provides serialised writes and concurrent reads with optional context support. qwr uses a worker pool pattern with a single worker to sequentially queue writes to SQLite. It supports a configurable reader with connections.

## Quick Start

```go
package main

import (
    "log"
    
    "github.com/jpl-au/qwr"
    "github.com/jpl-au/qwr/profile"
)

func main() {
    // Create manager with default options
    manager, err := qwr.New("test.db").
        Reader(profile.ReadBalanced()).
        Writer(profile.WriteBalanced()).
        Open()
    if err != nil {
        log.Fatal(err)
    }
    defer manager.Close()

    // Write bypassing queue
    if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Write(); err != nil {
        log.Fatal(err)
    }

    // Synchronous write
    if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Jane").Exec(); err != nil {
        log.Fatal(err)
    }

    // Asynchronous write
    if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Async(); err != nil {
        log.Fatal(err)
    }

    // Read data
    rows, err := manager.Query("SELECT * FROM users").Read()
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()
}
```

### Write Operations

**Direct Write**
The explicit escape hatch from the serialisation queue. The write runs directly on the writer connection instead of being handed to the worker, so it is *not* serialised: its ordering is not guaranteed relative to queued writes (`Exec`, `Async`, `Submit`, `Batch`), and a `Write()` can commit before work already waiting in the queue. It still shares the single writer connection, so it may block briefly while the worker finishes an in-flight job. Use it when you want the result now and deliberately do not need serialisation.

```go
result, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Write()
```

**Synchronous Write**
Uses the worker pool to serialise the write, blocking until the write is complete.
```go
result, err := manager.Query("INSERT INTO USERS (name) VALUES (?)", "Jane").Exec()
```

**Async Write**
Asynchronous writes are non-blocking. Because there is no immediate error return, failures are captured for inspection and replay: retryable failures go to the retry queue (auto-retried with exponential backoff + jitter when enabled), and terminal failures go to the dead-letter queue. These queues hold async failures only: synchronous `Exec()` and direct `Write()` return their error to the caller and never enter them.

```go
jobID, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Async()
```

Note: a failed async operation is captured in the retry queue (if retryable) or the dead-letter queue (if terminal). Since there's no immediate error return, check those queues (or subscribe to `ErrorEvents()`) to detect failures:

```go
if jobErr, found := manager.ErrorByID(jobID); found { // terminal failure
    log.Printf("async job %s failed: %v", jobID, jobErr.Err)
}
```

**Submit (observed async)**
`Submit()` queues the write like `Async()` but returns a typed `*AsyncResult[T]` handle so you can wait on (or `select` over) that one job's outcome. The handle is observation-only - there is no `Cancel()` - and the error queue is still the backstop: a failed `Submit()` job both resolves the handle and lands in the dead-letter queue, so dropping the handle never loses the failure.

```go
handle := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Submit()

result, err := handle.Wait() // blocks until the job resolves

// Or poll without blocking:
select {
case <-handle.Done():
    result, err := handle.Wait() // returns immediately
default:
    // not resolved yet
}
```

**Batch Write**
Batching collects queries for deferred processing, flushing either at a timed interval or once the buffer reaches `BatchSize`. Flushes are **best-effort, not atomic**: each statement runs in its own implicit transaction, so a failing statement isolates to itself while its batch-mates still commit. (For all-or-nothing across N statements, use `Transaction()`.) By default the batcher also inlines identically-structured INSERTs into one multi-row statement as a latency optimisation; see [Inline INSERT Optimisation](#inline-insert-optimisation).

```go
// These will be automatically batched together
manager.Query("INSERT INTO users (name) VALUES (?)", "Charlie").Batch()
manager.Query("INSERT INTO users (name) VALUES (?)", "Diana").Batch()

// Drop the pending buffer before it flushes; each query surfaces as
// ErrDiscarded in the dead-letter queue.
dropped := manager.DiscardBatch()
```

**Transactions**
Multi-statement atomic operations with pre-declared statements.
```go
tx := manager.Transaction().
    Add("INSERT INTO users (name) VALUES (?)", "Eve").
    Add("UPDATE users SET active = ? WHERE name = ?", true, "Eve")

result, err := tx.Write() // or tx.Exec() for queued
```

**Callback Transactions**
For interleaved reads and writes within a single transaction. The callback receives a `*sql.Tx` - qwr manages begin, commit, and rollback.
```go
result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
    var maxPos int
    tx.QueryRow("SELECT MAX(position) FROM items").Scan(&maxPos)

    _, err := tx.Exec("INSERT INTO items (position) VALUES (?)", maxPos+1)
    if err != nil {
        return nil, err
    }
    return maxPos + 1, nil
}).Exec() // or .Write() for direct execution
```

### Read Operations

Read operations use the reader connection pool and can be executed concurrently:

**Multiple Rows**:
```go
rows, err := manager.Query("SELECT * FROM users WHERE active = ?", true).Read()
if err != nil {
    log.Fatal(err)
}
defer rows.Close() // Must manually close

for rows.Next() {
    var user User
    if err := rows.Scan(&user.ID, &user.Name); err != nil {
        log.Fatal(err)
    }
    // process user...
}
```

**Multiple Rows with Automatic Cleanup**:
```go
var users []User
err := manager.Query("SELECT * FROM users WHERE active = ?", true).ReadClose(func(rows *sql.Rows) error {
    for rows.Next() {
        var user User
        if err := rows.Scan(&user.ID, &user.Name); err != nil {
            return err
        }
        users = append(users, user)
    }
    return nil
})
// rows.Close() called automatically
```

**Single Row**:
```go
row, err := manager.Query("SELECT name FROM users WHERE id = ?", 1).ReadRow()
if err != nil {
    log.Fatal(err)
}

var name string
if err := row.Scan(&name); err != nil {
    log.Fatal(err)
}
```

### Prepared Statements

Prepared statements are cached automatically when enabled. This reduces preparation overhead for repeated queries:
```go
result, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").
    Prepared().
    Write()
```

### Context Support (Optional)

Contexts can be used for timeouts and cancellation but are not required. The library functions normally without any context usage. This is a deliberate two-path design: a job without a context can never be cancelled or time-bounded and always runs to completion once accepted, while a job with a context opts into cancellation and `JobTimeout`. A retry of a context job (scheduled, or manually replayed via `RetryJob`) keeps its timeout but detaches from the submitting request's context (which is often gone by the time the backoff fires). Cancelling a manager-level context emits `EventUncancellableWork` (once) if work is still queued or executing at that moment, since that work continues rather than stopping. Batching is the one refusal: batch execution always runs on the bare path, so `WithContext(ctx).Batch()` returns `ErrBatchContextNotSupported` instead of silently ignoring the context (the manager-wide `UseContexts` default does not trigger this; batch simply runs bare under it):

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

// Per-query context
result, err := manager.Query("SELECT * FROM users").
    WithContext(ctx).
    Read()

// Manager-level context (affects all operations)
manager, err := qwr.New("test.db").
    WithContext(ctx).
    Open()
```

## Database Profiles

Database profiles configure connection pools and SQLite PRAGMA settings for different use cases. qwr includes several pre-configured profiles:

### Read Profiles
- `profile.ReadLight()` - Low resource usage (5 connections, 30MB cache)
- `profile.ReadBalanced()` - General purpose (10 connections, 75MB cache)  
- `profile.ReadHeavy()` - High concurrency (25 connections, 150MB cache)
- `profile.ReadOnly()` - Databases qwr does not own (writes nothing to the file, see [Databases qwr Does Not Own](#databases-qwr-does-not-own))

### Write Profiles
- `profile.WriteLight()` - Basic performance (50MB cache, 4KB pages)
- `profile.WriteBalanced()` - Most applications (100MB cache, 8KB pages)
- `profile.WriteHeavy()` - High volume (200MB cache, 8KB pages)

### Attached Database Profiles
Use `profile.Attached()` to configure per-schema PRAGMAs for attached databases. Pool settings (MaxOpenConns, etc.) are ignored since attached databases share the main connection pool.

```go
manager, err := qwr.New("main.db").
    Attach("analytics", "analytics.db", profile.Attached().
        WithJournalMode(profile.JournalWal).
        WithCacheSize(-30720)).
    Open()
```

### Custom Profiles
```go
customProfile := profile.New().
    WithMaxOpenConns(15).
    WithCacheSize(-102400). // 100MB
    WithJournalMode(profile.JournalWal).
    WithSynchronous(profile.SyncNormal).
    WithPageSize(8192)

manager, err := qwr.New("test.db").
    Reader(customProfile).
    Writer(profile.WriteBalanced()).
    Open()
```

### Databases qwr Does Not Own

qwr normally owns its database file: it sets the on-disk parameters, serialises every write, and manages the WAL. Sometimes you want the opposite - reading another application's database, a snapshot, or a file you have no right to modify.

`page_size`, `auto_vacuum` and `journal_mode` cannot be applied per-connection, so qwr writes them to the file before opening its pools. Every other read profile requests WAL, which means opening a foreign database with `ReadBalanced()` **rewrites its journal mode**, and fails outright if the file is not writable:

```
failed to initialise database: PRAGMA journal_mode = WAL: attempt to write a readonly database (8)
```

`profile.ReadOnly()` sets none of those three pragmas, so opening the database writes nothing to it:

```go
manager, err := qwr.New("/path/to/foreign.db").
    Param("mode", "ro").
    EnableWriter(false).
    Reader(profile.ReadOnly()).
    Open()
```

Three parts, each doing one job:

- **`Param("mode", "ro")`** - SQLite's own read-only URI parameter. qwr always builds a `file:` URI, so `mode=ro` works from a plain path; you never have to hand-write a URI to reach it. Writing it into the path yourself (`qwr.New("file:/path/to/foreign.db?mode=ro")`) is equivalent - but do not do both, see [DSN Parameters](#dsn-parameters).
- **`EnableWriter(false)`** - no writer connection, no write serialiser, no checkpointer.
- **`profile.ReadOnly()`** - no initialisation-sensitive pragmas, plus `query_only` so a stray write fails on the connection rather than reaching the file.

Any custom profile omitting `WithPageSize`, `WithAutoVacuum` and `WithJournalMode` behaves the same way; `profile.ReadOnly()` is just the paved version.

`Immutable(true)` belongs in the same family. It tells SQLite the file and its journal never change, so all locking and change detection is skipped - a genuine speed-up for a snapshot, and a hard error for anything else: **every** write fails with `attempt to write a readonly database`, including the `journal_mode` a write profile applies before the pools open. Use it only with `EnableWriter(false)` and a profile with no initialisation-sensitive pragmas.

A read-only database is still opened with `_txlock=immediate` (see below), which changes nothing here: the driver applies the locking mode only to transactions that are not read-only, so `ReadTransaction` is unaffected. `Transaction` and `TransactionFunc` run on the writer pool, so with `EnableWriter(false)` they return `ErrWriterDisabled` and never reach the connection at all.

### DSN Parameters

Beyond PRAGMAs, the driver accepts DSN parameters that shape the connection itself. qwr sets four of them on every connection string it builds - reader, writer, and the short-lived connection that initialises a fresh file - so all three open the same file the same way:

| Parameter | qwr default | Why |
|---|---|---|
| `_time_format` | `sqlite` | The driver otherwise writes Go's `String()` format, which SQLite's own date functions cannot parse: `date(col)` returns null and comparisons against `CURRENT_TIMESTAMP` compare two different shapes of string. |
| `_dqs` | `false` | SQLite silently re-reads an unresolvable double-quoted identifier as a string literal, hiding typos. `false` makes it a parse error. |
| `_error_rc` | `true` | Suppresses the mismatched `errmsg` the legacy mode concatenates onto synthesised errors (the reason an open failure can report *out of memory* for `SQLITE_CANTOPEN`). Better error strings, and a better string-matching fallback in `ClassifyError`. |
| `_txlock` | `immediate` | A deferred transaction that reads and then writes can fail with `SQLITE_BUSY_SNAPSHOT` once another connection has written in between, and that failure bypasses the busy handler. qwr already pins the writer to one connection, so `immediate` costs nothing in-process and fixes the cross-process case. |

`_time_format=sqlite` changes what qwr writes into the database. Rows written by earlier versions carry Go's `String()` format and are not `date()`-parseable; a database with both formats sorts inconsistently. Rewrite old timestamp columns if you rely on SQLite's date functions.

Four builder methods override the defaults or add parameters of their own (shown together for illustration - `Immutable(true)` needs `EnableWriter(false)`):

```go
manager, err := qwr.New("app.db").
    TxLock(qwr.TxLockDeferred).      // _txlock: TxLockDeferred, TxLockImmediate, TxLockExclusive
    Immutable(true).                 // immutable=1
    VFS("myvfs").                    // vfs=myvfs, e.g. one from modernc.org/sqlite/vfs.New
    Param("_timezone", "UTC").       // any other DSN parameter
    Open()
```

`Param` is the escape hatch, mirroring `profile.Custom` for the parameters that are not PRAGMAs: `mode`, `nolock`, `psow`, `cache`, `_time_integer_format`, `_inttotime`, `_texttotime`, `_timezone`. The driver silently ignores a key it does not recognise, so a misspelled key does nothing at all - prefer the typed methods where they apply. An empty key is rejected by `Open()`.

Precedence, in order:

1. The four defaults above are the base.
2. A builder method overrides the default for its key.
3. A key already present in the query string of a `file:` path wins over a qwr **default** - that is how the defaults are made configurable. `qwr.New("file:/app.db?_txlock=deferred")` opens with `deferred` and qwr drops its own value rather than emitting the key twice.
4. A key set both by a builder method **and** in the path's query string is refused: `Open()` returns `ErrDSNParamConflict` naming the key. qwr does not guess which one you meant.

Only a `file:` path can carry parameters this way. A plain path is URI-encoded, so its `?` becomes part of the filename - which is exactly why `Param` exists.

These parameters are not available with `NewSQL()`, which brings its own already-opened `*sql.DB`: there is no connection string left to put them on, so `Open()` returns `ErrDSNParamsNotSupported` rather than accepting them and doing nothing. Set them on your own DSN before calling `sql.Open`.

An `ATTACH` path is a DSN of its own, so it does not inherit `mode` or `immutable` from the main connection. `vfs` is the exception: SQLite opens an attached file through the main connection's VFS unless the `ATTACH` path names a different one. The connection-level parameters (`_txlock`, `_dqs`, `_error_rc`, `_time_format`) apply to every schema on the connection, attached ones included.

## Attached Databases

qwr supports SQLite's `ATTACH DATABASE` for working with multiple database files through a single manager. Attached databases share the main connection pool and write serialiser, enabling cross-database queries and atomic transactions.

### Builder-Level Attach

Attach databases at construction time. An optional profile configures per-schema PRAGMAs for the attached database (pool settings are ignored since attached databases share the main pool).

```go
manager, err := qwr.New("main.db").
    Reader(profile.ReadBalanced()).
    Writer(profile.WriteBalanced()).
    Attach("analytics", "analytics.db", profile.Attached().
        WithJournalMode(profile.JournalWal).
        WithCacheSize(-30720)).
    Attach("cache", "cache.db").
    Open()
```

### Runtime Attach

Attach databases after the manager is opened. The writer gets immediate access. New reader connections pick up the attachment as the pool recycles. Call `ResetReaderPool()` for immediate reader access.

```go
err := manager.Attach("logs", "logs.db")
if err != nil {
    log.Fatal(err)
}

// Optional: force all reader connections to see the new attachment immediately
manager.ResetReaderPool()
```

### Cross-Database Queries

Reference attached databases using schema-qualified table names:

```go
// Write to an attached database
manager.Query("INSERT INTO analytics.events (action) VALUES (?)", "login").Exec()

// Cross-database join
rows, err := manager.Query(`
    SELECT u.name, e.action
    FROM users u
    JOIN analytics.events e ON u.id = e.user_id
`).Read()

// Cross-database transaction (atomic across both databases)
manager.Transaction().
    Add("INSERT INTO audit.log (action) VALUES (?)", "transfer").
    Add("UPDATE analytics.counters SET total = total + 1").
    Write()
```

### Per-Schema Maintenance

Vacuum and checkpoint operations accept an optional schema parameter:

```go
// Checkpoint an attached database
manager.Checkpoint(checkpoint.Full, "analytics").Exec()

// Vacuum an attached database
manager.Vacuum("analytics").Exec()
```

### Important Notes

- **Always use schema-qualified names**: Use `analytics.events`, not just `events`, for attached database tables. Unqualified names resolve to the main database.
- **No bare `:memory:`**: Bare `:memory:` paths are rejected because each pooled connection would get its own isolated in-memory database. Use `file::memory:?cache=shared` for a shared in-memory attached database.
- **Relative paths need a file-backed main database**: Relative attachment paths are resolved against the main database's directory. If the main database is `:memory:`, relative paths are rejected.
- **Prepared statement timing**: Do not use `.Prepared()` for schema-qualified queries before the schema is attached. The preparation will fail on every call until the schema exists.
- **Parallel writes**: Attached databases share a single serialised writer, which is correct for cross-database transactions. For parallel writes to independent databases, use separate `Manager` instances instead of `ATTACH`.
- **Not supported with `NewSQL`**: Attach requires qwr-managed connections. When using `NewSQL()`, manage `ATTACH DATABASE` statements on your own connections.
- **Reserved aliases**: `main` and `temp` are reserved by SQLite and cannot be used as attachment aliases.
- **SQLite limit**: SQLite allows up to 10 attached databases by default (compile-time configurable up to 125).

## Observing Events

qwr emits structured events for all significant operations. Subscribe to receive events for logging, metrics, tracing, or alerting:

```go
// Subscribe to all events
manager.Subscribe(func(e qwr.Event) {
    fmt.Printf("event: %d at %v\n", e.Type, e.Timestamp)
})

// Subscribe to specific event types using filters
manager.SubscribeFiltered(func(e qwr.Event) {
    fmt.Printf("error: %v\n", e.Err)
}, qwr.ErrorEvents())

// Unsubscribe when no longer needed
id := manager.Subscribe(handler)
manager.Unsubscribe(id)
```

To capture events from the moment the manager opens (including `EventManagerOpened`), use the builder's `Subscribe` during construction (the pre-registration form of `Manager.Subscribe`):

```go
manager, err := qwr.New("test.db").
    Subscribe(func(e qwr.Event) {
        log.Printf("qwr: %d", e.Type)
    }).
    Open()
```

Available filter constructors:

| Filter | Matches |
|--------|---------|
| `JobEvents()` | `JobQueued`, `JobStarted`, `JobCompleted`, `JobFailed` |
| `ErrorEvents()` | `JobFailed`, `DirectWriteFailed`, `ReaderQueryFailed`, `ReaderTransactionFailed`, `RetrySubmitFailed`, `ErrorStored`, `ErrorPersistFailed`, `ErrorQueueOverflow`, `RetryExhausted` |
| `ReadEvents()` | `ReaderQueryCompleted`, `ReaderQueryFailed`, `ReaderTransactionCompleted`, `ReaderTransactionFailed` |
| `CacheEvents()` | `CacheHit`, `CacheMiss`, `CacheEvicted`, `CachePrepError` |
| `RetryEvents()` | `RetryScheduled`, `RetryStarted`, `RetryExhausted`, `RetrySubmitFailed` |
| `WriteEvents()` | `JobQueued`, `JobStarted`, `JobCompleted`, `JobFailed`, `DirectWriteCompleted`, `DirectWriteFailed` |
| `QueueEvents()` | `QueueDepthWarn`, `QueueDepthCritical`, `QueueFull`, `QueueDrained` |
| `BatchEvents()` | `BatchQueryAdded`, `BatchFlushed`, `BatchInlineOptimised`, `BatchInlineFallback`, `BatchSubmitted`, `BatchSubmitFailed`, `BatchDiscarded` |
| `BackupEvents()` | `BackupStarted`, `BackupCompleted`, `BackupFailed`, `BackupFallback` |
| `LifecycleEvents()` | `ManagerOpened`, `ShutdownStarted`, `ShutdownDraining`, `ShutdownItemsRouted`, `ShutdownComplete`, `ShutdownAborted`, `WorkerStarted`, `WorkerStopped`, `UncancellableWork` |

## Configuration Options

The Options struct controls various aspects of qwr's behaviour. All options have sensible defaults:

```go
options := qwr.Options{
    // Worker configuration
    WorkerQueueDepth:  1000,          // Queue buffer size
    EnableReader:      true,          // Enable read operations
    EnableWriter:      true,          // Enable write operations

    // Batching
    BatchSize:         200,            // Queries per batch
    BatchTimeout:      1*time.Second,  // Max batch wait time
    Inline:            qwr.InlineOn,   // Combine identical INSERTs (default on)

    // Context behaviour
    UseContexts:       false,         // Default context usage

    // Statement caching
    StmtCacheMaxSize:      1000,      // Max cached prepared statements (negative disables the cache)
    UsePreparedStatements: false,     // Use prepared statements for all queries by default

    // Timeouts and backpressure
    JobTimeout:             30*time.Second, // Individual job timeout
    TransactionTimeout:     30*time.Second, // Transaction timeout
    QueueSubmitTimeout:     10*time.Second, // Submit-step timeout for every queued verb
    MaxSubmitStallDuration: 5*time.Minute,  // Cap on re-arming a stalled retry submission
    WarnQueueDepthPercent:      75,             // EventQueueDepthWarn threshold (negative disables)
    CriticalQueueDepthPercent:  95,             // EventQueueDepthCritical threshold (negative disables)

    // Shutdown
    CloseDeadline: 30*time.Second, // Drain bound for Close() (negative waits indefinitely)

    // Logging
    Logger: nil, // Logger for recovered panics and failed clean-ups (nil logs to slog.Default())
}
```

The builder's `Logger()` method sets the same option:

```go
manager, err := qwr.New("app.db").Logger(appLogger).Open()
```

Async failure handling (capture, retry, and persistence) is configured separately on the builder via `RetryQueue()` and `ErrorQueue()`. See [Async Failure Queues](#async-failure-queues).

## Error Handling & Retry

For asynchronous processing of queries, qwr provides error classifications to optimise retry strategies.

### Enhanced Error Classification
qwr classifies errors:
- **Connection Errors**: File I/O issues, permission problems → Linear backoff retry
- **Lock Errors**: Database busy, locked → Exponential backoff retry
- **Constraint Violations**: Unique key, foreign key, NOT NULL → No retry (permanent failure)
- **Schema Errors**: Missing tables/columns, syntax errors → No retry (permanent failure)  
- **Resource Errors**: Disk full, out of memory → Linear backoff retry
- **Timeout Errors**: Context timeouts, deadlines → No retry (ambiguous outcome: the write may have already committed, so a blind retry could double-apply)
- **Cancellation Errors**: Context cancelled by the caller → No retry (same ambiguous outcome as timeouts)
- **Permission Errors**: Access denied, read-only → No retry (permanent failure)
- **Internal Errors**: qwr-specific errors → No retry
- **Unknown Errors**: Unclassified → No retry (safe default)

### Async Failure Queues

Failed async writes are captured in two independently-configured queues:

- **Retry queue** - retryable failures (database busy/locked, I/O) awaiting retry, automatic or manual. Ambiguous-outcome failures like timeouts are treated as terminal instead (see retry safety below).
- **Dead-letter queue** - terminal failures: non-retryable (constraint violations, schema errors), or retryable ones that exhausted their retries.

Both are in-memory and bounded by default. Configure them on the builder:

```go
manager, err := qwr.New("test.db").
    RetryQueue(qwr.RetryQueueConfig{
        MaxSize:    1000,             // in-memory bound; 0 disables the queue
        AutoRetry:  true,             // resubmit retryable failures with backoff
        MaxRetries: 3,
        BaseDelay:  30 * time.Second,
        DBPath:     "retry.db",       // optional persistence; "" = in-memory only
    }).
    ErrorQueue(qwr.QueueConfig{
        MaxSize: 5000,                // in-memory bound; 0 disables the queue
        DBPath:  "errors.db",         // optional persistence
    }).
    Open()
```

When a config is omitted, the queue defaults to on, in-memory, bounded at 1000; auto-retry is off.

**Persistence is opt-in, per queue.** Set `DBPath` to give a queue an audit log in a SQLite file: entries evicted on overflow and any still held at shutdown are appended there, so a failure that leaves memory is still on disk. The log is write-only. qwr never reads it back, so what to do with its rows (inspect, replay, archive) is the application's decision. Leave `DBPath` empty to keep a queue in-memory only (discarded on close), the explicit opt-out from disk. An unwritable `DBPath` degrades to in-memory rather than failing the manager. `:memory:` is rejected to prevent unbounded growth.

Each logged failure records its SQL, parameters (CBOR-encoded), error type and message, attempt count, timestamps, and a reason.

**Retry is opt-in.** With `AutoRetry: true`, each retryable failure schedules its own resubmission using exponential backoff with jitter; no polling is needed. Without it, retryable failures are still captured for manual replay via `RetryJob`. When a failure exhausts its retries, it moves from the retry queue to the dead-letter queue.

**Retry safety (at-least-once).** Most retryable failures (busy/locked) mean the statement never executed, so replaying is safe. A few are ambiguous: timeouts, whose outcome is unknown, are *not* auto-retried at all (they go to the dead-letter queue), and a mid-commit I/O error could in principle have applied. So if a duplicate apply would be harmful, write idempotent SQL (`INSERT OR IGNORE`, UPSERT, a unique constraint) when using `AutoRetry`.

Only async failures enter these queues: synchronous `Exec()` and direct `Write()` return their error to the caller.

### Inspecting the Queues
```go
// Terminal failures (dead-letter queue). JobError is a flat record with
// exported fields: JobID, JobType, Statements, Err, Category, Attempt; plus
// Age(), Retryable(), Strategy(), and NextRetry() helpers.
for _, jobErr := range manager.Errors() {
    for _, s := range jobErr.Statements { // one per statement (batch/tx may hold many)
        fmt.Printf("job %s failed: %s %v (category=%s, %s ago)\n",
            jobErr.JobID, s.SQL, s.Args, jobErr.Category, jobErr.Age())
    }
}
if jobErr, found := manager.ErrorByID(jobID); found {
    if errors.Is(jobErr.Err, context.DeadlineExceeded) {
        // react to a specific cause
    }
}

// Retryable failures awaiting retry (retry backlog)
for _, jobErr := range manager.Retryable() {
    fmt.Printf("pending retry: %s (strategy=%s)\n", jobErr.String(), jobErr.Strategy())
}
if jobErr, found := manager.RetryByID(jobID); found {
    fmt.Printf("retryable=%t\n", jobErr.Retryable())
}

// Manually replay a failure from the retry backlog
if err := manager.RetryJob(jobID); err != nil {
    switch {
    case errors.Is(err, qwr.ErrJobNotFound):
        fmt.Printf("job %s not in the retry backlog\n", jobID)
    case errors.Is(err, qwr.ErrRetrySubmissionFailed):
        fmt.Printf("failed to resubmit job %s\n", jobID)
    default:
        fmt.Printf("retry error: %v\n", err)
    }
}

// Clear a queue
manager.ClearErrors()    // dead-letter
manager.ClearRetryable() // retry backlog
```

### Automatic Batching
The batch collector groups queued operations to reduce round trips. Batching is **best-effort, not atomic**: each statement runs in its own implicit transaction, so a failing statement isolates to itself and its batch-mates still commit. Failures route to the retry/dead-letter queues at statement granularity. (For all-or-nothing semantics, use `Transaction()`.) Batch execution runs on the bare path and cannot be cancelled, so `Batch()` refuses a per-call `WithContext` with `ErrBatchContextNotSupported`.
```go
// Configure batching
options := qwr.Options{
    BatchSize:    200,                // Flush after 200 queries
    BatchTimeout: 1 * time.Second,    // Or after 1 second
    Inline:       qwr.InlineOn,       // Combine identical INSERTs (default; InlineOff to disable)
}
```

Call `manager.DiscardBatch()` to drop the pending buffer before it flushes; it returns the count dropped, and each dropped query surfaces as `ErrDiscarded` in the dead-letter queue.

### Statement Caching
Prepared statements are cached with LRU eviction. The maximum size is controlled by `StmtCacheMaxSize` (default: 1000). Set `StmtCacheMaxSize` to a negative value to disable caching entirely; `.Prepared()` queries then execute directly.

### Inline INSERT Optimisation
Within a batch, identically-structured INSERTs are combined into a single multi-row INSERT. This is **on by default** (`Inline: qwr.InlineOn`; set `qwr.InlineOff` to disable):
```go
// These individual statements:
INSERT INTO users (name) VALUES (?)   -- "Alice"
INSERT INTO users (name) VALUES (?)   -- "Bob"
INSERT INTO users (name) VALUES (?)   -- "Charlie"

// Becomes:
INSERT INTO users (name) VALUES (?), (?), (?)   -- "Alice", "Bob", "Charlie"
```

Batching is **unordered**: statements within and across flush windows may execute in any order. Inlining groups identical INSERTs together (so a statement submitted between two of them runs after both), and a size-triggered flush can overtake a timer flush. Statements whose order matters belong in one transaction, not a batch.

Inlining is a **latency optimisation, not a change to which rows fail**. If a combined group hits a terminal error (e.g. a constraint violation on one row), the router rebuilds the original statements and resubmits them individually (`EventBatchInlineFallback`), so only the offending row is dead-lettered while the good rows commit. A retryable failure (busy/locked) keeps the combined group intact: with auto-retry on it is retried as-is, and with auto-retry off it is captured whole in the retry backlog for manual replay. The combined statement is also chunked to stay within SQLite's bound-parameter limit.

## Monitoring

qwr emits structured events for all significant operations. Subscribe to events to build custom monitoring:

```go
// Count completed jobs
var jobsCompleted atomic.Int64
manager.SubscribeFiltered(func(e qwr.Event) {
    jobsCompleted.Add(1)
}, qwr.JobEvents())

// Track cache hit ratio
var hits, misses atomic.Int64
manager.SubscribeFiltered(func(e qwr.Event) {
    if e.Type == qwr.EventCacheHit {
        hits.Add(1)
    } else if e.Type == qwr.EventCacheMiss {
        misses.Add(1)
    }
}, qwr.CacheEvents())

// Log errors
manager.SubscribeFiltered(func(e qwr.Event) {
    log.Printf("qwr error: %v (job %s)", e.Err, e.JobID)
}, qwr.ErrorEvents())

// Watch writer-side backpressure (state-edge events carrying Depth/Capacity)
manager.SubscribeFiltered(func(e qwr.Event) {
    switch e.Type {
    case qwr.EventQueueDepthWarn, qwr.EventQueueDepthCritical:
        log.Printf("queue pressure: %d/%d", e.Depth, e.Capacity)
    case qwr.EventQueueFull:
        log.Printf("submission rejected: queue full (%d/%d)", e.Depth, e.Capacity)
    case qwr.EventQueueDrained:
        log.Printf("queue drained back below the warn line")
    }
}, qwr.QueueEvents())
```

The warn and critical thresholds default to 75% and 95% of `WorkerQueueDepth`; set `WarnQueueDepthPercent` / `CriticalQueueDepthPercent` to tune them, or to a negative value to disable an event. They are state-edge events (one per crossing), not per-submission, so they will not spam under oscillation.

### Observer Performance & Safety

*   **Synchronous Dispatch:** Event handlers are executed synchronously on the caller's goroutine (e.g., the write worker loop). **Never** perform blocking I/O or slow operations directly in a handler; always offload them to a separate goroutine if they might block.
*   **Re-entrancy:** It is safe to call `Subscribe` or `Unsubscribe` from within an event handler (the subscriber list is snapshot-copied before dispatch). However, this is not recommended as it makes event flow harder to reason about.
*   **Panic Isolation:** Panics in event handlers are recovered automatically and will not crash the caller. However, handlers should still handle their own errors gracefully to avoid silent failures.
*   **Lifecycle Guarantees:** `EventShutdownComplete` (or `EventShutdownAborted` on the `Abort()` path) is the last engine-emitted event and is delivered before `Close()` returns. An operation racing `Close()` on its own goroutine (a direct `Write()`, a read, a submission) may emit its completion event concurrently with the shutdown sequence, so a subscriber can observe such an event after `EventShutdownComplete`. Once `Close()` has returned and those in-flight calls have completed, no further events are dispatched.

### Wait for Queue to Drain
```go
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

if err := manager.WaitForIdle(ctx); err != nil {
    log.Printf("Timeout waiting for queue to drain: %v", err)
}
```

### Shutdown (Close, CloseContext, Abort)

Closing is drain-with-deadline and idempotent. The three shapes share one-shot machinery (the first call wins):

```go
manager.Close()              // drain, bounded by CloseDeadline (default 30s)
manager.CloseContext(ctx)    // drain, bounded by ctx instead of CloseDeadline
manager.Abort()              // skip the drain: route everything queued to the DLQ, then close
```

`Close()` flushes the pending batch one last time, queues the close-time WAL checkpoint (if configured) through the worker so it orders after every pending write, and drains the queue; the checkpoint's wait and the drain share the `CloseDeadline` bound. Jobs still queued when the deadline expires route to the dead-letter queue rather than being dropped; a job already mid-statement always runs to completion under all three shapes, so a close never produces a partial write. The shutdown sequence emits `EventShutdownStarted`, `EventShutdownDraining`, `EventShutdownItemsRouted`, and finally `EventShutdownComplete` (or `EventShutdownAborted`).

### Manual Cache Management
```go
// Clear statement cache (frees memory, cache rebuilds on demand)
manager.ResetCaches()
```

### Database Maintenance

Maintenance is a fluent chain: a builder names the operation, a terminal verb runs it. Maintenance ops are queued-only (`Exec()` blocks, `Async()` fire-and-forget, `Submit()` returns a handle) so they order against other writes; they have no direct `Write()`. Backup is the mirror image: it offers a direct `Write()` (plus `Async()`/`Submit()`) but no `Exec()`. All accept `WithContext(ctx)` for cancellation.

```go
// Full vacuum (rebuilds entire database)
err := manager.Vacuum().Exec()

// Vacuum an attached database
err := manager.Vacuum("analytics").Exec()

// Incremental vacuum (reclaims some space)
err := manager.IncrementalVacuum(1000).Exec() // 1000 pages

// Manual WAL checkpoint
err := manager.Checkpoint(checkpoint.Passive).Exec()

// Checkpoint an attached database
err := manager.Checkpoint(checkpoint.Full, "analytics").Exec()

// Online backup (Default tries API first, falls back to VACUUM INTO)
err := manager.Backup("/path/to/backup.db", backup.Default).Write()

// Backup using the SQLite backup API (less locking, better for large DBs)
err := manager.Backup("/path/to/backup.db", backup.API).Write()

// Backup using VACUUM INTO (creates an optimised/defragmented copy)
err := manager.Backup("/path/to/backup.db", backup.Vacuum).Write()

// Queue a backup so it orders against other writes (Async, or Submit for a handle)
jobID, err := manager.Backup("/path/to/backup.db", backup.API).Async()
```

### Automatic WAL Checkpoint on Close

Configure automatic WAL checkpointing when the manager closes:

```go
import "github.com/jpl-au/qwr/checkpoint"

manager, err := qwr.New("test.db").
    Checkpoint(checkpoint.Truncate).
    Open()
```

Available checkpoint modes:
- `checkpoint.None` - No checkpoint on close (default)
- `checkpoint.Passive` - Non-blocking, best-effort checkpoint
- `checkpoint.Full` - Wait for writers, checkpoint all frames
- `checkpoint.Restart` - Full + restart WAL from beginning
- `checkpoint.Truncate` - Restart + truncate WAL to zero bytes

## Caveats & Design Decisions

### Statement Cache

The prepared statement cache uses exact LRU eviction. The maximum cache size is controlled by `StmtCacheMaxSize` (default: 1000). When the cache is full, the least recently used statement is evicted; a statement still leased to an in-flight query is closed only once that query finishes with it. Set `StmtCacheMaxSize` to a negative value to disable the cache entirely, in which case `.Prepared()` falls back to direct execution.

- Always use parameterised queries with `?` placeholders
- Avoid building SQL strings with dynamic values embedded

### Queue Overflow Behaviour

Each failure queue is bounded by its `MaxSize`. When a queue fills, the oldest entries are evicted to make room; if that queue has a `DBPath`, evicted entries are appended to its audit log first.

1. The in-memory queue fills to `MaxSize` (default: 1,000).
2. A new entry triggers eviction of the oldest.
3. If the queue has an audit log, the evicted entry is appended to it before removal.
4. An entry evicted from the retry backlog also moves to the dead-letter queue, so a scheduled retry is never silently cancelled by overflow.
5. An entry evicted from the dead-letter queue itself is gone unless the queue has an audit log.

## Using Custom SQLite Drivers

qwr uses `modernc.org/sqlite` by default, but you can bring your own SQLite driver using the `NewSQL()` constructor:

```go
package main

import (
    "database/sql"
    "log"

    "github.com/jpl-au/qwr"
    "github.com/jpl-au/qwr/profile"
    _ "github.com/mattn/go-sqlite3" // Your preferred SQLite driver
)

func main() {
    // Open your own database connections
    readerDB, err := sql.Open("sqlite3", "test.db")
    if err != nil {
        log.Fatal(err)
    }

    writerDB, err := sql.Open("sqlite3", "test.db")
    if err != nil {
        log.Fatal(err)
    }

    // Pass connections to qwr and configure the failure queues
    manager, err := qwr.NewSQL(readerDB, writerDB).
        ErrorQueue(qwr.QueueConfig{DBPath: "errors.db"}).  // Optional: persist terminal failures
        Reader(profile.ReadBalanced()).
        Writer(profile.WriteBalanced()).
        Open()
    if err != nil {
        log.Fatal(err)
    }
    defer manager.Close() // This will also close readerDB and writerDB

    // Use manager normally...
}
```
The Manager takes full ownership of your database connections. Call `Manager.Close()` to close both reader and writer connections. Use `RetryQueue()` / `ErrorQueue()` to configure capture, retry, and persistence of async failures.

Profiles can still be applied to your connections (profiles are just specified SQLite PRAGMAs).

**Note:** the DSN parameter methods (`TxLock`, `Immutable`, `VFS`, `Param`) are not supported with `NewSQL()` either, and `Open()` returns `ErrDSNParamsNotSupported` if you use them. qwr builds no connection string here, so it has nowhere to put them - and none of the defaults it normally sets (`_time_format`, `_dqs`, `_error_rc`, `_txlock`, see [DSN Parameters](#dsn-parameters)) apply to your connections. Put them in the DSN you pass to `sql.Open` if you want them.

**Note:** `Attach()` is not supported with `NewSQL()`. Since qwr does not control connection creation for user-provided handles, it cannot guarantee ATTACH statements run on every pooled connection. Manage `ATTACH DATABASE` statements on your own connections before passing them to `NewSQL()`.

qwr was inspired by numerous articles that describe using SQLite3 in production systems.

### Consider SQLite
**Author**: Wesley Aptekar-Cassels
**URL**: https://blog.wesleyac.com/posts/consider-sqlite

### Scaling SQLite to 4M QPS on a Single Server
**Author**: Expensify Engineering
**URL**: https://use.expensify.com/blog/scaling-sqlite-to-4m-qps-on-a-single-server

### Your Database is Your Prison - Here's How Expensify Broke Free
**Author**: First Round Review
**URL**: https://review.firstround.com/your-database-is-your-prison-heres-how-expensify-broke-free/

### How (and Why) to Run SQLite in Production
**Author**: Stephen Margheim
**URL**: https://fractaledmind.github.io/2023/12/23/rubyconftw/

### Gotchas with SQLite in Production
**Author**: Anže Pečar
**URL**: https://blog.pecar.me/sqlite-prod
