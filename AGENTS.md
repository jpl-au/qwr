# AGENTS.md

Instructions for AI coding agents generating application code that uses `github.com/jpl-au/qwr`.

## What qwr Is

qwr is a Go library for SQLite that serialises writes through a single worker and provides concurrent reads. It manages separate reader and writer connections with configurable profiles, sensible SQLite defaults, and opt-in contexts.

The core rule when writing code with qwr: **send application writes through the worker queue (`Exec`, `Async`, `Submit`, `Batch`) and reads through the reader pool (`ReadClose`, `Read`, `ReadRow`, `ReadTransaction`).** Do not bypass the worker queue with `Write()` unless you have a specific, deliberate reason.

## Setup

```go
import (
    "github.com/jpl-au/qwr"
    "github.com/jpl-au/qwr/profile"
)

manager, err := qwr.New("path/to/db.sqlite",
    qwr.Options{BatchSize: 200},
).
    Reader(profile.ReadBalanced()).
    Writer(profile.WriteBalanced()).
    Open()
if err != nil {
    return err
}
defer func() {
    if err := manager.Close(); err != nil {
        log.Printf("close manager: %v", err)
    }
}()
```

Always defer `manager.Close()` and handle or log its error. Close is idempotent and safe to call multiple times.

Omitting `Options` uses `qwr.DefaultOptions`. Omitting `Reader()` or `Writer()` uses balanced profiles (`ReadBalanced()` / `WriteBalanced()`). Options can be set via `qwr.Options`, fluent builder methods, or both (builder methods override struct fields).

**Logging:** Internal diagnostics (recovered panics, slow event handlers, failed clean-ups) are logged with Go's `log/slog` using `slog.Default()`. Pass a custom logger with `.Logger(l)` or silence internal logs with `.Logger(slog.New(slog.DiscardHandler))`.

**Foreign / read-only databases:** When opening a database owned by another program, disable the writer and use `profile.ReadOnly()` so qwr does not run file-level initialisation (`journal_mode`, `page_size`, `auto_vacuum`):

```go
manager, err := qwr.New("/path/to/foreign.db").
    Param("mode", "ro").
    EnableWriter(false).
    Reader(profile.ReadOnly()).
    Open()
```

**Attached databases:** Attach at construction with `.Attach("analytics", "/path/to/analytics.db", profile.Attached())`, or at runtime with `manager.Attach(...)` followed by `manager.ResetReaderPool()` so existing reader connections pick up the schema. Always qualify tables with the alias (`SELECT * FROM analytics.events`).

**Custom drivers (`NewSQL`):** Pass existing `*sql.DB` handles to `qwr.NewSQL(reader, writer)`. Passing `nil` for either side disables that side; passing the same `*sql.DB` for both returns `ErrSharedConnection`. qwr takes ownership of the handles and closes them in `manager.Close()`, so do not close them separately. `Attach` and builder DSN methods (`Param`, `TxLock`, `Immutable`, `VFS`) are not supported with `NewSQL`.

## Choosing a Write Method

Always start with one of the **four queued write verbs** so writes serialise through the single worker. Only reach for `Write()` as a last-resort escape hatch:

| Method | Queued | Blocks | Result | Use When |
|--------|--------|--------|--------|----------|
| `Exec()` | Yes | Yes | Returned immediately | **Default synchronous write**: serialised, with immediate error feedback |
| `Async()` | Yes | No | Job ID only; failures via the queues | Fire-and-forget writes; inspect or auto-retry failures via the failure queues |
| `Submit()` | Yes | No | A typed `*AsyncResult[T]` handle | Non-blocking write where you want to `Wait()` on or `select` over `Done()` later |
| `Batch()` | Yes | No | Job ID only; failures via the queues | High-volume inserts where latency can be deferred and order/atomicity per row is not needed |
| `Write()` | **No** | Yes | Returned immediately | **Escape hatch only**: bypasses the worker queue; not ordered against queued writes |

```go
// Default synchronous write - serialised through the worker queue
result, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Exec()

// Async - returns job ID; execution failures go to the retry/dead-letter queues
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Async()

// Submit - returns a handle; wait on it (or select on Done()) for the outcome
handle := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Submit()
result, err := handle.Wait()

// Batch - collected and flushed by size or timeout (inlines identical INSERTs)
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Batch()

// Escape hatch ONLY - bypasses the worker queue (avoid in normal application paths)
result, err := manager.Query("CREATE TABLE IF NOT EXISTS t (a INTEGER)").Write()
```

Add `.Prepared()` before any terminal verb (`Query(...).Prepared().Exec()`) when the same SQL statement executes repeatedly, to reuse statements from the LRU statement cache.

`Async()` and `Batch()` return `ErrQueueTimeout` if the worker queue stays saturated for the whole `QueueSubmitTimeout` window; always check their returned error. `Submit()` has no error return, so the same timeout surfaces through its handle instead (`handle.Wait()` returns it).

Async failures are captured in two queues: retryable ones in the **retry queue** (optionally auto-retried via `RetryQueue(...)`) and terminal ones in the **dead-letter queue**. This is the universal backstop: even a `Submit()` failure lands in the queue *as well as* resolving the handle, so dropping the handle never loses the error. `Exec()` and `Write()` return their error to the caller directly, so their failures never enter either queue and are never auto-retried.

## Reading Data

Reads run concurrently on the reader pool and never enter the writer queue:

```go
// Multiple rows with automatic cleanup (preferred)
err := manager.Query("SELECT id, name FROM users WHERE active = ?", true).ReadClose(func(rows *sql.Rows) error {
    for rows.Next() {
        var u User
        if err := rows.Scan(&u.ID, &u.Name); err != nil {
            return err
        }
        users = append(users, u)
    }
    return rows.Err()
})

// Multiple rows - caller MUST close
rows, err := manager.Query("SELECT id, name FROM users WHERE active = ?", true).Read()
if err != nil {
    return err
}
defer func() {
    if err := rows.Close(); err != nil {
        log.Printf("close rows: %v", err)
    }
}()

// Single row
row, err := manager.Query("SELECT name FROM users WHERE id = ?", 1).ReadRow()
if err != nil {
    return err
}
if err := row.Scan(&name); err != nil {
    return err // may be sql.ErrNoRows
}
```

Prefer `ReadClose()` over `Read()` because it prevents forgotten `rows.Close()` calls and connection pool leaks. Always check `rows.Err()` after iterating.

## Transactions

**Declarative:** pre-built list of statements, no mid-transaction reads:

```go
tx := manager.Transaction().
    Add("INSERT INTO users (name) VALUES (?)", "Alice").
    Add("UPDATE counters SET n = n + 1 WHERE name = ?", "users")

// Default: through the worker queue
result, err := tx.Exec()
```

Use `AddPrepared()` instead of `Add()` for repeated SQL patterns within a transaction. `Submit()` is also supported on `Transaction`; avoid `Write()` unless bypassing the queue is intentional.

**Callback:** full `*sql.Tx` access for interleaved reads and writes:

```go
result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
    var maxPos int
    if err := tx.QueryRow("SELECT MAX(position) FROM items").Scan(&maxPos); err != nil {
        return nil, err
    }
    _, err := tx.Exec("INSERT INTO items (position) VALUES (?)", maxPos+1)
    return maxPos + 1, err
}).Exec()
if err != nil {
    return err
}
// Check err before type-asserting result.Value
pos := result.Value.(int)
```

qwr manages `BeginTx`/`Commit`/`Rollback`. Return a non-nil error from the callback to trigger rollback. Use `Exec()` (queued) by default; `Write()` is the direct escape hatch (`TransactionFunc` has no `Async()` or `Submit()`).

**Read-only:** a consistent snapshot across several reads, on the reader pool:

```go
err := manager.ReadTransaction(func(tx *sql.Tx) error {
    // every statement here sees one consistent snapshot
    var n int
    return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&n)
}).Run()
```

`ReadTransaction` runs on the reader pool, so it never queues and runs concurrently with writes. It has a single verb, `Run()` (reads are not jobs, so there is no `Exec`/`Async`/`Submit`), and returns `ErrReaderDisabled` when no reader pool exists.

## Common Mistakes

**1. Do not bypass the worker queue with `Write()`.**
`Write()` skips the single-worker actor completely and is not ordered against queued writes (`Exec`, `Async`, `Submit`, `Batch`). Reaching for `.Write()` in request handlers or services defeats the entire purpose of qwr. Default to `.Exec()` for synchronous writes and `.Async()` / `.Submit()` / `.Batch()` for non-blocking writes; reserve `.Write()` strictly for isolated direct calls (such as startup schema setup before concurrent traffic begins). The same applies to `Transaction().Exec()` and `TransactionFunc(...).Exec()`.

```go
// WRONG - bypasses the worker queue and races with queued writes
_, err := manager.Query("INSERT INTO events (kind) VALUES (?)", kind).Write()
_, err = manager.Transaction().Add("UPDATE accounts SET balance = balance - ? WHERE id = ?", amt, id).Write()

// CORRECT - serialised through the worker queue
_, err := manager.Query("INSERT INTO events (kind) VALUES (?)", kind).Exec()
_, err = manager.Transaction().Add("UPDATE accounts SET balance = balance - ? WHERE id = ?", amt, id).Exec()
```

**2. Do not reuse a `QueryBuilder` after execution.**
Every terminal method (`Exec`, `Write`, `Async`, `Submit`, `Batch`, `Read`, `ReadClose`, `ReadRow`) releases the builder back to an internal `sync.Pool`. Using it afterwards is undefined behaviour.

```go
// WRONG
q := manager.Query("INSERT INTO t (a) VALUES (?)", 1)
q.Exec()
q.Exec() // undefined - builder has been released

// CORRECT
if _, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Exec(); err != nil {
    return err
}
if _, err := manager.Query("INSERT INTO t (a) VALUES (?)", 2).Exec(); err != nil {
    return err
}
```

**3. Do not mix read and write verbs.**
Never run `SELECT` queries through `Exec()`/`Write()` (that wastes a writer-queue slot and returns `*QueryResult`, not rows), and never run `INSERT`/`UPDATE`/`DELETE` through `Read()`/`ReadRow()`/`ReadTransaction()` (the reader pool is for concurrent reads, and `ReadOnly()` / `ReadTransaction` enforce read-only execution).

**4. Do not attach `WithContext(ctx)` to every call out of habit.**
Contexts are deliberately opt-in in qwr. Passing an HTTP request's `r.Context()` onto a write opts that write into mid-flight cancellation (`sqlite3_interrupt`) if the client disconnects, leaving an ambiguous write outcome; leaving context off guarantees accepted queued writes run to completion. Also, `WithContext(ctx).Batch()` fails with `ErrBatchContextNotSupported` rather than silently ignoring the context.

**5. Do not issue manual `BEGIN`/`COMMIT`/`ROLLBACK` or startup `PRAGMA` statements.**
qwr manages transaction boundaries in `Transaction()`, `TransactionFunc()`, and `ReadTransaction()`, and automatically applies the profile's PRAGMAs (`journal_mode=WAL`, `busy_timeout`, `foreign_keys`, etc.) plus driver DSN defaults (`_time_format=sqlite`, `_dqs=false`, `_error_rc=true`, `_txlock=immediate`). Configure PRAGMAs via `profile` and DSN parameters via `Builder.TxLock`, `Immutable`, `VFS`, or `Param`.

**6. Do not pass bare `:memory:` to `New()` or `Attach()`.**
`Open()` immediately rejects private in-memory paths (such as `":memory:"` or `"file::memory:"` without `cache=shared`) with `ErrMemoryPath`, because each pooled connection would get its own isolated database. In tests, prefer a temporary file (`filepath.Join(t.TempDir(), "test.db")`) so WAL and pool behaviour match production; if you genuinely want an in-memory database, pass `"file::memory:?cache=shared"` (or a named shared URI such as `"file:test?mode=memory&cache=shared"`). `Attach` rejects bare `:memory:` with `ErrAttachMemoryPath` for the same reason.

**7. Do not pass `Writer(nil)` to disable the writer, and do not open foreign databases with `ReadBalanced()`.**
`Writer(nil)` leaves `EnableWriter` true and falls back to `WriteBalanced()`. To disable a pool, call `.EnableWriter(false)` or `.EnableReader(false)`. For a database qwr does not own, pair `.Param("mode", "ro").EnableWriter(false).Reader(profile.ReadOnly())`, because `ReadBalanced()` still runs file-level initialisation PRAGMAs.

**8. Do not block or run synchronous writes inside `Subscribe` event handlers.**
Event handlers execute synchronously on the emitting goroutine (which for write, batch, and queue events is the single writer worker). Doing slow I/O stalls all writes, and calling a synchronous write like `manager.Query(...).Exec()` inside a handler can deadlock the worker. Keep handlers fast or hand work off to a buffered channel.

**9. Always use parameterised queries.**
Never interpolate values into SQL strings.

```go
// WRONG
manager.Query(fmt.Sprintf("INSERT INTO t (name) VALUES ('%s')", name)).Exec()

// CORRECT
if _, err := manager.Query("INSERT INTO t (name) VALUES (?)", name).Exec(); err != nil {
    return err
}
```

**10. Know where errors go (`Exec`/`Write` vs `Async`/`Submit`/`Batch`).**
`Exec()` and `Write()` return errors directly and never enter the retry or dead-letter queues. `Async()` and `Batch()` only return submission errors (such as `ErrQueueTimeout`) at call time; execution failures land in the failure queues. `Submit()` surfaces both submission and execution errors through `handle.Wait()` while still recording execution failures in the queues.

```go
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Async()
if err != nil {
    // Submission failed - query was never queued
    return err
}
// Execution failures are checked separately: the retry backlog for retryable
// failures still pending, the dead-letter queue for terminal ones.
if jobErr, found := manager.RetryByID(jobID); found {
    // retryable failure awaiting or within retry
}
if jobErr, found := manager.ErrorByID(jobID); found {
    // terminal failure
}
```

**11. `Batch()` is best-effort and buffered, not atomic.**
Each statement in a flushed batch runs in its own implicit transaction: successes commit, and a failing statement isolates to itself rather than rolling back its batch-mates. Buffered rows are also invisible to reads until the batch flushes by `BatchSize` or `BatchTimeout`. If you need N statements to be all-or-nothing, use `Transaction()`; if a following read must see the write immediately, use `Exec()`. To drop the pending buffer before it flushes, call `manager.DiscardBatch()` (dropped queries surface as `ErrDiscarded` in the dead-letter queue).

**12. Watch zero-vs-negative settings in `Options` and `RetryQueueConfig`.**
Passing a partial `qwr.Options{BatchSize: 200}` preserves defaults for omitted fields (`StmtCacheMaxSize` defaults to `1000`, `MaxSubmitStallDuration` to `5m`, `CloseDeadline` to `30s`, `WarnQueueDepthPercent` to `75`, `CriticalQueueDepthPercent` to `95`, and leaving both `EnableReader` and `EnableWriter` false enables both). Watch out for setting only one of the two boolean flags in a struct literal (`qwr.Options{EnableReader: true}` leaves `EnableWriter: false`!). Use `-1` (not `0`) to disable statement caching, stall detection, or queue-depth warnings. Conversely, `RetryQueueConfig{MaxSize: 0}` disables retention and auto-retry even when `AutoRetry: true`.

**13. Small API signatures and lifecycle rules that trip up generated code.**
- `manager.Ping()` takes **no arguments** and returns `(writerErr, readerErr error)` (not `Ping(ctx) error`).
- A `*Builder` is single-use: calling `Open()` a second time returns `ErrBuilderConsumed`.
- `manager.Attach(...)` at runtime only attaches on new reader connections until you call `manager.ResetReaderPool()`.
- `manager.Close()` is the normal shutdown (drains the queue); do not call `manager.Abort()` in `defer` unless you intend to discard queued work.

## Contexts

Contexts are opt-in. Most applications don't need them:

```go
// Per-query context (opts this single call into cancellation and JobTimeout)
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
rows, err := manager.Query("SELECT ...").WithContext(ctx).Read()

// Manager-level context (applies to operations that supply no per-call context)
manager, err := qwr.New("db.sqlite").WithContext(ctx).Open()

// Opt into JobTimeout / TransactionTimeout without supplying a cancelling context
manager, err := qwr.New("db.sqlite").UseContexts(true).Open()
```

A context is the single lifecycle-control lever: supplying one (per-call or manager-level) opts a job into cancellation and the job type's timeout (`JobTimeout` for queries, `TransactionTimeout` for transactions). When cancelled, a context job is interrupted: if mid-statement the driver receives `sqlite3_interrupt`, and if still queued it returns `context.Canceled` immediately; either way the failure routes through the normal path. A job submitted with *no* context (and without `UseContexts`) cannot be cancelled and runs to completion.

A scheduled retry of a context job keeps its `JobTimeout` but detaches from the submitting context: the request that queued it is often gone by the time backoff fires, so a dead request context never burns the retry budget. Cancelling a manager-level context while work is still queued or executing emits `EventUncancellableWork` (once, with the remaining depth): work without a context continues rather than stopping. Cancelling your context never tears the engine down (that is `Close()` / `Abort()`) and never reaches qwr's internal goroutines.

`*AsyncResult` handles from `Submit()` are observation-only: there is no `Cancel()` method. To abort queued work, supply a context at submission; to drop the whole pending batch buffer, call `DiscardBatch()`.

## Profiles

Pick based on workload:

| Profile | Connections | Cache | Use Case |
|---------|-------------|-------|----------|
| `ReadLight()` | 5 | 30MB | Low traffic |
| `ReadBalanced()` | 10 | 75MB | General purpose (default reader) |
| `ReadHeavy()` | 25 | 150MB | High concurrency |
| `ReadOnly()` | 4 | 30MB | Foreign databases (no file-level PRAGMAs; pair with `EnableWriter(false)`) |
| `WriteLight()` | 1 | 50MB | Basic writes (4KB pages, incremental auto-vacuum) |
| `WriteBalanced()` | 1 | 100MB | Most applications (default writer; 8KB pages) |
| `WriteHeavy()` | 1 | 200MB | High volume (8KB pages, larger mmap & busy timeout) |
| `Attached()` | - | - | Per-schema PRAGMAs for `Attach()` (pool settings ignored) |

## Observing Events

Subscribe to events for logging or metrics. Keep handlers fast, as they run synchronously on the emitting goroutine:

```go
manager.SubscribeFiltered(func(e qwr.Event) {
    log.Printf("error: %v", e.Err)
}, qwr.ErrorEvents())
```

Available filters: `JobEvents()`, `ErrorEvents()`, `ReadEvents()`, `CacheEvents()`, `RetryEvents()`, `WriteEvents()`, `QueueEvents()`, `BatchEvents()`, `BackupEvents()`, `LifecycleEvents()`.

`QueueEvents()` covers writer-side backpressure: `EventQueueDepthWarn`, `EventQueueDepthCritical`, `EventQueueFull`, `EventQueueDrained` (each carries `Depth` and `Capacity`). They are state-edge events, fired once per crossing, not per submission.

To capture `EventManagerOpened`, use the builder's `Subscribe()` during construction (the pre-registration form of the runtime `Manager.Subscribe`):

```go
manager, err := qwr.New("db.sqlite").
    Subscribe(func(e qwr.Event) { /* ... */ }).
    Open()
```

## Backup and Maintenance

Backup and maintenance operations are fluent chains ending in a terminal verb, mirroring queries:

```go
// Backup: Async()/Submit() queue it for write-ordering; Write() runs it directly now.
handle := manager.Backup("/path/to/backup.db", backup.API).Submit()
_, err := handle.Wait()
err = manager.Backup("/path/to/backup.db", backup.Default).Write()

// Maintenance: queued-only (Exec/Async/Submit), no direct Write().
err = manager.Vacuum().Exec()
err = manager.Checkpoint(checkpoint.Truncate).Exec()
err = manager.IncrementalVacuum(1000).Exec()

// All accept a per-call context and an optional attached-schema name.
err = manager.Vacuum("analytics").WithContext(ctx).Exec()
```

## Shutdown

```go
defer func() {
    if err := manager.Close(); err != nil {
        log.Printf("close manager: %v", err)
    }
}()
```

`Close()` is drain-with-deadline: it flushes the pending batch one last time, queues the close-time WAL checkpoint (if configured via `Builder.Checkpoint`) through the worker so it orders after every pending write, and drains the worker queue; the checkpoint wait and the drain share the `CloseDeadline` bound (default 30s; jobs still queued when it expires, the checkpoint included, route to the dead-letter queue). It then stops the retry scheduler and closes all connections. It is idempotent. Two variants share the same one-shot machinery:

- `CloseContext(ctx)` bounds the drain wait by `ctx` instead of `CloseDeadline`.
- `Abort()` skips the drain: everything queued (and every pending retry) routes straight to the dead-letter queue.

A job already mid-statement always runs to completion under all three (never a partial write).

To wait for in-flight work before shutdown:

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := manager.WaitForIdle(ctx); err != nil {
    log.Printf("wait for idle: %v", err)
}
if err := manager.Close(); err != nil {
    log.Printf("close manager: %v", err)
}
```
