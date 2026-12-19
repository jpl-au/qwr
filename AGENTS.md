# AGENTS.md

Instructions for AI coding agents generating application code that uses `github.com/jpl-au/qwr`.

## What qwr Is

qwr is a Go library for SQLite that serialises writes through a single worker and provides concurrent reads. It manages separate reader and writer connections with configurable profiles.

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
defer manager.Close()
```

Always `defer manager.Close()`. Close is idempotent and safe to call multiple times.

Omitting `Options` uses `qwr.DefaultOptions`. Omitting `Reader()` or `Writer()` uses balanced profiles.

## Choosing a Write Method

There are five write methods. Pick the right one:

| Method | Queued | Blocks | Result | Use When |
|--------|--------|--------|--------|----------|
| `Write()` | No | Yes | Returned immediately | You need the result now and don't need serialisation |
| `Exec()` | Yes | Yes | Returned immediately | You need serialised writes with error feedback |
| `Async()` | Yes | No | Job ID only; failures via the queues | Fire-and-forget; check the failure queues later |
| `Submit()` | Yes | No | A typed `*AsyncResult[T]` handle | You want to wait on (or `select` over) one specific job's outcome later |
| `Batch()` | Yes | No | Job ID only; failures via the queues | High-volume inserts where latency can be deferred |

```go
// Direct write - bypasses queue, immediate result
result, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Write()

// Queued synchronous - serialised, blocks until done
result, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Exec()

// Async - returns job ID, failures go to the retry/dead-letter queues
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Async()

// Submit - returns a handle; wait on it (or poll via Done()) for the outcome
handle := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Submit()
result, err := handle.Wait() // blocks until resolved

// Batch - collected and flushed by size or timeout
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Batch()
```

`Async()` and `Batch()` return `ErrQueueTimeout` if the worker queue stays saturated for the whole `QueueSubmitTimeout` window; always check their returned error. `Submit()` has no error return, so the same timeout surfaces through its handle instead (`handle.Wait()` returns it).

Async failures are captured in two queues: retriable ones in the **retry queue** (optionally auto-retried via `RetryQueue(...)`) and terminal ones in the **dead-letter queue**. This is the universal backstop: even a `Submit()` failure lands in the queue *as well as* resolving the handle, so dropping the handle never loses the error. `Exec()` and `Write()` return their error to the caller directly, so their failures never enter either queue and are never auto-retried.

## Reading Data

```go
// Multiple rows - caller MUST close
rows, err := manager.Query("SELECT id, name FROM users WHERE active = ?", true).Read()
if err != nil {
    return err
}
defer rows.Close()

// Multiple rows with automatic cleanup (preferred)
err := manager.Query("SELECT id, name FROM users").ReadClose(func(rows *sql.Rows) error {
    for rows.Next() {
        var u User
        if err := rows.Scan(&u.ID, &u.Name); err != nil {
            return err
        }
        users = append(users, u)
    }
    return nil
})

// Single row
row, err := manager.Query("SELECT name FROM users WHERE id = ?", 1).ReadRow()
if err != nil {
    return err
}
if err := row.Scan(&name); err != nil {
    return err // may be sql.ErrNoRows
}
```

Prefer `ReadClose()` over `Read()` - it prevents forgotten `rows.Close()` calls.

## Transactions

**Declarative** - pre-built list of statements, no mid-transaction reads:

```go
tx := manager.Transaction().
    Add("INSERT INTO users (name) VALUES (?)", "Alice").
    Add("UPDATE counters SET n = n + 1 WHERE name = ?", "users")

// Direct execution
result, err := tx.Write()

// Through the worker queue
result, err := tx.Exec()
```

Use `AddPrepared()` instead of `Add()` for repeated SQL patterns within a transaction.

**Callback** - full `*sql.Tx` access for interleaved reads and writes:

```go
result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
    var maxPos int
    if err := tx.QueryRow("SELECT MAX(position) FROM items").Scan(&maxPos); err != nil {
        return nil, err
    }
    _, err := tx.Exec("INSERT INTO items (position) VALUES (?)", maxPos+1)
    return maxPos + 1, err
}).Exec()

// result.Value holds the returned value (type assert as needed)
pos := result.Value.(int)
```

qwr manages `BeginTx`/`Commit`/`Rollback`. Return a non-nil error from the callback to trigger rollback. Both `Exec()` (queued) and `Write()` (direct) are supported.

**Read-only** - a consistent snapshot across several reads, on the reader pool:

```go
err := manager.ReadTransaction(func(tx *sql.Tx) error {
    // every statement here sees one consistent snapshot
    var n int
    return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&n)
}).Run()
```

`ReadTransaction` runs on the reader pool, so it never queues and runs concurrently with writes. It has a single verb, `Run()` (reads are not jobs, so there is no `Exec`/`Async`/`Submit`), and returns `ErrReaderDisabled` when no reader pool exists.

## Common Mistakes

**Do not reuse a QueryBuilder after execution.** Every terminal method (`Write`, `Exec`, `Async`, `Submit`, `Batch`, `Read`, `ReadClose`, `ReadRow`) releases the builder back to an internal pool. Using it afterwards is undefined behaviour.

```go
// WRONG
q := manager.Query("INSERT INTO t (a) VALUES (?)", 1)
q.Write()
q.Write() // undefined - builder has been released

// CORRECT
manager.Query("INSERT INTO t (a) VALUES (?)", 1).Write()
manager.Query("INSERT INTO t (a) VALUES (?)", 2).Write()
```

**Always use parameterised queries.** Never interpolate values into SQL strings.

```go
// WRONG
manager.Query(fmt.Sprintf("INSERT INTO t (name) VALUES ('%s')", name)).Write()

// CORRECT
manager.Query("INSERT INTO t (name) VALUES (?)", name).Write()
```

**Async errors are not returned at call time.** `Async()` only returns submission errors (e.g. queue full). Execution failures land in the failure queues:

```go
jobID, err := manager.Query("INSERT INTO t (a) VALUES (?)", 1).Async()
if err != nil {
    // Submission failed - query was never queued
    return err
}
// Execution failures are checked separately: the retry backlog for retriable
// failures still pending, the dead-letter queue for terminal ones.
if jobErr, found := manager.RetryByID(jobID); found {
    // retriable failure awaiting or within retry
}
if jobErr, found := manager.ErrorByID(jobID); found {
    // terminal failure
}
```

**Batch refuses per-query contexts.** `WithContext(ctx).Batch()` returns `ErrBatchContextNotSupported` rather than silently ignoring the context. The auto-batcher runs flushes on the bare path with its own private lifecycle context (cancelled only at shutdown), so cancelling your context never interrupts a batch flush mid-write. (The manager-wide `UseContexts` option does not trigger this refusal; batch simply runs bare under it.)

**Batching is best-effort, not atomic.** Each statement in a flushed batch runs in its own implicit transaction: successes commit, and a failing statement isolates to itself rather than rolling back its batch-mates. If you need N statements to be all-or-nothing, use `Transaction()` (you chose the group, so it is the unit), not `Batch()` (the library chose the grouping by size/time). To drop the pending buffer before it flushes, call `manager.DiscardBatch()`; each dropped query surfaces as `ErrDiscarded` in the dead-letter queue.

## Contexts

Contexts are opt-in. Most applications don't need them:

```go
// Per-query context
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
rows, err := manager.Query("SELECT ...").WithContext(ctx).Read()

// Manager-level context (applies to all operations by default)
manager, err := qwr.New("db.sqlite").WithContext(ctx).Open()
```

A context is the single lifecycle-control lever: supplying one (per-call or manager-level) opts a job into cancellation. When you cancel it, a ctx-tier job is interrupted - if it is mid-statement the driver receives the cancellation (`sqlite3_interrupt`), and if it is still queued it runs and returns `context.Canceled` at once; either way the failure routes through the normal path. A job submitted with *no* context cannot be cancelled and runs to completion. A scheduled retry of a ctx-tier job keeps its `JobTimeout` but detaches from the submitting context: the request that queued it is often gone by the time the backoff fires, so a dead context never burns the retry budget. Cancelling a manager-level context while work is still queued or executing emits `EventUncancellableWork` (once, with the remaining depth): that work continues rather than stopping. Cancelling your context never tears the engine down (that is `Close()` / `Abort()`) and never reaches qwr's internal goroutines.

`*AsyncResult` handles from `Submit()` are observation-only: there is no `Cancel()` method. To abort queued work, supply a context at submission; to drop the whole pending batch buffer, call `DiscardBatch()`.

## Profiles

Pick based on workload:

| Profile | Connections | Cache | Use Case |
|---------|-------------|-------|----------|
| `ReadLight()` | 5 | 30MB | Low traffic |
| `ReadBalanced()` | 10 | 75MB | General purpose |
| `ReadHeavy()` | 25 | 150MB | High concurrency |
| `WriteLight()` | 1 | 50MB | Basic writes |
| `WriteBalanced()` | 1 | 100MB | Most applications |
| `WriteHeavy()` | 1 | 200MB | High volume |

## Observing Events

Subscribe to events for logging or metrics. Keep handlers fast - they run synchronously on the worker goroutine.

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

Backup and the maintenance operations are fluent chains ending in a terminal verb, mirroring queries:

```go
// Backup: Write() runs it now (direct); Async()/Submit() queue it for write-ordering.
err := manager.Backup("/path/to/backup.db", backup.Default).Write()
handle := manager.Backup("/path/to/backup.db", backup.API).Submit()

// Maintenance: queued-only (Exec/Async/Submit), no direct Write().
err := manager.Vacuum().Exec()
err = manager.Checkpoint(checkpoint.Truncate).Exec()
err = manager.IncrementalVacuum(1000).Exec()

// All accept a per-call context and an optional attached-schema name.
err = manager.Vacuum("analytics").WithContext(ctx).Exec()
```

## Shutdown

```go
defer manager.Close()
```

`Close()` is drain-with-deadline: it flushes the pending batch one last time, queues the close-time WAL checkpoint (if configured) through the worker so it orders after every pending write, and drains the worker queue; the checkpoint wait and the drain share the `CloseDeadline` bound (default 30s; jobs still queued when it expires, the checkpoint included, route to the dead-letter queue). It then stops the retry scheduler and closes all connections. It is idempotent. Two variants share the same one-shot machinery:

- `CloseContext(ctx)` bounds the drain wait by `ctx` instead of `CloseDeadline`.
- `Abort()` skips the drain: everything queued (and every pending retry) routes straight to the dead-letter queue.

A job already mid-statement always runs to completion under all three (never a partial write).

To wait for in-flight work before shutdown:

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
manager.WaitForIdle(ctx)
manager.Close()
```
