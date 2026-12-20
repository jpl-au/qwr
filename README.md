# qwr - Query Write Reader

A Go library for SQLite that serialises writes through a single worker while serving concurrent reads through a configurable connection pool. Contexts are opt-in, defaults are sensible, and configuration is available through an `Options` struct or fluent builder methods.

## Install

```bash
go get github.com/jpl-au/qwr
```

Requires Go 1.26 or later. Uses `modernc.org/sqlite` (pure Go, no CGO) by default, or bring your own driver with `NewSQL()`.

## Quick Start

```go
package main

import (
    "database/sql"
    "log"

    "github.com/jpl-au/qwr"
    "github.com/jpl-au/qwr/profile"
)

func main() {
    manager, err := qwr.New("app.db").
        Reader(profile.ReadBalanced()).
        Writer(profile.WriteBalanced()).
        Open()
    if err != nil {
        log.Fatal(err)
    }
    defer func() {
        if err := manager.Close(); err != nil {
            log.Printf("close manager: %v", err)
        }
    }()

    // Queued synchronous write
    if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
        log.Fatal(err)
    }

    // Fire-and-forget async write
    if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Async(); err != nil {
        log.Fatal(err)
    }

    // Concurrent read with automatic row cleanup
    err = manager.Query("SELECT name FROM users ORDER BY id").ReadClose(func(rows *sql.Rows) error {
        for rows.Next() {
            var name string
            if err := rows.Scan(&name); err != nil {
                return err
            }
            log.Println(name)
        }
        return rows.Err()
    })
    if err != nil {
        log.Fatal(err)
    }
}
```

## Write and Read Operations

| Method | Queued | Blocks | Notes |
|--------|--------|--------|-------|
| `Exec()` | Yes | Yes | Serialised write with immediate error return (default synchronous write) |
| `Async()` | Yes | No | Returns `(JobID, error)` for enqueue; execution failures go to the failure queues |
| `Submit()` | Yes | No | Returns `*AsyncResult[T]` (`Wait()`, `Done()`) for observing one job |
| `Batch()` | Yes | No | Best-effort, unordered grouping flushed by size/timeout; inlines identical `INSERT`s by default |
| `Write()` | No | Yes | Direct escape hatch on the writer connection (not ordered against queued writes) |

### Submit and Batch

`Submit()` queues a write and returns an observation-only `*AsyncResult[T]` handle. A failed `Submit()` job both resolves the handle and lands in the failure queue, so dropping the handle never loses the error.

```go
handle := manager.Query("INSERT INTO users (name) VALUES (?)", "Bob").Submit()
result, err := handle.Wait() // blocks until resolved

// Or poll without blocking:
select {
case <-handle.Done():
    result, err := handle.Wait()
default:
}
```

`Batch()` buffers queries and flushes at `BatchSize` or `BatchTimeout`. Flushes are best-effort and unordered: each statement runs in its own implicit transaction, and identically-structured `INSERT`s are combined into a single multi-row `INSERT` (`Inline: qwr.InlineOn`, set `qwr.InlineOff` to disable). If an inlined group hits a terminal error, qwr falls back to submitting each statement individually so only the failing row is dead-lettered.

```go
if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Charlie").Batch(); err != nil {
    return err
}
if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Diana").Batch(); err != nil {
    return err
}

// Drop buffered queries before flush; each surfaces as ErrDiscarded in the dead-letter queue
dropped := manager.DiscardBatch()
```

### Transactions

Use `Transaction()` for a pre-built list of atomic statements (`AddPrepared()` for repeated SQL statements), and `TransactionFunc()` when you need interleaved reads and writes on `*sql.Tx`. qwr manages begin, commit, and rollback.

```go
// Declarative transaction (queued)
result, err := manager.Transaction().
    Add("INSERT INTO users (name) VALUES (?)", "Eve").
    Add("UPDATE counters SET n = n + 1 WHERE name = ?", "users").
    Exec() // Submit() and direct Write() are also available

// Callback transaction (queued; direct Write() is also available)
fnResult, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
    var maxPos int
    if err := tx.QueryRow("SELECT MAX(position) FROM items").Scan(&maxPos); err != nil {
        return nil, err
    }
    _, err := tx.Exec("INSERT INTO items (position) VALUES (?)", maxPos+1)
    return maxPos + 1, err
}).Exec()
```

### Reads and Read Transactions

Reads run concurrently on the reader pool via `ReadClose()` (preferred), `Read()` (caller must close `rows`), `ReadRow()`, and `ReadTransaction()` for a consistent multi-statement snapshot. Add `.Prepared()` to any query to use the LRU statement cache (`StmtCacheMaxSize`, default `1000`; negative disables).

```go
// Single row
row, err := manager.Query("SELECT name FROM users WHERE id = ?", 1).Prepared().ReadRow()
if err != nil {
    return err
}
var name string
if err := row.Scan(&name); err != nil {
    return err
}

// Consistent snapshot across multiple reads
err = manager.ReadTransaction(func(tx *sql.Tx) error {
    var users, orders int
    if err := tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&users); err != nil {
        return err
    }
    return tx.QueryRow("SELECT COUNT(*) FROM orders").Scan(&orders)
}).Run()
```

## Contexts (Opt-In)

Contexts are deliberately opt-in, not opt-out. Without a context, an accepted write runs on the default path: it cannot be cancelled, ignores `JobTimeout`/`TransactionTimeout`, and always runs to completion. Supply a per-call `.WithContext(ctx)` or manager-level `New(...).WithContext(ctx)` to opt into cancellation (`sqlite3_interrupt`) and timeouts, or `UseContexts(true)` to apply timeouts without a cancelling context.

Retries of a context job keep `JobTimeout` but detach from the submitting request's context so a finished request never burns the retry budget. Cancelling a manager-level context while work without a context remains emits `EventUncancellableWork` once. `Batch()` always runs without a context and rejects a per-call `WithContext` with `ErrBatchContextNotSupported`.

## Configuration Options

Pass an `Options` struct to `New()` / `NewSQL()`, chain fluent builder methods of the same name, or mix both (builder methods override struct fields). Every option has a sensible default:

| Option | Default | Notes |
|--------|---------|-------|
| `WorkerQueueDepth` | `1000` | Serialised write queue buffer size |
| `EnableReader` | `true` | Create the concurrent reader pool |
| `EnableWriter` | `true` | Create the writer connection and worker |
| `BatchSize` | `200` | Queries collected before an automatic batch flush |
| `BatchTimeout` | `1s` | Maximum wait before flushing a partial batch |
| `Inline` | `InlineOn` | Combine identical `INSERT`s within a batch (`InlineOff` disables) |
| `UseContexts` | `false` | Apply timeouts on calls with no explicit context |
| `StmtCacheMaxSize` | `1000` | LRU prepared statement cache cap (negative disables) |
| `UsePreparedStatements` | `false` | Cache prepared statements for all queries by default |
| `JobTimeout` | `30s` | Individual query timeout when a context is active |
| `TransactionTimeout` | `30s` | Full transaction timeout when a context is active |
| `QueueSubmitTimeout` | `10s` | Maximum wait for queue space before `ErrQueueTimeout` |
| `MaxSubmitStallDuration` | `5m` | Cap on re-arming a stalled retry submission (negative disables) |
| `WarnQueueDepthPercent` | `75` | Queue fill percentage for `EventQueueDepthWarn` (negative disables) |
| `CriticalQueueDepthPercent` | `95` | Queue fill percentage for `EventQueueDepthCritical` (negative disables) |
| `CloseDeadline` | `30s` | Drain deadline for `Close()` (negative waits indefinitely) |
| `Logger` | `nil` | `*slog.Logger` for internal diagnostics (`nil` uses `slog.Default()`) |

## Profiles and Foreign Databases

Profiles in `github.com/jpl-au/qwr/profile` configure connection pools and SQLite PRAGMAs. Use `profile.New()` to build a custom profile, or choose a preset:

| Profile | Connections | Cache | Notes |
|---------|-------------|-------|-------|
| `ReadLight()` | 5 | 30MB | Low traffic |
| `ReadBalanced()` | 10 | 75MB | Default reader |
| `ReadHeavy()` | 25 | 150MB | High read concurrency |
| `ReadOnly()` | 4 | 30MB | Foreign databases; sets no file-level PRAGMAs, enables `query_only` |
| `WriteLight()` | 1 | 50MB | 4KB pages, incremental auto-vacuum |
| `WriteBalanced()` | 1 | 100MB | Default writer; 8KB pages |
| `WriteHeavy()` | 1 | 200MB | 8KB pages, larger mmap and busy timeout |
| `Attached()` | - | - | Per-schema PRAGMAs for `Attach()` (pool settings ignored) |

### Databases qwr Does Not Own

Because `page_size`, `auto_vacuum`, and `journal_mode` apply to the file rather than a single connection, qwr runs them before opening its pools. Every other read profile requests WAL mode, so opening another application's database with `ReadBalanced()` rewrites its journal mode or fails if the file is read-only.

Use `profile.ReadOnly()` with `Param("mode", "ro")` and `EnableWriter(false)` to leave the file untouched (and add `Immutable(true)` for static snapshots where SQLite can skip all locking):

```go
manager, err := qwr.New("/path/to/foreign.db").
    Param("mode", "ro").
    EnableWriter(false).
    Reader(profile.ReadOnly()).
    Open()
```

## DSN Parameters

qwr sets four driver DSN parameters on every connection string it builds (reader, writer, and file initialisation):

| Parameter | Default | Why |
|-----------|---------|-----|
| `_time_format` | `sqlite` | Stores timestamps SQLite's `date()` functions and `CURRENT_TIMESTAMP` comparisons can parse, instead of Go's `String()` format |
| `_dqs` | `false` | Rejects unresolved double-quoted identifiers as parse errors instead of silently treating them as string literals |
| `_error_rc` | `true` | Drops mismatched legacy `errmsg` text on synthesised errors, improving error messages and `ClassifyError` matching |
| `_txlock` | `immediate` | Acquires the write lock at `BEGIN` on write transactions so read-then-write transactions wait on `busy_timeout` instead of failing with `SQLITE_BUSY_SNAPSHOT` (read-only transactions are unaffected) |

Override these or add parameters with `TxLock()`, `Immutable()`, `VFS()`, `Param()`, or a `file:` URI query string. A key in a `file:` URI overrides a qwr default; setting the same key in both the URI and a builder method returns `ErrDSNParamConflict`.

## Attached Databases

Attach additional SQLite files at build time (with an optional `profile.Attached()` for per-schema PRAGMAs) or at runtime. Always qualify table names with the schema alias (`analytics.events`).

```go
// Build-time attach
manager, err := qwr.New("main.db").
    Attach("analytics", "analytics.db", profile.Attached().
        WithJournalMode(profile.JournalWal).
        WithCacheSize(-30720)).
    Open()

// Runtime attach (writer sees it immediately; call ResetReaderPool for immediate reader visibility)
if err := manager.Attach("logs", "logs.db"); err != nil {
    return err
}
if err := manager.ResetReaderPool(); err != nil {
    return err
}

// Cross-database query and per-schema maintenance
rows, err := manager.Query("SELECT u.name, e.action FROM users u JOIN analytics.events e ON u.id = e.user_id").Read()
err = manager.Checkpoint(checkpoint.Full, "analytics").Exec()
err = manager.Vacuum("analytics").Exec()
```

Reserved aliases (`main`, `temp`) and bare `:memory:` paths are rejected; relative paths resolve against a file-backed main database. `Attach()` is not supported with `NewSQL()`.

## Failure Queues and Retry

Only async writes (`Async`, `Submit`, `Batch`) enter the failure queues; `Exec()` and `Write()` return errors directly to the caller. Failed async jobs are classified by error category:

| Category | Examples | Retry Strategy |
|----------|----------|----------------|
| Lock | Database busy, locked | Exponential backoff with jitter |
| Connection | File I/O errors | Linear backoff with jitter |
| Resource | Disk full, out of memory | Linear backoff with jitter |
| Constraint | Unique, foreign key, NOT NULL | No retry (dead-letter queue) |
| Schema | Missing table/column, syntax | No retry (dead-letter queue) |
| Timeout / Canceled | Deadline exceeded, caller cancel | No retry (ambiguous outcome) |
| Permission / Internal / Unknown | Read-only, qwr errors, other | No retry (dead-letter queue) |

Both the retry backlog and the dead-letter queue default to in-memory, bounded at 1,000 entries, with auto-retry off. Configure them on the builder:

```go
manager, err := qwr.New("app.db").
    RetryQueue(qwr.RetryQueueConfig{
        MaxSize:    1000,             // 0 disables retention and auto-retry
        AutoRetry:  true,             // resubmit retryable failures with backoff
        MaxRetries: 3,                // default 3
        BaseDelay:  30 * time.Second, // default 30s
        DBPath:     "retry.db",       // optional write-only SQLite audit log
    }).
    ErrorQueue(qwr.QueueConfig{
        MaxSize: 5000,        // 0 disables the dead-letter queue
        DBPath:  "errors.db", // optional write-only SQLite audit log
    }).
    Open()
```

Because automatic retries are at-least-once, prefer idempotent SQL (`INSERT OR IGNORE`, UPSERT, or unique constraints) when `AutoRetry` is enabled.

### Queue Overflow and Audit Logs

When a queue reaches `MaxSize`, the oldest entry is evicted to make room. If `DBPath` is set, evicted entries and any entries remaining at shutdown are appended to that SQLite audit log (qwr never reads it back). Entries evicted from the retry backlog also move to the dead-letter queue so a pending retry is never silently lost.

### Inspecting and Replaying Failures

```go
status, err := manager.JobStatus(jobID) // JobStatusRetrying, JobStatusFailed, or JobStatusUnknown

for _, jobErr := range manager.Errors() {
    for _, s := range jobErr.Statements {
        log.Printf("dead-letter %s: %s (category=%s, age=%s): %v",
            jobErr.JobID, s.SQL, jobErr.Category, jobErr.Age(), jobErr.Err)
    }
}

for _, jobErr := range manager.Retryable() {
    log.Printf("retrying %s: next=%s strategy=%s",
        jobErr.JobID, jobErr.NextRetry().Format(time.RFC3339), jobErr.Strategy())
}

// Manually replay a job from the retry backlog
if err := manager.RetryJob(jobID); err != nil {
    log.Printf("retry failed: %v", err)
}
```

`ErrorByID()`, `RetryByID()`, `RemoveError()`, `ClearErrors()`, and `ClearRetryable()` are also available.

## Observing Events

Subscribe to structured events for logging, metrics, or backpressure alerts. Handlers run synchronously on the emitting goroutine (the single writer worker for write, batch, and queue events), so keep them fast and never perform blocking I/O or synchronous writes inside a handler.

```go
// Capture EventManagerOpened with Builder.Subscribe()
manager, err := qwr.New("app.db").
    Subscribe(func(e qwr.Event) {
        log.Printf("event %s", e.Type)
    }).
    Open()

// Subscribe at runtime with built-in filters
subID := manager.SubscribeFiltered(func(e qwr.Event) {
    log.Printf("queue pressure: %d/%d", e.Depth, e.Capacity)
}, qwr.QueueEvents())
defer manager.Unsubscribe(subID)
```

Available filters: `JobEvents()`, `ErrorEvents()`, `ReadEvents()`, `CacheEvents()`, `RetryEvents()`, `WriteEvents()`, `QueueEvents()`, `BatchEvents()`, `BackupEvents()`, and `LifecycleEvents()`. `QueueEvents()` fires once per threshold crossing (`EventQueueDepthWarn`, `EventQueueDepthCritical`, `EventQueueFull`, `EventQueueDrained`).

## Shutdown, Maintenance, and Backups

`Close()` is idempotent: it flushes any pending batch, runs any close-time WAL checkpoint configured via `Builder.Checkpoint()`, and drains the queue up to `CloseDeadline` (default 30s). Jobs still queued when the deadline expires route to the dead-letter queue; a job already mid-statement always runs to completion. Use `CloseContext(ctx)` to override the drain bound, `Abort()` to skip the drain, and `WaitForIdle(ctx)` to wait for in-flight work before closing.

```go
// Configure automatic WAL checkpoint on close (None, Passive, Full, Restart, Truncate)
manager, err := qwr.New("app.db").
    Checkpoint(checkpoint.Truncate).
    Open()

// Wait for queue to drain before shutdown
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := manager.WaitForIdle(ctx); err != nil {
    log.Printf("wait for idle: %v", err)
}
if err := manager.Close(); err != nil {
    log.Printf("close: %v", err)
}
```

Maintenance operations are queued (`Exec()`, `Async()`, `Submit()`), while backups support direct `Write()` or queued `Async()`/`Submit()`:

```go
err = manager.Vacuum().Exec()
err = manager.IncrementalVacuum(1000).Exec()
err = manager.Checkpoint(checkpoint.Passive).Exec()

// Online backup (backup.Default tries SQLite's online API, falling back to VACUUM INTO)
err = manager.Backup("/path/to/backup.db", backup.Default).Write()
handle := manager.Backup("/path/to/backup.db", backup.API).Submit()
_, err = handle.Wait()

manager.ResetCaches()
writerErr, readerErr := manager.Ping()
```

## In-Memory Databases for Tests

Bare `:memory:` paths are rejected by `Open()` with `ErrMemoryPath` because each pooled connection would receive its own isolated database. In tests, use a temporary file (`filepath.Join(t.TempDir(), "test.db")`) to exercise WAL mode and real pool behaviour, or use a shared-cache URI for an in-memory database:

```go
manager, err := qwr.New("file::memory:?cache=shared").Open()
```

## Custom SQLite Drivers

Pass already-opened `*sql.DB` handles to `NewSQL(reader, writer)` to use another SQLite driver (such as `github.com/mattn/go-sqlite3`). Passing `nil` disables that side; passing the same `*sql.DB` for both returns `ErrSharedConnection`. qwr takes ownership of the handles and closes them in `Close()`. `Attach()` and the builder DSN methods (`TxLock`, `Immutable`, `VFS`, `Param`) are not supported with `NewSQL()`.

## Further Reading

qwr was inspired by practical SQLite-in-production writing:

- [Consider SQLite](https://blog.wesleyac.com/posts/consider-sqlite) by Wesley Aptekar-Cassels
- [Scaling SQLite to 4M QPS on a Single Server](https://use.expensify.com/blog/scaling-sqlite-to-4m-qps-on-a-single-server) by Expensify Engineering
- [Your Database is Your Prison - Here's How Expensify Broke Free](https://review.firstround.com/your-database-is-your-prison-heres-how-expensify-broke-free/) by First Round Review
- [How (and Why) to Run SQLite in Production](https://fractaledmind.github.io/2023/12/23/rubyconftw/) by Stephen Margheim
- [Gotchas with SQLite in Production](https://blog.pecar.me/sqlite-prod) by Anže Pečar
