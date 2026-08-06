package qwr

import (
	"context"
	"database/sql"
	"sync"
	"time"
)

// QueryBuilder object pool to reduce allocations
var queryBuilderPool = sync.Pool{
	New: func() any {
		return &QueryBuilder{
			query: Query{
				Args: make([]any, 0, 6), // Pre-allocate some capacity
			},
		}
	},
}

// getQueryBuilder gets a pre-allocated QueryBuilder object from pool
func getQueryBuilder() *QueryBuilder {
	qb, ok := queryBuilderPool.Get().(*QueryBuilder)
	if !ok {
		panic("qwr: pool corruption detected - object in queryBuilderPool is not a *QueryBuilder")
	}
	return qb
}

// releaseQueryBuilder returns a QueryBuilder to the pool after cleaning it.
// A nil manager marks an already-released builder: releasing twice would put
// the builder in the pool twice and hand the same instance to two live
// queries, so the second release is a no-op.
func releaseQueryBuilder(qb *QueryBuilder) {
	if qb == nil || qb.manager == nil {
		return
	}

	// Reset QueryBuilder fields
	qb.manager = nil
	qb.ctx = nil
	qb.useContexts = false

	// Reset embedded Query fields
	qb.query.SQL = ""
	for i := range qb.query.Args {
		qb.query.Args[i] = nil
	}
	qb.query.Args = qb.query.Args[:0]
	qb.query.id = ""
	qb.query.prepared = false
	qb.query.async = false
	qb.query.retries = 0
	qb.query.inlined = nil

	queryBuilderPool.Put(qb)
}

// QueryBuilder provides a fluent API for building and executing queries
type QueryBuilder struct {
	manager     *Manager
	query       Query
	ctx         context.Context
	useContexts bool // Tracks whether to use contexts for this query
}

// WithContext adds a context to the query and enables context usage for this specific query.
// The context will be used for timeouts, cancellation, and deadlines during query execution.
// Note: Batch operations ignore query-level contexts and use the manager's internal context.
func (qb *QueryBuilder) WithContext(ctx context.Context) *QueryBuilder {
	qb.ctx = ctx
	qb.useContexts = true
	return qb
}

// Prepared marks the query to use a prepared statement for execution.
// Prepared statements are cached and reused, reducing parsing overhead for repeated queries.
// Most beneficial for queries executed multiple times with different parameters.
func (qb *QueryBuilder) Prepared() *QueryBuilder {
	qb.query.prepared = true
	return qb
}

// GenID assigns a unique job ID to this query now, before it is executed, and
// returns the builder for chaining. Pair it with ID to learn the ID a job will
// run under ahead of submission, which is useful for Submit (whose handle does
// not carry the ID) or to log/correlate a job before it enters the failure
// queues:
//
//	qb := manager.Query("INSERT ...", args...).GenID()
//	id := qb.ID() // the ID the job will run under
//	qb.Submit()   // ... and can later be found via ErrorByID(id) / RetryByID(id)
//
// A terminal verb keeps an ID already fixed here; without GenID it assigns one
// automatically at execution time.
func (qb *QueryBuilder) GenID() *QueryBuilder {
	qb.query.id = nextJobID()
	return qb
}

// ID returns the job ID assigned to this query, or "" if none has been fixed
// yet (call GenID first, or read it from the terminal verb's result/return
// value).
func (qb *QueryBuilder) ID() JobID {
	return qb.query.id
}

// ensureID assigns a job ID unless the caller already fixed one via GenID, so a
// pre-generated ID survives to the job that actually runs.
func (qb *QueryBuilder) ensureID() {
	if qb.query.id == "" {
		qb.query.id = nextJobID()
	}
}

// Write is the explicit escape hatch from the serialisation queue: it runs the
// query directly on the writer connection instead of handing it to the worker.
// Because it does not pass through the queue, its execution is NOT ordered
// relative to queued writes (Exec, Async, Batch); a Write can commit before
// work already waiting in the queue. It still shares the single writer
// connection, so it may block while the worker finishes an in-flight job.
// Use it when you want the result now and deliberately do not need serialisation.
// Returns a QueryResult containing SQL result, error, duration, and query ID.
func (qb *QueryBuilder) Write() (*QueryResult, error) {
	if err := qb.validate(); err != nil {
		releaseQueryBuilder(qb)
		return nil, err
	}

	if qb.manager.writer == nil {
		releaseQueryBuilder(qb)
		return nil, ErrWriterDisabled
	}

	qb.ensureID()
	start := time.Now()
	result := &QueryResult{id: qb.query.id}
	ctx := qb.effectiveCtx()

	// Handle prepared statement execution
	if qb.query.prepared && qb.manager.writeStmtCache != nil {
		lease, cacheErr := qb.manager.writeStmtCache.Get(qb.manager.writer, qb.query.SQL)
		if cacheErr != nil {
			result.err = cacheErr
		} else {
			// Deferred so a driver panic cannot skip the release and pin the
			// cached statement forever.
			defer lease.Release()
			if ctx != nil {
				result.SQLResult, result.err = lease.Stmt().ExecContext(ctx, qb.query.Args...)
			} else {
				result.SQLResult, result.err = lease.Stmt().Exec(qb.query.Args...)
			}
		}
	} else {
		if ctx != nil {
			result.SQLResult, result.err = qb.manager.writer.ExecContext(ctx, qb.query.SQL, qb.query.Args...)
		} else {
			result.SQLResult, result.err = qb.manager.writer.Exec(qb.query.SQL, qb.query.Args...)
		}
	}

	result.duration = time.Since(start)

	if result.err != nil {
		qb.manager.events.Emit(Event{
			Type:     EventDirectWriteFailed,
			JobID:    qb.query.id,
			SQL:      qb.query.SQL,
			ExecTime: result.duration,
			Err:      result.err,
		})
	} else {
		qb.manager.events.Emit(Event{
			Type:     EventDirectWriteCompleted,
			JobID:    qb.query.id,
			SQL:      qb.query.SQL,
			ExecTime: result.duration,
			Result:   result.SQLResult,
		})
	}

	releaseQueryBuilder(qb)
	return result, result.err
}

// Async submits the query to the actor for background execution.
// Returns immediately with a job ID that can be used to check for errors later.
// Failed async queries are automatically added to the error queue for inspection or retry.
func (qb *QueryBuilder) Async() (JobID, error) {
	if err := qb.validate(); err != nil {
		releaseQueryBuilder(qb)
		return "", err
	}

	if qb.manager.writer == nil || qb.manager.actor == nil {
		releaseQueryBuilder(qb)
		return "", ErrWriterDisabled
	}

	if !qb.manager.actor.running() {
		releaseQueryBuilder(qb)
		return "", ErrWorkerNotRunning
	}

	qb.ensureID()
	id := qb.query.ID()
	qb.query.async = true

	ctx := qb.effectiveCtx()
	j := qb.queryJob(ctx)

	_, submitErr := qb.manager.actor.submit(ctx, j, DispatchAsync)

	releaseQueryBuilder(qb)
	return id, submitErr
}

// Exec submits the query to the actor and waits for completion.
// Provides queued execution with immediate error feedback. Query will be serialised
// with other operations but the caller will block until completion.
func (qb *QueryBuilder) Exec() (*QueryResult, error) {
	if err := qb.validate(); err != nil {
		releaseQueryBuilder(qb)
		return nil, err
	}

	if qb.manager.writer == nil || qb.manager.actor == nil {
		releaseQueryBuilder(qb)
		return nil, ErrWriterDisabled
	}

	if !qb.manager.actor.running() {
		releaseQueryBuilder(qb)
		return nil, ErrWorkerNotRunning
	}

	qb.ensureID()

	ctx := qb.effectiveCtx()
	j := qb.queryJob(ctx)

	result, err := qb.manager.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		releaseQueryBuilder(qb)
		return nil, err
	}

	qr, ok := result.value.(*QueryResult)
	if !ok {
		releaseQueryBuilder(qb)
		// A panicked job carries its error but no typed result; surface it.
		if result.err != nil {
			return nil, result.err
		}
		return nil, ErrInvalidResult
	}

	releaseQueryBuilder(qb)
	return qr, qr.err
}

// Submit queues the query and returns a handle to observe its outcome
// (refactor §2.2). The query is dispatched async, so a failure also lands in
// the error queue and is eligible for retry; the handle is a read-only overlay
// on top of that routing. Async stays the lean fire-and-forget verb; Submit is
// the opt-in observed one, paying for a handle only where a caller wants it.
func (qb *QueryBuilder) Submit() *AsyncResult[*QueryResult] {
	if err := qb.validate(); err != nil {
		releaseQueryBuilder(qb)
		return newAsyncResult[*QueryResult](resolvedResult(jobResult{err: err}))
	}
	if qb.manager.writer == nil || qb.manager.actor == nil {
		releaseQueryBuilder(qb)
		return newAsyncResult[*QueryResult](resolvedResult(jobResult{err: ErrWriterDisabled}))
	}
	if !qb.manager.actor.running() {
		releaseQueryBuilder(qb)
		return newAsyncResult[*QueryResult](resolvedResult(jobResult{err: ErrWorkerNotRunning}))
	}

	qb.ensureID()
	qb.query.async = true

	ctx := qb.effectiveCtx()
	j := qb.queryJob(ctx)
	sink, err := qb.manager.actor.submitHandle(ctx, j, DispatchAsync)
	if err != nil {
		// The write never reached the queue. Capture it in the dead-letter
		// queue as well as resolving the handle: the handle is optional, and
		// dropping it must not lose the failure.
		qb.manager.deadLetter(queryJobError(qb.query, err, 0))
	}

	releaseQueryBuilder(qb)
	return newAsyncResult[*QueryResult](sink)
}

// effectiveCtx resolves the context for this query: nil when contexts are off,
// otherwise the per-call ctx if set, otherwise the manager-level default. A
// non-nil result selects the ctx-aware job variant (refactor §2.1).
func (qb *QueryBuilder) effectiveCtx() context.Context {
	if !qb.useContexts {
		return nil
	}
	if qb.ctx != nil {
		return qb.ctx
	}
	if qb.manager.ctx != nil {
		return qb.manager.ctx
	}
	// Contexts are enabled but none was supplied anywhere: still take the
	// ctx-aware path so JobTimeout applies as documented.
	return context.Background()
}

// queryJob snapshots the builder's query (copying args) and wraps it in the ctx
// or bare job variant according to ctx.
func (qb *QueryBuilder) queryJob(ctx context.Context) job {
	q := qb.query
	if len(qb.query.Args) > 0 {
		q.Args = make([]any, len(qb.query.Args))
		copy(q.Args, qb.query.Args)
	}
	if ctx != nil {
		return ctxQuery{Query: q, ctx: ctx, timeout: qb.manager.options.JobTimeout}
	}
	return bareQuery{Query: q}
}

// Batch adds the query to a batch for deferred execution.
//
// IMPORTANT: batching decouples submission from execution, so a flush runs
// after the submitting contexts may already be dead. Batch execution
// therefore always runs on the bare (non-context) path and cannot be
// cancelled or time-bounded (see the Two Execution Paths section of the
// package docs). A context attached with WithContext() is an explicit
// request Batch cannot honour, so it is refused with
// ErrBatchContextNotSupported rather than silently ignored; use Exec(),
// Async(), or Submit() for per-query context control. The manager-wide
// UseContexts option does not trigger the refusal: it is a blanket default,
// and batch running bare is a documented boundary of it.
func (qb *QueryBuilder) Batch() (JobID, error) {
	if err := qb.validate(); err != nil {
		releaseQueryBuilder(qb)
		return "", err
	}

	// A per-call context is an explicit ask for cancellation that a batched
	// query can never receive. Refuse loudly rather than accept and silently
	// ignore. qb.ctx is only ever set by WithContext, so the manager-wide
	// UseContexts default does not trip this.
	if qb.ctx != nil {
		releaseQueryBuilder(qb)
		return "", ErrBatchContextNotSupported
	}

	if qb.manager.writer == nil || qb.manager.actor == nil || qb.manager.batcher == nil {
		releaseQueryBuilder(qb)
		return "", ErrWriterDisabled
	}

	// Gate on the closed flag, not just the actor: the actor keeps running
	// through the whole close-time drain, and a query buffered in that window
	// would sit in a batch nobody will ever flush again.
	if qb.manager.closed.Load() {
		releaseQueryBuilder(qb)
		return "", ErrManagerClosed
	}

	if !qb.manager.actor.running() {
		releaseQueryBuilder(qb)
		return "", ErrWorkerNotRunning
	}

	qb.ensureID()
	id := qb.query.ID()

	// Copy the query for batching
	queryForBatch := qb.query
	if len(qb.query.Args) > 0 {
		queryForBatch.Args = make([]any, len(qb.query.Args))
		copy(queryForBatch.Args, qb.query.Args)
	}
	queryForBatch.async = true

	// Add to batch - the batcher runs flushes on its own private context.
	// Note: QueryBuilder context is deliberately ignored for batch operations.
	err := qb.manager.batcher.Add(queryForBatch)

	releaseQueryBuilder(qb)
	return id, err
}

// Read executes a read operation on the reader connection pool and returns multiple rows.
// Uses concurrent reader connections for better read performance. Remember to call
// rows.Close() when finished to prevent connection leaks.
func (qb *QueryBuilder) Read() (*sql.Rows, error) {
	reader, cache := qb.manager.readerPool()
	if reader == nil {
		releaseQueryBuilder(qb)
		return nil, ErrReaderDisabled
	}

	if qb.query.SQL == "" {
		releaseQueryBuilder(qb)
		return nil, ErrInvalidQuery
	}

	start := time.Now()
	var rows *sql.Rows
	var err error
	ctx := qb.effectiveCtx()

	// Execute read query
	if qb.query.prepared && cache != nil {
		var lease *stmtLease
		lease, err = cache.Get(reader, qb.query.SQL)
		if err != nil {
			duration := time.Since(start)
			qb.manager.events.Emit(Event{
				Type:        EventReaderQueryFailed,
				SQL:         qb.query.SQL,
				Err:         err,
				ErrCategory: ClassifyError(err, "read").Category,
				ExecTime:    duration,
			})
			releaseQueryBuilder(qb)
			return nil, err
		}

		// Releasing after the query call is safe: open rows keep the driver
		// statement alive even if the cache evicts and closes the lease.
		// Deferred so a driver panic cannot skip the release and pin the
		// cached statement forever.
		defer lease.Release()
		if ctx != nil {
			rows, err = lease.Stmt().QueryContext(ctx, qb.query.Args...)
		} else {
			rows, err = lease.Stmt().Query(qb.query.Args...)
		}
	} else {
		if ctx != nil {
			rows, err = reader.QueryContext(ctx, qb.query.SQL, qb.query.Args...)
		} else {
			rows, err = reader.Query(qb.query.SQL, qb.query.Args...)
		}
	}

	duration := time.Since(start)
	if err != nil {
		qb.manager.events.Emit(Event{
			Type:        EventReaderQueryFailed,
			SQL:         qb.query.SQL,
			Err:         err,
			ErrCategory: ClassifyError(err, "read").Category,
			ExecTime:    duration,
		})
	} else {
		qb.manager.events.Emit(Event{
			Type:     EventReaderQueryCompleted,
			SQL:      qb.query.SQL,
			ExecTime: duration,
		})
	}

	releaseQueryBuilder(qb)
	return rows, err
}

// ReadClose executes a read operation and automatically closes the rows when done.
// The provided function receives the rows and should iterate/scan them as needed.
// Rows are automatically closed after the function returns, preventing resource leaks.
//
// This is a convenience method that eliminates the need to manually defer rows.Close(),
// making it safer and cleaner for typical read operations.
//
// Example:
//
//	var users []User
//	err := mgr.Query("SELECT id, name FROM users").ReadClose(func(rows *sql.Rows) error {
//	    for rows.Next() {
//	        var u User
//	        if err := rows.Scan(&u.ID, &u.Name); err != nil {
//	            return err
//	        }
//	        users = append(users, u)
//	    }
//	    return nil
//	})
//
// Returns any error from the query execution, the callback function, or row iteration.
func (qb *QueryBuilder) ReadClose(fn func(*sql.Rows) error) error {
	rows, err := qb.Read()
	if err != nil {
		return err
	}
	defer rows.Close()

	if err := fn(rows); err != nil {
		return err
	}

	return rows.Err()
}

// ReadRow executes a read operation on the reader connection pool and returns a single row.
// Convenient for queries expected to return exactly one row. Use row.Scan() to extract
// values. sql.ErrNoRows is returned when no rows match the query.
func (qb *QueryBuilder) ReadRow() (*sql.Row, error) {
	reader, cache := qb.manager.readerPool()
	if reader == nil {
		releaseQueryBuilder(qb)
		return nil, ErrReaderDisabled
	}

	if qb.query.SQL == "" {
		releaseQueryBuilder(qb)
		return nil, ErrInvalidQuery
	}

	start := time.Now()
	var row *sql.Row
	var err error
	ctx := qb.effectiveCtx()

	// Execute read query
	if qb.query.prepared && cache != nil {
		var lease *stmtLease
		lease, err = cache.Get(reader, qb.query.SQL)
		if err != nil {
			duration := time.Since(start)
			qb.manager.events.Emit(Event{
				Type:        EventReaderQueryFailed,
				SQL:         qb.query.SQL,
				Err:         err,
				ErrCategory: ClassifyError(err, "read").Category,
				ExecTime:    duration,
			})
			releaseQueryBuilder(qb)
			return nil, err
		}

		// QueryRow executes eagerly, so releasing straight after is safe: the
		// pending row keeps the driver statement alive until Scan. Deferred so
		// a driver panic cannot skip the release and pin the cached statement.
		defer lease.Release()
		if ctx != nil {
			row = lease.Stmt().QueryRowContext(ctx, qb.query.Args...)
		} else {
			row = lease.Stmt().QueryRow(qb.query.Args...)
		}
	} else {
		if ctx != nil {
			row = reader.QueryRowContext(ctx, qb.query.SQL, qb.query.Args...)
		} else {
			row = reader.QueryRow(qb.query.SQL, qb.query.Args...)
		}
	}

	duration := time.Since(start)
	// We always emit "Completed" for successful ReadRow dispatch because the
	// actual execution error (like ErrNoRows) is only known when the user
	// calls Scan() on the returned Row.
	qb.manager.events.Emit(Event{
		Type:     EventReaderQueryCompleted,
		SQL:      qb.query.SQL,
		ExecTime: duration,
	})

	releaseQueryBuilder(qb)
	return row, nil // Preparation errors are handled above; Scan errors are caller's responsibility
}

// Release manually returns the QueryBuilder to the object pool for reuse.
// Only call this if you don't execute the query. Every terminal verb (Write,
// Exec, Async, Submit, Batch, Read, ReadClose, ReadRow) releases the builder
// automatically.
func (qb *QueryBuilder) Release() {
	releaseQueryBuilder(qb)
}

func (qb *QueryBuilder) validate() error {
	if qb.query.SQL == "" {
		return ErrInvalidQuery
	}
	return nil
}
