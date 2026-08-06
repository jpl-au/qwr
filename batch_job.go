package qwr

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"
)

// batchJob represents a collection of queries to be executed as a batch.
type batchJob struct {
	Queries   []Query
	id        JobID
	stmtCache *stmtCache // optional cache for prepared statement reuse within the batch
}

// execute runs each query in the batch on a best-effort basis (refactor §2.7):
// every statement runs in its own implicit transaction, so a failure isolates
// to that statement and the others still commit. There is no atomic batch mode;
// callers who need all-or-nothing across N statements choose Transaction, where
// they own the grouping. Per-statement outcomes are collected in Results, and
// the overall err is set to the first failure so the failure router sees the
// completion and routes each failed statement individually.
func (b batchJob) execute(ctx context.Context, db *sql.DB) (result *batchResult) {
	start := time.Now()
	result = &batchResult{
		id:      b.id,
		Results: make([]*QueryResult, len(b.Queries)),
	}

	// Recover panics here rather than letting the actor's generic recovery
	// catch them: statements before the panic committed in their own implicit
	// transactions, and discarding the partial results would make the failure
	// router treat every member as failed and re-apply the committed ones.
	statement := -1
	defer func() {
		if r := recover(); r != nil {
			slog.Error("qwr: recovered panic in batch execution",
				"job_id", b.id,
				"statement", statement,
				"panic", r,
				"stack", string(debug.Stack()))
			result.err = fmt.Errorf("%w: %v", ErrJobPanicked, r)
			result.duration = time.Since(start)
		}
	}()

	if ctx == nil {
		ctx = context.Background()
	}

	// Pre-fetch prepared statement leases from the cache once, held for the
	// whole batch so eviction cannot close a statement mid-run.
	var preparedStmts map[string]*stmtLease
	if b.stmtCache != nil {
		preparedStmts = make(map[string]*stmtLease)
		for _, q := range b.Queries {
			if q.prepared {
				if _, exists := preparedStmts[q.SQL]; !exists {
					if lease, err := b.stmtCache.Get(db, q.SQL); err == nil {
						preparedStmts[q.SQL] = lease
					}
				}
			}
		}
		defer func() {
			for _, lease := range preparedStmts {
				lease.Release()
			}
		}()
	}

	for i, q := range b.Queries {
		statement = i
		qStart := time.Now()
		qr := &QueryResult{id: q.id}

		var sqlResult sql.Result
		var err error

		if lease, ok := preparedStmts[q.SQL]; q.prepared && ok {
			sqlResult, err = lease.Stmt().ExecContext(ctx, q.Args...)
		} else {
			sqlResult, err = db.ExecContext(ctx, q.SQL, q.Args...)
		}

		qr.SQLResult = sqlResult
		qr.err = err
		qr.duration = time.Since(qStart)
		result.Results[i] = qr

		if err != nil && result.err == nil {
			result.err = err
		}
	}

	result.duration = time.Since(start)
	return result
}

// ID returns the unique identifier for this batch
func (b batchJob) ID() JobID {
	return b.id
}
