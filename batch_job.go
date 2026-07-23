package qwr

import (
	"context"
	"database/sql"
	"time"
)

// batchJob represents a collection of queries to be executed as a batch.
type batchJob struct {
	Queries   []Query
	id        int64
	stmtCache *stmtCache // optional cache for prepared statement reuse within the batch
}

// execute runs each query in the batch on a best-effort basis (refactor §2.7):
// every statement runs in its own implicit transaction, so a failure isolates
// to that statement and the others still commit. There is no atomic batch mode;
// callers who need all-or-nothing across N statements choose Transaction, where
// they own the grouping. Per-statement outcomes are collected in Results, and
// the overall err is set to the first failure so the failure router sees the
// completion and routes each failed statement individually.
func (b batchJob) execute(ctx context.Context, db *sql.DB) *batchResult {
	start := time.Now()
	result := &batchResult{
		id:      b.id,
		Results: make([]*QueryResult, len(b.Queries)),
	}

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
func (b batchJob) ID() int64 {
	return b.id
}
