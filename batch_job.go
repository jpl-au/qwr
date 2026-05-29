package qwr

import (
	"context"
	"database/sql"
	"time"
)

// BatchJob represents a collection of queries to be executed as a batch.
type BatchJob struct {
	Queries   []Query
	id        int64
	stmtCache *StmtCache // optional cache for prepared statement reuse within the batch
}

// execute runs each query in the batch within a single transaction. If a
// statement cache is available, prepared queries reuse cached statements via
// tx.Stmt() to avoid re-parsing SQL on every execution. A non-nil ctx switches
// on the context-aware database methods.
func (b BatchJob) execute(ctx context.Context, db *sql.DB) *BatchResult {
	start := time.Now()
	result := &BatchResult{
		id: b.id,
	}

	// Handle nil context
	if ctx == nil {
		ctx = context.Background()
	}

	// Pre-fetch prepared statements from cache before starting transaction
	var preparedStmts map[string]*sql.Stmt
	if b.stmtCache != nil {
		preparedStmts = make(map[string]*sql.Stmt)
		for _, q := range b.Queries {
			if q.prepared {
				if _, exists := preparedStmts[q.SQL]; !exists {
					if stmt, err := b.stmtCache.Get(db, q.SQL); err == nil {
						preparedStmts[q.SQL] = stmt
					}
				}
			}
		}
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		result.err = err
		result.duration = time.Since(start)
		return result
	}

	// Prepare for rollback in case of panic
	defer func() {
		if p := recover(); p != nil {
			if tx != nil {
				_ = tx.Rollback()
			}
			panic(p)
		}
	}()

	results := make([]*QueryResult, len(b.Queries))

	// Execute each query in the batch
	for i, q := range b.Queries {
		qStart := time.Now()
		qr := &QueryResult{id: q.id}

		var sqlResult sql.Result

		if q.prepared {
			if stmt, exists := preparedStmts[q.SQL]; exists {
				txStmt := tx.StmtContext(ctx, stmt)
				sqlResult, err = txStmt.ExecContext(ctx, q.Args...)
				txStmt.Close()
			} else {
				sqlResult, err = tx.ExecContext(ctx, q.SQL, q.Args...)
			}
		} else {
			sqlResult, err = tx.ExecContext(ctx, q.SQL, q.Args...)
		}

		if err != nil {
			_ = tx.Rollback()
			qr.err = err
			results[i] = qr
			result.err = err
			result.Results = results
			result.duration = time.Since(start)
			return result
		}

		qr.SQLResult = sqlResult
		qr.duration = time.Since(qStart)
		results[i] = qr
	}

	// Commit transaction
	if err := tx.Commit(); err != nil {
		result.err = err
	}
	result.Results = results
	result.duration = time.Since(start)
	return result
}

// ID returns the unique identifier for this batch
func (b BatchJob) ID() int64 {
	return b.id
}
