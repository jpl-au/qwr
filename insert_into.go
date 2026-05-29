package qwr

import (
	"context"
	"fmt"
	"strings"
)

// InsertInto builds a typed multi-row INSERT. Each Row contributes one value
// tuple; the terminal verb composes a single multi-row INSERT statement and runs
// it through the matching QueryBuilder verb. Unlike the auto-batcher's inliner
// (refactor §2.10), the multi-row statement is built explicitly from typed rows
// with no SQL string parsing, so ON CONFLICT and RETURNING are never at risk.
//
// The composed statement binds one parameter per value, so a very large insert
// can exceed SQLite's bound-parameter limit (maxBoundParameters); Exec and Write
// run it as a single atomic statement and do not chunk. Split the rows yourself,
// or use Batch (which chunks at flush time, refactor §2.10), for bulk loads that
// exceed the limit.
type InsertInto struct {
	manager *Manager
	table   string
	columns []string
	rows    [][]any
	ctx     context.Context
	useCtx  bool

	// err records the first build error (no columns, no rows, or a row whose
	// value count does not match the columns) and is surfaced by the terminal
	// verbs so the fluent chain never panics mid-build.
	err error
}

// InsertInto starts a typed multi-row INSERT into table over the given columns.
// Add value tuples with Row, then call a terminal verb (Write, Exec, Batch).
func (m *Manager) InsertInto(table string, columns ...string) *InsertInto {
	ii := &InsertInto{manager: m, table: table, columns: columns}
	if len(columns) == 0 {
		ii.err = fmt.Errorf("qwr: InsertInto requires at least one column: %w", ErrInvalidQuery)
	}
	return ii
}

// Row appends one value tuple. The number of values must match the column count;
// a mismatch records an error surfaced by the terminal verb.
func (ii *InsertInto) Row(values ...any) *InsertInto {
	if ii.err != nil {
		return ii
	}
	if len(values) != len(ii.columns) {
		ii.err = fmt.Errorf("qwr: InsertInto row has %d values, want %d columns: %w", len(values), len(ii.columns), ErrInvalidQuery)
		return ii
	}

	row := make([]any, len(values))
	copy(row, values)
	ii.rows = append(ii.rows, row)
	return ii
}

// WithContext supplies a per-call context, enabling context usage for the
// composed statement (refactor §2.1).
func (ii *InsertInto) WithContext(ctx context.Context) *InsertInto {
	ii.ctx = ctx
	ii.useCtx = true
	return ii
}

// Write runs the composed INSERT directly on the writer connection, bypassing
// the actor queue (refactor §2.6's batch-bypass form of Write).
func (ii *InsertInto) Write() (*QueryResult, error) {
	qb, err := ii.queryBuilder()
	if err != nil {
		return nil, err
	}
	return qb.Write()
}

// Exec queues the composed INSERT through the actor and blocks for the result.
// It runs as a single multi-row statement, atomic by SQL semantics (refactor
// §2.7).
func (ii *InsertInto) Exec() (*QueryResult, error) {
	qb, err := ii.queryBuilder()
	if err != nil {
		return nil, err
	}
	return qb.Execute()
}

// Batch submits the composed INSERT through the auto-batcher, which gets
// BestEffort routing like every other batched statement (refactor §2.7).
func (ii *InsertInto) Batch() (int64, error) {
	qb, err := ii.queryBuilder()
	if err != nil {
		return 0, err
	}
	return qb.Batch()
}

// queryBuilder composes the multi-row INSERT and returns a QueryBuilder primed
// with the manager's defaults and any per-call context.
func (ii *InsertInto) queryBuilder() (*QueryBuilder, error) {
	sql, args, err := ii.build()
	if err != nil {
		return nil, err
	}

	qb := ii.manager.Query(sql, args...)
	if ii.useCtx {
		qb.WithContext(ii.ctx)
	}
	return qb, nil
}

// build composes the multi-row INSERT statement and flattens the row args.
func (ii *InsertInto) build() (string, []any, error) {
	if ii.err != nil {
		return "", nil, ii.err
	}
	if len(ii.rows) == 0 {
		return "", nil, fmt.Errorf("qwr: InsertInto has no rows: %w", ErrInvalidQuery)
	}

	cols := len(ii.columns)
	tuple := "(" + strings.Repeat("?, ", cols-1) + "?)"

	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(ii.table)
	b.WriteString(" (")
	b.WriteString(strings.Join(ii.columns, ", "))
	b.WriteString(") VALUES ")
	for i := range ii.rows {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(tuple)
	}

	args := make([]any, 0, cols*len(ii.rows))
	for _, r := range ii.rows {
		args = append(args, r...)
	}
	return b.String(), args, nil
}
