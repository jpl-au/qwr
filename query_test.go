package qwr

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestWrite(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "honours JobTimeout on context path",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UseContexts = true
				opts.JobTimeout = time.Millisecond
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)

				_, err := manager.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c").Write()
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Write() = %v, want context.DeadlineExceeded", err)
				}
			},
		},
		{
			name: "emits DispatchDirect",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				var got DispatchMode = -1
				manager.Subscribe(func(e Event) {
					if e.Type == EventDirectWriteCompleted {
						got = e.Dispatch
					}
				})

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "alice").Write(); err != nil {
					t.Fatalf("Write: %v", err)
				}
				if got != DispatchDirect {
					t.Errorf("Event.Dispatch = %v, want DispatchDirect", got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestExec(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "inserts and reads back row",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
					t.Fatalf("insert failed: %v", err)
				}

				row, err := manager.Query("SELECT name FROM users WHERE id = ?", 1).ReadRow()
				if err != nil {
					t.Fatalf("select failed: %v", err)
				}
				var name string
				if err := row.Scan(&name); err != nil {
					t.Fatalf("scan failed: %v", err)
				}
				if name != "Alice" {
					t.Errorf("got name %q, want %q", name, "Alice")
				}
			},
		},
		{
			name: "uses prepared statements when configured",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UsePreparedStatements = true

				manager := newTestManager(t, opts)
				defer closeResource(t, manager)
				setupTable(t, manager)

				qb := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice")
				if !qb.query.prepared {
					t.Error("expected query to use prepared statements when UsePreparedStatements=true")
				}
				if _, err := qb.Exec(); err != nil {
					t.Fatalf("execute failed: %v", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 1 {
					t.Errorf("got %d rows, want 1", count)
				}
			},
		},
		{
			name: "UseContexts activates context path without explicit context",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UseContexts = true
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)

				qb := manager.Query("SELECT 1")
				if qb.effectiveCtx() == nil {
					t.Error("query effectiveCtx = nil with UseContexts on")
				}
				qb.Release()

				if manager.Transaction().effectiveCtx() == nil {
					t.Error("transaction effectiveCtx = nil with UseContexts on")
				}
				if manager.TransactionFunc(func(tx *sql.Tx) (any, error) { return nil, nil }).effectiveCtx() == nil {
					t.Error("transaction-func effectiveCtx = nil with UseContexts on")
				}
			},
		},
		{
			name: "honours JobTimeout when UseContexts is on",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.UseContexts = true
				opts.JobTimeout = 100 * time.Millisecond
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)

				start := time.Now()
				_, err := manager.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c").Exec()
				if err == nil {
					t.Fatal("runaway query returned nil error; JobTimeout did not apply")
				}
				if elapsed := time.Since(start); elapsed > 5*time.Second {
					t.Errorf("runaway query ran %v before failing; JobTimeout (100ms) did not bound it", elapsed)
				}
			},
		},
		{
			name: "bare path ignores JobTimeout",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.JobTimeout = time.Millisecond
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)

				_, err := manager.Query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c").Exec()
				if err != nil {
					t.Fatalf("bare job failed: %v (JobTimeout must not apply on the non-context path)", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestRead(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "reads rows in order",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?), (?)", "Alice", "Bob").Exec(); err != nil {
					t.Fatalf("setup failed: %v", err)
				}

				rows, err := manager.Query("SELECT name FROM users ORDER BY id").Read()
				if err != nil {
					t.Fatalf("query failed: %v", err)
				}
				defer closeResource(t, rows)

				var names []string
				for rows.Next() {
					var name string
					if err := rows.Scan(&name); err != nil {
						t.Fatalf("scan failed: %v", err)
					}
					names = append(names, name)
				}

				if len(names) != 2 {
					t.Fatalf("got %d rows, want 2", len(names))
				}
				if names[0] != "Alice" || names[1] != "Bob" {
					t.Errorf("got names %v, want [Alice Bob]", names)
				}
			},
		},
		{
			name: "validates SQL before reader enabled check",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{EnableReader: false, EnableWriter: true}).Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("").Read(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("Read(\"\") = %v, want ErrInvalidQuery", err)
				}
				if _, err := manager.Query("").ReadRow(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("ReadRow(\"\") = %v, want ErrInvalidQuery", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestReadClose(t *testing.T) {
	manager := newTestManager(t, DefaultOptions)
	defer closeResource(t, manager)
	setupTable(t, manager)

	if _, err := manager.Query("INSERT INTO users (name) VALUES (?), (?), (?)", "Alice", "Bob", "Charlie").Exec(); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	var names []string
	err := manager.Query("SELECT name FROM users ORDER BY id").ReadClose(func(rows *sql.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadClose failed: %v", err)
	}

	if len(names) != 3 {
		t.Fatalf("got %d rows, want 3", len(names))
	}
	if names[0] != "Alice" || names[1] != "Bob" || names[2] != "Charlie" {
		t.Errorf("got names %v, want [Alice Bob Charlie]", names)
	}
}

func TestQueryBuilder(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "double release is a no-op",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				qb := manager.Query("SELECT 1")
				releaseQueryBuilder(qb)
				releaseQueryBuilder(qb)

				a := manager.Query("SELECT 1")
				b := manager.Query("SELECT 2")
				if a == b {
					t.Fatal("pool handed the same builder to two live queries after a double release")
				}
				a.Release()
				b.Release()
			},
		},
		{
			name: "GenID fixes job ID across verbs",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				qa := manager.Query("INSERT INTO users (name) VALUES (?)", "a").GenID()
				want := qa.ID()
				if want == "" {
					t.Fatal("GenID assigned no id")
				}
				got, err := qa.Async()
				if err != nil {
					t.Fatalf("Async: %v", err)
				}
				if got != want {
					t.Errorf("Async ran under id %s, want the pre-set %s", got, want)
				}

				qw := manager.Query("INSERT INTO users (name) VALUES (?)", "b").GenID()
				wid := qw.ID()
				res, err := qw.Write()
				if err != nil {
					t.Fatalf("Write: %v", err)
				}
				if res.ID() != wid {
					t.Errorf("Write result id = %s, want the pre-set %s", res.ID(), wid)
				}

				if auto, err := manager.Query("INSERT INTO users (name) VALUES (?)", "c").Async(); err != nil {
					t.Fatalf("Async auto: %v", err)
				} else if auto == "" {
					t.Error("auto-assigned id is empty")
				}
			},
		},
		{
			name: "GenID preserves ID in error queue",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				qb := manager.Query("INSERT INTO missing_table (x) VALUES (?)", 1).GenID()
				id := qb.ID()
				if _, err := qb.Async(); err != nil {
					t.Fatalf("Async: %v", err)
				}
				if !eventually(func() bool { _, found := manager.ErrorByID(id); return found }) {
					t.Errorf("failed async job not findable via ErrorByID(%s) under the pre-set id", id)
				}
			},
		},
		{
			name: "validation wins over writer disabled",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("").Exec(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("Exec = %v, want ErrInvalidQuery", err)
				}
				if _, err := manager.Query("").Async(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("Async = %v, want ErrInvalidQuery", err)
				}
				if _, err := manager.Query("").Submit().Wait(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("Submit = %v, want ErrInvalidQuery", err)
				}
				if _, err := manager.Query("").Batch(); !errors.Is(err, ErrInvalidQuery) {
					t.Errorf("Batch = %v, want ErrInvalidQuery", err)
				}
			},
		},
		{
			name: "writer disabled across verbs",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{EnableReader: true, EnableWriter: false}).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("INSERT INTO t VALUES (1)").Write(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Write = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Query("INSERT INTO t VALUES (1)").Exec(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Exec = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Query("INSERT INTO t VALUES (1)").Async(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Async = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Query("INSERT INTO t VALUES (1)").Batch(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Batch = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Query("INSERT INTO t VALUES (1)").Submit().Wait(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Submit = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Transaction().Add("INSERT INTO t VALUES (1)").Exec(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Transaction.Exec = %v, want ErrWriterDisabled", err)
				}
				if _, err := manager.Transaction().Add("INSERT INTO t VALUES (1)").Write(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("Transaction.Write = %v, want ErrWriterDisabled", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
