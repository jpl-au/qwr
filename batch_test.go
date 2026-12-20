package qwr

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// panicArg is a bind argument whose conversion panics inside database/sql.
type panicArg struct{}

func (panicArg) Value() (driver.Value, error) { panic("injected batch panic") }

func TestBatch(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "best-effort isolates failing member",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.BatchSize = 2

				manager, err := New(testDSN(t), opts).
					ErrorQueue(QueueConfig{MaxSize: 100}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").Batch(); err != nil {
					t.Fatalf("batch good: %v", err)
				}
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "dup").Batch(); err != nil {
					t.Fatalf("batch dup: %v", err)
				}

				if err := manager.WaitForIdle(t.Context()); err != nil {
					t.Fatalf("wait for idle: %v", err)
				}

				row, err := manager.Query("SELECT name FROM users WHERE id = ?", 2).ReadRow()
				if err != nil {
					t.Fatalf("read id 2: %v", err)
				}
				var name string
				if err := row.Scan(&name); err != nil {
					t.Fatalf("the good batch member did not commit (best-effort): %v", err)
				}

				if !eventually(func() bool { return len(manager.Errors()) == 1 }) {
					t.Errorf("failed batch member not captured in the dead-letter queue (got %d)", len(manager.Errors()))
				}
			},
		},
		{
			name: "flush routes to dead-letter queue when saturated",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				a := newActor(nil, 0, events, nil, Options{QueueSubmitTimeout: 10 * time.Millisecond})

				var dropped []query
				bc := &batchCollector{
					actor:     a,
					events:    events,
					options:   DefaultOptions,
					ctx:       context.Background(),
					dropToDLQ: func(qs []query, _ error) { dropped = append(dropped, qs...) },
				}

				bj := batchJob{
					Queries: []query{{SQL: "INSERT INTO t VALUES (1)", id: "1"}, {SQL: "INSERT INTO t VALUES (2)", id: "2"}},
					id:      "99",
				}

				if err := bc.submitBatch(bj); err == nil {
					t.Fatal("expected submitBatch to fail on a saturated queue")
				}
				if len(dropped) != 2 {
					t.Errorf("expected 2 queries routed to the dead-letter queue, got %d", len(dropped))
				}
			},
		},
		{
			name: "flushes after timeout",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := DefaultOptions
					opts.BatchSize = 10
					opts.BatchTimeout = 100 * time.Millisecond

					manager := newTestManager(t, opts)
					defer closeResource(t, manager)
					setupTable(t, manager)

					if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Batch(); err != nil {
						t.Fatalf("batch add failed: %v", err)
					}

					time.Sleep(opts.BatchTimeout * 2)
					synctest.Wait()

					if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 1 {
						t.Errorf("got %d rows, want 1 (batch should have flushed)", count)
					}
				})
			},
		},
		{
			name: "flushes when batch size reached",
			run: func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := DefaultOptions
					opts.BatchSize = 3
					opts.BatchTimeout = 10 * time.Second

					manager := newTestManager(t, opts)
					defer closeResource(t, manager)
					setupTable(t, manager)

					for i := range opts.BatchSize {
						if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "User").Batch(); err != nil {
							t.Fatalf("batch add %d failed: %v", i, err)
						}
					}

					synctest.Wait()

					if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != opts.BatchSize {
						t.Errorf("got %d rows, want %d (batch should have flushed)", count, opts.BatchSize)
					}
				})
			},
		},
		{
			name: "returns ErrManagerClosed after close",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				setupTable(t, manager)

				if err := manager.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}

				id, err := manager.Query("INSERT INTO users (name) VALUES (?)", "x").Batch()
				if !errors.Is(err, ErrManagerClosed) {
					t.Errorf("Batch after Close = (%s, %v), want ErrManagerClosed", id, err)
				}
			},
		},
		{
			name: "dead-letters dropped members under caller job IDs",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{WorkerQueueDepth: 1, QueueSubmitTimeout: 50 * time.Millisecond, BatchSize: 10, BatchTimeout: 50 * time.Millisecond})
				t.Cleanup(func() { closeResource(t, manager) })
				setupTable(t, manager)

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (100, 'x')").Async(); err != nil {
					t.Fatalf("Async: %v", err)
				}

				id1, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "a").Batch()
				if err != nil {
					t.Fatalf("Batch 1: %v", err)
				}
				id2, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "b").Batch()
				if err != nil {
					t.Fatalf("Batch 2: %v", err)
				}

				if !eventually(func() bool {
					_, f1 := manager.ErrorByID(id1)
					_, f2 := manager.ErrorByID(id2)
					return f1 && f2
				}) {
					t.Fatal("dropped batch members are not findable under their Batch() job IDs; they were dead-lettered only under the synthetic combined ID")
				}
			},
		},
		{
			name: "refuses per-call context",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 10, BatchTimeout: 50 * time.Millisecond})
				defer closeResource(t, manager)
				setupTable(t, manager)

				_, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'batched')").
					WithContext(t.Context()).Batch()
				if !errors.Is(err, ErrBatchContextNotSupported) {
					t.Fatalf("Batch with per-call context = %v, want ErrBatchContextNotSupported", err)
				}

				if n := manager.DiscardBatch(); n != 0 {
					t.Fatalf("refused query was buffered anyway (pending=%d)", n)
				}
				if got := readCount(t, manager, "SELECT COUNT(*) FROM users WHERE id = 1"); got != 0 {
					t.Fatalf("refused query executed anyway (count=%d)", got)
				}
			},
		},
		{
			name: "allows batching under manager-wide UseContexts",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 10, BatchTimeout: 50 * time.Millisecond, UseContexts: true})
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (2, 'blanket')").Batch(); err != nil {
					t.Fatalf("Batch under manager-wide UseContexts: %v", err)
				}
				if !eventually(func() bool { return readCount(t, manager, "SELECT COUNT(*) FROM users WHERE id = 2") == 1 }) {
					t.Fatal("batched query under manager-wide UseContexts did not execute")
				}
			},
		},
		{
			name: "panic isolates committed statements",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 4, BatchTimeout: 50 * time.Millisecond})
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (v TEXT)").Exec(); err != nil {
					t.Fatalf("create: %v", err)
				}

				batch := []struct {
					sql  string
					args []any
				}{
					{"INSERT INTO t (v) VALUES (?)", []any{"v1"}},
					{"INSERT INTO t (v) VALUES (?)", []any{"v2"}},
					{"INSERT INTO t (v) VALUES (?) /* panics */", []any{panicArg{}}},
					{"INSERT INTO t (v) VALUES (?) /* never runs */", []any{"v3"}},
				}
				for i, q := range batch {
					if _, err := manager.Query(q.sql, q.args...).Batch(); err != nil {
						t.Fatalf("Batch %d: %v", i, err)
					}
				}

				if !eventually(func() bool { return len(manager.Errors()) >= 2 }) {
					t.Fatalf("failure queue has %d entries, want 2", len(manager.Errors()))
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				if got := len(manager.Errors()); got != 2 {
					t.Errorf("failure queue has %d entries, want 2: %+v", got, manager.Errors())
				}
				for _, v := range []string{"v1", "v2"} {
					if got := readCount(t, manager, "SELECT COUNT(*) FROM t WHERE v = '"+v+"'"); got != 1 {
						t.Errorf("%s appears %d times, want 1", v, got)
					}
				}
				if got := readCount(t, manager, "SELECT COUNT(*) FROM t WHERE v = 'v3'"); got != 0 {
					t.Errorf("v3 was written %d times, want 0", got)
				}
			},
		},
		{
			name: "inline defaults to on",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				if manager.options.Inline != InlineOn {
					t.Errorf("Inline = %v, want InlineOn", manager.options.Inline)
				}
			},
		},
		{
			name: "inline terminal failure fans out per row",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{Inline: InlineOn, BatchSize: 3})
				getEvents := collectEvents(manager)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "seed").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				const q = "INSERT INTO users (id, name) VALUES (?, ?)"
				for _, id := range []int{1, 2, 3} {
					if _, err := manager.Query(q, id, "x").Batch(); err != nil {
						t.Fatalf("batch %d: %v", id, err)
					}
				}

				if !eventually(func() bool {
					row, err := manager.Query("SELECT COUNT(*) FROM users WHERE id IN (1, 3)").ReadRow()
					if err != nil {
						return false
					}
					var n int
					if err := row.Scan(&n); err != nil {
						return false
					}
					return n == 2 && manager.errorQueue.count() == 1
				}) {
					t.Fatalf("fallback did not commit rows 1,3 and dead-letter id=2 (DLQ count=%d)", manager.errorQueue.count())
				}

				if !hasEventType(getEvents(), EventBatchInlineFallback) {
					t.Error("expected EventBatchInlineFallback")
				}

				all := manager.errorQueue.all()
				if len(all) != 1 {
					t.Fatalf("dead-letter count = %d, want 1", len(all))
				}
				if je := all[0]; len(je.Statements) != 1 || je.Statements[0].Args[0] != 2 {
					t.Errorf("dead-letter entry = %v, want id=2 row", je.Statements)
				}
			},
		},
		{
			name: "inline retryable failure kept whole",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				getEvents := collectEvents(manager)
				setupTable(t, manager)

				row1 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{5, "a"}}
				row2 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{6, "b"}}
				combined := query{
					id:      nextJobID(),
					SQL:     "INSERT INTO users (id, name) VALUES (?, ?), (?, ?)",
					Args:    []any{5, "a", 6, "b"},
					inlined: []query{row1, row2},
				}
				injectCompletion(manager, bareQuery{query: combined},
					jobResult{id: combined.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

				if !eventually(func() bool { _, found := manager.RetryByID(combined.id); return found }) {
					t.Error("retryable combined group not captured in retry backlog")
				}
				for _, e := range getEvents() {
					if e.Type == EventBatchInlineFallback {
						t.Error("unexpected EventBatchInlineFallback for retryable failure")
						break
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestDiscardBatch(t *testing.T) {
	opts := DefaultOptions
	opts.BatchSize = 100
	opts.BatchTimeout = 10 * time.Second

	manager, err := New(testDSN(t), opts).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeResource(t, manager)
	setupTable(t, manager)

	var discardedCount int
	manager.SubscribeFiltered(func(e Event) { discardedCount = e.DiscardedCount },
		func(t EventType) bool { return t == EventBatchDiscarded })

	for i := range 3 {
		if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
			t.Fatalf("batch add %d: %v", i, err)
		}
	}

	if n := manager.DiscardBatch(); n != 3 {
		t.Errorf("DiscardBatch returned %d, want 3", n)
	}
	if discardedCount != 3 {
		t.Errorf("EventBatchDiscarded count = %d, want 3", discardedCount)
	}

	if err := manager.WaitForIdle(t.Context()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
		t.Errorf("discarded queries should not have executed; found %d rows", count)
	}

	errs := manager.Errors()
	if len(errs) != 3 {
		t.Fatalf("dead-letter queue has %d entries, want 3", len(errs))
	}
	for _, je := range errs {
		if !errors.Is(je.Err, ErrDiscarded) {
			t.Errorf("dead-letter entry err = %v, want ErrDiscarded", je.Err)
		}
	}
}
