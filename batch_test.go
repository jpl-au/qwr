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

// TestBatchBestEffort verifies the auto-batcher is best-effort, not atomic: a
// failing statement isolates to itself, the other members still commit, and the
// failure lands in the dead-letter queue.
func TestBatchBestEffort(t *testing.T) {
	opts := DefaultOptions
	opts.BatchSize = 2 // flush as soon as both statements are queued

	mgr, err := New(testDSN(t), opts).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	// Seed id 1 so the duplicate below is a terminal constraint failure.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// One good insert (id 2) and one duplicate (id 1) in the same batch.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").Batch(); err != nil {
		t.Fatalf("batch good: %v", err)
	}
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "dup").Batch(); err != nil {
		t.Fatalf("batch dup: %v", err)
	}

	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait for idle: %v", err)
	}

	// The good member committed despite its batch-mate failing.
	row, err := mgr.Query("SELECT name FROM users WHERE id = ?", 2).ReadRow()
	if err != nil {
		t.Fatalf("read id 2: %v", err)
	}
	var name string
	if err := row.Scan(&name); err != nil {
		t.Fatalf("the good batch member did not commit (best-effort): %v", err)
	}

	// The failed member surfaced in the dead-letter queue.
	if !eventually(func() bool { return len(mgr.Errors()) == 1 }) {
		t.Errorf("failed batch member not captured in the dead-letter queue (got %d)", len(mgr.Errors()))
	}
}

// TestDiscardBatch verifies DiscardBatch drops the pending buffer: the queries
// never execute, each surfaces as ErrDiscarded in the dead-letter queue, and
// EventBatchDiscarded carries the count.
func TestDiscardBatch(t *testing.T) {
	opts := DefaultOptions
	opts.BatchSize = 100 // large, so the adds below never auto-flush
	opts.BatchTimeout = 10 * time.Second

	mgr, err := New(testDSN(t), opts).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	var discardedCount int
	mgr.SubscribeFiltered(func(e Event) { discardedCount = e.DiscardedCount },
		func(t EventType) bool { return t == EventBatchDiscarded })

	for i := range 3 {
		if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", i).Batch(); err != nil {
			t.Fatalf("batch add %d: %v", i, err)
		}
	}

	if n := mgr.DiscardBatch(); n != 3 {
		t.Errorf("DiscardBatch returned %d, want 3", n)
	}
	if discardedCount != 3 {
		t.Errorf("EventBatchDiscarded count = %d, want 3", discardedCount)
	}

	// The discarded queries never ran.
	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	var count int
	if err := row.Scan(&count); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if count != 0 {
		t.Errorf("discarded queries should not have executed; found %d rows", count)
	}

	// Each surfaced as ErrDiscarded in the dead-letter queue.
	errs := mgr.Errors()
	if len(errs) != 3 {
		t.Fatalf("dead-letter queue has %d entries, want 3", len(errs))
	}
	for _, je := range errs {
		if !errors.Is(je.Err, ErrDiscarded) {
			t.Errorf("dead-letter entry err = %v, want ErrDiscarded", je.Err)
		}
	}
}

// TestBatchFlushSaturationRoutesToDLQ verifies that when a flush cannot place
// its batch on a saturated queue, the queries route to the dead-letter queue
// rather than being silently dropped.
func TestBatchFlushSaturationRoutesToDLQ(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	// An actor with a zero-capacity queue and no running loop: every submit
	// times out promptly.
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
}

// TestBatchTimeout verifies batches flush after timeout using synctest.
func TestBatchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 10 // Large batch size
		opts.BatchTimeout = 100 * time.Millisecond

		mgr := newTestMgr(t, opts)
		defer mgr.Close()

		setupTable(t, mgr)

		// Add a single query (won't reach batch size)
		_, err := mgr.Query(
			"INSERT INTO users (name) VALUES (?)",
			"Alice",
		).Batch()
		if err != nil {
			t.Fatalf("batch add failed: %v", err)
		}

		// Wait for batch timeout to trigger
		time.Sleep(opts.BatchTimeout * 2)
		synctest.Wait()

		// Verify the batch was flushed
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			t.Fatalf("count query failed: %v", err)
		}

		var count int
		if err := row.Scan(&count); err != nil {
			t.Fatalf("scan failed: %v", err)
		}

		if count != 1 {
			t.Errorf("got %d rows, want 1 (batch should have flushed)", count)
		}
	})
}

// TestBatchSize verifies batches flush when size is reached using synctest.
func TestBatchSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 3
		opts.BatchTimeout = 10 * time.Second // Long timeout

		mgr := newTestMgr(t, opts)
		defer mgr.Close()

		setupTable(t, mgr)

		// Add exactly BatchSize queries
		for i := range opts.BatchSize {
			_, err := mgr.Query(
				"INSERT INTO users (name) VALUES (?)",
				"User",
			).Batch()
			if err != nil {
				t.Fatalf("batch add %d failed: %v", i, err)
			}
		}

		// Wait for all goroutines to settle (deterministic, no flaky sleep)
		synctest.Wait()

		// Verify all rows were written
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			t.Fatalf("count query failed: %v", err)
		}

		var count int
		if err := row.Scan(&count); err != nil {
			t.Fatalf("scan failed: %v", err)
		}

		if count != opts.BatchSize {
			t.Errorf("got %d rows, want %d (batch should have flushed)", count, opts.BatchSize)
		}
	})
}

// TestBatchAfterCloseRejected verifies Batch() refuses work once the manager
// has closed, like every other write verb. Regression test: it used to check
// neither the worker nor the closed flag, accepting the query and reporting
// success while the write silently never ran.
func TestBatchAfterCloseRejected(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	setupTable(t, mgr)

	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	id, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "x").Batch()
	if !errors.Is(err, ErrManagerClosed) {
		t.Errorf("Batch after Close = (%s, %v), want ErrManagerClosed", id, err)
	}
}

// TestDroppedBatchKeepsCallerJobIDs: when a batch flush cannot submit (queue
// saturated), the members are dead-lettered, but a combined inline group is
// recorded only under the combiner's synthetic job ID, which no caller holds.
// The shutdown abandonment path already expands the group so callers can look
// up the IDs they were given; the submit-failure path must do the same.
func TestDroppedBatchKeepsCallerJobIDs(t *testing.T) {
	// A large BatchSize keeps the flush off the Batch() call path (a
	// size-triggered flush returns its submit error to that caller); the timer
	// flush is the fire-and-forget path that must dead-letter what it drops.
	mgr := newTestMgr(t, Options{WorkerQueueDepth: 1, QueueSubmitTimeout: 50 * time.Millisecond, BatchSize: 10, BatchTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { mgr.Close() })
	setupTable(t, mgr)

	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	// Fill the single queue slot so the flush's submit times out.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (100, 'x')").Async(); err != nil {
		t.Fatalf("Async: %v", err)
	}

	id1, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "a").Batch()
	if err != nil {
		t.Fatalf("Batch 1: %v", err)
	}
	id2, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "b").Batch()
	if err != nil {
		t.Fatalf("Batch 2: %v", err)
	}

	if !eventually(func() bool {
		_, f1 := mgr.ErrorByID(id1)
		_, f2 := mgr.ErrorByID(id2)
		return f1 && f2
	}) {
		t.Fatal("dropped batch members are not findable under their Batch() job IDs; they were dead-lettered only under the synthetic combined ID")
	}
}

// TestBatchRejectsPerQueryContext pins the boundary between the two execution
// paths and batching: batch execution always runs on the bare path, so a
// per-call WithContext is an explicit request Batch cannot honour and is
// refused with ErrBatchContextNotSupported rather than silently ignored. The
// manager-wide UseContexts default is a blanket mode, not a per-query ask, so
// batching under it stays accepted and simply runs bare.
func TestBatchRejectsPerQueryContext(t *testing.T) {
	t.Run("per-call context refused", func(t *testing.T) {
		mgr := newTestMgr(t, Options{BatchSize: 10, BatchTimeout: 50 * time.Millisecond})
		defer mgr.Close()
		setupTable(t, mgr)

		_, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'batched')").
			WithContext(context.Background()).Batch()
		if !errors.Is(err, ErrBatchContextNotSupported) {
			t.Fatalf("Batch with per-call context = %v, want ErrBatchContextNotSupported", err)
		}

		// The refused query must not have been buffered or executed.
		if n := mgr.DiscardBatch(); n != 0 {
			t.Fatalf("refused query was buffered anyway (pending=%d)", n)
		}
		if got := readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE id = 1"); got != 0 {
			t.Fatalf("refused query executed anyway (count=%d)", got)
		}
	})

	t.Run("manager-wide UseContexts still batches", func(t *testing.T) {
		mgr := newTestMgr(t, Options{BatchSize: 10, BatchTimeout: 50 * time.Millisecond, UseContexts: true})
		defer mgr.Close()
		setupTable(t, mgr)

		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (2, 'blanket')").Batch(); err != nil {
			t.Fatalf("Batch under manager-wide UseContexts: %v", err)
		}
		if !eventually(func() bool { return readCount(t, mgr, "SELECT COUNT(*) FROM users WHERE id = 2") == 1 }) {
			t.Fatal("batched query under manager-wide UseContexts did not execute")
		}
	})
}

// panicArg is a bind argument whose conversion panics inside database/sql.
type panicArg struct{}

func (panicArg) Value() (driver.Value, error) { panic("injected batch panic") }

// TestBatchPanicIsolation verifies that statements committed before a panic in
// a batch are not re-applied or reported as failed.
func TestBatchPanicIsolation(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 4, BatchTimeout: 50 * time.Millisecond})
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (v TEXT)").Exec(); err != nil {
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
		if _, err := mgr.Query(q.sql, q.args...).Batch(); err != nil {
			t.Fatalf("Batch %d: %v", i, err)
		}
	}

	if !eventually(func() bool { return len(mgr.Errors()) >= 2 }) {
		t.Fatalf("failure queue has %d entries, want 2", len(mgr.Errors()))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	if got := len(mgr.Errors()); got != 2 {
		t.Errorf("failure queue has %d entries, want 2: %+v", got, mgr.Errors())
	}
	for _, v := range []string{"v1", "v2"} {
		if got := readCount(t, mgr, "SELECT COUNT(*) FROM t WHERE v = '"+v+"'"); got != 1 {
			t.Errorf("%s appears %d times, want 1", v, got)
		}
	}
	if got := readCount(t, mgr, "SELECT COUNT(*) FROM t WHERE v = 'v3'"); got != 0 {
		t.Errorf("v3 was written %d times, want 0", got)
	}
}

// TestBatchInlineFallback verifies inline INSERT defaults, terminal-failure
// per-row fallback, and retriable group retention.
func TestBatchInlineFallback(t *testing.T) {
	t.Run("defaults on", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		if mgr.options.Inline != InlineOn {
			t.Errorf("Inline = %v, want InlineOn", mgr.options.Inline)
		}
	})

	t.Run("terminal failure fans out per row", func(t *testing.T) {
		mgr := newTestMgr(t, Options{Inline: InlineOn, BatchSize: 3})
		getEvents := collectEvents(mgr)
		defer mgr.Close()
		setupTable(t, mgr)

		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "seed").Exec(); err != nil {
			t.Fatalf("seed: %v", err)
		}

		const sql = "INSERT INTO users (id, name) VALUES (?, ?)"
		for _, id := range []int{1, 2, 3} {
			if _, err := mgr.Query(sql, id, "x").Batch(); err != nil {
				t.Fatalf("batch %d: %v", id, err)
			}
		}

		if !eventually(func() bool {
			row, err := mgr.Query("SELECT COUNT(*) FROM users WHERE id IN (1, 3)").ReadRow()
			if err != nil {
				return false
			}
			var n int
			if err := row.Scan(&n); err != nil {
				return false
			}
			return n == 2 && mgr.errorQueue.count() == 1
		}) {
			t.Fatalf("fallback did not commit rows 1,3 and dead-letter id=2 (DLQ count=%d)", mgr.errorQueue.count())
		}

		if !hasEventType(getEvents(), EventBatchInlineFallback) {
			t.Error("expected EventBatchInlineFallback")
		}

		all := mgr.errorQueue.all()
		if len(all) != 1 {
			t.Fatalf("dead-letter count = %d, want 1", len(all))
		}
		if je := all[0]; len(je.Statements) != 1 || je.Statements[0].Args[0] != 2 {
			t.Errorf("dead-letter entry = %v, want id=2 row", je.Statements)
		}
	})

	t.Run("retriable failure kept whole", func(t *testing.T) {
		mgr := newTestMgr(t, Options{})
		defer mgr.Close()
		getEvents := collectEvents(mgr)
		setupTable(t, mgr)

		row1 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{5, "a"}}
		row2 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{6, "b"}}
		combined := query{
			id:      nextJobID(),
			SQL:     "INSERT INTO users (id, name) VALUES (?, ?), (?, ?)",
			Args:    []any{5, "a", 6, "b"},
			inlined: []query{row1, row2},
		}
		injectCompletion(mgr, bareQuery{query: combined},
			jobResult{id: combined.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

		if !eventually(func() bool { _, found := mgr.RetryByID(combined.id); return found }) {
			t.Error("retriable combined group not captured in retry backlog")
		}
		for _, e := range getEvents() {
			if e.Type == EventBatchInlineFallback {
				t.Error("unexpected EventBatchInlineFallback for retriable failure")
				break
			}
		}
	})
}
