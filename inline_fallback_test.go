package qwr

import "testing"

// TestInlineDefaultsOn verifies inlining is on by default after normalisation
// (refactor §2.10).
func TestInlineDefaultsOn(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	if mgr.options.Inline != InlineOn {
		t.Errorf("Inline = %v, want InlineOn by default", mgr.options.Inline)
	}
}

// TestInlineFallbackOnTerminalFailure verifies that when an auto-inlined INSERT
// group fails terminally, the router resubmits the originals individually: the
// good rows commit, only the conflicting row lands in the dead-letter queue, and
// EventBatchInlineFallback is emitted (refactor §2.7 / §2.10).
func TestInlineFallbackOnTerminalFailure(t *testing.T) {
	mgr := newTestMgr(t, Options{Inline: InlineOn, BatchSize: 3})
	getEvents := collectEvents(mgr)
	defer mgr.Close()
	setupTable(t, mgr)

	// Seed id=2 so the batched insert of id=2 violates the primary key.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "seed").Exec(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Three identical-SQL inserts combine into one multi-row INSERT; id=2
	// conflicts, so the whole combined statement fails terminally.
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
		return n == 2 && mgr.errorQueue.Count() == 1
	}) {
		t.Fatalf("fallback did not land rows 1,3 and dead-letter id=2 (rows committed differ; DLQ count=%d)", mgr.errorQueue.Count())
	}

	if !hasEventType(getEvents(), EventBatchInlineFallback) {
		t.Error("expected EventBatchInlineFallback")
	}

	// The single dead-letter entry is the conflicting row, resubmitted alone.
	all := mgr.errorQueue.GetAll()
	if len(all) != 1 {
		t.Fatalf("dead-letter count = %d, want 1", len(all))
	}
	if je := all[0]; len(je.Statements) != 1 || je.Statements[0].Args[0] != 2 {
		t.Errorf("dead-letter entry = %v, want the id=2 row", je.Statements)
	}
}

// TestRetriableInlinedFailureNotFannedOutByDefault: the README promises "a
// retriable failure (busy/locked) retries the combined group as-is". With the
// default config (AutoRetry off) MaxRetries stays 0, so the retry-as-group
// branch is unreachable and every transient failure immediately fans out
// per-row into an already-contended writer.
func TestRetriableInlinedFailureNotFannedOutByDefault(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	getEvents := collectEvents(mgr)
	setupTable(t, mgr)

	row1 := Query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{5, "a"}, async: true}
	row2 := Query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{6, "b"}, async: true}
	combined := Query{
		id:      nextJobID(),
		SQL:     "INSERT INTO users (id, name) VALUES (?, ?), (?, ?)",
		Args:    []any{5, "a", 6, "b"},
		async:   true,
		inlined: []Query{row1, row2},
	}
	injectCompletion(mgr, bareQuery{Query: combined},
		jobResult{id: combined.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

	// With AutoRetry off the group must still be captured as one unit for
	// manual retry, not exploded per-row.
	if !eventually(func() bool { _, found := mgr.RetryByID(combined.id); return found }) {
		t.Error("retriable combined-group failure was not captured for retry as a group")
	}
	for _, e := range getEvents() {
		if e.Type == EventBatchInlineFallback {
			t.Error("EventBatchInlineFallback fired for a retriable failure: the group was fanned out per-row instead of being retried as-is")
			break
		}
	}
}
