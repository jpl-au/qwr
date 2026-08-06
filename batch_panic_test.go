package qwr

import (
	"context"
	"database/sql/driver"
	"testing"
	"time"
)

// panicArg is a bind argument whose conversion panics inside database/sql,
// injecting a real panic into batch execution with no test seam in the
// production code.
type panicArg struct{}

// Value implements driver.Valuer by panicking.
func (panicArg) Value() (driver.Value, error) { panic("injected batch panic") }

// TestBatchPanicDoesNotReapplyCommittedMembers: every batch statement commits
// in its own implicit transaction, so members that ran before a panic have
// already applied. Panic recovery must keep the partial results and route only
// the members that did not commit; discarding them routes the whole batch as
// failed, and an inlined group's fallback then resubmits rows that are already
// in the table.
func TestBatchPanicDoesNotReapplyCommittedMembers(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 4, BatchTimeout: 50 * time.Millisecond})
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (v TEXT)").Exec(); err != nil {
		t.Fatalf("create: %v", err)
	}

	// Two identical INSERTs inline into one combined member and commit first;
	// the panicking member follows; the final member never runs. The comments
	// keep the last two statements out of the inline group.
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

	// Both non-committed members must surface in the failure queues rather
	// than vanish. Idle after that means any (faulty) resubmission has also
	// landed, so the row counts below are stable.
	if !eventually(func() bool { return len(mgr.Errors()) >= 2 }) {
		t.Fatalf("failure queue has %d entries, want 2 (the panicked member and the member that never ran)",
			len(mgr.Errors()))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	// Exactly two: more would mean a committed member was over-reported as
	// failed alongside the two that genuinely did not commit.
	if got := len(mgr.Errors()); got != 2 {
		t.Errorf("failure queue has %d entries, want exactly 2: %+v", got, mgr.Errors())
	}

	for _, v := range []string{"v1", "v2"} {
		if got := readCount(t, mgr, "SELECT COUNT(*) FROM t WHERE v = '"+v+"'"); got != 1 {
			t.Errorf("%s appears %d times, want 1: a committed batch member was re-applied after the panic", v, got)
		}
	}
	if got := readCount(t, mgr, "SELECT COUNT(*) FROM t WHERE v = 'v3'"); got != 0 {
		t.Errorf("v3 was written %d times, but its statement never ran and must only be recorded as failed", got)
	}
}
