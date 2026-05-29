package qwr

import (
	"errors"
	"testing"
)

// TestJobErrorCapturesStatement verifies the redesigned JobError (refactor §2.7)
// captures the failed query's statement, type, category, and attempt count when
// a terminal async failure routes to the dead-letter queue.
func TestJobErrorCapturesStatement(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	// Seed id=1, then an async duplicate insert violates the primary-key
	// constraint (terminal), routing one statement to the dead-letter queue.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Execute(); err != nil {
		t.Fatalf("seed: %v", err)
	}
	id, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "bob").Async()
	if err != nil {
		t.Fatalf("async: %v", err)
	}

	var je JobError
	if !eventually(func() bool {
		var ok bool
		je, ok = mgr.ErrorByID(id)
		return ok
	}) {
		t.Fatal("constraint failure not captured in the dead-letter queue")
	}

	if je.JobID != id {
		t.Errorf("JobID = %d, want %d", je.JobID, id)
	}
	if je.JobType != JobTypeQuery {
		t.Errorf("JobType = %v, want JobTypeQuery", je.JobType)
	}
	if len(je.Statements) != 1 {
		t.Fatalf("Statements len = %d, want 1", len(je.Statements))
	}
	if want := "INSERT INTO users (id, name) VALUES (?, ?)"; je.Statements[0].SQL != want {
		t.Errorf("Statements[0].SQL = %q, want %q", je.Statements[0].SQL, want)
	}
	if args := je.Statements[0].Args; len(args) != 2 || args[0] != 1 || args[1] != "bob" {
		t.Errorf("Statements[0].Args = %v, want [1 bob]", je.Statements[0].Args)
	}
	if je.Category != ErrorCategoryConstraint {
		t.Errorf("Category = %v, want ErrorCategoryConstraint", je.Category)
	}
	if je.Attempt != 0 {
		t.Errorf("Attempt = %d, want 0", je.Attempt)
	}
	if je.Retriable() {
		t.Error("a constraint failure should be terminal, not retriable")
	}
}

// TestTransactionGroupRoutesToDLQ verifies a declarative transaction submitted
// via Submit() that fails terminally is captured as one grouped dead-letter
// entry holding every statement it bundled (refactor §2.7 / §2.8).
func TestTransactionGroupRoutesToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Execute(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// The second statement violates the primary-key constraint, so the whole
	// transaction rolls back and routes to the dead-letter queue as one entry.
	tx := mgr.Transaction().
		Add("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").
		Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "carol")
	id := tx.ID()
	tx.Submit()

	var je JobError
	if !eventually(func() bool {
		var ok bool
		je, ok = mgr.ErrorByID(id)
		return ok
	}) {
		t.Fatal("failed transaction not captured in the dead-letter queue")
	}

	if je.JobType != JobTypeTransaction {
		t.Errorf("JobType = %v, want JobTypeTransaction", je.JobType)
	}
	if len(je.Statements) != 2 {
		t.Fatalf("Statements len = %d, want 2 (the whole group)", len(je.Statements))
	}
	if je.Statements[1].Args[0] != 1 {
		t.Errorf("second statement args = %v, want the conflicting row", je.Statements[1].Args)
	}
}

// TestOperationFailureRoutesToDLQ verifies a failed async maintenance/backup
// operation is captured in the dead-letter queue as the async backstop (§2.6),
// tagged JobTypeOperation and carrying no statements.
func TestOperationFailureRoutesToDLQ(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	op := &opJob{jobID: 4242, events: mgr.events}
	mgr.route(completion{
		job:      op,
		result:   jobResult{id: 4242, err: errors.New("vacuum failed")},
		dispatch: DispatchAsync,
	})

	je, found := mgr.ErrorByID(4242)
	if !found {
		t.Fatal("operation failure not captured in the dead-letter queue")
	}
	if je.JobType != JobTypeOperation {
		t.Errorf("JobType = %v, want JobTypeOperation", je.JobType)
	}
	if len(je.Statements) != 0 {
		t.Errorf("operation entry should have no statements, got %d", len(je.Statements))
	}
}
