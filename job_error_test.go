package qwr

import "testing"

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
