package qwr

import "testing"

// TestTransaction verifies transaction commit and rollback.
func TestTransaction(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	setupTable(t, mgr)

	t.Run("commit", func(t *testing.T) {
		tx := mgr.Transaction()
		tx.Add("INSERT INTO users (name) VALUES (?)", "Alice")

		if _, err := tx.Exec(); err != nil {
			t.Fatalf("exec failed: %v", err)
		}

		if count := readCount(t, mgr, "SELECT COUNT(*) FROM users"); count != 1 {
			t.Errorf("got %d rows after commit, want 1", count)
		}
	})

	t.Run("rollback", func(t *testing.T) {
		if _, err := mgr.Query("DELETE FROM users").Exec(); err != nil {
			t.Fatalf("clear table: %v", err)
		}

		// A transaction rolls back as one unit when any statement fails. The
		// second statement violates the primary-key constraint (id 1 is
		// inserted twice), so the whole transaction must roll back and neither
		// row may survive.
		tx := mgr.Transaction().
			Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Alice").
			Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Bob")

		if _, err := tx.Exec(); err == nil {
			t.Fatal("expected the constraint-violating transaction to fail, got nil error")
		}

		if count := readCount(t, mgr, "SELECT COUNT(*) FROM users"); count != 0 {
			t.Errorf("got %d rows after rollback, want 0 (the first insert must not survive)", count)
		}
	})
}

func TestTransactionPartialFailureResults(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	res, err := mgr.Transaction().
		Add("INSERT INTO users (id, name) VALUES (1, 'a')").
		Add("INSERT INTO nope (id) VALUES (1)").
		Add("INSERT INTO users (id, name) VALUES (2, 'b')").
		Write()
	if err == nil {
		t.Fatal("expected failing transaction to return an error")
	}
	if got := len(res.Results); got != 2 {
		t.Fatalf("Results len = %d, want 2", got)
	}
	for i, qr := range res.Results {
		if qr == nil {
			t.Fatalf("Results[%d] is nil", i)
		}
	}
	if res.Results[1].Error() == nil {
		t.Error("failed statement entry carries nil error")
	}
}
