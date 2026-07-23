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
