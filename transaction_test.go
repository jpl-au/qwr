package qwr

import "testing"

func TestTransaction(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "commit",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				tx := manager.Transaction()
				tx.Add("INSERT INTO users (name) VALUES (?)", "Alice")
				if _, err := tx.Exec(); err != nil {
					t.Fatalf("exec failed: %v", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 1 {
					t.Errorf("got %d rows after commit, want 1", count)
				}
			},
		},
		{
			name: "rollback on constraint error",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				tx := manager.Transaction().
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Alice").
					Add("INSERT INTO users (id, name) VALUES (?, ?)", 1, "Bob")
				if _, err := tx.Exec(); err == nil {
					t.Fatal("expected constraint-violating transaction to fail")
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
					t.Errorf("got %d rows after rollback, want 0", count)
				}
			},
		},
		{
			name: "partial failure returns no nil result holes",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				res, err := manager.Transaction().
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
