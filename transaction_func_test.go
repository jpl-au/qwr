package qwr

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func TestTransactionFunc(t *testing.T) {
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

				result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					if _, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "Alice"); err != nil {
						return nil, err
					}
					var count int
					if err := tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&count); err != nil {
						return nil, err
					}
					return count, nil
				}).Exec()
				if err != nil {
					t.Fatalf("exec failed: %v", err)
				}
				if result.Value.(int) != 1 {
					t.Errorf("value = %v, want 1", result.Value)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 1 {
					t.Errorf("got %d rows, want 1", count)
				}
			},
		},
		{
			name: "rollback on callback error",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				sentinel := errors.New("intentional error")
				_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					if _, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "Bob"); err != nil {
						return nil, err
					}
					return nil, sentinel
				}).Exec()
				if !errors.Is(err, sentinel) {
					t.Fatalf("err = %v, want sentinel", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
					t.Errorf("got %d rows, want 0", count)
				}
			},
		},
		{
			name: "interleaved read and write",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "seed").Exec(); err != nil {
					t.Fatalf("seed insert: %v", err)
				}

				result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					var maxID int
					if err := tx.QueryRow("SELECT COALESCE(MAX(id), 0) FROM users").Scan(&maxID); err != nil {
						return nil, err
					}
					if _, err := tx.Exec("INSERT INTO users (id, name) VALUES (?, ?)", maxID+100, "derived"); err != nil {
						return nil, err
					}
					return maxID + 100, nil
				}).Exec()
				if err != nil {
					t.Fatalf("exec failed: %v", err)
				}

				insertedID := result.Value.(int)
				if insertedID < 100 {
					t.Errorf("inserted id = %d, want >= 100", insertedID)
				}
				row, err := manager.Query("SELECT name FROM users WHERE id = ?", insertedID).ReadRow()
				if err != nil {
					t.Fatalf("read derived row: %v", err)
				}
				var name string
				if err := row.Scan(&name); err != nil {
					t.Fatalf("scan derived name: %v", err)
				}
				if name != "derived" {
					t.Errorf("name = %q, want derived", name)
				}
			},
		},
		{
			name: "direct Write",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					_, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "direct")
					return "ok", err
				}).Write()
				if err != nil {
					t.Fatalf("write failed: %v", err)
				}
				if result.Value.(string) != "ok" {
					t.Errorf("value = %v, want ok", result.Value)
				}
			},
		},
		{
			name: "with context",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					_, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "ctx")
					return "done", err
				}).WithContext(t.Context()).Exec()
				if err != nil {
					t.Fatalf("exec failed: %v", err)
				}
				if result.Value.(string) != "done" {
					t.Errorf("value = %v, want done", result.Value)
				}
			},
		},
		{
			name: "panic on Write rolls back and wraps ErrJobPanicked",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					if _, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "panic"); err != nil {
						return nil, err
					}
					panic("boom")
				}).Write()
				if !errors.Is(err, ErrJobPanicked) || !strings.Contains(err.Error(), "panicked") {
					t.Fatalf("err = %v, want ErrJobPanicked", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users"); count != 0 {
					t.Errorf("got %d rows, want 0", count)
				}
			},
		},
		{
			name: "panic on Exec keeps worker alive",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					if _, err := tx.Exec("INSERT INTO users (name) VALUES (?)", "panic"); err != nil {
						return nil, err
					}
					panic("boom")
				}).Exec()
				if !errors.Is(err, ErrJobPanicked) || !strings.Contains(err.Error(), "panicked") {
					t.Fatalf("err = %v, want ErrJobPanicked", err)
				}

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "after-panic").Exec(); err != nil {
					t.Fatalf("worker died after panic: %v", err)
				}
				if count := readCount(t, manager, "SELECT COUNT(*) FROM users WHERE name = ?", "after-panic"); count != 1 {
					t.Errorf("got %d rows, want 1", count)
				}
			},
		},
		{
			name: "result metadata",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				tf := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
					return 42, nil
				})
				if tf.ID() == "" {
					t.Error("expected non-empty TransactionFunc.ID")
				}
				result, err := tf.Exec()
				if err != nil {
					t.Fatalf("exec failed: %v", err)
				}
				if result.ID() != tf.ID() {
					t.Errorf("result.ID() = %q, want %q", result.ID(), tf.ID())
				}
				if result.Duration() <= 0 {
					t.Errorf("Duration() = %v, want positive", result.Duration())
				}
				if result.Error() != nil {
					t.Errorf("unexpected error: %v", result.Error())
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
