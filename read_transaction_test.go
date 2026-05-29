package qwr

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

// TestReadTransaction covers snapshot reads, the no-reader rejection, and error
// propagation from the callback.
func TestReadTransaction(t *testing.T) {
	t.Run("snapshot reads", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "test.db")
		mgr, err := New(path, DefaultOptions).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		setupTable(t, mgr)
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Execute(); err != nil {
			t.Fatalf("insert: %v", err)
		}

		var name string
		var count int
		err = mgr.ReadTransaction(func(tx *sql.Tx) error {
			if err := tx.QueryRow("SELECT name FROM users WHERE id = ?", 1).Scan(&name); err != nil {
				return err
			}
			return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&count)
		}).Run()
		if err != nil {
			t.Fatalf("read transaction: %v", err)
		}
		if name != "alice" || count != 1 {
			t.Errorf("got name=%q count=%d, want alice/1", name, count)
		}
	})

	t.Run("no reader configured", func(t *testing.T) {
		opts := DefaultOptions
		opts.EnableReader = false

		mgr, err := New(":memory:", opts).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		err = mgr.ReadTransaction(func(tx *sql.Tx) error { return nil }).Run()
		if !errors.Is(err, ErrNoReaderConfigured) {
			t.Errorf("got %v, want ErrNoReaderConfigured", err)
		}
	})

	t.Run("callback error propagates", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "test.db")
		mgr, err := New(path, DefaultOptions).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		setupTable(t, mgr)

		sentinel := errors.New("callback boom")
		err = mgr.ReadTransaction(func(tx *sql.Tx) error { return sentinel }).Run()
		if !errors.Is(err, sentinel) {
			t.Errorf("got %v, want sentinel", err)
		}
	})
}
