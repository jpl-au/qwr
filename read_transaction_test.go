package qwr

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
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
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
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

		mgr, err := New(testDSN(t), opts).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		err = mgr.ReadTransaction(func(tx *sql.Tx) error { return nil }).Run()
		if !errors.Is(err, ErrReaderDisabled) {
			t.Errorf("got %v, want ErrReaderDisabled", err)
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

// TestReadTransactionHonoursUseContexts: with UseContexts enabled and no
// context supplied anywhere, ReadTransaction must still take the ctx-aware
// path so TransactionTimeout applies, exactly as every other execution shape's
// effectiveCtx does. Without it a wedged callback pins a reader-pool
// connection indefinitely.
func TestReadTransactionHonoursUseContexts(t *testing.T) {
	mgr := newTestMgr(t, Options{UseContexts: true, TransactionTimeout: 50 * time.Millisecond})
	defer mgr.Close()
	setupTable(t, mgr)

	err := mgr.ReadTransaction(func(tx *sql.Tx) error {
		time.Sleep(200 * time.Millisecond)
		var n int
		return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&n)
	}).Run()

	if err == nil {
		t.Fatal("read transaction outlived TransactionTimeout with UseContexts enabled, want a deadline error")
	}
}

func TestReadTransactionPanicWrapsErrJobPanicked(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	err := mgr.ReadTransaction(func(tx *sql.Tx) error {
		panic("boom")
	}).Run()
	if !errors.Is(err, ErrJobPanicked) {
		t.Errorf("ReadTransaction panic = %v, want ErrJobPanicked", err)
	}
}
