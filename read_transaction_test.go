package qwr

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestReadTransaction(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "consistent snapshot",
			run: func(t *testing.T) {
				manager, err := New(filepath.Join(t.TempDir(), "test.db"), DefaultOptions).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				var count int
				var name string
				err = manager.ReadTransaction(func(tx *sql.Tx) error {
					if err := tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&count); err != nil {
						return err
					}
					return tx.QueryRow("SELECT name FROM users WHERE id = 1").Scan(&name)
				}).Run()
				if err != nil {
					t.Fatalf("ReadTransaction: %v", err)
				}
				if count != 1 || name != "alice" {
					t.Errorf("got (%d, %q), want (1, alice)", count, name)
				}
			},
		},
		{
			name: "reader disabled returns ErrReaderDisabled",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.EnableReader = false
				manager, err := New(filepath.Join(t.TempDir(), "test.db"), opts).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				err = manager.ReadTransaction(func(tx *sql.Tx) error { return nil }).Run()
				if !errors.Is(err, ErrReaderDisabled) {
					t.Errorf("got %v, want ErrReaderDisabled", err)
				}
			},
		},
		{
			name: "callback error propagates",
			run: func(t *testing.T) {
				manager, err := New(filepath.Join(t.TempDir(), "test.db"), DefaultOptions).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				sentinel := errors.New("callback boom")
				err = manager.ReadTransaction(func(tx *sql.Tx) error { return sentinel }).Run()
				if !errors.Is(err, sentinel) {
					t.Errorf("got %v, want sentinel", err)
				}
			},
		},
		{
			name: "honours TransactionTimeout under UseContexts",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{UseContexts: true, TransactionTimeout: 50 * time.Millisecond})
				defer closeResource(t, manager)
				setupTable(t, manager)

				err := manager.ReadTransaction(func(tx *sql.Tx) error {
					time.Sleep(200 * time.Millisecond)
					var n int
					return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&n)
				}).Run()
				if err == nil {
					t.Fatal("read transaction outlived TransactionTimeout")
				}
			},
		},
		{
			name: "WithContext cancels execution",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)
				setupTable(t, manager)

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				err := manager.ReadTransaction(func(tx *sql.Tx) error {
					var n int
					return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&n)
				}).WithContext(ctx).Run()
				if !errors.Is(err, context.Canceled) {
					t.Errorf("got %v, want context.Canceled", err)
				}
			},
		},
		{
			name: "callback panic wraps ErrJobPanicked",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				err := manager.ReadTransaction(func(tx *sql.Tx) error {
					panic("boom")
				}).Run()
				if !errors.Is(err, ErrJobPanicked) {
					t.Errorf("got %v, want ErrJobPanicked", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
