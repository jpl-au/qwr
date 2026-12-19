package qwr

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

// TestMaintenanceMainDatabase runs each maintenance operation against the main
// database (no schema argument) on an open manager. Regression test: the
// no-schema forms once built "PRAGMAwal_checkpoint(...)" (missing space after
// PRAGMA) and always failed with a syntax error; only the schema-qualified
// forms were covered.
func TestMaintenanceMainDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "maint.db")
	mgr, err := New(path).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if err := mgr.Checkpoint(checkpoint.Truncate).Exec(); err != nil {
		t.Errorf("Checkpoint on main database: %v", err)
	}
	if err := mgr.IncrementalVacuum(10).Exec(); err != nil {
		t.Errorf("IncrementalVacuum on main database: %v", err)
	}
	if err := mgr.Vacuum().Exec(); err != nil {
		t.Errorf("Vacuum on main database: %v", err)
	}
}

// TestCheckpointNoneStillValidatesSchema: every other maintenance path routes
// an invalid schema name to buildErr, but the checkpoint.None short-circuit
// returns before validation, so a typo'd schema silently reports success.
func TestCheckpointNoneStillValidatesSchema(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	if err := mgr.Checkpoint(checkpoint.None, "not a valid schema!").Exec(); !errors.Is(err, ErrInvalidSchema) {
		t.Errorf("Checkpoint(None, bad schema) = %v, want ErrInvalidSchema", err)
	}
}

func TestMaintenanceValidation(t *testing.T) {
	t.Run("invalid checkpoint mode rejected", func(t *testing.T) {
		mainDB := filepath.Join(t.TempDir(), "main.db")

		_, err := New(mainDB).
			Writer(profile.WriteBalanced()).
			Checkpoint("INVALID; DROP TABLE x").
			Open()
		if !errors.Is(err, checkpoint.ErrInvalidMode) {
			t.Errorf("Open with invalid checkpoint = %v, want checkpoint.ErrInvalidMode", err)
		}

		mgr, err := New(mainDB).Writer(profile.WriteBalanced()).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if err := mgr.Checkpoint("INVALID; DROP TABLE x").Exec(); !errors.Is(err, checkpoint.ErrInvalidMode) {
			t.Errorf("Checkpoint with invalid mode = %v, want checkpoint.ErrInvalidMode", err)
		}
	})

	t.Run("invalid schema rejected", func(t *testing.T) {
		mgr := newTestMgr(t, DefaultOptions)
		defer mgr.Close()

		for _, s := range []string{"schema; DROP TABLE x", "has spaces", "1startsdigit"} {
			if err := mgr.Vacuum(s).Exec(); !errors.Is(err, ErrInvalidSchema) {
				t.Errorf("Vacuum(%q) = %v, want ErrInvalidSchema", s, err)
			}
			if err := mgr.IncrementalVacuum(0, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
				t.Errorf("IncrementalVacuum(%q) = %v, want ErrInvalidSchema", s, err)
			}
			if err := mgr.Checkpoint(checkpoint.Passive, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
				t.Errorf("Checkpoint(%q) = %v, want ErrInvalidSchema", s, err)
			}
		}
	})
}
