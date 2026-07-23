package qwr

import (
	"path/filepath"
	"testing"

	"github.com/jpl-au/qwr/checkpoint"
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

	if err := mgr.Checkpoint(checkpoint.None, "not a valid schema!").Exec(); err == nil {
		t.Error("Checkpoint(checkpoint.None) accepted an invalid schema name; every other maintenance path rejects it")
	}
}
