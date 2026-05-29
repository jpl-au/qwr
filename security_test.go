package qwr

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jpl-au/qwr/backup"
)

// TestBuildDSNNoPragmaInjection verifies that a path carrying a smuggled
// _pragma is not honoured as a live DSN parameter. The malicious pragma sets
// user_version to 999; with the separator fix it stays part of the filename, so
// the opened database keeps the default user_version of 0.
func TestBuildDSNNoPragmaInjection(t *testing.T) {
	malicious := filepath.Join(t.TempDir(), "data.db") + "?_pragma=user_version(999)"

	mgr, err := New(malicious).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	row, err := mgr.Query("PRAGMA user_version").ReadRow()
	if err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	var v int
	if err := row.Scan(&v); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if v == 999 {
		t.Errorf("smuggled _pragma=user_version(999) was honoured; DSN injection not prevented")
	}
}

// TestBackupVacuumQuoteInPath verifies that a single quote in the backup
// destination is escaped rather than breaking out of the VACUUM INTO string
// literal. With the fix the backup succeeds and the (oddly named) file exists.
func TestBackupVacuumQuoteInPath(t *testing.T) {
	mgr, err := New(filepath.Join(t.TempDir(), "src.db")).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (a)").Execute(); err != nil {
		t.Fatalf("create table: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "we'ird.db")
	if err := mgr.Backup(dest, backup.Vacuum).Write(); err != nil {
		t.Fatalf("backup to a quoted path failed (quote not escaped?): %v", err)
	}
	if _, err := os.Stat(dest); err != nil {
		t.Errorf("backup file not created at %q: %v", dest, err)
	}
}
