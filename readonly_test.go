package qwr

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jpl-au/qwr/profile"
)

// seedForeignDB creates a database in rollback-journal mode, standing in for
// a file another application owns. Returns its path.
func seedForeignDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "foreign.db")

	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec(`PRAGMA journal_mode = DELETE;
		CREATE TABLE msg(id INTEGER PRIMARY KEY, body TEXT);
		INSERT INTO msg(body) VALUES ('hello'), ('world');`); err != nil {
		t.Fatalf("seed exec: %v", err)
	}
	return path
}

// journalMode reads the journal mode of the database at path without
// modifying it.
func journalMode(t *testing.T, path string) string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatalf("inspect open: %v", err)
	}
	defer db.Close()

	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatalf("read journal_mode: %v", err)
	}
	return mode
}

// TestReadOnlyProfileLeavesForeignDatabaseUntouched is the guarantee that
// makes profile.ReadOnly worth having: opening a database qwr does not own
// must not write to it.
func TestReadOnlyProfileLeavesForeignDatabaseUntouched(t *testing.T) {
	path := seedForeignDB(t)

	manager, err := New("file:" + path + "?mode=ro").
		EnableWriter(false).
		Reader(profile.ReadOnly()).
		Open()
	if err != nil {
		t.Fatalf("open with ReadOnly profile: %v", err)
	}
	defer manager.Close()

	var bodies []string
	err = manager.Query("SELECT body FROM msg ORDER BY id").ReadClose(func(rows *sql.Rows) error {
		for rows.Next() {
			var body string
			if err := rows.Scan(&body); err != nil {
				return err
			}
			bodies = append(bodies, body)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatalf("query foreign database: %v", err)
	}
	if strings.Join(bodies, ",") != "hello,world" {
		t.Errorf("rows = %v, want [hello world]", bodies)
	}

	if mode := journalMode(t, path); mode != "delete" {
		t.Errorf("journal_mode = %q after open, want %q: qwr rewrote a database it does not own", mode, "delete")
	}
	if _, err := os.Stat(path + "-wal"); err == nil {
		t.Error("WAL file created alongside a database qwr does not own")
	}
}

// TestReadBalancedRewritesForeignDatabase pins the behaviour that makes the
// ReadOnly profile necessary, so the trap stays visible if the default read
// profiles ever change.
func TestReadBalancedRewritesForeignDatabase(t *testing.T) {
	path := seedForeignDB(t)

	manager, err := New(path).
		EnableWriter(false).
		Reader(profile.ReadBalanced()).
		Open()
	if err != nil {
		t.Fatalf("open with ReadBalanced profile: %v", err)
	}
	manager.Close()

	if mode := journalMode(t, path); mode != "wal" {
		t.Errorf("journal_mode = %q, want %q: the WAL read profiles are expected to rewrite the file", mode, "wal")
	}
}

// TestInitialiseDatabaseErrorNamesTheStatement checks that a profile which
// cannot initialise the file reports what it was doing and how to avoid it,
// rather than a bare driver error.
func TestInitialiseDatabaseErrorNamesTheStatement(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: file permissions do not prevent writes")
	}
	path := seedForeignDB(t)

	// The directory must be read-only too, otherwise SQLite can still create
	// the journal and WAL sidecar files next to the database.
	dir := filepath.Dir(path)
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatalf("chmod database: %v", err)
	}
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatalf("chmod directory: %v", err)
	}
	t.Cleanup(func() {
		// The directory must be writable again for TempDir's own cleanup.
		if err := os.Chmod(dir, 0700); err != nil {
			t.Errorf("restore directory permissions: %v", err)
		}
	})

	_, err := New(path).
		EnableWriter(false).
		Reader(profile.ReadBalanced()).
		Open()
	if err == nil {
		t.Fatal("open on a read-only file succeeded, want an error")
	}

	msg := err.Error()
	for _, want := range []string{"PRAGMA journal_mode", "profile.ReadOnly()"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error does not mention %q: %v", want, err)
		}
	}
}
