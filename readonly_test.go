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
// a file another application owns.
func seedForeignDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "foreign.db")

	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	defer closeResource(t, db)

	if _, err := db.Exec(`PRAGMA journal_mode = DELETE;
		CREATE TABLE msg(id INTEGER PRIMARY KEY, body TEXT);
		INSERT INTO msg(body) VALUES ('hello'), ('world');`); err != nil {
		t.Fatalf("seed exec: %v", err)
	}
	return path
}

// journalMode reads the journal mode of the database at path without modifying it.
func journalMode(t *testing.T, path string) string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatalf("inspect open: %v", err)
	}
	defer closeResource(t, db)

	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatalf("read journal_mode: %v", err)
	}
	return mode
}

func TestInitializeDatabase(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "ReadOnly profile leaves foreign database untouched",
			run: func(t *testing.T) {
				path := seedForeignDB(t)

				manager, err := New("file:" + path + "?mode=ro").
					EnableWriter(false).
					Reader(profile.ReadOnly()).
					Open()
				if err != nil {
					t.Fatalf("open with ReadOnly profile: %v", err)
				}
				defer closeResource(t, manager)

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
					t.Errorf("journal_mode = %q after open, want delete", mode)
				}
				if _, err := os.Stat(path + "-wal"); err == nil {
					t.Error("WAL file created alongside foreign database")
				}
			},
		},
		{
			name: "ReadBalanced profile rewrites foreign database to WAL",
			run: func(t *testing.T) {
				path := seedForeignDB(t)

				manager, err := New(path).
					EnableWriter(false).
					Reader(profile.ReadBalanced()).
					Open()
				if err != nil {
					t.Fatalf("open with ReadBalanced profile: %v", err)
				}
				closeResource(t, manager)

				if mode := journalMode(t, path); mode != "wal" {
					t.Errorf("journal_mode = %q, want wal", mode)
				}
			},
		},
		{
			name: "read-only file error names statement and ReadOnly profile",
			run: func(t *testing.T) {
				if os.Geteuid() == 0 {
					t.Skip("running as root: file permissions do not prevent writes")
				}
				path := seedForeignDB(t)
				dir := filepath.Dir(path)
				if err := os.Chmod(path, 0400); err != nil {
					t.Fatalf("chmod database: %v", err)
				}
				if err := os.Chmod(dir, 0500); err != nil {
					t.Fatalf("chmod directory: %v", err)
				}
				t.Cleanup(func() {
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
				for _, want := range []string{"PRAGMA journal_mode", "profile.ReadOnly()"} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error does not mention %q: %v", want, err)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
