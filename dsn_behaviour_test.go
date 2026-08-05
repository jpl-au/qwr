package qwr

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jpl-au/qwr/profile"
	sqlitevfs "modernc.org/sqlite/vfs"
)

// The tests in this file prove that qwr's DSN defaults do the job they were
// added for, rather than that the parameter is spelled correctly in the
// connection string. Each one also pins the behaviour qwr departs from, by
// disabling the default through the same Param escape hatch a user would
// reach for. Without that second half a passing test says only "this works
// today"; with it, the test explains why the default cannot be removed.

// TestTimeFormatStoresSQLiteReadableTimestamps proves _time_format=sqlite makes
// a stored time.Time legible to SQLite's own date functions, and that without
// it those functions cannot read what the driver wrote.
func TestTimeFormatStoresSQLiteReadableTimestamps(t *testing.T) {
	when := time.Date(2026, 8, 5, 14, 30, 0, 0, time.UTC)

	tests := []struct {
		name       string
		disable    bool // emit _time_format= so the driver falls back to Go's String()
		wantDate   string
		wantStored string
	}{
		{
			name:       "qwr default",
			wantDate:   "2026-08-05",
			wantStored: "2026-08-05 14:30:00+00:00",
		},
		{
			// Pinned deliberately: this is the behaviour qwr's default exists
			// to avoid. SQLite cannot parse Go's String() format, so every one
			// of its date functions returns NULL on the column.
			name:       "default disabled",
			disable:    true,
			wantDate:   "",
			wantStored: "2026-08-05 14:30:00 +0000 UTC",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			builder := New(testDSN(t))
			if tc.disable {
				builder = builder.Param("_time_format", "")
			}
			manager, err := builder.Open()
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer manager.Close()

			if _, err := manager.Query(`CREATE TABLE e(at DATETIME)`).Write(); err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, err := manager.Query(`INSERT INTO e(at) VALUES (?)`, when).Write(); err != nil {
				t.Fatalf("insert: %v", err)
			}

			// CAST forces the raw stored text: the column is declared DATETIME,
			// so scanning it directly lets the driver reformat what it reads
			// and hides what was actually written.
			var stored, viaDate string
			row, err := manager.Query(`SELECT CAST(at AS TEXT), COALESCE(date(at), '') FROM e`).ReadRow()
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			if err := row.Scan(&stored, &viaDate); err != nil {
				t.Fatalf("scan: %v", err)
			}

			if stored != tc.wantStored {
				t.Errorf("stored = %q, want %q", stored, tc.wantStored)
			}
			if viaDate != tc.wantDate {
				t.Errorf("date(at) = %q, want %q", viaDate, tc.wantDate)
			}
		})
	}
}

// TestDoubleQuotedIdentifierIsRejected proves _dqs=false turns a mistyped
// double-quoted column name into an error, and that without it the same typo
// silently matches nothing.
func TestDoubleQuotedIdentifierIsRejected(t *testing.T) {
	tests := []struct {
		name      string
		disable   bool // emit _dqs=true, SQLite's legacy behaviour
		wantError bool
	}{
		{name: "qwr default", wantError: true},
		// Pinned deliberately: the query is wrong, SQLite runs it anyway, and
		// the caller sees an empty result rather than a mistake.
		{name: "default disabled", disable: true, wantError: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			builder := New(testDSN(t))
			if tc.disable {
				builder = builder.Param("_dqs", "true")
			}
			manager, err := builder.Open()
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer manager.Close()

			if _, err := manager.Query(`CREATE TABLE u(username TEXT)`).Write(); err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, err := manager.Query(`INSERT INTO u(username) VALUES ('bob')`).Write(); err != nil {
				t.Fatalf("insert: %v", err)
			}

			// "usrname" is a typo. There is no such column.
			var n int
			row, err := manager.Query(`SELECT COUNT(*) FROM u WHERE "usrname" = 'bob'`).ReadRow()
			if err == nil {
				err = row.Scan(&n)
			}

			if tc.wantError {
				if err == nil {
					t.Fatalf("query with a mistyped quoted identifier succeeded and returned %d rows, want an error", n)
				}
				return
			}
			if err != nil {
				t.Fatalf("with _dqs=true the typo should be silently tolerated, got: %v", err)
			}
			if n != 0 {
				t.Errorf("count = %d, want 0: the typo is compared as the literal text 'usrname'", n)
			}
		})
	}
}

// TestTxLockDeferredFailsAgainstCompetingWriter pins the failure qwr's
// _txlock=immediate default exists to prevent. A deferred transaction takes
// its read snapshot at the first SELECT; once another connection commits, the
// upgrade to a write fails with SQLITE_BUSY_SNAPSHOT, which SQLite raises
// without ever consulting the busy handler, so busy_timeout cannot help.
func TestTxLockDeferredFailsAgainstCompetingWriter(t *testing.T) {
	path := testDSN(t)
	manager, other := competingWriters(t, path, TxLockDeferred)

	committed := make(chan struct{})
	readTaken := make(chan struct{})

	go func() {
		<-readTaken
		// Succeeds: the deferred transaction holds no write lock yet.
		if _, err := other.Exec(`INSERT INTO t(v) VALUES ('outsider')`); err != nil {
			t.Errorf("competing writer: %v", err)
		}
		close(committed)
	}()

	_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
		var n int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
			return nil, err
		}
		close(readTaken)
		<-committed
		_, err := tx.Exec(`INSERT INTO t(v) VALUES ('ours')`)
		return nil, err
	}).Write()

	if err == nil {
		t.Fatal("deferred read-then-write survived a competing writer, want SQLITE_BUSY_SNAPSHOT")
	}
	if code := ClassifyError(err, "test").Category; code != ErrorCategoryLock {
		t.Errorf("category = %v, want %v (err: %v)", code, ErrorCategoryLock, err)
	}
}

// TestTxLockImmediateSurvivesCompetingWriter proves qwr's default fixes the
// case above: the write lock is taken at BEGIN, so the competing writer waits
// on the busy handler instead of invalidating our snapshot.
func TestTxLockImmediateSurvivesCompetingWriter(t *testing.T) {
	path := testDSN(t)
	// No TxLock call: this is qwr's default, which is what we want to prove.
	manager, other := competingWriters(t, path, "")

	readTaken := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		<-readTaken
		// Blocks on the busy handler until our transaction commits, rather
		// than committing underneath it.
		if _, err := other.Exec(`INSERT INTO t(v) VALUES ('outsider')`); err != nil {
			t.Errorf("competing writer: %v", err)
		}
	}()

	_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
		var n int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
			return nil, err
		}
		close(readTaken)
		_, err := tx.Exec(`INSERT INTO t(v) VALUES ('ours')`)
		return nil, err
	}).Write()
	if err != nil {
		t.Fatalf("immediate transaction failed against a competing writer: %v", err)
	}
	<-done
}

// competingWriters opens a qwr manager with the given lock mode (empty for
// qwr's default) plus a second, independent connection to the same file,
// standing in for another process. The table is seeded before either is used.
func competingWriters(t *testing.T, path string, mode TxLockMode) (*Manager, *sql.DB) {
	t.Helper()

	builder := New(path)
	if mode != "" {
		builder = builder.TxLock(mode)
	}
	manager, err := builder.Open()
	if err != nil {
		t.Fatalf("open manager: %v", err)
	}
	t.Cleanup(func() { manager.Close() })

	if _, err := manager.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
		t.Fatalf("create: %v", err)
	}

	other, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open competing connection: %v", err)
	}
	other.SetMaxOpenConns(1)
	t.Cleanup(func() { other.Close() })

	return manager, other
}

// TestImmutableRejectsEveryWrite proves Immutable(true) reaches SQLite rather
// than merely appearing in the connection string.
func TestImmutableRejectsEveryWrite(t *testing.T) {
	path := testDSN(t)

	seed, err := New(path).Open()
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	if _, err := seed.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seed.Query(`INSERT INTO t(v) VALUES ('one')`).Write(); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("seed close: %v", err)
	}

	manager, err := New(path).
		Immutable(true).
		EnableWriter(false).
		Reader(profile.ReadOnly()).
		Open()
	if err != nil {
		t.Fatalf("open immutable: %v", err)
	}
	defer manager.Close()

	var v string
	row, err := manager.Query(`SELECT v FROM t`).ReadRow()
	if err != nil {
		t.Fatalf("read from immutable database: %v", err)
	}
	if err := row.Scan(&v); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if v != "one" {
		t.Errorf("v = %q, want %q", v, "one")
	}

	// The reader pool is the only pool here, so a write attempt goes straight
	// to SQLite and must be refused by the immutable flag.
	if _, err := manager.reader.Exec(`INSERT INTO t(v) VALUES ('two')`); err == nil {
		t.Fatal("write to an immutable database succeeded, want a readonly error")
	}
}

// TestVFSOpensThroughRegisteredVFS proves VFS reaches SQLite: a database read
// out of an in-memory fs.FS, which the default VFS could not open at all.
func TestVFSOpensThroughRegisteredVFS(t *testing.T) {
	// Build a real database file, then serve its bytes through a Go fs.FS.
	path := testDSN(t)
	seed, err := New(path).Open()
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	if _, err := seed.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seed.Query(`INSERT INTO t(v) VALUES ('from vfs')`).Write(); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("seed close: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read seeded file: %v", err)
	}

	name, fs, err := sqlitevfs.New(fstest.MapFS{"db": &fstest.MapFile{Data: raw}})
	if err != nil {
		t.Fatalf("register vfs: %v", err)
	}
	t.Cleanup(func() { fs.Close() })

	// "db" is the name inside the fs.FS, not a filesystem path: qwr must pass
	// it through untouched rather than resolving it against the working
	// directory.
	manager, err := New("db").
		VFS(name).
		Immutable(true).
		EnableWriter(false).
		Reader(profile.ReadOnly()).
		Open()
	if err != nil {
		t.Fatalf("open through vfs %q: %v", name, err)
	}
	defer manager.Close()

	var v string
	row, err := manager.Query(`SELECT v FROM t`).ReadRow()
	if err != nil {
		t.Fatalf("read through vfs: %v", err)
	}
	if err := row.Scan(&v); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if v != "from vfs" {
		t.Errorf("v = %q, want %q", v, "from vfs")
	}
}

// TestVFSNameWithDSNMetacharacters covers fs.FS entry names containing a
// character with meaning inside a URI: '?' starts the query string, '#' the
// fragment (which discards every parameter after it, the vfs parameter
// included), and '%' collides with SQLite's percent-decoding of the filename.
// All three are valid fs.FS names, so fileURI must encode them rather than
// hand the driver a truncated filename.
func TestVFSNameWithDSNMetacharacters(t *testing.T) {
	// Build a real database file, then serve its bytes under each hostile name.
	path := testDSN(t)
	seed, err := New(path).Open()
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	if _, err := seed.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seed.Query(`INSERT INTO t(v) VALUES ('metachar')`).Write(); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("seed close: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read seeded file: %v", err)
	}

	for _, name := range []string{"weird?name.db", "frag#tag.db", "100%.db"} {
		t.Run(name, func(t *testing.T) {
			vfsName, fs, err := sqlitevfs.New(fstest.MapFS{name: &fstest.MapFile{Data: raw}})
			if err != nil {
				t.Fatalf("register vfs: %v", err)
			}
			t.Cleanup(func() { fs.Close() })

			manager, err := New(name).
				VFS(vfsName).
				Immutable(true).
				EnableWriter(false).
				Reader(profile.ReadOnly()).
				Open()
			if err != nil {
				t.Fatalf("open %q through vfs: %v", name, err)
			}
			defer manager.Close()

			var v string
			row, err := manager.Query(`SELECT v FROM t`).ReadRow()
			if err != nil {
				t.Fatalf("read through vfs: %v", err)
			}
			if err := row.Scan(&v); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if v != "metachar" {
				t.Errorf("v = %q, want %q", v, "metachar")
			}
		})
	}
}

// TestVFSUnregisteredFails checks that a name SQLite does not know fails the
// open rather than falling back to the default VFS.
func TestVFSUnregisteredFails(t *testing.T) {
	_, err := New(testDSN(t)).VFS("no-such-vfs").Open()
	if err == nil {
		t.Fatal("open with an unregistered VFS succeeded, want an error")
	}
	if !strings.Contains(err.Error(), "no such vfs") {
		t.Errorf("error = %v, want it to name the missing VFS", err)
	}
}

// TestEmptyValueRestoresDefault covers the trap where an unset config field
// reaches TxLock or VFS: an empty value must clear the setting rather than
// emit "key=", which SQLite and the driver both read as something else.
func TestEmptyValueRestoresDefault(t *testing.T) {
	t.Run("VFS", func(t *testing.T) {
		// Would fail with `no such vfs: ` if the empty name were emitted.
		manager, err := New(testDSN(t)).VFS("myvfs").VFS("").Open()
		if err != nil {
			t.Fatalf("open after clearing the VFS: %v", err)
		}
		defer manager.Close()
	})

	t.Run("TxLock", func(t *testing.T) {
		builder := New(testDSN(t)).TxLock(TxLockDeferred).TxLock("")
		got, err := resolveDSNParams(builder.path, builder.dsnParams)
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		value, ok := paramValue(got, "_txlock")
		if !ok || value != string(TxLockImmediate) {
			t.Errorf("_txlock = %q (set=%v), want %q: an empty mode must fall back to qwr's default",
				value, ok, TxLockImmediate)
		}
	})
}

// TestPathFragmentRejected covers the file: path whose '#' would truncate the
// filename and silently discard every parameter qwr appends after it.
func TestPathFragmentRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "frag.db")

	_, err := New("file:"+path+"#tag").
		Param("mode", "ro").
		EnableWriter(false).
		Reader(profile.ReadOnly()).
		Open()
	if !errors.Is(err, ErrDSNPathFragment) {
		t.Fatalf("error = %v, want ErrDSNPathFragment: mode=ro would have been silently dropped", err)
	}
}

// TestParamMemoryModeCreatesNoDirectory checks that a memory database declared
// through Param is treated as one everywhere, not just by the pool guard.
func TestParamMemoryModeCreatesNoDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "should-not-exist")

	manager, err := New(filepath.Join(dir, "app.db")).
		Param("mode", "memory").
		Param("cache", "shared").
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer manager.Close()

	if _, err := os.Stat(dir); err == nil {
		t.Errorf("%s was created on disk for an in-memory database", dir)
	}
}
