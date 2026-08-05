package qwr

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jpl-au/qwr/profile"
)

// dsnQuery parses the query string of a built DSN, failing the test if the DSN
// carries none.
func dsnQuery(t *testing.T, dsn string) url.Values {
	t.Helper()
	i := strings.IndexByte(dsn, '?')
	if i < 0 {
		t.Fatalf("DSN %q has no query string", dsn)
	}
	values, err := url.ParseQuery(dsn[i+1:])
	if err != nil {
		t.Fatalf("parse DSN %q: %v", dsn, err)
	}
	return values
}

// builtDSN resolves the builder's DSN parameters and builds the connection
// string the pools would open with, without touching the filesystem.
func builtDSN(t *testing.T, mb *qwrBuilder, p *profile.Profile) string {
	t.Helper()
	params, err := resolveDSNParams(mb.path, mb.dsnParams)
	if err != nil {
		t.Fatalf("resolveDSNParams(%q): %v", mb.path, err)
	}
	return buildDSN(mb.path, p, params)
}

// TestDSNDefaults checks that every parameter qwr sets by default reaches the
// connection string, for a plain path and for a file: URI that already has a
// query string of its own.
func TestDSNDefaults(t *testing.T) {
	for _, path := range []string{"/tmp/app.db", "file:/tmp/app.db?cache=shared"} {
		q := dsnQuery(t, builtDSN(t, New(path), profile.WriteBalanced()))
		checks := []struct {
			key  string
			want string
		}{
			{"_time_format", "sqlite"},
			{"_dqs", "false"},
			{"_error_rc", "true"},
			{"_txlock", "immediate"},
		}
		for _, c := range checks {
			if got := q.Get(c.key); got != c.want {
				t.Errorf("path %q: DSN %s = %q, want %q", path, c.key, got, c.want)
			}
		}
		if len(q["_pragma"]) == 0 {
			t.Errorf("path %q: DSN carries no _pragma entries; the profile's pragmas were dropped", path)
		}
	}
}

// TestDSNBuilderMethods checks that each DSN parameter method lands on the
// built connection string, that a repeated key keeps the last call, and that a
// Param key is escaped rather than able to inject further parameters.
func TestDSNBuilderMethods(t *testing.T) {
	mb := New("/tmp/app.db").
		TxLock(TxLockExclusive).
		Immutable(true).
		VFS("myvfs").
		Param("mode", "ro").
		Param("_timezone", "UTC").
		Param("mode", "rw"). // last call for a key wins
		Param("a&b", "v")

	q := dsnQuery(t, builtDSN(t, mb, nil))
	checks := []struct {
		key  string
		want string
	}{
		{"_txlock", "exclusive"},
		{"immutable", "1"},
		{"vfs", "myvfs"},
		{"mode", "rw"},
		{"_timezone", "UTC"},
		{"a&b", "v"},
	}
	for _, c := range checks {
		if got := q.Get(c.key); got != c.want {
			t.Errorf("DSN %s = %q, want %q", c.key, got, c.want)
		}
	}
	if len(q["mode"]) != 1 {
		t.Errorf("DSN mode appears %d times, want 1: a repeated Param must replace, not append", len(q["mode"]))
	}
	if q.Has("b") {
		t.Error(`DSN carries a "b" parameter: an unescaped Param key injected a new parameter`)
	}
	if got := q.Get("_txlock"); got != "exclusive" {
		t.Errorf("DSN _txlock = %q, want %q: TxLock must override the default", got, "exclusive")
	}
	if len(q["_txlock"]) != 1 {
		t.Errorf("DSN _txlock appears %d times, want 1: the qwr default was not dropped", len(q["_txlock"]))
	}

	// Immutable(false) is explicit rather than absent, so it still reaches the
	// DSN and still conflicts with a path that sets immutable itself.
	if got := dsnQuery(t, builtDSN(t, New("/tmp/app.db").Immutable(false), nil)).Get("immutable"); got != "0" {
		t.Errorf("DSN immutable = %q, want %q for Immutable(false)", got, "0")
	}
}

// TestDSNPathOverridesDefault: a parameter the path's own query string carries
// wins over qwr's default, and qwr drops its own value rather than emitting
// the key twice. This is what makes the defaults configurable.
func TestDSNPathOverridesDefault(t *testing.T) {
	q := dsnQuery(t, builtDSN(t, New("file:/tmp/app.db?_txlock=deferred&_dqs=true"), nil))

	if got := q["_txlock"]; len(got) != 1 || got[0] != "deferred" {
		t.Errorf("DSN _txlock = %v, want [deferred]: the path's value must win and qwr's default must be dropped", got)
	}
	if got := q["_dqs"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("DSN _dqs = %v, want [true]: the path's value must win and qwr's default must be dropped", got)
	}
	if got := q.Get("_time_format"); got != "sqlite" {
		t.Errorf("DSN _time_format = %q, want %q: a default the path does not set must survive", got, "sqlite")
	}
}

// TestDSNParamConflictRejected: setting the same key on the builder and in the
// path's query string is refused, rather than resolved silently in favour of
// one of them.
func TestDSNParamConflictRejected(t *testing.T) {
	mgr, err := New("file:/tmp/app.db?mode=ro").Param("mode", "rw").Open()
	if err == nil {
		mgr.Close()
	}
	if !errors.Is(err, ErrDSNParamConflict) {
		t.Errorf("Open() err = %v, want ErrDSNParamConflict", err)
	}
	if err != nil && !strings.Contains(err.Error(), `"mode"`) {
		t.Errorf("Open() err = %v, want the conflicting key named", err)
	}

	// A default carried by the path is not a conflict: nothing was set
	// explicitly, so the path simply wins.
	if _, err := resolveDSNParams("file:/tmp/app.db?_txlock=deferred", nil); err != nil {
		t.Errorf("resolveDSNParams with a path-supplied default err = %v, want nil", err)
	}
}

// TestParamEmptyKeyRejected checks that Param defers an empty key to Open
// rather than silently producing a nameless DSN parameter.
func TestParamEmptyKeyRejected(t *testing.T) {
	mgr, err := New(testDSN(t)).Param("", "value").Open()
	if err == nil {
		mgr.Close()
	}
	if !errors.Is(err, ErrDSNParamKeyEmpty) {
		t.Errorf("Open() err = %v, want ErrDSNParamKeyEmpty", err)
	}
}

// TestDSNParamsRejectedWithNewSQL: NewSQL connections arrive already open, so
// there is no connection string for the DSN parameter methods to apply to.
// Open must refuse rather than accept them and do nothing.
func TestDSNParamsRejectedWithNewSQL(t *testing.T) {
	tests := []struct {
		name  string
		apply func(*qwrBuilder) *qwrBuilder
	}{
		{"TxLock", func(mb *qwrBuilder) *qwrBuilder { return mb.TxLock(TxLockExclusive) }},
		{"Immutable", func(mb *qwrBuilder) *qwrBuilder { return mb.Immutable(true) }},
		{"VFS", func(mb *qwrBuilder) *qwrBuilder { return mb.VFS("myvfs") }},
		{"Param", func(mb *qwrBuilder) *qwrBuilder { return mb.Param("mode", "ro") }},
		{"Param with an empty key", func(mb *qwrBuilder) *qwrBuilder { return mb.Param("", "ro") }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db, err := sql.Open("sqlite", testDSN(t))
			if err != nil {
				t.Fatalf("open reader: %v", err)
			}
			mgr, err := tc.apply(NewSQL(db, nil)).Open()
			if err == nil {
				mgr.Close()
			}
			if !errors.Is(err, ErrDSNParamsNotSupported) {
				t.Errorf("NewSQL(...).%s(...).Open() err = %v, want ErrDSNParamsNotSupported", tc.name, err)
			}
		})
	}
}

// TestParamMemoryModeRejected: Param can name the memory mode without it ever
// appearing in the path, so the private-in-memory guard must read the resolved
// parameters and not just the path.
func TestParamMemoryModeRejected(t *testing.T) {
	mgr, err := New("file:audit_mem").Param("mode", "memory").Open()
	if err == nil {
		mgr.Close()
	}
	if !errors.Is(err, ErrMemoryPath) {
		t.Errorf("Open() err = %v, want ErrMemoryPath (every pooled connection would get its own private in-memory database)", err)
	}
}

// TestParamReadOnlyMode: mode=ro is reachable from a plain path via Param,
// without hand-writing a file: URI, and it really reaches the connection.
func TestParamReadOnlyMode(t *testing.T) {
	path := seedForeignDB(t)

	mgr, err := New(path).
		Param("mode", "ro").
		EnableWriter(false).
		Reader(profile.New()). // no query_only: only mode=ro can stop a write
		Open()
	if err != nil {
		t.Fatalf("open with Param(\"mode\", \"ro\"): %v", err)
	}
	defer mgr.Close()

	count := readCount(t, mgr, "SELECT COUNT(*) FROM msg")
	if count != 2 {
		t.Errorf("read %d rows, want 2", count)
	}

	reader, _ := mgr.readerPool()
	if _, err := reader.Exec("INSERT INTO msg(body) VALUES ('x')"); err == nil {
		t.Error("write through a mode=ro connection succeeded: Param did not reach the connection string")
	}
	if _, err := os.Stat(path + "-wal"); err == nil {
		t.Error("WAL file created alongside a read-only database")
	}
}

// TestInitialiseDatabaseUsesResolvedParams: the initialisation step must open
// with the same parameters as the pools. With mode=ro it cannot write the
// write profile's journal mode, and that must fail loudly at Open rather than
// silently converting a file the pools then open read-only.
func TestInitialiseDatabaseUsesResolvedParams(t *testing.T) {
	path := seedForeignDB(t)

	mgr, err := New(path).Param("mode", "ro").Open()
	if err == nil {
		mgr.Close()
		t.Fatal("Open with a write profile on a mode=ro database succeeded, want an error: the initialisation step ignored mode=ro")
	}
	if !strings.Contains(err.Error(), "PRAGMA journal_mode") {
		t.Errorf("Open() err = %v, want it to name the statement that failed", err)
	}
	if mode := journalMode(t, path); mode != "delete" {
		t.Errorf("journal_mode = %q, want %q: the initialisation step wrote to a mode=ro database", mode, "delete")
	}
}

// TestDefaultTimeFormatIsSQLiteReadable: without _time_format=sqlite the
// driver writes Go's String() format, which SQLite's own date functions cannot
// parse, so date(col) returns null on a column qwr itself wrote.
func TestDefaultTimeFormatIsSQLiteReadable(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE events (at DATETIME)").Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	when := time.Date(2026, 8, 5, 12, 34, 56, 0, time.UTC)
	if _, err := mgr.Query("INSERT INTO events (at) VALUES (?)", when).Exec(); err != nil {
		t.Fatalf("insert: %v", err)
	}

	row, err := mgr.Query("SELECT date(at) FROM events").ReadRow()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var got sql.NullString
	if err := row.Scan(&got); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !got.Valid || got.String != "2026-08-05" {
		t.Errorf("date(at) = %v, want %q: time values are not stored in a format SQLite's date functions can read", got, "2026-08-05")
	}
}

// TestDefaultDQSRejectsDoubleQuotedString: with _dqs=false a double-quoted
// value that resolves to no column is a parse error rather than silently
// becoming a string literal.
func TestDefaultDQSRejectsDoubleQuotedString(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE quoted (a TEXT)").Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := mgr.Query(`INSERT INTO quoted (a) VALUES ("oops")`).Exec(); err == nil {
		t.Error(`INSERT with a double-quoted literal succeeded, want a parse error: SQLite's double-quoted string quirk is still enabled`)
	}
}

// TestReadTransactionUnaffectedByTxLock: _txlock=immediate applies only to
// transactions that are not read-only, so a read transaction still begins
// plainly. The write-transaction attempt on the same pool is the control: it
// fails precisely because immediate takes the write lock at BEGIN.
func TestReadTransactionUnaffectedByTxLock(t *testing.T) {
	mgr, err := New(testDSN(t)).Reader(profile.ReadOnly()).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var count int
	err = mgr.ReadTransaction(func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&count)
	}).Run()
	if err != nil {
		t.Fatalf("read transaction failed under _txlock=immediate: %v", err)
	}
	if count != 1 {
		t.Errorf("read transaction saw %d rows, want 1", count)
	}

	reader, _ := mgr.readerPool()
	tx, err := reader.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: false})
	if err == nil {
		tx.Rollback()
		t.Error("a write transaction on the query_only reader succeeded: _txlock=immediate is not in force, so the read-transaction result above proves nothing")
	}
}
