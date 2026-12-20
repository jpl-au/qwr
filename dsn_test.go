package qwr

import (
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
func builtDSN(t *testing.T, mb *Builder, p *profile.Profile) string {
	t.Helper()
	params, err := resolveDSNParams(mb.path, mb.dsnParams)
	if err != nil {
		t.Fatalf("resolveDSNParams(%q): %v", mb.path, err)
	}
	return buildDSN(mb.path, p, params)
}

func TestResolveDSNParams(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "applies defaults to plain path and file URI",
			run: func(t *testing.T) {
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
						t.Errorf("path %q: DSN carries no _pragma entries; profile pragmas were dropped", path)
					}
				}
			},
		},
		{
			name: "applies builder methods and replaces repeated keys",
			run: func(t *testing.T) {
				mb := New("/tmp/app.db").
					TxLock(TxLockExclusive).
					Immutable(true).
					VFS("myvfs").
					Param("mode", "ro").
					Param("_timezone", "UTC").
					Param("mode", "rw").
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
					t.Errorf("DSN mode appears %d times, want 1", len(q["mode"]))
				}
				if q.Has("b") {
					t.Error(`DSN carries a "b" parameter: unescaped Param key injected a new parameter`)
				}
				if len(q["_txlock"]) != 1 {
					t.Errorf("DSN _txlock appears %d times, want 1", len(q["_txlock"]))
				}
				if got := dsnQuery(t, builtDSN(t, New("/tmp/app.db").Immutable(false), nil)).Get("immutable"); got != "0" {
					t.Errorf("DSN immutable = %q, want %q for Immutable(false)", got, "0")
				}
			},
		},
		{
			name: "path query string overrides defaults",
			run: func(t *testing.T) {
				q := dsnQuery(t, builtDSN(t, New("file:/tmp/app.db?_txlock=deferred&_dqs=true"), nil))

				if got := q["_txlock"]; len(got) != 1 || got[0] != "deferred" {
					t.Errorf("DSN _txlock = %v, want [deferred]", got)
				}
				if got := q["_dqs"]; len(got) != 1 || got[0] != "true" {
					t.Errorf("DSN _dqs = %v, want [true]", got)
				}
				if got := q.Get("_time_format"); got != "sqlite" {
					t.Errorf("DSN _time_format = %q, want %q", got, "sqlite")
				}
			},
		},
		{
			name: "conflicts when key set in both path and builder",
			run: func(t *testing.T) {
				manager, err := New("file:/tmp/app.db?mode=ro").Param("mode", "rw").Open()
				if err == nil {
					closeResource(t, manager)
				}
				if !errors.Is(err, ErrDSNParamConflict) {
					t.Errorf("Open() err = %v, want ErrDSNParamConflict", err)
				}
				if err != nil && !strings.Contains(err.Error(), `"mode"`) {
					t.Errorf("Open() err = %v, want the conflicting key named", err)
				}

				if _, err := resolveDSNParams("file:/tmp/app.db?_txlock=deferred", nil); err != nil {
					t.Errorf("resolveDSNParams with a path-supplied default err = %v, want nil", err)
				}
			},
		},
		{
			name: "rejects empty Param key",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).Param("", "value").Open()
				if err == nil {
					closeResource(t, manager)
				}
				if !errors.Is(err, ErrDSNParamKeyEmpty) {
					t.Errorf("Open() err = %v, want ErrDSNParamKeyEmpty", err)
				}
			},
		},
		{
			name: "rejects DSN params on NewSQL",
			run: func(t *testing.T) {
				cases := []struct {
					name  string
					apply func(*Builder) *Builder
				}{
					{"TxLock", func(mb *Builder) *Builder { return mb.TxLock(TxLockExclusive) }},
					{"Immutable", func(mb *Builder) *Builder { return mb.Immutable(true) }},
					{"VFS", func(mb *Builder) *Builder { return mb.VFS("myvfs") }},
					{"Param", func(mb *Builder) *Builder { return mb.Param("mode", "ro") }},
					{"Param with empty key", func(mb *Builder) *Builder { return mb.Param("", "ro") }},
				}
				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						db, err := sql.Open("sqlite", testDSN(t))
						if err != nil {
							t.Fatalf("open reader: %v", err)
						}
						manager, err := tc.apply(NewSQL(db, nil)).Open()
						if err == nil {
							closeResource(t, manager)
						}
						if !errors.Is(err, ErrDSNParamsNotSupported) {
							t.Errorf("NewSQL(...).%s(...).Open() err = %v, want ErrDSNParamsNotSupported", tc.name, err)
						}
					})
				}
			},
		},
		{
			name: "rejects private memory mode via Param",
			run: func(t *testing.T) {
				manager, err := New("file:audit_mem").Param("mode", "memory").Open()
				if err == nil {
					closeResource(t, manager)
				}
				if !errors.Is(err, ErrMemoryPath) {
					t.Errorf("Open() err = %v, want ErrMemoryPath", err)
				}
			},
		},
		{
			name: "applies mode=ro via Param",
			run: func(t *testing.T) {
				path := seedForeignDB(t)

				manager, err := New(path).
					Param("mode", "ro").
					EnableWriter(false).
					Reader(profile.New()).
					Open()
				if err != nil {
					t.Fatalf("open with Param(\"mode\", \"ro\"): %v", err)
				}
				defer closeResource(t, manager)

				if count := readCount(t, manager, "SELECT COUNT(*) FROM msg"); count != 2 {
					t.Errorf("read %d rows, want 2", count)
				}

				reader, _ := manager.readerPool()
				if _, err := reader.Exec("INSERT INTO msg(body) VALUES ('x')"); err == nil {
					t.Error("write through a mode=ro connection succeeded")
				}
				if _, err := os.Stat(path + "-wal"); err == nil {
					t.Error("WAL file created alongside a read-only database")
				}
			},
		},
		{
			name: "clears VFS when set to empty string",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).VFS("myvfs").VFS("").Open()
				if err != nil {
					t.Fatalf("open after clearing the VFS: %v", err)
				}
				defer closeResource(t, manager)
			},
		},
		{
			name: "resets TxLock to default when set to empty string",
			run: func(t *testing.T) {
				builder := New(testDSN(t)).TxLock(TxLockDeferred).TxLock("")
				got, err := resolveDSNParams(builder.path, builder.dsnParams)
				if err != nil {
					t.Fatalf("resolve: %v", err)
				}
				value, ok := paramValue(got, "_txlock")
				if !ok || value != string(TxLockImmediate) {
					t.Errorf("_txlock = %q (set=%v), want %q", value, ok, TxLockImmediate)
				}
			},
		},
		{
			name: "rejects path fragment",
			run: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "frag.db")

				_, err := New("file:"+path+"#tag").
					Param("mode", "ro").
					EnableWriter(false).
					Reader(profile.ReadOnly()).
					Open()
				if !errors.Is(err, ErrDSNPathFragment) {
					t.Fatalf("error = %v, want ErrDSNPathFragment", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestBuildDSN(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "applies params during database initialisation",
			run: func(t *testing.T) {
				path := seedForeignDB(t)

				manager, err := New(path).Param("mode", "ro").Open()
				if err == nil {
					closeResource(t, manager)
					t.Fatal("Open with a write profile on a mode=ro database succeeded, want an error")
				}
				if !strings.Contains(err.Error(), "PRAGMA journal_mode") {
					t.Errorf("Open() err = %v, want it to name the statement that failed", err)
				}
				if mode := journalMode(t, path); mode != "delete" {
					t.Errorf("journal_mode = %q, want %q", mode, "delete")
				}
			},
		},
		{
			name: "escapes smuggled pragma in plain path",
			run: func(t *testing.T) {
				malicious := filepath.Join(t.TempDir(), "data.db") + "?_pragma=user_version(999)"

				manager, err := New(malicious).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if v := readCount(t, manager, "PRAGMA user_version"); v == 999 {
					t.Errorf("smuggled _pragma=user_version(999) was honoured; DSN injection not prevented")
				}
			},
		},
		{
			name: "read transaction ignores immediate txlock",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).Reader(profile.ReadOnly()).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}

				var count int
				err = manager.ReadTransaction(func(tx *sql.Tx) error {
					return tx.QueryRow("SELECT COUNT(*) FROM users").Scan(&count)
				}).Run()
				if err != nil {
					t.Fatalf("read transaction failed under _txlock=immediate: %v", err)
				}
				if count != 1 {
					t.Errorf("read transaction saw %d rows, want 1", count)
				}

				reader, _ := manager.readerPool()
				tx, err := reader.BeginTx(t.Context(), &sql.TxOptions{ReadOnly: false})
				if err == nil {
					if rbErr := tx.Rollback(); rbErr != nil {
						t.Errorf("Rollback: %v", rbErr)
					}
					t.Error("a write transaction on the query_only reader succeeded")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
