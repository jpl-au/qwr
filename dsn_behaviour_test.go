package qwr

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jpl-au/qwr/profile"
	sqlitevfs "modernc.org/sqlite/vfs"
)

func TestParam(t *testing.T) {
	when := time.Date(2026, 8, 5, 14, 30, 0, 0, time.UTC)

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "_time_format stores SQLite-readable timestamps by default and raw Go string when disabled",
			run: func(t *testing.T) {
				cases := []struct {
					name       string
					disable    bool
					wantDate   string
					wantStored string
				}{
					{
						name:       "qwr default",
						wantDate:   "2026-08-05",
						wantStored: "2026-08-05 14:30:00+00:00",
					},
					{
						name:       "default disabled",
						disable:    true,
						wantDate:   "",
						wantStored: "2026-08-05 14:30:00 +0000 UTC",
					},
				}

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						builder := New(testDSN(t))
						if tc.disable {
							builder = builder.Param("_time_format", "")
						}
						manager, err := builder.Open()
						if err != nil {
							t.Fatalf("open: %v", err)
						}
						defer closeResource(t, manager)

						if _, err := manager.Query(`CREATE TABLE e(at DATETIME)`).Write(); err != nil {
							t.Fatalf("create: %v", err)
						}
						if _, err := manager.Query(`INSERT INTO e(at) VALUES (?)`, when).Write(); err != nil {
							t.Fatalf("insert: %v", err)
						}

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
			},
		},
		{
			name: "_dqs rejects mistyped double-quoted identifiers by default and tolerates them when disabled",
			run: func(t *testing.T) {
				cases := []struct {
					name      string
					disable   bool
					wantError bool
				}{
					{name: "qwr default", wantError: true},
					{name: "default disabled", disable: true, wantError: false},
				}

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						builder := New(testDSN(t))
						if tc.disable {
							builder = builder.Param("_dqs", "true")
						}
						manager, err := builder.Open()
						if err != nil {
							t.Fatalf("open: %v", err)
						}
						defer closeResource(t, manager)

						if _, err := manager.Query(`CREATE TABLE u(username TEXT)`).Write(); err != nil {
							t.Fatalf("create: %v", err)
						}
						if _, err := manager.Query(`INSERT INTO u(username) VALUES ('bob')`).Write(); err != nil {
							t.Fatalf("insert: %v", err)
						}

						var n int
						row, err := manager.Query(`SELECT COUNT(*) FROM u WHERE "usrname" = 'bob'`).ReadRow()
						if err == nil {
							err = row.Scan(&n)
						}

						if tc.wantError {
							if err == nil {
								t.Fatalf("query with mistyped quoted identifier succeeded and returned %d rows, want error", n)
							}
							return
						}
						if err != nil {
							t.Fatalf("with _dqs=true the typo should be silently tolerated, got: %v", err)
						}
						if n != 0 {
							t.Errorf("count = %d, want 0", n)
						}
					})
				}
			},
		},
		{
			name: "mode=memory creates no directory on disk",
			run: func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "should-not-exist")

				manager, err := New(filepath.Join(dir, "app.db")).
					Param("mode", "memory").
					Param("cache", "shared").
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := os.Stat(dir); err == nil {
					t.Errorf("%s was created on disk for an in-memory database", dir)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestTxLock(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "deferred fails with busy snapshot against competing writer",
			run: func(t *testing.T) {
				path := testDSN(t)
				manager, other := competingWriters(t, path, TxLockDeferred)

				committed := make(chan struct{})
				readTaken := make(chan struct{})

				go func() {
					<-readTaken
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
			},
		},
		{
			name: "immediate default waits on busy handler against competing writer",
			run: func(t *testing.T) {
				path := testDSN(t)
				manager, other := competingWriters(t, path, "")

				readTaken := make(chan struct{})
				done := make(chan struct{})

				go func() {
					defer close(done)
					<-readTaken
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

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
	t.Cleanup(func() { closeResource(t, manager) })

	if _, err := manager.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
		t.Fatalf("create: %v", err)
	}

	other, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open competing connection: %v", err)
	}
	other.SetMaxOpenConns(1)
	t.Cleanup(func() { closeResource(t, other) })

	return manager, other
}

func TestImmutable(t *testing.T) {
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
	defer closeResource(t, manager)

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

	if _, err := manager.reader.Exec(`INSERT INTO t(v) VALUES ('two')`); err == nil {
		t.Fatal("write to an immutable database succeeded, want a readonly error")
	}
}

func TestVFS(t *testing.T) {
	seedRaw := func(t *testing.T, val string) []byte {
		t.Helper()
		path := testDSN(t)
		seed, err := New(path).Open()
		if err != nil {
			t.Fatalf("seed open: %v", err)
		}
		if _, err := seed.Query(`CREATE TABLE t(v TEXT)`).Write(); err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := seed.Query(`INSERT INTO t(v) VALUES (?)`, val).Write(); err != nil {
			t.Fatalf("seed insert: %v", err)
		}
		if err := seed.Close(); err != nil {
			t.Fatalf("seed close: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read seeded file: %v", err)
		}
		return raw
	}

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "reads database from registered VFS",
			run: func(t *testing.T) {
				raw := seedRaw(t, "from vfs")
				name, fs, err := sqlitevfs.New(fstest.MapFS{"db": &fstest.MapFile{Data: raw}})
				if err != nil {
					t.Fatalf("register vfs: %v", err)
				}
				t.Cleanup(func() { closeResource(t, fs) })

				manager, err := New("db").
					VFS(name).
					Immutable(true).
					EnableWriter(false).
					Reader(profile.ReadOnly()).
					Open()
				if err != nil {
					t.Fatalf("open through vfs %q: %v", name, err)
				}
				defer closeResource(t, manager)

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
			},
		},
		{
			name: "encodes metacharacters in VFS entry names",
			run: func(t *testing.T) {
				raw := seedRaw(t, "metachar")

				for _, name := range []string{"weird?name.db", "frag#tag.db", "100%.db"} {
					t.Run(name, func(t *testing.T) {
						vfsName, fs, err := sqlitevfs.New(fstest.MapFS{name: &fstest.MapFile{Data: raw}})
						if err != nil {
							t.Fatalf("register vfs: %v", err)
						}
						t.Cleanup(func() { closeResource(t, fs) })

						manager, err := New(name).
							VFS(vfsName).
							Immutable(true).
							EnableWriter(false).
							Reader(profile.ReadOnly()).
							Open()
						if err != nil {
							t.Fatalf("open %q through vfs: %v", name, err)
						}
						defer closeResource(t, manager)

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
			},
		},
		{
			name: "rejects unregistered VFS",
			run: func(t *testing.T) {
				_, err := New(testDSN(t)).VFS("no-such-vfs").Open()
				if err == nil {
					t.Fatal("open with an unregistered VFS succeeded, want an error")
				}
				if !strings.Contains(err.Error(), "no such vfs") {
					t.Errorf("error = %v, want it to name the missing VFS", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
