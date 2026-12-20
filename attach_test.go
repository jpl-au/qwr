package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jpl-au/qwr/profile"
)

// setupAttachDB creates a database file with an events table.
func setupAttachDB(t *testing.T, path string) {
	t.Helper()

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open attach db: %v", err)
	}
	defer closeResource(t, db)

	if _, err := db.Exec("CREATE TABLE events (id INTEGER PRIMARY KEY, action TEXT)"); err != nil {
		t.Fatalf("create events table: %v", err)
	}
}

func TestAttach(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "builder attach with profile and cross-database read",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "analytics.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).
					Reader(profile.ReadBalanced()).
					Writer(profile.WriteBalanced()).
					Attach("analytics", attachDB, profile.Attached().
						WithJournalMode(profile.JournalWal)).
					Open()
				if err != nil {
					t.Fatalf("Open with Attach failed: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec(); err != nil {
					t.Fatalf("create main table: %v", err)
				}
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
					t.Fatalf("insert main: %v", err)
				}
				if _, err := manager.Query("INSERT INTO analytics.events (action) VALUES (?)", "login").Exec(); err != nil {
					t.Fatalf("insert attached: %v", err)
				}

				var name, action string
				row, err := manager.Query(
					"SELECT u.name, e.action FROM users u, analytics.events e WHERE u.name = 'Alice'",
				).ReadRow()
				if err != nil {
					t.Fatalf("cross-db query setup: %v", err)
				}
				if err := row.Scan(&name, &action); err != nil {
					t.Fatalf("cross-db scan: %v", err)
				}
				if name != "Alice" || action != "login" {
					t.Errorf("got name=%q action=%q, want Alice/login", name, action)
				}
			},
		},
		{
			name: "second file database created on attach",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				cacheDB := filepath.Join(dir, "cache.db")

				manager, err := New(mainDB).
					Attach("cache", cacheDB).
					Open()
				if err != nil {
					t.Fatalf("Open with file attach failed: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE cache.entries (key TEXT, val TEXT)").Exec(); err != nil {
					t.Fatalf("create cache table: %v", err)
				}
				if _, err := manager.Query("INSERT INTO cache.entries (key, val) VALUES (?, ?)", "k1", "v1").Exec(); err != nil {
					t.Fatalf("insert cache: %v", err)
				}

				var val string
				row, err := manager.Query("SELECT val FROM cache.entries WHERE key = ?", "k1").ReadRow()
				if err != nil {
					t.Fatalf("read cache: %v", err)
				}
				if err := row.Scan(&val); err != nil {
					t.Fatalf("scan cache: %v", err)
				}
				if val != "v1" {
					t.Errorf("got val=%q, want v1", val)
				}
			},
		},
		{
			name: "reader pool reads attached database",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "extra.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).
					Reader(profile.ReadBalanced()).
					Writer(profile.WriteBalanced()).
					Attach("extra", attachDB).
					Open()
				if err != nil {
					t.Fatalf("Open failed: %v", err)
				}
				defer closeResource(t, manager)

				if count := readCount(t, manager, "SELECT COUNT(*) FROM extra.events"); count != 0 {
					t.Errorf("got count=%d, want 0", count)
				}
			},
		},
		{
			name: "cross-database transaction",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "other.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).
					Attach("other", attachDB).
					Open()
				if err != nil {
					t.Fatalf("Open failed: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE log (msg TEXT)").Exec(); err != nil {
					t.Fatalf("create table: %v", err)
				}

				if _, err := manager.Transaction(2).
					Add("INSERT INTO log (msg) VALUES (?)", "cross-db").
					Add("INSERT INTO other.events (action) VALUES (?)", "tx-action").
					Write(); err != nil {
					t.Fatalf("cross-db transaction: %v", err)
				}

				var msg string
				row, err := manager.Query("SELECT msg FROM log").ReadRow()
				if err != nil {
					t.Fatalf("read log: %v", err)
				}
				if err := row.Scan(&msg); err != nil {
					t.Fatalf("scan log: %v", err)
				}
				if msg != "cross-db" {
					t.Errorf("got msg=%q, want cross-db", msg)
				}

				var action string
				row, err = manager.Query("SELECT action FROM other.events").ReadRow()
				if err != nil {
					t.Fatalf("read other: %v", err)
				}
				if err := row.Scan(&action); err != nil {
					t.Fatalf("scan other: %v", err)
				}
				if action != "tx-action" {
					t.Errorf("got action=%q, want tx-action", action)
				}
			},
		},
		{
			name: "runtime attach and ResetReaderPool",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "runtime.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).
					Reader(profile.ReadBalanced()).
					Writer(profile.WriteBalanced()).
					Open()
				if err != nil {
					t.Fatalf("Open failed: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Attach("runtime", attachDB); err != nil {
					t.Fatalf("runtime Attach: %v", err)
				}
				if _, err := manager.Query("INSERT INTO runtime.events (action) VALUES (?)", "dynamic").Exec(); err != nil {
					t.Fatalf("write to runtime-attached db: %v", err)
				}
				if err := manager.ResetReaderPool(); err != nil {
					t.Fatalf("ResetReaderPool: %v", err)
				}

				var action string
				row, err := manager.Query("SELECT action FROM runtime.events WHERE action = ?", "dynamic").ReadRow()
				if err != nil {
					t.Fatalf("read runtime-attached: %v", err)
				}
				if err := row.Scan(&action); err != nil {
					t.Fatalf("scan runtime: %v", err)
				}
				if action != "dynamic" {
					t.Errorf("got action=%q, want dynamic", action)
				}
			},
		},
		{
			name: "rejects duplicate alias in builder",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "dup.db")
				setupAttachDB(t, attachDB)

				if _, err := New(mainDB).Attach("dup", attachDB).Attach("dup", attachDB).Open(); err == nil {
					t.Fatal("expected error for duplicate alias, got nil")
				}
			},
		},
		{
			name: "rejects reserved aliases main and temp",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")

				if _, err := New(mainDB).Attach("main", "other.db").Open(); err == nil {
					t.Fatal("expected error for reserved alias 'main', got nil")
				}
				if _, err := New(mainDB).Attach("temp", "other.db").Open(); err == nil {
					t.Fatal("expected error for reserved alias 'temp', got nil")
				}
			},
		},
		{
			name: "rejects attach on NewSQL",
			run: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "test.db")
				reader, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer closeResource(t, reader)
				writer, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer closeResource(t, writer)

				_, err = NewSQL(reader, writer).
					Attach("extra", filepath.Join(t.TempDir(), "extra.db")).
					Open()
				if !errors.Is(err, ErrAttachNotSupported) {
					t.Fatalf("expected ErrAttachNotSupported, got %v", err)
				}
			},
		},
		{
			name: "rejects duplicate alias at runtime",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "extra.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).Attach("extra", attachDB).Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Attach("extra", attachDB); err == nil {
					t.Fatal("expected error for duplicate runtime attach")
				}
			},
		},
		{
			name: "per-schema checkpoint succeeds",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "ckpt.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).
					Attach("ckpt", attachDB, profile.Attached().WithJournalMode(profile.JournalWal)).
					Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("INSERT INTO ckpt.events (action) VALUES (?)", "data").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}
				if err := manager.Checkpoint("PASSIVE", "ckpt").Exec(); err != nil {
					t.Fatalf("per-schema checkpoint: %v", err)
				}
			},
		},
		{
			name: "rejects invalid aliases",
			run: func(t *testing.T) {
				cases := []struct {
					name  string
					alias string
				}{
					{"sql injection", "test; DROP TABLE x"},
					{"spaces", "my alias"},
					{"hyphen", "my-db"},
					{"dot", "my.db"},
					{"starts with digit", "1bad"},
					{"unicode", "caf\u00e9"},
					{"empty", ""},
				}

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						if _, err := newAttachment(tc.alias, "/tmp/test.db", "/tmp/main.db", nil); err == nil {
							t.Errorf("expected error for alias %q, got nil", tc.alias)
						}
					})
				}
			},
		},
		{
			name: "handles special-character paths",
			run: func(t *testing.T) {
				cases := []struct {
					name string
					path string
				}{
					{"spaces", "path with spaces/test.db"},
					{"single quote", "it's/test.db"},
					{"semicolon", "a;b/test.db"},
					{"unicode", "caf\u00e9/test.db"},
				}

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						dir := t.TempDir()
						mainDB := filepath.Join(dir, "main.db")

						dbPath := filepath.Join(dir, tc.path)
						if err := os.MkdirAll(filepath.Dir(dbPath), 0700); err != nil {
							t.Fatalf("mkdir: %v", err)
						}
						setupAttachDB(t, dbPath)

						manager, err := New(mainDB).
							Writer(profile.WriteBalanced()).
							Attach("ext", dbPath).
							Open()
						if err != nil {
							t.Fatalf("Open failed for path %q: %v", tc.path, err)
						}
						defer closeResource(t, manager)

						if _, err := manager.Query("INSERT INTO ext.events (action) VALUES (?)", "test").Exec(); err != nil {
							t.Fatalf("insert failed for path %q: %v", tc.path, err)
						}
					})
				}
			},
		},
		{
			name: "runtime attach with profile",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")
				attachDB := filepath.Join(dir, "profiled.db")
				setupAttachDB(t, attachDB)

				manager, err := New(mainDB).Writer(profile.WriteBalanced()).Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				prof := profile.Attached().
					WithJournalMode(profile.JournalWal).
					WithCacheSize(-30720)

				if err := manager.Attach("profiled", attachDB, prof); err != nil {
					t.Fatalf("Attach with profile: %v", err)
				}
				if _, err := manager.Query("INSERT INTO profiled.events (action) VALUES (?)", "with-profile").Exec(); err != nil {
					t.Fatalf("insert into profiled-attached db: %v", err)
				}
			},
		},
		{
			name: "rejects memory database attach",
			run: func(t *testing.T) {
				dir := t.TempDir()
				mainDB := filepath.Join(dir, "main.db")

				if _, err := New(mainDB).Attach("cache", ":memory:").Open(); err == nil {
					t.Fatal("expected error for :memory: attach, got nil")
				}

				manager, err := New(mainDB).Writer(profile.WriteBalanced()).Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Attach("cache", ":memory:"); err == nil {
					t.Fatal("expected error for runtime :memory: attach, got nil")
				}
			},
		},
		{
			name: "rejects relative path with memory main database",
			run: func(t *testing.T) {
				if _, err := New(":memory:").Attach("ext", "relative.db").Open(); err == nil {
					t.Fatal("expected error for relative path with :memory: main, got nil")
				}
			},
		},
		{
			name: "rejects case-insensitive duplicate alias in builder",
			run: func(t *testing.T) {
				dir := t.TempDir()
				a := filepath.Join(dir, "a.db")
				b := filepath.Join(dir, "b.db")

				_, err := New(filepath.Join(dir, "main.db")).
					Attach("Cache", a).
					Attach("cache", b).
					Open()
				if !errors.Is(err, ErrAttachDuplicateAlias) {
					t.Fatalf("Open err = %v, want ErrAttachDuplicateAlias", err)
				}
			},
		},
		{
			name: "rejects case-insensitive duplicate alias at runtime",
			run: func(t *testing.T) {
				dir := t.TempDir()
				a := filepath.Join(dir, "a.db")
				b := filepath.Join(dir, "b.db")
				setupAttachDB(t, a)
				setupAttachDB(t, b)

				manager, err := New(filepath.Join(dir, "main.db")).Attach("cache", a).Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Attach("Cache", b); !errors.Is(err, ErrAttachDuplicateAlias) {
					t.Errorf(`Attach("Cache") after "cache" err = %v, want ErrAttachDuplicateAlias`, err)
				}
			},
		},
		{
			name: "succeeds under manager context",
			run: func(t *testing.T) {
				dir := t.TempDir()
				attachPath := filepath.Join(dir, "analytics.db")
				setupAttachDB(t, attachPath)

				manager, err := New(filepath.Join(dir, "main.db")).
					WithContext(context.Background()).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Attach("analytics", attachPath); err != nil {
					t.Fatalf("Attach under a manager context: %v", err)
				}
				if err := manager.ResetReaderPool(); err != nil {
					t.Fatalf("reset reader pool: %v", err)
				}
				if n := readCount(t, manager, "SELECT count(*) FROM analytics.events"); n != 0 {
					t.Errorf("attached schema row count = %d, want 0", n)
				}
			},
		},
		{
			name: "rolls back on cancellation without phantom attachment",
			run: func(t *testing.T) {
				const slowSQL = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"

				cases := []struct {
					name        string
					occupyFirst bool
				}{
					{"cancelled before submit", false},
					{"cancelled while waiting", true},
				}

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						dir := t.TempDir()
						attachPath := filepath.Join(dir, "analytics.db")
						setupAttachDB(t, attachPath)

						ctx, cancel := context.WithCancel(context.Background())
						manager, err := New(filepath.Join(dir, "main.db")).WithContext(ctx).Open()
						if err != nil {
							cancel()
							t.Fatalf("open: %v", err)
						}
						defer closeResource(t, manager)

						if tc.occupyFirst {
							if _, err := manager.Query(slowSQL).Async(); err != nil {
								t.Fatalf("occupy actor: %v", err)
							}
							go cancel()
						} else {
							cancel()
						}

						attachErr := manager.Attach("analytics", attachPath)
						waitIdle(t, manager)

						manager.attachMu.Lock()
						recorded := len(manager.attachments)
						manager.attachMu.Unlock()

						_, queryErr := manager.Query("SELECT count(*) FROM analytics.events").
							WithContext(t.Context()).
							Write()
						live := queryErr == nil

						switch {
						case attachErr == nil && !live:
							t.Error("Attach reported success but the schema is not queryable")
						case attachErr != nil && live:
							t.Errorf("Attach reported %v but the schema is attached anyway: phantom attachment", attachErr)
						}
						if (attachErr == nil) != (recorded == 1) {
							t.Errorf("Attach err=%v but recorded %d attachment(s)", attachErr, recorded)
						}
					})
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestResetReaderPool(t *testing.T) {
	dir := t.TempDir()
	mainDB := filepath.Join(dir, "main.db")
	attachDB := filepath.Join(dir, "concurrent.db")
	setupAttachDB(t, attachDB)

	manager, err := New(mainDB).
		Reader(profile.ReadBalanced()).
		Writer(profile.WriteBalanced()).
		Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeResource(t, manager)

	if _, err := manager.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)").Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := range 100 {
		if _, err := manager.Query("INSERT INTO items (val) VALUES (?)", i).Exec(); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	done := make(chan struct{})
	panicked := make(chan string, 5)

	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					panicked <- fmt.Sprintf("%v", r)
				}
			}()
			for {
				select {
				case <-done:
					return
				default:
					rows, err := manager.Query("SELECT val FROM items").Read()
					if err != nil {
						continue
					}
					for rows.Next() {
						var v string
						if err := rows.Scan(&v); err != nil {
							break
						}
					}
					if err := rows.Close(); err != nil {
						t.Errorf("rows.Close: %v", err)
					}
				}
			}
		})
	}

	if err := manager.Attach("concurrent", attachDB); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if err := manager.ResetReaderPool(); err != nil {
		t.Fatalf("ResetReaderPool: %v", err)
	}

	close(done)
	wg.Wait()

	select {
	case p := <-panicked:
		t.Fatalf("concurrent reader panicked: %s", p)
	default:
	}

	if count := readCount(t, manager, "SELECT COUNT(*) FROM items"); count != 100 {
		t.Errorf("got count=%d, want 100", count)
	}
	if evtCount := readCount(t, manager, "SELECT COUNT(*) FROM concurrent.events"); evtCount != 0 {
		t.Errorf("got evtCount=%d, want 0", evtCount)
	}
}
