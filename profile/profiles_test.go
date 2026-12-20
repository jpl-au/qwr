package profile

import (
	"database/sql"
	"io"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func closeResource(t testing.TB, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Errorf("close %T: %v", c, err)
	}
}

func TestNew(t *testing.T) {
	p := New()
	if p == nil {
		t.Fatal("New() returned nil")
	}
	if p.pragmas == nil {
		t.Error("pragmas map not initialised")
	}
	if len(p.pragmas) != 0 {
		t.Errorf("pragmas map should be empty, got %d entries", len(p.pragmas))
	}
}

func TestProfile(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "builder sets pool and pragma options",
			run: func(t *testing.T) {
				p := New().
					WithMaxOpenConns(10).
					WithMaxIdleConns(5).
					WithConnMaxLifetime(time.Hour).
					WithJournalMode(JournalWal).
					WithSynchronous(SyncNormal).
					WithForeignKeys(true).
					WithCacheSize(-102400).
					WithMMapSize(268435456).
					WithTempStore(TempStoreMemory).
					WithAutoVacuum(AutoVacuumIncremental).
					WithPageSize(8192).
					WithBusyTimeout(5000).
					WithLockingMode(LockingNormal).
					WithRecursiveTriggers(true).
					WithSecureDelete(false).
					WithQueryOnly(false)

				if p.MaxOpenConns != 10 {
					t.Errorf("MaxOpenConns = %d, want 10", p.MaxOpenConns)
				}
				if p.MaxIdleConns != 5 {
					t.Errorf("MaxIdleConns = %d, want 5", p.MaxIdleConns)
				}
				if p.ConnMaxLifetime != time.Hour {
					t.Errorf("ConnMaxLifetime = %v, want %v", p.ConnMaxLifetime, time.Hour)
				}
				if p.pragmas[PragmaJournalMode] != "WAL" {
					t.Errorf("journal_mode = %v, want WAL", p.pragmas[PragmaJournalMode])
				}
				if p.pragmas[PragmaSynchronous] != "1" {
					t.Errorf("synchronous = %v, want 1", p.pragmas[PragmaSynchronous])
				}
				if p.pragmas[PragmaForeignKeys] != "ON" {
					t.Errorf("foreign_keys = %v, want ON", p.pragmas[PragmaForeignKeys])
				}
				if p.pragmas[PragmaCacheSize] != -102400 {
					t.Errorf("cache_size = %v, want -102400", p.pragmas[PragmaCacheSize])
				}
				if p.pragmas[PragmaPageSize] != 8192 {
					t.Errorf("page_size = %v, want 8192", p.pragmas[PragmaPageSize])
				}
			},
		},
		{
			name: "boolean pragma toggles",
			run: func(t *testing.T) {
				if p := New().WithForeignKeys(false); p.pragmas[PragmaForeignKeys] != "OFF" {
					t.Errorf("foreign_keys = %v, want OFF", p.pragmas[PragmaForeignKeys])
				}
				if p := New().WithRecursiveTriggers(false); p.pragmas[PragmaRecursiveTriggers] != "OFF" {
					t.Errorf("recursive_triggers = %v, want OFF", p.pragmas[PragmaRecursiveTriggers])
				}
				if p := New().WithSecureDelete(true); p.pragmas[PragmaSecureDelete] != "ON" {
					t.Errorf("secure_delete = %v, want ON", p.pragmas[PragmaSecureDelete])
				}
				if p := New().WithQueryOnly(true); p.pragmas[PragmaQueryOnly] != "ON" {
					t.Errorf("query_only = %v, want ON", p.pragmas[PragmaQueryOnly])
				}
			},
		},
		{
			name: "Clone deep-copies fields and pragmas",
			run: func(t *testing.T) {
				original := New().
					WithMaxOpenConns(10).
					WithMaxIdleConns(5).
					WithConnMaxLifetime(time.Hour).
					WithJournalMode(JournalWal).
					WithCacheSize(-102400)

				clone := original.Clone()

				if clone.MaxOpenConns != original.MaxOpenConns {
					t.Errorf("Clone MaxOpenConns = %d, want %d", clone.MaxOpenConns, original.MaxOpenConns)
				}
				if clone.MaxIdleConns != original.MaxIdleConns {
					t.Errorf("Clone MaxIdleConns = %d, want %d", clone.MaxIdleConns, original.MaxIdleConns)
				}
				if clone.pragmas[PragmaJournalMode] != original.pragmas[PragmaJournalMode] {
					t.Errorf("Clone journal_mode = %v, want %v", clone.pragmas[PragmaJournalMode], original.pragmas[PragmaJournalMode])
				}

				clone.MaxOpenConns = 20
				clone.pragmas[PragmaJournalMode] = "DELETE"

				if original.MaxOpenConns == 20 {
					t.Error("modifying clone affected original MaxOpenConns")
				}
				if original.pragmas[PragmaJournalMode] == "DELETE" {
					t.Error("modifying clone affected original pragmas")
				}
			},
		},
		{
			name: "String includes configured fields and omits zero lifetime",
			run: func(t *testing.T) {
				p := New().
					WithMaxOpenConns(10).
					WithMaxIdleConns(5).
					WithConnMaxLifetime(time.Hour).
					WithJournalMode(JournalWal)

				s := p.String()
				for _, want := range []string{"MaxOpenConns: 10", "MaxIdleConns: 5", "ConnMaxLifetime:", "journal_mode: WAL"} {
					if !strings.Contains(s, want) {
						t.Errorf("String() missing %q, got: %s", want, s)
					}
				}

				noLifetime := New().WithMaxOpenConns(10).WithMaxIdleConns(5).String()
				if strings.Contains(noLifetime, "ConnMaxLifetime") {
					t.Errorf("String() should not contain ConnMaxLifetime when zero, got: %s", noLifetime)
				}
			},
		},
		{
			name: "Custom pragma flows to DSN and schema statements",
			run: func(t *testing.T) {
				p := New().Custom(Pragma("wal_autocheckpoint"), 1000)
				if p.pragmas[Pragma("wal_autocheckpoint")] != 1000 {
					t.Errorf("Custom pragma not set, got %v", p.pragmas[Pragma("wal_autocheckpoint")])
				}

				params := p.DSNPragmas()
				if len(params) != 1 || !strings.Contains(params[0], "wal_autocheckpoint") {
					t.Errorf("DSNPragmas = %v, want single wal_autocheckpoint entry", params)
				}

				statements := p.SchemaStatements("analytics")
				if len(statements) != 1 || !strings.Contains(statements[0], "analytics.wal_autocheckpoint") {
					t.Errorf("SchemaStatements = %v, want single analytics.wal_autocheckpoint entry", statements)
				}
			},
		},
		{
			name: "Custom skips invalid pragma name in outputs and rejects in Apply",
			run: func(t *testing.T) {
				p := New().Custom(Pragma("invalid; name"), "value")

				if len(p.DSNPragmas()) != 0 {
					t.Error("DSNPragmas should skip invalid pragma name")
				}
				if len(p.SchemaStatements("s")) != 0 {
					t.Error("SchemaStatements should skip invalid pragma name")
				}

				db, err := sql.Open("sqlite", t.TempDir()+"/test.db")
				if err != nil {
					t.Fatal(err)
				}
				defer closeResource(t, db)

				if err := p.Apply(db); err == nil {
					t.Error("Apply should reject invalid pragma name")
				}
			},
		},
		{
			name: "Custom rejects unsafe pragma value",
			run: func(t *testing.T) {
				p := New().Custom(PragmaCacheSize, "1; ATTACH DATABASE 'evil.db' AS e")

				db, err := sql.Open("sqlite", t.TempDir()+"/t.db")
				if err != nil {
					t.Fatal(err)
				}
				defer closeResource(t, db)

				if err := p.Apply(db); err == nil {
					t.Error("Apply should reject a pragma value containing a statement separator")
				}
				if got := len(p.DSNPragmas()); got != 0 {
					t.Errorf("DSNPragmas returned %d entries, want 0", got)
				}
				if got := len(p.SchemaStatements("s")); got != 0 {
					t.Errorf("SchemaStatements returned %d entries, want 0", got)
				}
			},
		},
		{
			name: "read presets configure WAL, foreign keys and pool sizes",
			run: func(t *testing.T) {
				presets := []struct {
					name    string
					profile *Profile
					conns   int
				}{
					{"ReadLight", ReadLight(), 5},
					{"ReadBalanced", ReadBalanced(), 10},
					{"ReadHeavy", ReadHeavy(), 25},
				}
				for _, tc := range presets {
					t.Run(tc.name, func(t *testing.T) {
						if tc.profile.MaxOpenConns != tc.conns {
							t.Errorf("MaxOpenConns = %d, want %d", tc.profile.MaxOpenConns, tc.conns)
						}
						if tc.profile.pragmas[PragmaJournalMode] != "WAL" {
							t.Errorf("journal_mode = %v, want WAL", tc.profile.pragmas[PragmaJournalMode])
						}
						if tc.profile.pragmas[PragmaForeignKeys] != "ON" {
							t.Errorf("foreign_keys = %v, want ON", tc.profile.pragmas[PragmaForeignKeys])
						}
					})
				}
			},
		},
		{
			name: "write presets enforce single connection and WAL",
			run: func(t *testing.T) {
				presets := []struct {
					name    string
					profile *Profile
				}{
					{"WriteLight", WriteLight()},
					{"WriteBalanced", WriteBalanced()},
					{"WriteHeavy", WriteHeavy()},
				}
				for _, tc := range presets {
					t.Run(tc.name, func(t *testing.T) {
						if tc.profile.MaxOpenConns != 1 {
							t.Errorf("MaxOpenConns = %d, want 1", tc.profile.MaxOpenConns)
						}
						if tc.profile.MaxIdleConns != 1 {
							t.Errorf("MaxIdleConns = %d, want 1", tc.profile.MaxIdleConns)
						}
						if tc.profile.pragmas[PragmaJournalMode] != "WAL" {
							t.Errorf("journal_mode = %v, want WAL", tc.profile.pragmas[PragmaJournalMode])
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

func TestApply(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "applies pragmas to database",
			run: func(t *testing.T) {
				db, err := sql.Open("sqlite", t.TempDir()+"/test.db")
				if err != nil {
					t.Fatalf("failed to open database: %v", err)
				}
				defer closeResource(t, db)

				p := New().
					WithMaxOpenConns(5).
					WithMaxIdleConns(2).
					WithJournalMode(JournalWal).
					WithSynchronous(SyncNormal).
					WithForeignKeys(true).
					WithCacheSize(-10240).
					WithBusyTimeout(5000)

				if err := p.Apply(db); err != nil {
					t.Fatalf("Apply() error: %v", err)
				}

				var journalMode string
				if err := db.QueryRow("PRAGMA journal_mode").Scan(&journalMode); err != nil {
					t.Fatalf("failed to query journal_mode: %v", err)
				}
				if journalMode != "wal" {
					t.Errorf("journal_mode = %s, want wal", journalMode)
				}

				var foreignKeys int
				if err := db.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
					t.Fatalf("failed to query foreign_keys: %v", err)
				}
				if foreignKeys != 1 {
					t.Errorf("foreign_keys = %d, want 1", foreignKeys)
				}
			},
		},
		{
			name: "rejects invalid pragma name",
			run: func(t *testing.T) {
				db, err := sql.Open("sqlite", t.TempDir()+"/test.db")
				if err != nil {
					t.Fatalf("failed to open database: %v", err)
				}
				defer closeResource(t, db)

				p := New()
				p.pragmas[Pragma("invalid; name")] = "value"

				err = p.Apply(db)
				if err == nil {
					t.Error("Apply() should reject invalid pragma name")
				}
				if err != nil && !strings.Contains(err.Error(), "not a valid identifier") {
					t.Errorf("error should mention invalid identifier, got: %v", err)
				}
			},
		},
		{
			name: "all preset profiles apply cleanly",
			run: func(t *testing.T) {
				profiles := []*Profile{
					ReadLight(),
					ReadBalanced(),
					ReadHeavy(),
					WriteLight(),
					WriteBalanced(),
					WriteHeavy(),
				}
				for i, p := range profiles {
					db, err := sql.Open("sqlite", t.TempDir()+"/test.db")
					if err != nil {
						t.Fatalf("profile %d: failed to open database: %v", i, err)
					}
					if err := p.Apply(db); err != nil {
						t.Errorf("profile %d: Apply() error: %v", i, err)
					}
					closeResource(t, db)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestDSNPragmas(t *testing.T) {
	params := WriteBalanced().DSNPragmas()
	if len(params) < 3 {
		t.Fatalf("got %d params, want at least 3", len(params))
	}
	want := []string{
		"_pragma=page_size(8192)",
		"_pragma=auto_vacuum(NONE)",
		"_pragma=journal_mode(WAL)",
	}
	for i, w := range want {
		if params[i] != w {
			t.Errorf("params[%d] = %q, want %q", i, params[i], w)
		}
	}
}

func TestInitStatements(t *testing.T) {
	got := WriteBalanced().InitStatements()
	want := []string{
		"PRAGMA page_size = 8192",
		"PRAGMA auto_vacuum = NONE",
		"PRAGMA journal_mode = WAL",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d statements %v, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("statements[%d] = %q, want %q", i, got[i], want[i])
		}
	}

	if statements := New().WithCacheSize(-1024).InitStatements(); len(statements) != 0 {
		t.Errorf("got %v, want no statements", statements)
	}
}

func TestReadOnly(t *testing.T) {
	p := ReadOnly()

	if statements := p.InitStatements(); len(statements) != 0 {
		t.Errorf("InitStatements() = %v, want none", statements)
	}
	for _, name := range []Pragma{PragmaPageSize, PragmaAutoVacuum, PragmaJournalMode} {
		if _, ok := p.pragmas[name]; ok {
			t.Errorf("ReadOnly sets %s, which cannot be applied per-connection", name)
		}
	}
	if p.pragmas[PragmaQueryOnly] != "ON" {
		t.Errorf("query_only = %v, want ON", p.pragmas[PragmaQueryOnly])
	}
}

func TestJournalMode(t *testing.T) {
	tests := []struct {
		mode JournalMode
		want string
	}{
		{JournalDelete, "DELETE"},
		{JournalTruncate, "TRUNCATE"},
		{JournalPersist, "PERSIST"},
		{JournalMemory, "MEMORY"},
		{JournalWal, "WAL"},
		{JournalOff, "OFF"},
	}

	for _, tt := range tests {
		if string(tt.mode) != tt.want {
			t.Errorf("JournalMode %v = %q, want %q", tt.mode, string(tt.mode), tt.want)
		}
	}
}

func TestSynchronousMode(t *testing.T) {
	tests := []struct {
		mode SynchronousMode
		want string
	}{
		{SyncOff, "0"},
		{SyncNormal, "1"},
		{SyncFull, "2"},
		{SyncExtra, "3"},
	}

	for _, tt := range tests {
		if string(tt.mode) != tt.want {
			t.Errorf("SynchronousMode %v = %q, want %q", tt.mode, string(tt.mode), tt.want)
		}
	}
}

func TestTempStore(t *testing.T) {
	tests := []struct {
		store TempStore
		want  string
	}{
		{TempStoreDefault, "DEFAULT"},
		{TempStoreFile, "FILE"},
		{TempStoreMemory, "MEMORY"},
	}

	for _, tt := range tests {
		if string(tt.store) != tt.want {
			t.Errorf("TempStore %v = %q, want %q", tt.store, string(tt.store), tt.want)
		}
	}
}

func TestAutoVacuum(t *testing.T) {
	tests := []struct {
		mode AutoVacuum
		want string
	}{
		{AutoVacuumNone, "NONE"},
		{AutoVacuumFull, "FULL"},
		{AutoVacuumIncremental, "INCREMENTAL"},
	}

	for _, tt := range tests {
		if string(tt.mode) != tt.want {
			t.Errorf("AutoVacuum %v = %q, want %q", tt.mode, string(tt.mode), tt.want)
		}
	}
}

func TestLockingMode(t *testing.T) {
	tests := []struct {
		mode LockingMode
		want string
	}{
		{LockingNormal, "NORMAL"},
		{LockingExclusive, "EXCLUSIVE"},
	}

	for _, tt := range tests {
		if string(tt.mode) != tt.want {
			t.Errorf("LockingMode %v = %q, want %q", tt.mode, string(tt.mode), tt.want)
		}
	}
}

func TestAttached(t *testing.T) {
	p := Attached().WithJournalMode(JournalWal).WithCacheSize(-1024)
	if p.MaxOpenConns != 0 || p.MaxIdleConns != 0 || p.ConnMaxLifetime != 0 {
		t.Errorf("Attached profile should leave pool settings at zero, got (%d, %d, %v)", p.MaxOpenConns, p.MaxIdleConns, p.ConnMaxLifetime)
	}
	if got := p.pragmas["cache_size"]; got != -1024 {
		t.Errorf("cache_size = %v, want -1024", got)
	}
	if got := p.pragmas["journal_mode"]; got != string(JournalWal) {
		t.Errorf("journal_mode = %v, want %q", got, string(JournalWal))
	}
}
