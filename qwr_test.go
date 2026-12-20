package qwr

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/profile"
)

func closeResource(t testing.TB, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Errorf("close %T: %v", c, err)
	}
}

// injectFailure pushes a synthetic failed async query into the actor's failure
// channel, standing in for a real async write that failed. The failure router
// consumes it on its own goroutine, so assertions on the queues must be paired
// with eventually. dispatch lets a test exercise the router's sync/async
// boundary even though the actor itself only ever forwards async failures.
func injectFailure(manager *Manager, jobID JobID, dispatch DispatchMode, err error) {
	// Mirror processJob: the actor re-acquires before handing a completion to the
	// router, and routeFailures releases once it has routed it. Acquiring here
	// keeps the in-flight count balanced for the synthetic failure.
	manager.actor.acquire()
	manager.actor.done <- completion{
		job:      queryJob{query: query{id: jobID}},
		result:   jobResult{id: jobID, err: err},
		dispatch: dispatch,
	}
}

// injectCompletion pushes a synthetic completion for an arbitrary job through
// the failure router. It mirrors injectFailure but lets a test choose the job
// job type (context job, combined inline group, batch) rather than a plain query.
func injectCompletion(manager *Manager, j job, res jobResult, dispatch DispatchMode) {
	manager.actor.acquire()
	manager.actor.done <- completion{job: j, result: res, dispatch: dispatch}
}

// eventually polls cond until it returns true or a short deadline elapses,
// reporting the final result. It bridges the asynchronous failure router to
// synchronous test assertions.
func eventually(cond func() bool) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Microsecond)
	}
	return cond()
}

// newTestManager creates a file-backed test manager and returns it. qwr targets
// on-disk SQLite, so the default test manager runs against a real file (see
// testDSN). Caller is responsible for closing the returned manager.
func newTestManager(t *testing.T, opts Options) *Manager {
	t.Helper()

	manager, err := New(testDSN(t), opts).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	return manager
}

// testDSN returns a unique on-disk database path. Since qwr's primary target is
// on-disk SQLite, the default suite runs against a real file so it exercises
// the DSN/connector, WAL journaling, and checkpointing rather than the
// in-memory shortcut. t.TempDir is removed when the test completes.
func testDSN(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), rand.Text()+".db")
}

// memDSN returns a unique shared-cache in-memory DSN, for the few tests that
// specifically exercise the in-memory backend: the synctest determinism suite
// (which must avoid real disk I/O) and the memory arm of the backend matrix.
func memDSN(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("file:test_%s?mode=memory&cache=shared", rand.Text())
}

// setupTable creates a simple test table.
func setupTable(t *testing.T, manager *Manager) {
	t.Helper()

	_, err := manager.Query(
		"CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)",
	).Exec()
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}
}

// readCount runs a single-integer query (typically a COUNT) and returns the
// value, failing the test on any query or scan error rather than leaving a
// ReadRow failure to nil-panic at Scan or a Scan error to be silently dropped.
func readCount(t *testing.T, manager *Manager, query string, args ...any) int {
	t.Helper()
	row, err := manager.Query(query, args...).ReadRow()
	if err != nil {
		t.Fatalf("readCount query %q: %v", query, err)
	}
	var n int
	if err := row.Scan(&n); err != nil {
		t.Fatalf("readCount scan %q: %v", query, err)
	}
	return n
}

// waitForAbandon blocks until the actor's shutdown has signalled abandon (an
// Abort, or an expired drain deadline). It gives shutdown-routing tests a
// deterministic ordering point in place of a fixed sleep: once abandon is
// closed, releasing an occupied actor leaves the queued jobs to be routed to
// the dead-letter queue rather than drained.
func waitForAbandon(t *testing.T, manager *Manager) {
	t.Helper()
	select {
	case <-manager.actor.abandon:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the abandon signal")
	}
}

// dbBackend describes a storage backend tests run against.
type dbBackend struct {
	name string
	dsn  func(t *testing.T) string
}

// backends returns the storage backends used by backend-agnostic tests:
// in-memory (fast, isolated) and file-backed (exercises the real disk path,
// the DSN/connector, and WAL behaviour).
func backends() []dbBackend {
	return []dbBackend{
		{"memory", memDSN},
		{"file", testDSN},
	}
}

// eachBackend runs fn as a subtest against each storage backend.
func eachBackend(t *testing.T, fn func(t *testing.T, dsn string)) {
	t.Helper()
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			fn(t, be.dsn(t))
		})
	}
}

func TestNew(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "rejects multiple options",
			run: func(t *testing.T) {
				if _, err := New(testDSN(t), Options{}, Options{}).Open(); err == nil {
					t.Error("New with two Options should error at Open, got nil")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestNewSQL(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "nil writer keeps writer disabled",
			run: func(t *testing.T) {
				reader, err := sql.Open("sqlite", testDSN(t))
				if err != nil {
					t.Fatalf("open reader: %v", err)
				}

				manager, err := NewSQL(reader, nil, Options{}).Open()
				if err != nil {
					t.Fatalf("NewSQL with nil writer: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (id INTEGER)").Exec(); !errors.Is(err, ErrWriterDisabled) {
					t.Errorf("write with nil writer err = %v, want ErrWriterDisabled", err)
				}

				row, err := manager.Query("SELECT 1").ReadRow()
				if err != nil {
					t.Fatalf("read with nil writer: %v", err)
				}
				var n int
				if err := row.Scan(&n); err != nil || n != 1 {
					t.Errorf("read scan = (%d, %v), want (1, nil)", n, err)
				}
			},
		},
		{
			name: "rejects multiple options",
			run: func(t *testing.T) {
				reader, err := sql.Open("sqlite", testDSN(t))
				if err != nil {
					t.Fatalf("open reader: %v", err)
				}
				defer closeResource(t, reader)
				if _, err := NewSQL(reader, nil, Options{}, Options{}).Open(); err == nil {
					t.Error("NewSQL with two Options should error at Open, got nil")
				}
			},
		},
		{
			name: "rejects shared connection",
			run: func(t *testing.T) {
				db, err := sql.Open("sqlite", testDSN(t))
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, db)

				if _, err := NewSQL(db, db).Open(); !errors.Is(err, ErrSharedConnection) {
					t.Errorf("NewSQL(db, db).Open() err = %v, want ErrSharedConnection", err)
				}
			},
		},
		{
			name: "failed Open closes supplied connections",
			run: func(t *testing.T) {
				reader, err := sql.Open("sqlite", testDSN(t))
				if err != nil {
					t.Fatalf("open reader: %v", err)
				}
				writer, err := sql.Open("sqlite", testDSN(t))
				if err != nil {
					t.Fatalf("open writer: %v", err)
				}

				if _, err := NewSQL(reader, writer, Options{WarnQueueDepthPercent: 150}).Open(); err == nil {
					t.Fatal("expected Open to fail for an out-of-range WarnQueueDepthPercent")
				}

				if pingErr := reader.Ping(); pingErr == nil {
					t.Error("reader connection still open after a failed Open; ownership contract says qwr closes what it was given")
				}
				if pingErr := writer.Ping(); pingErr == nil {
					t.Error("writer connection still open after a failed Open; ownership contract says qwr closes what it was given")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestOpen(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "rejects bare memory path",
			run: func(t *testing.T) {
				if _, err := New(":memory:").Open(); !errors.Is(err, ErrMemoryPath) {
					t.Fatalf("New(\":memory:\").Open() err = %v, want ErrMemoryPath", err)
				}
			},
		},
		{
			name: "rejects private memory URI forms",
			run: func(t *testing.T) {
				for _, path := range []string{"file::memory:", "file:audit_mem?mode=memory"} {
					manager, err := New(path).Open()
					if err == nil {
						closeResource(t, manager)
					}
					if !errors.Is(err, ErrMemoryPath) {
						t.Errorf("New(%q).Open() = %v, want ErrMemoryPath", path, err)
					}
				}
			},
		},
		{
			name: "builder is single-use",
			run: func(t *testing.T) {
				b := New(testDSN(t))
				manager, err := b.Open()
				if err != nil {
					t.Fatalf("first Open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := b.Open(); !errors.Is(err, ErrBuilderConsumed) {
					t.Errorf("second Open err = %v, want ErrBuilderConsumed", err)
				}
			},
		},
		{
			name: "creates parent directory for file URI",
			run: func(t *testing.T) {
				t.Chdir(t.TempDir())

				dir := t.TempDir()
				path := "file:" + filepath.Join(dir, "sub", "app.db")
				manager, err := New(path).Open()

				if _, statErr := os.Stat("file:"); statErr == nil {
					t.Error("Open created stray directory named file:")
				}
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
					t.Fatalf("write: %v", err)
				}
				if _, statErr := os.Stat(filepath.Join(dir, "sub", "app.db")); statErr != nil {
					t.Errorf("database file not created at URI path: %v", statErr)
				}
			},
		},
		{
			name: "escapes query metacharacter with pragma-free profile",
			run: func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "my?db.sqlite")

				manager, err := New(path).Reader(profile.New().WithMaxOpenConns(2)).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}

				row, err := manager.Query("SELECT COUNT(*) FROM users").ReadRow()
				if err != nil {
					t.Fatalf("read: %v", err)
				}
				var got int
				if err := row.Scan(&got); err != nil {
					t.Fatalf("scan: %v", err)
				}
				if got != 1 {
					t.Errorf("count = %d, want 1", got)
				}
				if _, statErr := os.Stat(filepath.Join(dir, "my")); statErr == nil {
					t.Errorf("stray database file %q created", filepath.Join(dir, "my"))
				}
			},
		},
		{
			name: "resolves relative path",
			run: func(t *testing.T) {
				dir := t.TempDir()
				t.Chdir(dir)

				if err := os.MkdirAll(".llmd", 0755); err != nil {
					t.Fatal(err)
				}

				manager, err := New(".llmd/test.db").Open()
				if err != nil {
					t.Fatalf("failed to open with relative path: %v", err)
				}
				defer closeResource(t, manager)

				if _, err := manager.Query("CREATE TABLE t (id INTEGER)").Write(); err != nil {
					t.Fatalf("failed to create table: %v", err)
				}
				if _, err := os.Stat(filepath.Join(dir, ".llmd", "test.db")); err != nil {
					t.Fatalf("database file not created: %v", err)
				}
			},
		},
		{
			name: "applies writer profile page size on fresh file",
			run: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "fresh.db")
				manager, err := New(path).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}

				setupTable(t, manager)
				if err := manager.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}

				db, err := sql.Open("sqlite", "file:"+path)
				if err != nil {
					t.Fatalf("raw open: %v", err)
				}
				defer closeResource(t, db)
				db.SetMaxOpenConns(1)

				var n int
				if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&n); err != nil {
					t.Fatalf("read: %v", err)
				}
				var pageSize int
				if err := db.QueryRow("PRAGMA page_size").Scan(&pageSize); err != nil {
					t.Fatalf("page_size: %v", err)
				}
				if pageSize != 8192 {
					t.Errorf("fresh database page_size = %d, want 8192 (WriteBalanced)", pageSize)
				}
			},
		},
		{
			name: "forces writer max open connections to one",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					Writer(profile.WriteBalanced().WithMaxOpenConns(5)).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if got := manager.writer.Stats().MaxOpenConnections; got != 1 {
					t.Errorf("writer MaxOpenConnections = %d, want 1", got)
				}
			},
		},
		{
			name: "concurrent cold start creates shared file once",
			run: func(t *testing.T) {
				const openers = 16

				path := filepath.Join(t.TempDir(), "coldstart.db")
				if _, err := os.Stat(path); err == nil {
					t.Fatal("database must not exist before cold start")
				}

				var wg sync.WaitGroup
				start := make(chan struct{})
				errs := make([]error, openers)
				managers := make([]*Manager, openers)

				for i := range openers {
					wg.Go(func() {
						<-start
						managers[i], errs[i] = New(path).
							Reader(profile.ReadBalanced()).
							Writer(profile.WriteBalanced()).
							Open()
					})
				}

				close(start)
				wg.Wait()

				var failed int
				for i, err := range errs {
					if err != nil {
						failed++
						if failed == 1 {
							t.Errorf("opener %d failed: %v", i, err)
						}
						continue
					}
					defer closeResource(t, managers[i])
				}
				if failed > 0 {
					t.Errorf("%d of %d openers failed on cold start", failed, openers)
				}
			},
		},
		{
			name: "concurrent independent managers on shared file commit all writes",
			run: func(t *testing.T) {
				const (
					writers      = 8
					perWriter    = 5
					wantRowCount = writers * perWriter
				)

				path := filepath.Join(t.TempDir(), "shared.db")

				setup, err := New(path).Writer(profile.WriteBalanced()).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				if _, err := setup.Query("CREATE TABLE entries (id INTEGER PRIMARY KEY, writer INTEGER)").Exec(); err != nil {
					t.Fatalf("create table: %v", err)
				}
				if err := setup.Close(); err != nil {
					t.Fatalf("close setup: %v", err)
				}

				var wg sync.WaitGroup
				start := make(chan struct{})
				errs := make([]error, writers)

				for w := range writers {
					wg.Go(func() {
						manager, err := New(path).
							Reader(profile.ReadBalanced()).
							Writer(profile.WriteBalanced()).
							Open()
						if err != nil {
							errs[w] = err
							return
						}
						defer closeResource(t, manager)

						<-start
						for range perWriter {
							if _, err := manager.Query("INSERT INTO entries (writer) VALUES (?)", w).Exec(); err != nil {
								errs[w] = err
								return
							}
						}
					})
				}

				close(start)
				wg.Wait()

				for w, err := range errs {
					if err != nil {
						t.Errorf("writer %d: %v", w, err)
					}
				}

				verify, err := New(path).Reader(profile.ReadBalanced()).Open()
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				defer closeResource(t, verify)

				if got := readCount(t, verify, "SELECT count(*) FROM entries"); got != wantRowCount {
					t.Errorf("rows = %d, want %d", got, wantRowCount)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestCopyArgs(t *testing.T) {
	src := []any{"a", "b"}
	je := queryJobError(query{id: "1", SQL: "INSERT INTO t VALUES (?, ?)", Args: src}, codedError{code: 5, msg: "database is locked"}, 0)
	got := je.Statements[0].Args
	if len(got) != 2 {
		t.Fatalf("got %d args, want 2", len(got))
	}
	got[0] = "mutated"
	if src[0] != "a" {
		t.Error("mutating the JobError args changed the source query's args (aliased backing array)")
	}
}
