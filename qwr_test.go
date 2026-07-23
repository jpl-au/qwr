package qwr

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// injectFailure pushes a synthetic failed async query into the actor's failure
// channel, standing in for a real async write that failed. The failure router
// consumes it on its own goroutine, so assertions on the queues must be paired
// with eventually. dispatch lets a test exercise the router's sync/async
// boundary even though the actor itself only ever forwards async failures.
func injectFailure(mgr *Manager, jobID JobID, dispatch DispatchMode, err error) {
	// Mirror processJob: the actor re-acquires before handing a completion to the
	// router, and routeFailures releases once it has routed it. Acquiring here
	// keeps the in-flight count balanced for the synthetic failure.
	mgr.actor.acquire()
	mgr.actor.done <- completion{
		job:      bareQuery{Query: Query{id: jobID, async: dispatch == DispatchAsync}},
		result:   jobResult{id: jobID, err: err},
		dispatch: dispatch,
	}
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

// newTestMgr creates a file-backed test manager and returns it. qwr targets
// on-disk SQLite, so the default test manager runs against a real file (see
// testDSN). Caller is responsible for closing the returned manager.
func newTestMgr(t *testing.T, opts Options) *Manager {
	t.Helper()

	mgr, err := New(testDSN(t), opts).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	return mgr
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
// rand.Text() provides a secure, random string (available from Go 1.24).
func memDSN(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("file:test_%s?mode=memory&cache=shared", rand.Text())
}

// setupTable creates a simple test table.
func setupTable(t *testing.T, mgr *Manager) {
	t.Helper()

	_, err := mgr.Query(
		"CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)",
	).Exec()
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}
}

// readCount runs a single-integer query (typically a COUNT) and returns the
// value, failing the test on any query or scan error rather than leaving a
// ReadRow failure to nil-panic at Scan or a Scan error to be silently dropped.
func readCount(t *testing.T, mgr *Manager, query string, args ...any) int {
	t.Helper()
	row, err := mgr.Query(query, args...).ReadRow()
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
func waitForAbandon(t *testing.T, mgr *Manager) {
	t.Helper()
	select {
	case <-mgr.actor.abandon:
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

// TestNewSQLNilWriterStaysDisabled verifies a nil connection passed to NewSQL
// keeps that side disabled. Regression test: the "both flags unset -> enable
// both" default ran after the nil-disable and resurrected the writer with no
// database, so Open failed with a baffling driver error.
func TestNewSQLNilWriterStaysDisabled(t *testing.T) {
	reader, err := sql.Open("sqlite", testDSN(t))
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}

	mgr, err := NewSQL(reader, nil, Options{}).Open()
	if err != nil {
		t.Fatalf("NewSQL with nil writer: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Exec(); !errors.Is(err, ErrWriterDisabled) {
		t.Errorf("write with nil writer err = %v, want ErrWriterDisabled", err)
	}

	row, err := mgr.Query("SELECT 1").ReadRow()
	if err != nil {
		t.Fatalf("read with nil writer: %v", err)
	}
	var n int
	if err := row.Scan(&n); err != nil || n != 1 {
		t.Errorf("read scan = (%d, %v), want (1, nil)", n, err)
	}
}

// TestMemoryPathRejected verifies a bare :memory: main database is rejected
// at Open, matching the attachment rule: every pooled connection would get
// its own private database, so reads could never see writes.
func TestMemoryPathRejected(t *testing.T) {
	if _, err := New(":memory:").Open(); !errors.Is(err, ErrMemoryPath) {
		t.Fatalf("New(\":memory:\").Open() err = %v, want ErrMemoryPath", err)
	}
}

// TestOpenSingleUse verifies a builder is single-use: a second Open returns
// ErrBuilderConsumed rather than leaking the first generation's goroutines.
func TestOpenSingleUse(t *testing.T) {
	b := New(testDSN(t))
	mgr, err := b.Open()
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	defer mgr.Close()

	if _, err := b.Open(); !errors.Is(err, ErrBuilderConsumed) {
		t.Errorf("second Open err = %v, want ErrBuilderConsumed", err)
	}
}

// TestCopyArgsIndependence verifies statement args handed out in a JobError do
// not alias the source query's backing array, so mutating one cannot race the
// other (the pending retry).
func TestCopyArgsIndependence(t *testing.T) {
	src := []any{"a", "b"}
	je := queryJobError(Query{id: "1", SQL: "INSERT INTO t VALUES (?, ?)", Args: src}, codedError{code: 5, msg: "database is locked"}, 0)
	got := je.Statements[0].Args
	if len(got) != 2 {
		t.Fatalf("got %d args, want 2", len(got))
	}
	got[0] = "mutated"
	if src[0] != "a" {
		t.Error("mutating the JobError args changed the source query's args (aliased backing array)")
	}
}

// TestTooManyOptionsRejected verifies passing more than one Options is rejected
// at Open rather than silently discarding all but the first.
func TestTooManyOptionsRejected(t *testing.T) {
	if _, err := New(testDSN(t), Options{}, Options{}).Open(); err == nil {
		t.Error("New with two Options should error at Open, got nil")
	}
	reader, err := sql.Open("sqlite", testDSN(t))
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer reader.Close()
	if _, err := NewSQL(reader, nil, Options{}, Options{}).Open(); err == nil {
		t.Error("NewSQL with two Options should error at Open, got nil")
	}
}

// TestNewSQLSharedConnectionRejected verifies the same *sql.DB for both reader
// and writer is rejected with ErrSharedConnection.
func TestNewSQLSharedConnectionRejected(t *testing.T) {
	db, err := sql.Open("sqlite", testDSN(t))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if _, err := NewSQL(db, db).Open(); !errors.Is(err, ErrSharedConnection) {
		t.Errorf("NewSQL(db, db).Open() err = %v, want ErrSharedConnection", err)
	}
}

// TestQueueDepthPercentagesValidated verifies out-of-range queue-depth
// thresholds are rejected at Open instead of silently disabling backpressure
// monitoring: a percentage above 100 can never fire, and warn above critical
// skips the warn band entirely.
func TestQueueDepthPercentagesValidated(t *testing.T) {
	cases := []struct {
		name string
		opts Options
	}{
		{"warn over 100", Options{WarnQueueDepthPct: 150}},
		{"critical over 100", Options{CriticalQueueDepthPct: 150}},
		{"warn above critical", Options{WarnQueueDepthPct: 90, CriticalQueueDepthPct: 50}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(testDSN(t), tc.opts).Open(); err == nil {
				t.Error("expected Open to reject the misconfigured thresholds, got nil")
			}
		})
	}

	// A valid pair still opens.
	mgr, err := New(testDSN(t), Options{WarnQueueDepthPct: 60, CriticalQueueDepthPct: 90}).Open()
	if err != nil {
		t.Fatalf("valid thresholds rejected: %v", err)
	}
	mgr.Close()
}

// injectCompletion pushes a synthetic completion for an arbitrary job through
// the failure router. It mirrors injectFailure but lets a test choose the job
// shape (ctx-tier, combined inline group, batch) rather than a bare query.
func injectCompletion(mgr *Manager, j job, res jobResult, dispatch DispatchMode) {
	mgr.actor.acquire()
	mgr.actor.done <- completion{job: j, result: res, dispatch: dispatch}
}

// TestFailedOpenClosesNewSQLConnections: NewSQL's doc says the manager takes
// full ownership of the provided connections. Open's later failure paths close
// them via cleanup, but the early validation failures return with both
// connections still open, so the caller cannot know the state of their handles
// after a failed Open.
func TestFailedOpenClosesNewSQLConnections(t *testing.T) {
	reader, err := sql.Open("sqlite", testDSN(t))
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	writer, err := sql.Open("sqlite", testDSN(t))
	if err != nil {
		t.Fatalf("open writer: %v", err)
	}

	if _, err := NewSQL(reader, writer, Options{WarnQueueDepthPct: 150}).Open(); err == nil {
		t.Fatal("expected Open to fail for an out-of-range WarnQueueDepthPct")
	}

	if pingErr := reader.Ping(); pingErr == nil {
		t.Error("reader connection still open after a failed Open; the ownership contract says qwr closes what it was given")
	}
	if pingErr := writer.Ping(); pingErr == nil {
		t.Error("writer connection still open after a failed Open; the ownership contract says qwr closes what it was given")
	}
}
