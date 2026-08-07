package qwr

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jpl-au/qwr/backup"
)

// TestSubmitQuerySuccess verifies the Submit handle resolves with the query's
// result and that Done is closed once it has.
func TestSubmitQuerySuccess(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	h := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Submit()

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("submit query failed: %v", err)
	}
	if res == nil {
		t.Fatal("expected a non-nil QueryResult")
	}

	select {
	case <-h.Done():
	default:
		t.Error("Done() should be closed after Wait() returns")
	}
}

// TestSubmitQueryFailureSurfacesTwice verifies a failed Submit job surfaces in
// both places it is promised: the handle's Wait, and the dead-letter queue (the
// universal backstop), since Submit does not change failure routing.
func TestSubmitQueryFailureSurfacesTwice(t *testing.T) {
	mgr, err := New(testDSN(t)).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	// Seed id 1, then submit a duplicate primary key: a terminal constraint
	// failure that routes to the dead-letter queue.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Exec(); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	h := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "dup").Submit()

	_, err = h.Wait()
	if err == nil {
		t.Fatal("expected the duplicate insert to fail via the handle")
	}

	// The same failure is the backstop in the dead-letter queue.
	if !eventually(func() bool { return len(mgr.Errors()) == 1 }) {
		t.Errorf("failed Submit job did not reach the dead-letter queue (got %d)", len(mgr.Errors()))
	}
}

// TestSubmitBackup verifies the Submit handle works for a one-shot operation,
// resolving with an OpResult.
func TestSubmitBackup(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	dest := t.TempDir() + "/backup.db"
	h := mgr.Backup(dest, backup.Vacuum).Submit()

	res, err := h.Wait()
	if err != nil {
		t.Fatalf("submit backup failed: %v", err)
	}
	if res == nil {
		t.Fatal("expected a non-nil OpResult")
	}
}

// TestSubmitEnqueueFailureIsDeadLettered: AGENTS.md promises "even a Submit()
// failure lands in the queue as well as resolving the handle, so dropping the
// handle never loses the error". A submit-step failure (queue saturated for
// the whole QueueSubmitTimeout) currently only resolves the handle.
func TestSubmitEnqueueFailureIsDeadLettered(t *testing.T) {
	mgr := newTestMgr(t, Options{WorkerQueueDepth: 1, QueueSubmitTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { mgr.Close() })
	setupTable(t, mgr)

	release := occupyActor(t, mgr)
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	// Fill the single queue slot so the Submit enqueue times out.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (100, 'x')").Async(); err != nil {
		t.Fatalf("Async: %v", err)
	}

	qb := mgr.Query("INSERT INTO users (id, name) VALUES (2, 'y')").GenID()
	id := qb.ID()
	handle := qb.Submit()
	if _, err := handle.Wait(); !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("handle.Wait() = %v; want ErrQueueTimeout", err)
	}

	if !eventually(func() bool { _, found := mgr.ErrorByID(id); return found }) {
		t.Fatal("submit-step failure resolved the handle but was never captured in the dead-letter queue; a dropped handle loses the write")
	}
}
