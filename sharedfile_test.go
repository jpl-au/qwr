package qwr

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jpl-au/qwr/profile"
)

// sharedfile_test.go covers several independent managers on one database file,
// where SQLite's locking is the only coordination between them.

// TestConcurrentColdStart verifies that concurrent openers of a database that
// does not exist yet all succeed.
//
// Creating the file runs PRAGMA journal_mode = WAL, which takes an exclusive
// lock, so only one opener proceeds and the rest must wait. The wait needs both
// busy_timeout and a retry: SQLite returns SQLITE_BUSY immediately, without
// invoking the busy handler, when this pragma cannot promote its shared lock.
//
// On an existing WAL database the pragma takes no lock, so only a first run
// races.
func TestConcurrentColdStart(t *testing.T) {
	const openers = 16

	dir := t.TempDir()
	path := filepath.Join(dir, "coldstart.db")
	if _, err := os.Stat(path); err == nil {
		t.Fatal("the database must not exist yet; this test is about creating it")
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, openers)
	mgrs := make([]*Manager, openers)

	for i := range openers {
		wg.Go(func() {
			<-start // release them together, so they genuinely race
			mgrs[i], errs[i] = New(path).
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
				t.Errorf("opener %d failed to create the database: %v", i, err)
			}
			continue
		}
		defer mgrs[i].Close()
	}

	if failed > 0 {
		t.Errorf("%d of %d openers failed on a cold start; every one of them must wait for the "+
			"creator rather than be turned away", failed, openers)
	}
}

// TestConcurrentWritersOnOneFile verifies that independent managers writing to
// an existing file all commit.
//
// A manager serialises only its own writes; between managers the contention is
// SQLite's to resolve, and busy_timeout is what makes them queue rather than
// fail. The row count is the assertion because a lost write would otherwise be
// indistinguishable from a successful one.
func TestConcurrentWritersOnOneFile(t *testing.T) {
	const (
		writers      = 8
		perWriter    = 5
		wantRowCount = writers * perWriter
	)

	path := filepath.Join(t.TempDir(), "shared.db")

	// Create the file and the table first, so this test is about writing to an
	// existing database rather than about creating one.
	setup, err := New(path).Writer(profile.WriteBalanced()).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := setup.Query("CREATE TABLE entries (id INTEGER PRIMARY KEY, writer INTEGER)").Exec(); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if err := setup.Close(); err != nil {
		t.Fatalf("close setup manager: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, writers)

	for w := range writers {
		wg.Go(func() {
			mgr, err := New(path).
				Reader(profile.ReadBalanced()).
				Writer(profile.WriteBalanced()).
				Open()
			if err != nil {
				errs[w] = err
				return
			}
			defer mgr.Close()

			<-start
			for range perWriter {
				if _, err := mgr.Query("INSERT INTO entries (writer) VALUES (?)", w).Exec(); err != nil {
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
		t.Fatalf("reopen to verify: %v", err)
	}
	defer verify.Close()

	if got := readCount(t, verify, "SELECT count(*) FROM entries"); got != wantRowCount {
		t.Errorf("rows = %d, want %d: a write reported as succeeding must be in the file", got, wantRowCount)
	}
}
