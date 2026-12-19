package qwr

import (
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jpl-au/qwr/backup"
	"github.com/jpl-au/qwr/checkpoint"
)

// TestVerbsAfterClose: every verb reports ErrManagerClosed once Close has run,
// whichever pool it uses and however it was dispatched, so a caller has one
// sentinel to check. The queued verbs are the ones that used to answer with
// the actor's ErrWorkerNotRunning instead, and the reader verbs with the
// driver's own closed-database error.
func TestVerbsAfterClose(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	const insert = "INSERT INTO t (v) VALUES (1)"
	noop := func(*sql.Tx) (any, error) { return nil, nil }
	dest := filepath.Join(t.TempDir(), "backup.db")

	verbs := []struct {
		name string
		call func() error
	}{
		{"Query.Write", func() error { _, err := mgr.Query(insert).Write(); return err }},
		{"Query.Exec", func() error { _, err := mgr.Query(insert).Exec(); return err }},
		{"Query.Async", func() error { _, err := mgr.Query(insert).Async(); return err }},
		{"Query.Submit", func() error { _, err := mgr.Query(insert).Submit().Wait(); return err }},
		{"Query.Batch", func() error { _, err := mgr.Query(insert).Batch(); return err }},
		{"Query.Read", func() error { _, err := mgr.Query("SELECT 1").Read(); return err }},
		{"Query.ReadRow", func() error { _, err := mgr.Query("SELECT 1").ReadRow(); return err }},
		{"Transaction.Write", func() error { _, err := mgr.Transaction().Add(insert).Write(); return err }},
		{"Transaction.Exec", func() error { _, err := mgr.Transaction().Add(insert).Exec(); return err }},
		{"Transaction.Submit", func() error { _, err := mgr.Transaction().Add(insert).Submit().Wait(); return err }},
		{"TransactionFunc.Write", func() error { _, err := mgr.TransactionFunc(noop).Write(); return err }},
		{"TransactionFunc.Exec", func() error { _, err := mgr.TransactionFunc(noop).Exec(); return err }},
		{"ReadTransaction.Run", func() error { return mgr.ReadTransaction(func(*sql.Tx) error { return nil }).Run() }},
		{"Vacuum.Exec", func() error { return mgr.Vacuum().Exec() }},
		{"Vacuum.Async", func() error { _, err := mgr.Vacuum().Async(); return err }},
		{"Checkpoint.Submit", func() error { _, err := mgr.Checkpoint(checkpoint.Passive).Submit().Wait(); return err }},
		{"Backup.Write", func() error { return mgr.Backup(dest, backup.Default).Write() }},
		{"Backup.Async", func() error { _, err := mgr.Backup(dest, backup.Default).Async(); return err }},
		{"Backup.Submit", func() error { _, err := mgr.Backup(dest, backup.Default).Submit().Wait(); return err }},
		{"SetSecureDelete", func() error { return mgr.SetSecureDelete(true) }},
		{"Attach", func() error { return mgr.Attach("extra", "extra.db") }},
		{"ResetReaderPool", func() error { return mgr.ResetReaderPool() }},
		{"RetryJob", func() error { return mgr.RetryJob("missing") }},
	}

	for _, v := range verbs {
		if err := v.call(); !errors.Is(err, ErrManagerClosed) {
			t.Errorf("%s after Close = %v, want ErrManagerClosed", v.name, err)
		}
	}
}

// TestErrorStoredEmittedOnRefresh: re-storing a failure under an existing job
// ID refreshes the entry, and that refresh must be observable - it is how a
// submit-stalled retry announces each failed placement cycle.
func TestErrorStoredEmittedOnRefresh(t *testing.T) {
	events := newEventBus(nil)
	defer events.close()

	var mu sync.Mutex
	stored := 0
	events.subscribe(func(e Event) {
		if e.Type == EventErrorStored {
			mu.Lock()
			stored++
			mu.Unlock()
		}
	})

	eq := newErrorQueue(events, nil, "retry", 10, "")
	je := queryJobError(query{SQL: "INSERT INTO t (v) VALUES (1)", id: nextJobID()}, errors.New("database is locked"), 0)
	eq.store(je)
	je.Attempt++
	eq.store(je)

	mu.Lock()
	defer mu.Unlock()
	if stored != 2 {
		t.Errorf("EventErrorStored emitted %d times for two stores, want 2: the refreshed entry is unobservable", stored)
	}
}
