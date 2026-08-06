package qwr

import (
	"errors"
	"sync"
	"testing"
)

// TestSetSecureDeleteAfterClose: every actor-backed operation reports
// ErrManagerClosed after Close; SetSecureDelete must not be the one exception
// that surfaces ErrWorkerNotRunning instead.
func TestSetSecureDeleteAfterClose(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	if err := mgr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := mgr.SetSecureDelete(true); !errors.Is(err, ErrManagerClosed) {
		t.Errorf("SetSecureDelete after Close = %v, want ErrManagerClosed", err)
	}
}

// TestErrorStoredEmittedOnRefresh: re-storing a failure under an existing job
// ID refreshes the entry, and that refresh must be observable - it is how a
// submit-stalled retry announces each failed placement cycle.
func TestErrorStoredEmittedOnRefresh(t *testing.T) {
	events := NewEventBus()
	defer events.Close()

	var mu sync.Mutex
	stored := 0
	events.Subscribe(func(e Event) {
		if e.Type == EventErrorStored {
			mu.Lock()
			stored++
			mu.Unlock()
		}
	})

	eq := NewErrorQueue(events, "retry", 10, "")
	je := queryJobError(Query{SQL: "INSERT INTO t (v) VALUES (1)", id: nextJobID()}, errors.New("database is locked"), 0)
	eq.Store(je)
	je.Attempt++
	eq.Store(je)

	mu.Lock()
	defer mu.Unlock()
	if stored != 2 {
		t.Errorf("EventErrorStored emitted %d times for two stores, want 2: the refreshed entry is unobservable", stored)
	}
}
