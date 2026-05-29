package qwr

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// TestBatchBestEffort verifies the auto-batcher is best-effort, not atomic
// (refactor §2.7): a failing statement isolates to itself, the other members
// still commit, and the failure lands in the dead-letter queue.
func TestBatchBestEffort(t *testing.T) {
	opts := DefaultOptions
	opts.BatchSize = 2 // flush as soon as both statements are queued

	mgr, err := New(testDSN(t), opts).
		ErrorQueue(QueueConfig{MaxSize: 100}).
		Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()
	setupTable(t, mgr)

	// Seed id 1 so the duplicate below is a terminal constraint failure.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "alice").Execute(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// One good insert (id 2) and one duplicate (id 1) in the same batch.
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 2, "bob").Batch(); err != nil {
		t.Fatalf("batch good: %v", err)
	}
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (?, ?)", 1, "dup").Batch(); err != nil {
		t.Fatalf("batch dup: %v", err)
	}

	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("wait for idle: %v", err)
	}

	// The good member committed despite its batch-mate failing.
	row, err := mgr.Query("SELECT name FROM users WHERE id = ?", 2).ReadRow()
	if err != nil {
		t.Fatalf("read id 2: %v", err)
	}
	var name string
	if err := row.Scan(&name); err != nil {
		t.Fatalf("the good batch member did not commit (best-effort): %v", err)
	}

	// The failed member surfaced in the dead-letter queue.
	if !eventually(func() bool { return len(mgr.Errors()) == 1 }) {
		t.Errorf("failed batch member not captured in the dead-letter queue (got %d)", len(mgr.Errors()))
	}
}

// TestBatchTimeout verifies batches flush after timeout using synctest.
func TestBatchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 10 // Large batch size
		opts.BatchTimeout = 100 * time.Millisecond

		mgr := newTestMgr(t, opts)
		defer mgr.Close()

		setupTable(t, mgr)

		// Add a single query (won't reach batch size)
		_, err := mgr.Query(
			"INSERT INTO users (name) VALUES (?)",
			"Alice",
		).Batch()
		if err != nil {
			t.Fatalf("batch add failed: %v", err)
		}

		// Wait for batch timeout to trigger
		time.Sleep(opts.BatchTimeout * 2)
		synctest.Wait()

		// Verify the batch was flushed
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			t.Fatalf("count query failed: %v", err)
		}

		var count int
		if err := row.Scan(&count); err != nil {
			t.Fatalf("scan failed: %v", err)
		}

		if count != 1 {
			t.Errorf("got %d rows, want 1 (batch should have flushed)", count)
		}
	})
}

// TestBatchSize verifies batches flush when size is reached using synctest.
func TestBatchSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 3
		opts.BatchTimeout = 10 * time.Second // Long timeout

		mgr := newTestMgr(t, opts)
		defer mgr.Close()

		setupTable(t, mgr)

		// Add exactly BatchSize queries
		for i := range opts.BatchSize {
			_, err := mgr.Query(
				"INSERT INTO users (name) VALUES (?)",
				"User",
			).Batch()
			if err != nil {
				t.Fatalf("batch add %d failed: %v", i, err)
			}
		}

		// Wait for all goroutines to settle (deterministic, no flaky sleep)
		synctest.Wait()

		// Verify all rows were written
		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
		if err != nil {
			t.Fatalf("count query failed: %v", err)
		}

		var count int
		if err := row.Scan(&count); err != nil {
			t.Fatalf("scan failed: %v", err)
		}

		if count != opts.BatchSize {
			t.Errorf("got %d rows, want %d (batch should have flushed)", count, opts.BatchSize)
		}
	})
}
