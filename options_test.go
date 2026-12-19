package qwr

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jpl-au/qwr/profile"
)

func TestOptionsDefaults(t *testing.T) {
	t.Run("zero Validate matches DefaultOptions", func(t *testing.T) {
		var o Options
		if err := o.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if o.WorkerQueueDepth != DefaultOptions.WorkerQueueDepth {
			t.Errorf("WorkerQueueDepth = %d, want %d", o.WorkerQueueDepth, DefaultOptions.WorkerQueueDepth)
		}
		if o.StmtCacheMaxSize != DefaultOptions.StmtCacheMaxSize {
			t.Errorf("StmtCacheMaxSize = %d, want %d", o.StmtCacheMaxSize, DefaultOptions.StmtCacheMaxSize)
		}
	})

	t.Run("negative MaxSubmitStallDuration survives Open", func(t *testing.T) {
		mgr, err := New(testDSN(t), Options{MaxSubmitStallDuration: -1}).
			RetryQueue(RetryQueueConfig{MaxSize: 10, AutoRetry: true, BaseDelay: time.Second}).
			Open()
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.MaxSubmitStallDuration >= 0 {
			t.Errorf("options.MaxSubmitStallDuration = %v, want negative (disabled)", mgr.options.MaxSubmitStallDuration)
		}
		if mgr.scheduler == nil {
			t.Fatal("expected scheduler when AutoRetry is enabled")
		}
		if mgr.scheduler.maxStall != 0 {
			t.Errorf("scheduler.maxStall = %v, want 0 (unbounded)", mgr.scheduler.maxStall)
		}
	})
}

func TestBuilderFluentOptions(t *testing.T) {
	t.Run("overrides defaults", func(t *testing.T) {
		mgr, err := New(testDSN(t)).
			BatchSize(321).
			JobTimeout(7 * time.Second).
			Inline(InlineOff).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.BatchSize != 321 {
			t.Errorf("BatchSize = %d, want 321", mgr.options.BatchSize)
		}
		if mgr.options.JobTimeout != 7*time.Second {
			t.Errorf("JobTimeout = %v, want 7s", mgr.options.JobTimeout)
		}
		if mgr.options.Inline != InlineOff {
			t.Errorf("Inline = %v, want InlineOff", mgr.options.Inline)
		}
	})

	t.Run("overrides passed struct", func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 100

		mgr, err := New(testDSN(t), opts).BatchSize(999).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.BatchSize != 999 {
			t.Errorf("BatchSize = %d, want 999", mgr.options.BatchSize)
		}
	})

	t.Run("all setters", func(t *testing.T) {
		rp := profile.ReadLight()
		wp := profile.WriteLight()
		mgr, err := New(testDSN(t)).
			EnableReader(true).
			EnableWriter(true).
			WorkerQueueDepth(500).
			BatchTimeout(2 * time.Second).
			UseContexts(true).
			StmtCacheMaxSize(50).
			TransactionTimeout(9 * time.Second).
			QueueSubmitTimeout(3 * time.Second).
			WarnQueueDepthPct(60).
			CriticalQueueDepthPct(85).
			MaxSubmitStallDuration(2 * time.Minute).
			CloseDeadline(15 * time.Second).
			UsePreparedStatements(true).
			Reader(rp).
			Writer(wp).
			Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		o := mgr.options
		checks := []struct {
			name string
			got  any
			want any
		}{
			{"EnableReader", o.EnableReader, true},
			{"EnableWriter", o.EnableWriter, true},
			{"WorkerQueueDepth", o.WorkerQueueDepth, 500},
			{"BatchTimeout", o.BatchTimeout, 2 * time.Second},
			{"UseContexts", o.UseContexts, true},
			{"StmtCacheMaxSize", o.StmtCacheMaxSize, 50},
			{"TransactionTimeout", o.TransactionTimeout, 9 * time.Second},
			{"QueueSubmitTimeout", o.QueueSubmitTimeout, 3 * time.Second},
			{"WarnQueueDepthPct", o.WarnQueueDepthPct, 60},
			{"CriticalQueueDepthPct", o.CriticalQueueDepthPct, 85},
			{"MaxSubmitStallDuration", o.MaxSubmitStallDuration, 2 * time.Minute},
			{"CloseDeadline", o.CloseDeadline, 15 * time.Second},
			{"UsePreparedStatements", o.UsePreparedStatements, true},
		}
		for _, c := range checks {
			if c.got != c.want {
				t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
			}
		}
		if mgr.ReaderProfile() != rp {
			t.Error("Reader() did not store supplied profile")
		}
		if mgr.WriterProfile() != wp {
			t.Error("Writer() did not store supplied profile")
		}
	})
}

func TestOpenPathHandling(t *testing.T) {
	t.Run("creates parent directory for file URI", func(t *testing.T) {
		t.Chdir(t.TempDir())

		dir := t.TempDir()
		path := "file:" + filepath.Join(dir, "sub", "app.db")
		mgr, err := New(path).Open()

		if _, statErr := os.Stat("file:"); statErr == nil {
			t.Error("Open created stray directory named file:")
		}
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer mgr.Close()

		if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "sub", "app.db")); statErr != nil {
			t.Errorf("database file not created at URI path: %v", statErr)
		}
	})

	t.Run("rejects private memory URI forms", func(t *testing.T) {
		for _, path := range []string{"file::memory:", "file:audit_mem?mode=memory"} {
			mgr, err := New(path).Open()
			if err == nil {
				mgr.Close()
			}
			if !errors.Is(err, ErrMemoryPath) {
				t.Errorf("New(%q).Open() = %v, want ErrMemoryPath", path, err)
			}
		}
	})

	t.Run("escapes query metacharacter with pragma-free profile", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "my?db.sqlite")

		mgr, err := New(path).Reader(profile.New().WithMaxOpenConns(2)).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()
		setupTable(t, mgr)
		if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
			t.Fatalf("insert: %v", err)
		}

		row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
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
	})
}
