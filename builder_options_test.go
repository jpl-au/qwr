package qwr

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jpl-au/qwr/profile"
)

// TestFluentOptions checks that fluent builder methods set option fields and
// override values supplied via an Options struct.
func TestFluentOptions(t *testing.T) {
	t.Run("fluent overrides defaults", func(t *testing.T) {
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
			t.Errorf("BatchSize: got %d, want 321", mgr.options.BatchSize)
		}
		if mgr.options.JobTimeout != 7*time.Second {
			t.Errorf("JobTimeout: got %v, want 7s", mgr.options.JobTimeout)
		}
		if mgr.options.Inline != InlineOff {
			t.Errorf("Inline: got %v, want InlineOff", mgr.options.Inline)
		}
	})

	t.Run("fluent overrides a passed struct", func(t *testing.T) {
		opts := DefaultOptions
		opts.BatchSize = 100

		mgr, err := New(testDSN(t), opts).BatchSize(999).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.BatchSize != 999 {
			t.Errorf("BatchSize: got %d, want 999 (fluent should override the struct)", mgr.options.BatchSize)
		}
	})
}

// TestFluentOptionsAllSetters exercises every remaining builder option setter
// (beyond the few in TestFluentOptions) and confirms each lands on the
// manager's resolved options, plus the Reader/Writer profile setters.
func TestFluentOptionsAllSetters(t *testing.T) {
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
		t.Error("Reader() did not store the supplied profile")
	}
	if mgr.WriterProfile() != wp {
		t.Error("Writer() did not store the supplied profile")
	}
}

// TestOpenSupportsFileURIWithMissingDirectory: fileURI passes file: DSNs
// through untouched, so they are first-class inputs, but Open's directory
// creation treats the URI as a plain path: it creates a junk directory named
// after the scheme and never creates the real parent directory.
func TestOpenSupportsFileURIWithMissingDirectory(t *testing.T) {
	t.Chdir(t.TempDir()) // sandbox any stray directory the path handling creates

	dir := t.TempDir()
	path := "file:" + filepath.Join(dir, "sub", "app.db")
	mgr, err := New(path).Open()

	if _, statErr := os.Stat("file:"); statErr == nil {
		t.Error("Open created a junk directory named after the URI scheme in the working directory")
	}
	if err != nil {
		t.Fatalf("Open failed for a file: URI whose parent directory does not exist yet: %v", err)
	}
	defer mgr.Close()

	if _, err := mgr.Query("CREATE TABLE t (id INTEGER)").Exec(); err != nil {
		t.Fatalf("write on file: URI manager: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "sub", "app.db")); statErr != nil {
		t.Errorf("database file not created at the URI's real path: %v", statErr)
	}
}

// TestMemoryURIFormsRejected: bare :memory: is rejected because every pooled
// connection would get its own private database, but the equivalent URI forms
// sail past the guard and produce exactly that failure mode (reads never see
// writes, data vanishes on connection recycle).
func TestMemoryURIFormsRejected(t *testing.T) {
	for _, path := range []string{"file::memory:", "file:audit_mem?mode=memory"} {
		mgr, err := New(path).Open()
		if err == nil {
			mgr.Close()
		}
		if !errors.Is(err, ErrMemoryPath) {
			t.Errorf("New(%q).Open() err = %v; want ErrMemoryPath (without cache=shared every pooled connection gets its own private in-memory database)", path, err)
		}
	}
}

// TestPragmaFreeProfilePathWithQueryMetachar: a path containing '?' must be
// percent-encoded into the filename by every side that opens it, or the driver
// splits it into a different filename plus bogus DSN parameters and the pools
// operate on a different file from the initialisation step. The reader profile
// here contributes no DSN pragmas, the case where buildDSN once returned the
// raw path.
func TestPragmaFreeProfilePathWithQueryMetachar(t *testing.T) {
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
		t.Fatalf("read on path %q failed: %v (the pragma-free reader profile's raw DSN split at '?' and opened a different file)", path, err)
	}
	var got int
	if err := row.Scan(&got); err != nil {
		t.Fatalf("reader cannot see the writer's table for path %q: %v (the pragma-free reader profile's raw DSN split at '?' and opened a different file)", path, err)
	}
	if got != 1 {
		t.Errorf("reader sees %d rows where the writer wrote 1: reader and writer opened different files for path %q", got, path)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "my")); statErr == nil {
		t.Errorf("stray database file %q created: the raw path was split at '?' as a DSN", filepath.Join(dir, "my"))
	}
}
