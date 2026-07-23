package qwr

import (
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
