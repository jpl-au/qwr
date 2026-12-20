package qwr

import (
	"testing"
	"time"

	"github.com/jpl-au/qwr/profile"
)

func TestOptions(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "zero Validate matches DefaultOptions",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "negative MaxSubmitStallDuration survives Open",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{MaxSubmitStallDuration: -1}).
					RetryQueue(RetryQueueConfig{MaxSize: 10, AutoRetry: true, BaseDelay: time.Second}).
					Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.options.MaxSubmitStallDuration >= 0 {
					t.Errorf("options.MaxSubmitStallDuration = %v, want negative (disabled)", manager.options.MaxSubmitStallDuration)
				}
				if manager.scheduler == nil {
					t.Fatal("expected scheduler when AutoRetry is enabled")
				}
				if manager.scheduler.maxStall != 0 {
					t.Errorf("scheduler.maxStall = %v, want 0 (unbounded)", manager.scheduler.maxStall)
				}
			},
		},
		{
			name: "rejects warn queue depth over 100",
			run: func(t *testing.T) {
				if _, err := New(testDSN(t), Options{WarnQueueDepthPercent: 150}).Open(); err == nil {
					t.Error("expected Open to reject WarnQueueDepthPercent > 100, got nil")
				}
			},
		},
		{
			name: "rejects critical queue depth over 100",
			run: func(t *testing.T) {
				if _, err := New(testDSN(t), Options{CriticalQueueDepthPercent: 150}).Open(); err == nil {
					t.Error("expected Open to reject CriticalQueueDepthPercent > 100, got nil")
				}
			},
		},
		{
			name: "rejects warn above critical",
			run: func(t *testing.T) {
				if _, err := New(testDSN(t), Options{WarnQueueDepthPercent: 90, CriticalQueueDepthPercent: 50}).Open(); err == nil {
					t.Error("expected Open to reject WarnQueueDepthPercent > CriticalQueueDepthPercent, got nil")
				}
			},
		},
		{
			name: "accepts valid queue depth thresholds",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{WarnQueueDepthPercent: 60, CriticalQueueDepthPercent: 90}).Open()
				if err != nil {
					t.Fatalf("valid thresholds rejected: %v", err)
				}
				closeResource(t, manager)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestBuilder(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "overrides defaults",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					BatchSize(321).
					JobTimeout(7 * time.Second).
					Inline(InlineOff).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.options.BatchSize != 321 {
					t.Errorf("BatchSize = %d, want 321", manager.options.BatchSize)
				}
				if manager.options.JobTimeout != 7*time.Second {
					t.Errorf("JobTimeout = %v, want 7s", manager.options.JobTimeout)
				}
				if manager.options.Inline != InlineOff {
					t.Errorf("Inline = %v, want InlineOff", manager.options.Inline)
				}
			},
		},
		{
			name: "overrides passed struct",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.BatchSize = 100

				manager, err := New(testDSN(t), opts).BatchSize(999).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.options.BatchSize != 999 {
					t.Errorf("BatchSize = %d, want 999", manager.options.BatchSize)
				}
			},
		},
		{
			name: "applies all fluent setters",
			run: func(t *testing.T) {
				rp := profile.ReadLight()
				wp := profile.WriteLight()
				manager, err := New(testDSN(t)).
					EnableReader(true).
					EnableWriter(true).
					WorkerQueueDepth(500).
					BatchTimeout(2 * time.Second).
					UseContexts(true).
					StmtCacheMaxSize(50).
					TransactionTimeout(9 * time.Second).
					QueueSubmitTimeout(3 * time.Second).
					WarnQueueDepthPercent(60).
					CriticalQueueDepthPercent(85).
					MaxSubmitStallDuration(2 * time.Minute).
					CloseDeadline(15 * time.Second).
					UsePreparedStatements(true).
					Reader(rp).
					Writer(wp).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				o := manager.options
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
					{"WarnQueueDepthPercent", o.WarnQueueDepthPercent, 60},
					{"CriticalQueueDepthPercent", o.CriticalQueueDepthPercent, 85},
					{"MaxSubmitStallDuration", o.MaxSubmitStallDuration, 2 * time.Minute},
					{"CloseDeadline", o.CloseDeadline, 15 * time.Second},
					{"UsePreparedStatements", o.UsePreparedStatements, true},
				}
				for _, c := range checks {
					if c.got != c.want {
						t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
					}
				}
				if manager.ReaderProfile() != rp {
					t.Error("Reader() did not store supplied profile")
				}
				if manager.WriterProfile() != wp {
					t.Error("Writer() did not store supplied profile")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
