package qwr

import (
	"testing"
	"time"
)

// TestFluentOptions checks that fluent builder methods set option fields and
// override values supplied via an Options struct.
func TestFluentOptions(t *testing.T) {
	t.Run("fluent overrides defaults", func(t *testing.T) {
		mgr, err := New(":memory:").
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

		mgr, err := New(":memory:", opts).BatchSize(999).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		if mgr.options.BatchSize != 999 {
			t.Errorf("BatchSize: got %d, want 999 (fluent should override the struct)", mgr.options.BatchSize)
		}
	})
}
