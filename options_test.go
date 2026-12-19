package qwr

import (
	"testing"
	"time"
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
