package qwr

import (
	"database/sql"
	"errors"
	"testing"
)

// TestPing covers the healthy, no-reader, and closed outcomes of Ping.
func TestPing(t *testing.T) {
	t.Run("both healthy", func(t *testing.T) {
		mgr, err := New(testDSN(t), DefaultOptions).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		writerErr, readerErr := mgr.Ping()
		if writerErr != nil {
			t.Errorf("writerErr: got %v, want nil", writerErr)
		}
		if readerErr != nil {
			t.Errorf("readerErr: got %v, want nil", readerErr)
		}
	})

	t.Run("no reader configured", func(t *testing.T) {
		opts := DefaultOptions
		opts.EnableReader = false

		mgr, err := New(testDSN(t), opts).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer mgr.Close()

		writerErr, readerErr := mgr.Ping()
		if writerErr != nil {
			t.Errorf("writerErr: got %v, want nil", writerErr)
		}
		if !errors.Is(readerErr, ErrNoReaderConfigured) {
			t.Errorf("readerErr: got %v, want ErrNoReaderConfigured", readerErr)
		}
	})

	t.Run("closed manager", func(t *testing.T) {
		mgr, err := New(testDSN(t), DefaultOptions).Open()
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		mgr.Close()

		writerErr, readerErr := mgr.Ping()
		if !errors.Is(writerErr, ErrManagerClosed) {
			t.Errorf("writerErr: got %v, want ErrManagerClosed", writerErr)
		}
		if !errors.Is(readerErr, ErrManagerClosed) {
			t.Errorf("readerErr: got %v, want ErrManagerClosed", readerErr)
		}
	})
}

// TestPoolStats checks the stats passthroughs report a configured writer and a
// zero value for an absent reader.
func TestPoolStats(t *testing.T) {
	opts := DefaultOptions
	opts.EnableReader = false

	mgr, err := New(testDSN(t), opts).Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer mgr.Close()

	if got := mgr.WriterStats().MaxOpenConnections; got != 1 {
		t.Errorf("WriterStats().MaxOpenConnections: got %d, want 1", got)
	}
	if got := mgr.ReaderStats(); got != (sql.DBStats{}) {
		t.Errorf("ReaderStats with no reader: got %+v, want zero value", got)
	}
}
