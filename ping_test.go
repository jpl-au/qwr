package qwr

import (
	"database/sql"
	"errors"
	"testing"
)

func TestPing(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "both healthy",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "no reader configured",
			run: func(t *testing.T) {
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
				if !errors.Is(readerErr, ErrReaderDisabled) {
					t.Errorf("readerErr: got %v, want ErrReaderDisabled", readerErr)
				}
			},
		},
		{
			name: "closed manager",
			run: func(t *testing.T) {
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestWriterStats(t *testing.T) {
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
