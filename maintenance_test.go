package qwr

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/jpl-au/qwr/checkpoint"
	"github.com/jpl-au/qwr/profile"
)

func TestMaintenanceOp(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "main database operations",
			run: func(t *testing.T) {
				mgr, err := New(filepath.Join(t.TempDir(), "maint.db")).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer mgr.Close()
				setupTable(t, mgr)

				if _, err := mgr.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}
				if err := mgr.Checkpoint(checkpoint.Truncate).Exec(); err != nil {
					t.Errorf("Checkpoint: %v", err)
				}
				if err := mgr.IncrementalVacuum(10).Exec(); err != nil {
					t.Errorf("IncrementalVacuum: %v", err)
				}
				if err := mgr.Vacuum().Exec(); err != nil {
					t.Errorf("Vacuum: %v", err)
				}
			},
		},
		{
			name: "Checkpoint None still validates schema",
			run: func(t *testing.T) {
				mgr := newTestMgr(t, Options{})
				defer mgr.Close()

				if err := mgr.Checkpoint(checkpoint.None, "not a valid schema!").Exec(); !errors.Is(err, ErrInvalidSchema) {
					t.Errorf("got %v, want ErrInvalidSchema", err)
				}
			},
		},
		{
			name: "invalid checkpoint mode rejected",
			run: func(t *testing.T) {
				mainDB := filepath.Join(t.TempDir(), "main.db")

				_, err := New(mainDB).
					Writer(profile.WriteBalanced()).
					Checkpoint("INVALID; DROP TABLE x").
					Open()
				if !errors.Is(err, checkpoint.ErrInvalidMode) {
					t.Errorf("Open = %v, want checkpoint.ErrInvalidMode", err)
				}

				mgr, err := New(mainDB).Writer(profile.WriteBalanced()).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer mgr.Close()

				if err := mgr.Checkpoint("INVALID; DROP TABLE x").Exec(); !errors.Is(err, checkpoint.ErrInvalidMode) {
					t.Errorf("Checkpoint = %v, want checkpoint.ErrInvalidMode", err)
				}
			},
		},
		{
			name: "invalid schema rejected across operations",
			run: func(t *testing.T) {
				mgr := newTestMgr(t, DefaultOptions)
				defer mgr.Close()

				for _, s := range []string{"schema; DROP TABLE x", "has spaces", "1startsdigit"} {
					if err := mgr.Vacuum(s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("Vacuum(%q) = %v, want ErrInvalidSchema", s, err)
					}
					if err := mgr.IncrementalVacuum(0, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("IncrementalVacuum(%q) = %v, want ErrInvalidSchema", s, err)
					}
					if err := mgr.Checkpoint(checkpoint.Passive, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("Checkpoint(%q) = %v, want ErrInvalidSchema", s, err)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
