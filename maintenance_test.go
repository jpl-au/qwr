package qwr

import (
	"context"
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
				manager, err := New(filepath.Join(t.TempDir(), "maint.db")).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "alice").Exec(); err != nil {
					t.Fatalf("insert: %v", err)
				}
				if err := manager.Checkpoint(checkpoint.Truncate).Exec(); err != nil {
					t.Errorf("Checkpoint: %v", err)
				}
				if err := manager.IncrementalVacuum(10).Exec(); err != nil {
					t.Errorf("IncrementalVacuum: %v", err)
				}
				if err := manager.Vacuum().Exec(); err != nil {
					t.Errorf("Vacuum: %v", err)
				}
			},
		},
		{
			name: "Checkpoint None still validates schema",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				if err := manager.Checkpoint(checkpoint.None, "not a valid schema!").Exec(); !errors.Is(err, ErrInvalidSchema) {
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

				manager, err := New(mainDB).Writer(profile.WriteBalanced()).Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				if err := manager.Checkpoint("INVALID; DROP TABLE x").Exec(); !errors.Is(err, checkpoint.ErrInvalidMode) {
					t.Errorf("Checkpoint = %v, want checkpoint.ErrInvalidMode", err)
				}
			},
		},
		{
			name: "invalid schema rejected across operations",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				for _, s := range []string{"schema; DROP TABLE x", "has spaces", "1startsdigit"} {
					if err := manager.Vacuum(s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("Vacuum(%q) = %v, want ErrInvalidSchema", s, err)
					}
					if err := manager.IncrementalVacuum(0, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("IncrementalVacuum(%q) = %v, want ErrInvalidSchema", s, err)
					}
					if err := manager.Checkpoint(checkpoint.Passive, s).Exec(); !errors.Is(err, ErrInvalidSchema) {
						t.Errorf("Checkpoint(%q) = %v, want ErrInvalidSchema", s, err)
					}
				}
			},
		},
		{
			name: "WithContext cancels execution",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				if err := manager.Vacuum().WithContext(ctx).Exec(); !errors.Is(err, context.Canceled) {
					t.Errorf("Vacuum with cancelled ctx = %v, want context.Canceled", err)
				}
				if err := manager.IncrementalVacuum(1).WithContext(ctx).Exec(); !errors.Is(err, context.Canceled) {
					t.Errorf("IncrementalVacuum with cancelled ctx = %v, want context.Canceled", err)
				}
				if err := manager.Checkpoint(checkpoint.Passive).WithContext(ctx).Exec(); !errors.Is(err, context.Canceled) {
					t.Errorf("Checkpoint with cancelled ctx = %v, want context.Canceled", err)
				}
			},
		},
		{
			name: "Submit returns OpResult metadata",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				res, err := manager.Vacuum().Submit().Wait()
				if err != nil {
					t.Fatalf("Vacuum.Submit: %v", err)
				}
				if res.ID() == "" {
					t.Error("expected non-empty OpResult.ID")
				}
				if res.Error() != nil {
					t.Errorf("OpResult.Error() = %v, want nil", res.Error())
				}
				if res.Duration() <= 0 {
					t.Errorf("OpResult.Duration() = %v, want positive", res.Duration())
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
