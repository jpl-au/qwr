package qwr

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLogger checks that the lines qwr logs go to the logger given to the
// builder, and to slog.Default() when none is given.
func TestLogger(t *testing.T) {
	// A path whose parent is a regular file cannot be created, so the
	// failure queue's audit log fails to open and qwr logs that.
	unopenable := func(t *testing.T) string {
		parent := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(parent, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(parent, "errors.db")
	}

	tests := []struct {
		name       string
		setDefault bool // log through slog.Default() instead of the builder's Logger
		open       func(t *testing.T, b *qwrBuilder) (*Manager, error)
		run        func(t *testing.T, m *Manager)
		want       string
	}{
		{
			name: "audit log that cannot be opened",
			open: func(t *testing.T, b *qwrBuilder) (*Manager, error) {
				return b.ErrorQueue(QueueConfig{MaxSize: 10, DBPath: unopenable(t)}).Open()
			},
			want: "failed to open the failure queue's audit log",
		},
		{
			name: "panicking event handler",
			open: func(t *testing.T, b *qwrBuilder) (*Manager, error) {
				return b.Subscribe(func(Event) { panic("handler failed") }).Open()
			},
			run: func(t *testing.T, m *Manager) {
				if _, err := m.Query("CREATE TABLE t (id INTEGER)").Write(); err != nil {
					t.Fatal(err)
				}
			},
			want: "event handler panicked",
		},
		{
			name:       "no logger given",
			setDefault: true,
			open: func(t *testing.T, b *qwrBuilder) (*Manager, error) {
				return b.ErrorQueue(QueueConfig{MaxSize: 10, DBPath: unopenable(t)}).Open()
			},
			want: "failed to open the failure queue's audit log",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&out, nil))

			b := New(filepath.Join(t.TempDir(), "test.db"))
			if tt.setDefault {
				previous := slog.Default()
				slog.SetDefault(logger)
				t.Cleanup(func() { slog.SetDefault(previous) })
			} else {
				b = b.Logger(logger)
			}

			m, err := tt.open(t, b)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if tt.run != nil {
				tt.run(t, m)
			}
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			if !strings.Contains(out.String(), tt.want) {
				t.Errorf("log output = %q, want a line containing %q", out.String(), tt.want)
			}
		})
	}
}
