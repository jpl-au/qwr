package checkpoint

import "testing"

func TestMode(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "mode string values",
			run: func(t *testing.T) {
				cases := []struct {
					mode Mode
					want string
				}{
					{None, ""},
					{Passive, "PASSIVE"},
					{Full, "FULL"},
					{Restart, "RESTART"},
					{Truncate, "TRUNCATE"},
				}
				for _, tc := range cases {
					if string(tc.mode) != tc.want {
						t.Errorf("Mode %q = %q, want %q", tc.mode, string(tc.mode), tc.want)
					}
				}
			},
		},
		{
			name: "None is empty",
			run: func(t *testing.T) {
				if None != "" {
					t.Errorf("None = %q, want empty string", None)
				}
			},
		},
		{
			name: "active modes are distinct",
			run: func(t *testing.T) {
				modes := []Mode{Passive, Full, Restart, Truncate}
				seen := make(map[Mode]bool)
				for _, m := range modes {
					if seen[m] {
						t.Errorf("duplicate mode value: %q", m)
					}
					seen[m] = true
				}
			},
		},
		{
			name: "Valid accepts defined modes and rejects unknown values",
			run: func(t *testing.T) {
				for _, m := range []Mode{None, Passive, Full, Restart, Truncate} {
					if !m.Valid() {
						t.Errorf("Mode(%q).Valid() = false, want true", m)
					}
				}
				for _, m := range []Mode{"INVALID", "passive", "wal"} {
					if m.Valid() {
						t.Errorf("Mode(%q).Valid() = true, want false", m)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
