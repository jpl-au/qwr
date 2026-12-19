package backup

import "testing"

func TestMethod(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "iota constant values",
			run: func(t *testing.T) {
				if Default != 0 {
					t.Errorf("Default = %d, want 0", Default)
				}
				if API != 1 {
					t.Errorf("API = %d, want 1", API)
				}
				if Vacuum != 2 {
					t.Errorf("Vacuum = %d, want 2", Vacuum)
				}
			},
		},
		{
			name: "constants are distinct",
			run: func(t *testing.T) {
				methods := []Method{Default, API, Vacuum}
				seen := make(map[Method]bool)
				for _, m := range methods {
					if seen[m] {
						t.Errorf("duplicate method value: %d", m)
					}
					seen[m] = true
				}
			},
		},
		{
			name: "String and Valid",
			run: func(t *testing.T) {
				cases := []struct {
					method Method
					str    string
					valid  bool
				}{
					{Default, "default", true},
					{API, "api", true},
					{Vacuum, "vacuum", true},
					{Method(-1), "unknown", false},
					{Method(99), "unknown", false},
				}

				for _, tc := range cases {
					if got := tc.method.String(); got != tc.str {
						t.Errorf("Method(%d).String() = %q, want %q", tc.method, got, tc.str)
					}
					if got := tc.method.Valid(); got != tc.valid {
						t.Errorf("Method(%d).Valid() = %v, want %v", tc.method, got, tc.valid)
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
