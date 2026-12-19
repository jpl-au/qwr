package backup

import "testing"

func TestMethodConstants(t *testing.T) {
	// Verify iota sequence
	if Default != 0 {
		t.Errorf("Default = %d, want 0", Default)
	}
	if API != 1 {
		t.Errorf("API = %d, want 1", API)
	}
	if Vacuum != 2 {
		t.Errorf("Vacuum = %d, want 2", Vacuum)
	}
}

func TestMethodsAreDistinct(t *testing.T) {
	methods := []Method{Default, API, Vacuum}
	seen := make(map[Method]bool)

	for _, m := range methods {
		if seen[m] {
			t.Errorf("duplicate method value: %d", m)
		}
		seen[m] = true
	}
}

func TestMethodStringAndValid(t *testing.T) {
	tests := []struct {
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

	for _, tt := range tests {
		if got := tt.method.String(); got != tt.str {
			t.Errorf("Method(%d).String() = %q, want %q", tt.method, got, tt.str)
		}
		if got := tt.method.Valid(); got != tt.valid {
			t.Errorf("Method(%d).Valid() = %v, want %v", tt.method, got, tt.valid)
		}
	}
}
