package qwr

import "testing"

// TestEventTypeNamesComplete: a gap in the keyed name array makes that event's
// String() return "" (the bounds check passes, so the default format never
// applies), and the empty name reaches slog output. Every declared event type
// must have a name.
func TestEventTypeNamesComplete(t *testing.T) {
	for i, name := range eventTypeNames {
		if name == "" {
			t.Errorf("EventType(%d).String() = %q: the keyed name array skips it", i, EventType(i).String())
		}
	}
}
