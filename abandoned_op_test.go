package qwr

import (
	"errors"
	"testing"
)

// TestAbandonedOperationIsDeadLettered: an async maintenance or backup op
// abandoned at shutdown must land in the DLQ like every other abandoned job,
// not vanish - it never ran, so it emits no failure event of its own and the
// DLQ entry is its only trace.
func TestAbandonedOperationIsDeadLettered(t *testing.T) {
	events := NewEventBus(nil)
	defer events.Close()

	// routeAbandoned balances the in-flight acquire each enqueued item holds,
	// so the actor must be real and the acquire taken as enqueue would.
	m := &Manager{
		events:     events,
		actor:      newActor(nil, 1, events, nil, Options{}),
		errorQueue: NewErrorQueue(events, nil, "dead_letter", 10, ""),
	}
	m.actor.acquire()

	j := &opJob{jobID: nextJobID(), events: events}
	m.routeAbandoned([]workItem{{job: j, dispatch: DispatchAsync}})

	entries := m.errorQueue.GetAll()
	if len(entries) != 1 {
		t.Fatalf("DLQ has %d entries, want 1: the abandoned operation vanished without a trace", len(entries))
	}
	if entries[0].JobType != JobTypeOperation || !errors.Is(entries[0].Err, ErrManagerClosed) {
		t.Errorf("entry = {type %v, err %v}, want an operation abandoned with ErrManagerClosed", entries[0].JobType, entries[0].Err)
	}
}
