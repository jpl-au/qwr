package qwr

import "testing"

// TestTransactionResultsHaveNoNilHoles: a transaction that fails mid-way
// returns Results holding exactly one entry per executed statement, the
// failed one last, so ranging over Results (the natural way to find which
// statement failed) cannot hit a nil entry and panic.
func TestTransactionResultsHaveNoNilHoles(t *testing.T) {
	mgr := newTestMgr(t, DefaultOptions)
	defer mgr.Close()
	setupTable(t, mgr)

	res, err := mgr.Transaction().
		Add("INSERT INTO users (id, name) VALUES (1, 'a')").
		Add("INSERT INTO nope (id) VALUES (1)").             // fails: no such table
		Add("INSERT INTO users (id, name) VALUES (2, 'b')"). // never runs
		Write()
	if err == nil {
		t.Fatal("transaction with a failing statement succeeded")
	}

	if got := len(res.Results); got != 2 {
		t.Fatalf("Results has %d entries, want 2 (the executed statement and the failed one)", got)
	}
	for i, qr := range res.Results {
		if qr == nil {
			t.Fatalf("Results[%d] is nil: ranging over Results panics on qr.Error()", i)
		}
	}
	if res.Results[1].Error() == nil {
		t.Error("the failed statement's entry carries no error")
	}
}
