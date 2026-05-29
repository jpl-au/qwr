package qwr

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestInsertIntoBuild(t *testing.T) {
	t.Run("multi-row statement and flattened args", func(t *testing.T) {
		ii := (&Manager{}).InsertInto("users", "name", "email").
			Row("alice", "alice@example.com").
			Row("bob", "bob@example.com")

		sql, args, err := ii.build()
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		want := "INSERT INTO users (name, email) VALUES (?, ?), (?, ?)"
		if sql != want {
			t.Errorf("sql = %q, want %q", sql, want)
		}
		if len(args) != 4 {
			t.Errorf("got %d args, want 4", len(args))
		}
		if args[0] != "alice" || args[3] != "bob@example.com" {
			t.Errorf("args flattened out of order: %v", args)
		}
	})

	t.Run("single column", func(t *testing.T) {
		sql, args, err := (&Manager{}).InsertInto("t", "a").Row(1).Row(2).Row(3).build()
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		if sql != "INSERT INTO t (a) VALUES (?), (?), (?)" {
			t.Errorf("unexpected sql: %q", sql)
		}
		if len(args) != 3 {
			t.Errorf("got %d args, want 3", len(args))
		}
	})

	t.Run("no columns is rejected", func(t *testing.T) {
		_, _, err := (&Manager{}).InsertInto("t").Row().build()
		if !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("err = %v, want ErrInvalidQuery", err)
		}
	})

	t.Run("no rows is rejected", func(t *testing.T) {
		_, _, err := (&Manager{}).InsertInto("t", "a").build()
		if !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("err = %v, want ErrInvalidQuery", err)
		}
	})

	t.Run("row arity mismatch is rejected", func(t *testing.T) {
		_, _, err := (&Manager{}).InsertInto("t", "a", "b").Row(1).build()
		if !errors.Is(err, ErrInvalidQuery) {
			t.Errorf("err = %v, want ErrInvalidQuery", err)
		}
	})
}

func TestInsertIntoExec(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	res, err := mgr.InsertInto("users", "id", "name").
		Row(1, "alice").
		Row(2, "bob").
		Row(3, "carol").
		Exec()
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if n, _ := res.SQLResult.RowsAffected(); n != 3 {
		t.Errorf("RowsAffected = %d, want 3", n)
	}

	row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	if err != nil {
		t.Fatalf("ReadRow: %v", err)
	}
	var count int
	if err := row.Scan(&count); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if count != 3 {
		t.Errorf("count = %d, want 3", count)
	}
}

func TestInsertIntoWrite(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()
	setupTable(t, mgr)

	if _, err := mgr.InsertInto("users", "id", "name").Row(1, "alice").Row(2, "bob").Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}

	row, err := mgr.Query("SELECT name FROM users WHERE id = ?", 2).ReadRow()
	if err != nil {
		t.Fatalf("ReadRow: %v", err)
	}
	var name string
	if err := row.Scan(&name); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if name != "bob" {
		t.Errorf("name = %q, want bob", name)
	}
}

func TestInsertIntoExecRejectsBadBuild(t *testing.T) {
	mgr := newTestMgr(t, Options{})
	defer mgr.Close()

	if _, err := mgr.InsertInto("users", "a", "b").Row(1).Exec(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Exec err = %v, want ErrInvalidQuery", err)
	}
	if _, err := mgr.InsertInto("users", "a", "b").Row(1).Write(); !errors.Is(err, ErrInvalidQuery) {
		t.Errorf("Write err = %v, want ErrInvalidQuery", err)
	}
}

func TestInsertIntoBatch(t *testing.T) {
	// BatchSize 1 makes the single composed statement flush on add, so the test
	// is deterministic without relying on the flush timer.
	mgr := newTestMgr(t, Options{BatchSize: 1})
	defer mgr.Close()
	setupTable(t, mgr)

	if _, err := mgr.InsertInto("users", "id", "name").Row(1, "alice").Row(2, "bob").Batch(); err != nil {
		t.Fatalf("Batch: %v", err)
	}

	if err := mgr.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle: %v", err)
	}

	row, err := mgr.Query("SELECT COUNT(*) FROM users").ReadRow()
	if err != nil {
		t.Fatalf("ReadRow: %v", err)
	}
	var count int
	if err := row.Scan(&count); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
}

// Build output stays within the parameter budget only when the caller chunks;
// this documents that InsertInto itself produces one statement.
func TestInsertIntoSingleStatement(t *testing.T) {
	ii := (&Manager{}).InsertInto("t", "a", "b")
	for i := 0; i < 5; i++ {
		ii.Row(i, i)
	}
	sql, _, err := ii.build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if strings.Count(sql, "INSERT") != 1 {
		t.Errorf("expected a single INSERT statement, got: %s", sql)
	}
}
