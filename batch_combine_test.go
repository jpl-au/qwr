package qwr

import (
	"strings"
	"testing"
	"time"
)

// testBatchCollector creates a minimal batchCollector for combineInsertGroup tests.
func testBatchCollector() *batchCollector {
	return &batchCollector{events: newEventBus(nil)}
}

func TestCombineInsertGroup(t *testing.T) {
	bc := testBatchCollector()
	defer bc.events.close()

	t.Run("basic combine", func(t *testing.T) {
		queries := []query{
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{1, 2}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{3, 4}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{5, 6}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed")
		}
		if !strings.Contains(sql, "(?, ?), (?, ?), (?, ?)") {
			t.Errorf("unexpected SQL: %s", sql)
		}
		if len(args) != 6 {
			t.Errorf("got %d args, want 6", len(args))
		}
	})

	t.Run("rejects non-INSERT", func(t *testing.T) {
		queries := []query{
			{SQL: "UPDATE t SET a = ? WHERE b = ?", Args: []any{1, 2}},
			{SQL: "UPDATE t SET a = ? WHERE b = ?", Args: []any{3, 4}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		if ok {
			t.Error("expected combine to fail for UPDATE")
		}
	})

	t.Run("rejects INSERT SELECT", func(t *testing.T) {
		queries := []query{
			{SQL: "INSERT INTO t (a) SELECT b FROM s WHERE c = ?", Args: []any{1}},
			{SQL: "INSERT INTO t (a) SELECT b FROM s WHERE c = ?", Args: []any{2}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		if ok {
			t.Error("expected combine to fail for INSERT...SELECT")
		}
	})

	t.Run("rejects single query", func(t *testing.T) {
		queries := []query{
			{SQL: "INSERT INTO t (a) VALUES (?)", Args: []any{1}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		if ok {
			t.Error("expected combine to fail for single query")
		}
	})

	// --- Adversarial inputs ---

	t.Run("string literal with parentheses", func(t *testing.T) {
		// The placeholder pattern extraction captures everything after VALUES(,
		// including the closing paren. Whether or not the group combines, the
		// result must not corrupt the string literal or invent placeholders.
		queries := []query{
			{SQL: "INSERT INTO t (name) VALUES ('hello (world)')", Args: []any{}},
			{SQL: "INSERT INTO t (name) VALUES ('hello (world)')", Args: []any{}},
		}
		combinedSQL, combinedArgs, ok := bc.combineInsertGroup(queries)
		if ok {
			if got := strings.Count(combinedSQL, "'hello (world)'"); got != 2 {
				t.Errorf("combined SQL has %d copies of the literal, want 2: %s", got, combinedSQL)
			}
			if len(combinedArgs) != 0 {
				t.Errorf("combined args = %v, want none for these arg-free inserts", combinedArgs)
			}
		}
	})

	t.Run("string literal with question mark", func(t *testing.T) {
		// A literal '?' in the VALUES pattern would be counted as a placeholder,
		// causing a mismatch with the actual arg count.
		queries := []query{
			{SQL: "INSERT INTO t (name) VALUES ('what?')", Args: []any{}},
			{SQL: "INSERT INTO t (name) VALUES ('what?')", Args: []any{}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		// 0 args but pattern has 1 '?' - validation should reject.
		if ok {
			t.Error("expected combine to fail: literal '?' in string should cause placeholder mismatch")
		}
	})

	t.Run("column name containing VALUES keyword", func(t *testing.T) {
		// LastIndex("VALUES") finds the last occurrence, which is the real
		// VALUES clause, not the one in the table/column name.
		queries := []query{
			{SQL: "INSERT INTO my_values_table (count) VALUES (?)", Args: []any{1}},
			{SQL: "INSERT INTO my_values_table (count) VALUES (?)", Args: []any{2}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed - LastIndex should find the real VALUES")
		}
		if len(args) != 2 {
			t.Errorf("got %d args, want 2", len(args))
		}
		if !strings.Contains(sql, "(?), (?)") {
			t.Errorf("unexpected SQL: %s", sql)
		}
	})

	t.Run("already multi-value INSERT", func(t *testing.T) {
		// A caller that pre-inlined two tuples per statement. Paren-matched
		// extraction takes the first tuple (?, ?) (2 placeholders), but the
		// statement carries 4 args, so the count invariant rejects it: the
		// caller has chosen to batch themselves.
		queries := []query{
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)", Args: []any{1, 2, 3, 4}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)", Args: []any{5, 6, 7, 8}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		if ok {
			t.Error("expected combine to fail: pre-inlined multi-tuple has placeholder/arg mismatch")
		}
	})

	t.Run("no VALUES keyword", func(t *testing.T) {
		queries := []query{
			{SQL: "INSERT INTO t DEFAULT VALUES", Args: []any{}},
			{SQL: "INSERT INTO t DEFAULT VALUES", Args: []any{}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		// "DEFAULT VALUES" contains "VALUES" but has no '(' after it.
		if ok {
			t.Error("expected combine to fail for DEFAULT VALUES")
		}
	})

	t.Run("mixed case SQL", func(t *testing.T) {
		queries := []query{
			{SQL: "insert into t (a) values (?)", Args: []any{1}},
			{SQL: "insert into t (a) values (?)", Args: []any{2}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed with lowercase SQL")
		}
		if len(args) != 2 {
			t.Errorf("got %d args, want 2", len(args))
		}
		// Verify the original case is preserved in output
		if !strings.HasPrefix(sql, "insert into") {
			t.Errorf("expected original case preserved, got: %s", sql)
		}
	})

	t.Run("zero placeholders", func(t *testing.T) {
		// INSERT with literal values and no placeholders.
		queries := []query{
			{SQL: "INSERT INTO t (a) VALUES (42)", Args: []any{}},
			{SQL: "INSERT INTO t (a) VALUES (42)", Args: []any{}},
		}
		sql, _, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed with literal values")
		}
		if !strings.Contains(sql, "(42), (42)") {
			t.Errorf("unexpected SQL: %s", sql)
		}
	})

	t.Run("nested parentheses in string literal", func(t *testing.T) {
		// String literal containing nested parens plus one real placeholder per
		// tuple: 1 '?' matches 1 arg, so the group combines and the literal must
		// survive intact in both tuples.
		queries := []query{
			{SQL: "INSERT INTO t (a, b) VALUES (?, 'x(y)z')", Args: []any{1}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, 'x(y)z')", Args: []any{2}},
		}
		combinedSQL, combinedArgs, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed: 1 placeholder matches 1 arg per tuple")
		}
		if got := strings.Count(combinedSQL, "'x(y)z'"); got != 2 {
			t.Errorf("combined SQL has %d copies of the literal, want 2: %s", got, combinedSQL)
		}
		if len(combinedArgs) != 2 {
			t.Errorf("combined args = %v, want 2 (one per row)", combinedArgs)
		}
	})

	t.Run("INSERT SELECT is never combined", func(t *testing.T) {
		// Inline batching is only for ordinary INSERT ... VALUES. An
		// INSERT ... SELECT has no VALUES clause and must be rejected, even
		// when a string literal contains the word "values" followed by a
		// parenthesis: findWord must not mistake the literal for a real VALUES
		// clause (it skips single-quoted literals, like matchParen).
		queries := []query{
			{SQL: "INSERT INTO t (a) SELECT x FROM s WHERE label = 'has values (1)'", Args: nil},
			{SQL: "INSERT INTO t (a) SELECT x FROM s WHERE label = 'has values (1)'", Args: nil},
		}
		if _, _, ok := bc.combineInsertGroup(queries); ok {
			t.Error("combined an INSERT ... SELECT; only INSERT ... VALUES may combine")
		}

		// A plain INSERT ... SELECT (no literal) is likewise rejected.
		plain := []query{
			{SQL: "INSERT INTO t (a) SELECT x FROM s", Args: nil},
			{SQL: "INSERT INTO t (a) SELECT x FROM s", Args: nil},
		}
		if _, _, ok := bc.combineInsertGroup(plain); ok {
			t.Error("combined a plain INSERT ... SELECT")
		}
	})

	t.Run("findWord ignores VALUES inside a literal", func(t *testing.T) {
		// The keyword search must not find a VALUES that lives inside a string.
		if got := findWord("INSERT INTO t (a) SELECT 1 WHERE x = 'values (9)'", "VALUES"); got != -1 {
			t.Errorf("findWord matched a VALUES inside a literal at %d, want -1", got)
		}
		// The real keyword is still found.
		real := "INSERT INTO t (a) VALUES (?)"
		if got := findWord(real, "VALUES"); got != strings.Index(real, "VALUES") {
			t.Errorf("findWord = %d, want the real VALUES index", got)
		}
	})

	// --- Suffix preservation (ON CONFLICT, RETURNING) ---

	t.Run("ON CONFLICT suffix preserved", func(t *testing.T) {
		// No placeholder in the action clause: the tuple has 2 placeholders and
		// 2 args, so the group combines and the ON CONFLICT clause is carried
		// through verbatim after the final tuple.
		queries := []query{
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO NOTHING", Args: []any{1, 2}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO NOTHING", Args: []any{3, 4}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed with ON CONFLICT suffix")
		}
		if !strings.Contains(sql, "(?, ?), (?, ?) ON CONFLICT (a) DO NOTHING") {
			t.Errorf("suffix not preserved verbatim: %s", sql)
		}
		if strings.Count(sql, "ON CONFLICT") != 1 {
			t.Errorf("suffix should appear once, got: %s", sql)
		}
		if len(args) != 4 {
			t.Errorf("got %d args, want 4", len(args))
		}
	})

	t.Run("ON CONFLICT with placeholder in action clause rejected", func(t *testing.T) {
		// The action clause's placeholder applies to the whole statement, not per
		// row, so the tuple (2 placeholders) and arg count (3) mismatch: reject.
		queries := []query{
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO UPDATE SET b = ?", Args: []any{1, 2, 9}},
			{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO UPDATE SET b = ?", Args: []any{3, 4, 9}},
		}
		_, _, ok := bc.combineInsertGroup(queries)
		if ok {
			t.Error("expected combine to fail: placeholder in action clause causes count mismatch")
		}
	})

	t.Run("RETURNING suffix preserved", func(t *testing.T) {
		queries := []query{
			{SQL: "INSERT INTO t (a) VALUES (?) RETURNING id", Args: []any{1}},
			{SQL: "INSERT INTO t (a) VALUES (?) RETURNING id", Args: []any{2}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed with RETURNING suffix")
		}
		if !strings.Contains(sql, "(?), (?) RETURNING id") {
			t.Errorf("RETURNING suffix not preserved: %s", sql)
		}
		if len(args) != 2 {
			t.Errorf("got %d args, want 2", len(args))
		}
	})

	t.Run("column name containing SELECT combines", func(t *testing.T) {
		// The dropped SELECT substring check used to false-reject identifiers
		// containing the letters SELECT (is_selected, selectors).
		queries := []query{
			{SQL: "INSERT INTO t (is_selected, selectors) VALUES (?, ?)", Args: []any{1, 2}},
			{SQL: "INSERT INTO t (is_selected, selectors) VALUES (?, ?)", Args: []any{3, 4}},
		}
		sql, args, ok := bc.combineInsertGroup(queries)
		if !ok {
			t.Fatal("expected combine to succeed: SELECT in a column name is not INSERT...SELECT")
		}
		if !strings.Contains(sql, "(?, ?), (?, ?)") {
			t.Errorf("unexpected SQL: %s", sql)
		}
		if len(args) != 4 {
			t.Errorf("got %d args, want 4", len(args))
		}
	})
}

func TestChunkByParamBudget(t *testing.T) {
	t.Run("zero placeholders is one chunk", func(t *testing.T) {
		group := make([]query, 5)
		for i := range group {
			group[i] = query{SQL: "INSERT INTO t (a) VALUES (42)"}
		}
		chunks := chunkByParamBudget(group)
		if len(chunks) != 1 || len(chunks[0]) != 5 {
			t.Fatalf("got %d chunks, want 1 of size 5", len(chunks))
		}
	})

	t.Run("splits at the parameter budget", func(t *testing.T) {
		// Two placeholders per tuple caps a chunk at maxBoundParameters/2 tuples.
		perChunk := maxBoundParameters / 2
		group := make([]query, perChunk+1)
		for i := range group {
			group[i] = query{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{i, i}}
		}
		chunks := chunkByParamBudget(group)
		if len(chunks) != 2 {
			t.Fatalf("got %d chunks, want 2", len(chunks))
		}
		if len(chunks[0]) != perChunk || len(chunks[1]) != 1 {
			t.Errorf("got chunk sizes %d and %d, want %d and 1", len(chunks[0]), len(chunks[1]), perChunk)
		}
	})

	t.Run("combined chunk stays within the budget", func(t *testing.T) {
		bc := testBatchCollector()
		defer bc.events.close()

		perChunk := maxBoundParameters / 2
		group := make([]query, perChunk+10)
		for i := range group {
			group[i] = query{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{i, i}}
		}
		for _, chunk := range chunkByParamBudget(group) {
			sql, args, ok := bc.combineInsertGroup(chunk)
			if !ok {
				t.Fatal("expected chunk to combine")
			}
			if len(args) > maxBoundParameters {
				t.Errorf("chunk binds %d params, over budget %d", len(args), maxBoundParameters)
			}
			if strings.Count(sql, "?") != len(args) {
				t.Errorf("placeholder/arg mismatch in combined chunk: %d vs %d", strings.Count(sql, "?"), len(args))
			}
		}
	})
}

// TestInlineCombineRejectsCommentedValues: findWord skips quoted literals but
// not SQL comments, so a VALUES keyword inside a comment is mistaken for a
// real VALUES clause and an INSERT ... SELECT is combined. The combiner's own
// doc says such statements are "never" combined.
func TestInlineCombineRejectsCommentedValues(t *testing.T) {
	stmts := []string{
		"INSERT INTO archive /* legacy VALUES (1) */ SELECT id, name FROM users",
		"INSERT INTO archive -- VALUES (1)\nSELECT id, name FROM users",
	}
	for _, s := range stmts {
		if _, _, ok := (&batchCollector{}).combineInsertGroup([]query{{SQL: s}, {SQL: s}}); ok {
			t.Errorf("combineInsertGroup combined an INSERT ... SELECT because VALUES appears inside a comment:\n%s", s)
		}
	}
}

// TestInlineCombineCommentedValuesEndToEnd: the observable consequence of the
// comment-parsing gap. Two batched INSERT ... SELECT statements must each run
// (best-effort batching executes every member); combining them silently loses
// one write.
func TestInlineCombineCommentedValuesEndToEnd(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 2, BatchTimeout: 50 * time.Millisecond})
	defer mgr.Close()
	setupTable(t, mgr)
	if _, err := mgr.Query("CREATE TABLE archive (id INTEGER, name TEXT)").Exec(); err != nil {
		t.Fatalf("create archive: %v", err)
	}
	if _, err := mgr.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
		t.Fatalf("seed users: %v", err)
	}

	stmt := "INSERT INTO archive /* legacy VALUES (1) */ SELECT id, name FROM users"
	for i := range 2 {
		if _, err := mgr.Query(stmt).Batch(); err != nil {
			t.Fatalf("Batch %d: %v", i, err)
		}
	}

	if !eventually(func() bool { return readCount(t, mgr, "SELECT COUNT(*) FROM archive") == 2 }) {
		t.Fatalf("expected 2 archive rows, got %d: the two INSERT ... SELECT statements were combined and a write was silently lost",
			readCount(t, mgr, "SELECT COUNT(*) FROM archive"))
	}
}

// TestCombineInsertGroupRefusesMismatchedArgCounts: the tuple's placeholder
// count is validated against the first query only, but every query's args are
// flattened into the combined statement. A group whose members disagree on
// argument count must be refused: when the flattened total happens to divide
// evenly by the tuple size, the combined INSERT succeeds with values shifted
// across row boundaries - silent corruption in place of the loud per-statement
// "wrong argument count" error each member would raise on its own.
func TestCombineInsertGroupRefusesMismatchedArgCounts(t *testing.T) {
	bc := testBatchCollector()
	defer bc.events.close()

	queries := []query{
		{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a1", "b1"}},
		{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a2"}},
		{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a3", "b3", "extra"}},
	}
	if sql, args, ok := bc.combineInsertGroup(queries); ok {
		t.Fatalf("combined a group with argument counts 2/1/3:\nsql:  %s\nargs: %v", sql, args)
	}
}

// TestInlineCombineMismatchedArgCountsEndToEnd: the observable consequence.
// Three batched INSERTs share SQL but disagree on argument count, and batching
// must produce exactly what the statements produce unbatched: the driver
// rejects under-supplied args ("missing argument") and accepts over-supplied
// ones with the extras ignored, so two rows land, each pairing values from a
// single statement. Combining the group instead writes three rows with values
// shifted across row boundaries and reports success.
func TestInlineCombineMismatchedArgCountsEndToEnd(t *testing.T) {
	mgr := newTestMgr(t, Options{BatchSize: 3, BatchTimeout: 50 * time.Millisecond})
	defer mgr.Close()
	if _, err := mgr.Query("CREATE TABLE pairs (a TEXT, b TEXT)").Exec(); err != nil {
		t.Fatalf("create: %v", err)
	}

	stmt := "INSERT INTO pairs (a, b) VALUES (?, ?)"
	for i, args := range [][]any{{"a1", "b1"}, {"a2"}, {"a3", "b3", "extra"}} {
		if _, err := mgr.Query(stmt, args...).Batch(); err != nil {
			t.Fatalf("Batch %d: %v", i, err)
		}
	}

	if !eventually(func() bool { return readCount(t, mgr, "SELECT COUNT(*) FROM pairs") == 2 }) {
		t.Fatalf("expected the 2 rows the statements produce unbatched, got %d: mismatched argument counts were combined and written with values shifted across row boundaries",
			readCount(t, mgr, "SELECT COUNT(*) FROM pairs"))
	}
	if got := readCount(t, mgr, "SELECT COUNT(*) FROM pairs WHERE (a = 'a1' AND b = 'b1') OR (a = 'a3' AND b = 'b3')"); got != 2 {
		t.Errorf("intact rows = %d, want 2: argument values crossed row boundaries", got)
	}
}
