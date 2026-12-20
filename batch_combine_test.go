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

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "basic combine",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "rejects non-INSERT",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "UPDATE t SET a = ? WHERE b = ?", Args: []any{1, 2}},
					{SQL: "UPDATE t SET a = ? WHERE b = ?", Args: []any{3, 4}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail for UPDATE")
				}
			},
		},
		{
			name: "rejects INSERT SELECT",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a) SELECT b FROM s WHERE c = ?", Args: []any{1}},
					{SQL: "INSERT INTO t (a) SELECT b FROM s WHERE c = ?", Args: []any{2}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail for INSERT...SELECT")
				}
			},
		},
		{
			name: "rejects single query",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a) VALUES (?)", Args: []any{1}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail for single query")
				}
			},
		},
		{
			name: "string literal with parentheses",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "string literal with question mark",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (name) VALUES ('what?')", Args: []any{}},
					{SQL: "INSERT INTO t (name) VALUES ('what?')", Args: []any{}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail: literal '?' in string should cause placeholder mismatch")
				}
			},
		},
		{
			name: "column name containing VALUES keyword",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "already multi-value INSERT",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)", Args: []any{1, 2, 3, 4}},
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)", Args: []any{5, 6, 7, 8}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail: pre-inlined multi-tuple has placeholder/arg mismatch")
				}
			},
		},
		{
			name: "no VALUES keyword",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t DEFAULT VALUES", Args: []any{}},
					{SQL: "INSERT INTO t DEFAULT VALUES", Args: []any{}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail for DEFAULT VALUES")
				}
			},
		},
		{
			name: "mixed case SQL",
			run: func(t *testing.T) {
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
				if !strings.HasPrefix(sql, "insert into") {
					t.Errorf("expected original case preserved, got: %s", sql)
				}
			},
		},
		{
			name: "zero placeholders",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "nested parentheses in string literal",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "INSERT SELECT is never combined",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a) SELECT x FROM s WHERE label = 'has values (1)'", Args: nil},
					{SQL: "INSERT INTO t (a) SELECT x FROM s WHERE label = 'has values (1)'", Args: nil},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("combined an INSERT ... SELECT; only INSERT ... VALUES may combine")
				}

				plain := []query{
					{SQL: "INSERT INTO t (a) SELECT x FROM s", Args: nil},
					{SQL: "INSERT INTO t (a) SELECT x FROM s", Args: nil},
				}
				if _, _, ok := bc.combineInsertGroup(plain); ok {
					t.Error("combined a plain INSERT ... SELECT")
				}
			},
		},
		{
			name: "findWord ignores VALUES inside a literal",
			run: func(t *testing.T) {
				if got := findWord("INSERT INTO t (a) SELECT 1 WHERE x = 'values (9)'", "VALUES"); got != -1 {
					t.Errorf("findWord matched a VALUES inside a literal at %d, want -1", got)
				}
				real := "INSERT INTO t (a) VALUES (?)"
				if got := findWord(real, "VALUES"); got != strings.Index(real, "VALUES") {
					t.Errorf("findWord = %d, want the real VALUES index", got)
				}
			},
		},
		{
			name: "ON CONFLICT suffix preserved",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "ON CONFLICT with placeholder in action clause rejected",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO UPDATE SET b = ?", Args: []any{1, 2, 9}},
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO UPDATE SET b = ?", Args: []any{3, 4, 9}},
				}
				if _, _, ok := bc.combineInsertGroup(queries); ok {
					t.Error("expected combine to fail: placeholder in action clause causes count mismatch")
				}
			},
		},
		{
			name: "RETURNING suffix preserved",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "column name containing SELECT combines",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "rejects VALUES inside SQL comment",
			run: func(t *testing.T) {
				statements := []string{
					"INSERT INTO archive /* legacy VALUES (1) */ SELECT id, name FROM users",
					"INSERT INTO archive -- VALUES (1)\nSELECT id, name FROM users",
				}
				for _, s := range statements {
					if _, _, ok := (&batchCollector{}).combineInsertGroup([]query{{SQL: s}, {SQL: s}}); ok {
						t.Errorf("combineInsertGroup combined an INSERT ... SELECT because VALUES appears inside a comment:\n%s", s)
					}
				}
			},
		},
		{
			name: "executes batched INSERT SELECT with commented VALUES separately",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 2, BatchTimeout: 50 * time.Millisecond})
				defer closeResource(t, manager)
				setupTable(t, manager)
				if _, err := manager.Query("CREATE TABLE archive (id INTEGER, name TEXT)").Exec(); err != nil {
					t.Fatalf("create archive: %v", err)
				}
				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (1, 'a')").Exec(); err != nil {
					t.Fatalf("seed users: %v", err)
				}

				stmt := "INSERT INTO archive /* legacy VALUES (1) */ SELECT id, name FROM users"
				for i := range 2 {
					if _, err := manager.Query(stmt).Batch(); err != nil {
						t.Fatalf("Batch %d: %v", i, err)
					}
				}

				if !eventually(func() bool { return readCount(t, manager, "SELECT COUNT(*) FROM archive") == 2 }) {
					t.Fatalf("expected 2 archive rows, got %d: the two INSERT ... SELECT statements were combined and a write was silently lost",
						readCount(t, manager, "SELECT COUNT(*) FROM archive"))
				}
			},
		},
		{
			name: "rejects mismatched argument counts",
			run: func(t *testing.T) {
				queries := []query{
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a1", "b1"}},
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a2"}},
					{SQL: "INSERT INTO t (a, b) VALUES (?, ?)", Args: []any{"a3", "b3", "extra"}},
				}
				if sql, args, ok := bc.combineInsertGroup(queries); ok {
					t.Fatalf("combined a group with argument counts 2/1/3:\nsql:  %s\nargs: %v", sql, args)
				}
			},
		},
		{
			name: "executes batched INSERTs with mismatched argument counts separately",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{BatchSize: 3, BatchTimeout: 50 * time.Millisecond})
				defer closeResource(t, manager)
				if _, err := manager.Query("CREATE TABLE pairs (a TEXT, b TEXT)").Exec(); err != nil {
					t.Fatalf("create: %v", err)
				}

				stmt := "INSERT INTO pairs (a, b) VALUES (?, ?)"
				for i, args := range [][]any{{"a1", "b1"}, {"a2"}, {"a3", "b3", "extra"}} {
					if _, err := manager.Query(stmt, args...).Batch(); err != nil {
						t.Fatalf("Batch %d: %v", i, err)
					}
				}

				if !eventually(func() bool { return readCount(t, manager, "SELECT COUNT(*) FROM pairs") == 2 }) {
					t.Fatalf("expected the 2 rows the statements produce unbatched, got %d",
						readCount(t, manager, "SELECT COUNT(*) FROM pairs"))
				}
				if got := readCount(t, manager, "SELECT COUNT(*) FROM pairs WHERE (a = 'a1' AND b = 'b1') OR (a = 'a3' AND b = 'b3')"); got != 2 {
					t.Errorf("intact rows = %d, want 2: argument values crossed row boundaries", got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestChunkByParamBudget(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "zero placeholders is one chunk",
			run: func(t *testing.T) {
				group := make([]query, 5)
				for i := range group {
					group[i] = query{SQL: "INSERT INTO t (a) VALUES (42)"}
				}
				chunks := chunkByParamBudget(group)
				if len(chunks) != 1 || len(chunks[0]) != 5 {
					t.Fatalf("got %d chunks, want 1 of size 5", len(chunks))
				}
			},
		},
		{
			name: "splits at the parameter budget",
			run: func(t *testing.T) {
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
			},
		},
		{
			name: "combined chunk stays within the budget",
			run: func(t *testing.T) {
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
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
