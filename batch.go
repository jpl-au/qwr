package qwr

import (
	"context"
	"strings"
	"sync"
	"time"
)

// batchCollector manages automatic batching of queries for asynchronous execution.
type batchCollector struct {
	queries []query         // Current batch of queries awaiting execution
	timer   *time.Timer     // Timer for timeout-based batch flushing
	mutex   sync.Mutex      // Protects batch state during concurrent access
	actor   *actor          // Actor for async job execution
	events  *eventBus       // Event bus for notifications
	options Options         // Configuration options for batch behaviour
	ctx     context.Context // Bounds the flush submit step only; execution runs without a context (never nil)

	// dropToDLQ routes a flush's queries to the dead-letter queue when the
	// submit step cannot place them on a saturated queue, so they are never
	// silently lost. Set by the manager at construction.
	dropToDLQ func(queries []query, err error)
}

// newBatchCollector creates a new batch collector with pre-allocated capacity and context.
func newBatchCollector(ctx context.Context, a *actor, events *eventBus, options Options) *batchCollector {
	if ctx == nil {
		panic("batchCollector requires a non-nil context")
	}

	return &batchCollector{
		queries: make([]query, 0, options.BatchSize),
		actor:   a,
		events:  events,
		options: options,
		ctx:     ctx,
	}
}

// Add adds a query to the current batch for eventual execution.
// Returns ErrQueueTimeout if a size-triggered flush cannot submit to the actor
// queue within QueueSubmitTimeout, or ErrWorkerNotRunning after shutdown.
func (bc *batchCollector) Add(q query) error {
	bc.mutex.Lock()

	// Start timer if this is the first item
	if len(bc.queries) == 0 {
		bc.startBatchTimer()
	}

	// Add to batch
	bc.queries = append(bc.queries, q)
	added := len(bc.queries)

	// Take the batch for a size-triggered flush while still under the lock.
	var bj batchJob
	var flush bool
	if added >= bc.options.BatchSize {
		bj, flush = bc.takeBatch()
	}
	bc.mutex.Unlock()

	bc.events.emit(Event{Type: EventBatchQueryAdded, BatchSize: added})

	if flush {
		return bc.dispatchBatch(bj, "size_limit")
	}
	return nil
}

// pending reports how many queries are buffered awaiting a flush.
func (bc *batchCollector) pending() int {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()
	return len(bc.queries)
}

// startBatchTimer starts the timeout timer for batch flushing.
//
// The callback guards on timer identity: a timer that has already fired but is
// blocked on bc.mutex survives the timer.Stop() a size flush (or Close/Discard)
// performs, so without the guard it could wake to find a fresh batch already
// started and flush it prematurely as a "timeout". Any path that retires the
// timer sets bc.timer to nil (or a new timer), so a stale callback sees
// bc.timer != t and does nothing.
func (bc *batchCollector) startBatchTimer() {
	var t *time.Timer
	t = time.AfterFunc(bc.options.BatchTimeout, func() {
		bc.mutex.Lock()
		if bc.timer != t {
			bc.mutex.Unlock()
			return
		}
		bj, ok := bc.takeBatch()
		bc.timer = nil
		bc.mutex.Unlock()

		if ok {
			if err := bc.dispatchBatch(bj, "timeout"); err != nil {
				loggerOrDefault(bc.options.Logger).Warn("qwr: batch timeout flush failed", "error", err)
			}
		}
	})
	bc.timer = t
}

// takeBatch snapshots and clears the pending buffer as a batchJob, stopping
// the flush timer. It takes one in-flight hold on behalf of the batch so a
// WaitForIdle waiter can never observe idle in the handoff gap between the
// buffer emptying and the submit landing; dispatchBatch releases the hold.
// Must be called with bc.mutex held. Returns false when the buffer is empty.
func (bc *batchCollector) takeBatch() (batchJob, bool) {
	if len(bc.queries) == 0 {
		return batchJob{}, false
	}

	bj := batchJob{
		Queries:   make([]query, len(bc.queries)),
		jobID:     nextJobID(),
		stmtCache: bc.actor.writeCache,
		logger:    bc.actor.logger,
	}
	copy(bj.Queries, bc.queries)

	bc.queries = bc.queries[:0]
	if bc.timer != nil {
		bc.timer.Stop()
		bc.timer = nil
	}

	bc.actor.acquire()
	return bj, true
}

// dispatchBatch emits the flush events, applies inline combining, and submits
// the batch, all outside bc.mutex: event handlers may call back into the
// batcher (DiscardBatch, WaitForIdle) and a submit can block on a saturated
// queue, so neither may run under the lock. Releases the in-flight hold taken
// by takeBatch once the submit has resolved either way.
func (bc *batchCollector) dispatchBatch(bj batchJob, reason string) error {
	defer bc.actor.release()

	bc.events.emit(Event{
		Type:        EventBatchFlushed,
		BatchID:     bj.jobID,
		BatchSize:   len(bj.Queries),
		BatchReason: reason,
	})

	// Process batch (inline inserts if enabled)
	if bc.options.Inline == InlineOn && len(bj.Queries) > 1 {
		if combined, ok := bc.inlineInserts(bj.Queries); ok {
			bc.events.emit(Event{
				Type:          EventBatchInlineOptimized,
				BatchID:       bj.jobID,
				OriginalCount: len(bj.Queries),
				CombinedCount: len(combined),
			})
			bj.Queries = combined
		}
	}

	// Submit to actor queue
	return bc.submitBatch(bj)
}

// submitBatch sends the batch to the actor queue, bounded by the submit-step
// timeout (QueueSubmitTimeout). On failure the batch's queries route to the
// dead-letter queue rather than vanishing. Returns
// ErrWorkerNotRunning or the submit-step error if submission fails.
func (bc *batchCollector) submitBatch(bj batchJob) error {
	if !bc.actor.running() {
		bc.events.emit(Event{Type: EventBatchSubmitFailed, BatchID: bj.jobID, BatchReason: "worker_not_running"})
		bc.routeDropped(bj.Queries, ErrWorkerNotRunning)
		return ErrWorkerNotRunning
	}

	if _, err := bc.actor.submit(bc.ctx, bj, DispatchAsync); err != nil {
		bc.events.emit(Event{Type: EventBatchSubmitFailed, BatchID: bj.jobID, BatchReason: "queue_full"})
		bc.routeDropped(bj.Queries, err)
		return err
	}

	bc.events.emit(Event{Type: EventBatchSubmitted, BatchID: bj.jobID, BatchSize: len(bj.Queries)})
	return nil
}

// routeDropped sends a failed flush's queries to the dead-letter queue when a
// route is configured.
func (bc *batchCollector) routeDropped(queries []query, err error) {
	if bc.dropToDLQ != nil {
		bc.dropToDLQ(queries, err)
	}
}

// Close flushes any pending batch onto the actor queue and stops the timer.
// It does not wait for the batch to execute: the shutdown drain that follows
// decides its fate. A clean close drains the queue, running the batch ordered
// after every earlier write; Abort (or an expired drain deadline) abandons the
// queue and the batch's queries route to the dead-letter queue with the rest.
// A batch that cannot be submitted at all is dead-lettered by submitBatch and
// the submit error is returned.
func (bc *batchCollector) Close() error {
	bc.mutex.Lock()
	if bc.timer != nil {
		bc.timer.Stop()
		bc.timer = nil
	}
	bj, ok := bc.takeBatch()
	bc.mutex.Unlock()

	if !ok {
		return nil
	}
	return bc.dispatchBatch(bj, "close")
}

// Discard drops the pending buffer in one shot and returns the dropped queries.
// It stops the flush timer; a later Add starts a fresh batch and timer.
func (bc *batchCollector) Discard() []query {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	if len(bc.queries) == 0 {
		return nil
	}

	dropped := make([]query, len(bc.queries))
	copy(dropped, bc.queries)
	bc.queries = bc.queries[:0]

	if bc.timer != nil {
		bc.timer.Stop()
		bc.timer = nil
	}

	return dropped
}

// maxBoundParameters is SQLite's default SQLITE_MAX_VARIABLE_NUMBER on modern
// builds (3.32.0 and later). A combined multi-row INSERT binds one parameter
// per placeholder, so a group is chunked at flush time to keep each combined
// statement within this limit.
const maxBoundParameters = 32766

// inlineInserts attempts to combine multiple INSERT statements with identical
// SQL into single multi-row INSERTs. Each SQL group is split into chunks small
// enough to stay within SQLite's bound-parameter limit before combining, so a
// large group becomes several multi-row INSERTs rather than one oversized one.
func (bc *batchCollector) inlineInserts(items []query) ([]query, bool) {
	if len(items) < 2 {
		return items, false
	}

	// Group queries by SQL to combine similar INSERTs
	queryGroups := make(map[string][]query)
	var sqlKeys []string

	for _, q := range items {
		if _, exists := queryGroups[q.SQL]; !exists {
			sqlKeys = append(sqlKeys, q.SQL)
		}
		queryGroups[q.SQL] = append(queryGroups[q.SQL], q)
	}

	combined := make([]query, 0, len(sqlKeys))
	anyCombined := false

	// Process each SQL group, chunked to the parameter budget
	for _, sql := range sqlKeys {
		group := queryGroups[sql]
		if len(group) == 1 {
			combined = append(combined, group[0])
			continue
		}
		// A group whose members disagree on argument count cannot combine, and
		// chunkByParamBudget's budget arithmetic assumes a uniform group, so
		// run its statements individually rather than chunking them at all.
		if !argCountsUniform(group) {
			combined = append(combined, group...)
			continue
		}
		for _, chunk := range chunkByParamBudget(group) {
			if len(chunk) == 1 {
				combined = append(combined, chunk[0])
				continue
			}
			if combinedSQL, combinedArgs, ok := bc.combineInsertGroup(chunk); ok {
				combined = append(combined, query{
					SQL:     combinedSQL,
					Args:    combinedArgs,
					id:      nextJobID(),
					inlined: append([]query(nil), chunk...), // originals, for terminal-failure fallback
				})
				anyCombined = true
			} else {
				combined = append(combined, chunk...)
			}
		}
	}

	return combined, anyCombined
}

// expandInlined returns the original per-row queries a combined INSERT group was
// built from, or q alone when it was never combined. A combined group's ID is
// synthetic and no caller has ever seen it, so anything naming the statements a
// caller submitted goes through here.
func expandInlined(q query) []query {
	if len(q.inlined) == 0 {
		return []query{q}
	}
	return q.inlined
}

// argCountsUniform reports whether every query in the group binds the same
// number of arguments as the first. Inline combining flattens args in
// submission order, so a group is only combinable when its members agree.
func argCountsUniform(group []query) bool {
	for _, q := range group[1:] {
		if len(q.Args) != len(group[0].Args) {
			return false
		}
	}
	return true
}

// chunkByParamBudget splits a group of identical-SQL queries so that no chunk's
// combined statement binds more than maxBoundParameters parameters. A combined
// statement binds len(chunk) * placeholdersPerTuple parameters; the per-tuple
// count is taken from len(Args) (captured when the query was added, never by
// parsing the SQL), so the whole budget calculation stays off the hot path.
func chunkByParamBudget(group []query) [][]query {
	perTuple := len(group[0].Args)
	if perTuple == 0 {
		return [][]query{group}
	}

	maxPerChunk := max(maxBoundParameters/perTuple, 1)
	if len(group) <= maxPerChunk {
		return [][]query{group}
	}

	chunks := make([][]query, 0, (len(group)+maxPerChunk-1)/maxPerChunk)
	for i := 0; i < len(group); i += maxPerChunk {
		end := min(i+maxPerChunk, len(group))
		chunks = append(chunks, group[i:end])
	}
	return chunks
}

// combineInsertGroup combines a group of queries that share identical SQL into a
// single multi-row INSERT. It extracts the statement's value tuple by matching
// parentheses (so prefix, tuple, and suffix are preserved verbatim) and rejects
// any group whose tuple placeholder count does not match its argument count.
//
// Preserving the suffix keeps ON CONFLICT and RETURNING clauses intact; the
// placeholder-count invariant rejects forms that cannot be safely combined: a
// caller-side multi-tuple VALUES, or an UPSERT with a placeholder in its action
// clause both fail the count and route per-statement instead.
func (bc *batchCollector) combineInsertGroup(queries []query) (string, []any, bool) {
	if len(queries) < 2 {
		return "", nil, false
	}

	first := queries[0].SQL

	// Must be an INSERT.
	if !strings.HasPrefix(strings.ToUpper(first), "INSERT") {
		return "", nil, false
	}

	// Locate the VALUES clause as a whole word. INSERT ... SELECT has no VALUES
	// keyword and is rejected here without a separate SELECT check; the keyword
	// embedded in an identifier (my_values_table) is skipped by the word match.
	valuesIdx := findWord(first, "VALUES")
	if valuesIdx == -1 {
		return "", nil, false
	}

	// The value tuple is the first parenthesised group after VALUES. Split the
	// statement into prefix (up to and including the opening paren's position),
	// tuple (the matched paren span), and suffix (everything after).
	open := strings.IndexByte(first[valuesIdx:], '(')
	if open == -1 {
		return "", nil, false
	}
	open += valuesIdx

	closeIdx := matchParen(first, open)
	if closeIdx == -1 {
		return "", nil, false
	}

	prefix := first[:open]
	tuple := first[open : closeIdx+1]
	suffix := first[closeIdx+1:]

	// Placeholder-count invariant: the tuple's placeholders must match the arg
	// count. A mismatch means extraction is unreliable or the statement is not a
	// simple single-tuple INSERT; reject conservatively.
	perTuple := len(queries[0].Args)
	if strings.Count(tuple, "?") != perTuple {
		return "", nil, false
	}

	// The first query fixes the tuple layout, but it is every query's args that
	// get flattened below, so the whole group must agree: one mismatched member
	// shifts every later value across row boundaries, and when the flattened
	// total still divides evenly by the tuple size the corrupted statement
	// executes without an error.
	if !argCountsUniform(queries) {
		return "", nil, false
	}

	// Build prefix + tuple (", " + tuple)* + suffix, flattening args in order.
	var b strings.Builder
	b.Grow(len(prefix) + len(tuple)*len(queries) + 2*(len(queries)-1) + len(suffix))
	b.WriteString(prefix)
	b.WriteString(tuple)
	for i := 1; i < len(queries); i++ {
		b.WriteString(", ")
		b.WriteString(tuple)
	}
	b.WriteString(suffix)

	args := make([]any, 0, perTuple*len(queries))
	for _, q := range queries {
		args = append(args, q.Args...)
	}

	return b.String(), args, true
}

// findWord returns the byte index of the first case-insensitive occurrence of
// word in s that stands as a whole word (neither neighbouring byte is a SQL
// identifier character) and lies outside any single-quoted string literal, --
// line comment, or /* */ block comment. It returns -1 when there is no such
// occurrence (including for an unterminated block comment, rejecting the
// statement conservatively). Skipping literals and comments (mirroring
// matchParen, where ” escapes a quote) is what stops a "values (" inside a
// string or a comment from being mistaken for a real VALUES clause: only
// ordinary INSERT ... VALUES statements are ever combined, never an
// INSERT ... SELECT whose text happens to contain the word. The
// identifier-boundary check additionally ignores the keyword inside an
// identifier such as my_values_table.
func findWord(s, word string) int {
	w := strings.ToLower(word)
	n := len(w)

	inString := false
	for i := 0; i < len(s); i++ {
		if inString {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++ // '' is an escaped quote, stay in the literal
					continue
				}
				inString = false
			}
			continue
		}
		switch {
		case s[i] == '\'':
			inString = true
			continue
		case s[i] == '-' && i+1 < len(s) && s[i+1] == '-':
			// -- line comment: skip to the end of the line.
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		case s[i] == '/' && i+1 < len(s) && s[i+1] == '*':
			// /* block comment: skip past the closing */.
			end := strings.Index(s[i+2:], "*/")
			if end == -1 {
				return -1 // unterminated: reject conservatively
			}
			i += 2 + end + 1 // lands on the closing '/', loop i++ moves past
			continue
		}

		if i+n <= len(s) && strings.EqualFold(s[i:i+n], w) {
			beforeOK := i == 0 || !isIdentByte(s[i-1])
			afterOK := i+n >= len(s) || !isIdentByte(s[i+n])
			if beforeOK && afterOK {
				return i
			}
		}
	}
	return -1
}

// matchParen returns the index of the parenthesis that closes the opening
// parenthesis at index open, tracking nesting depth and ignoring parentheses
// inside single-quoted string literals (where ” escapes a quote), -- line
// comments, and /* */ block comments. It returns -1 if open does not point at
// '(' or the parentheses are unbalanced (including inside an unterminated
// block comment).
func matchParen(s string, open int) int {
	if open >= len(s) || s[open] != '(' {
		return -1
	}

	depth := 0
	inString := false
	for i := open; i < len(s); i++ {
		c := s[i]
		if inString {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++ // '' is an escaped quote, stay in the literal
					continue
				}
				inString = false
			}
			continue
		}
		if c == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < len(s) && s[i+1] == '*' {
			end := strings.Index(s[i+2:], "*/")
			if end == -1 {
				return -1 // unterminated: reject conservatively
			}
			i += 2 + end + 1 // lands on the closing '/', loop i++ moves past
			continue
		}
		switch c {
		case '\'':
			inString = true
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// isIdentByte reports whether b is a byte that can appear in a SQL identifier,
// used by findWord to test word boundaries.
func isIdentByte(b byte) bool {
	return b == '_' ||
		(b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9')
}
