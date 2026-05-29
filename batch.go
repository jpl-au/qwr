package qwr

import (
	"context"
	"strings"
	"sync"
	"time"
)

// BatchCollector manages automatic batching of queries for asynchronous execution.
type BatchCollector struct {
	queries []Query         // Current batch of queries awaiting execution
	timer   *time.Timer     // Timer for timeout-based batch flushing
	mutex   sync.Mutex      // Protects batch state during concurrent access
	actor   *actor          // Actor for async job execution
	events  *EventBus       // Event bus for notifications
	options Options         // Configuration options for batch behavior
	dbPath  string          // Database path for logging context
	ctx     context.Context // Context for batch flush submissions (never nil)

	// dropToDLQ routes a flush's queries to the dead-letter queue when the
	// submit step cannot place them on a saturated queue, so they are never
	// silently lost (refactor §2.4). Set by the manager at construction.
	dropToDLQ func(queries []Query, err error)
}

// NewBatchCollector creates a new batch collector with pre-allocated capacity and context.
func NewBatchCollector(ctx context.Context, a *actor, events *EventBus, options Options, dbPath string) *BatchCollector {
	if ctx == nil {
		panic("BatchCollector requires a non-nil context")
	}

	return &BatchCollector{
		queries: make([]Query, 0, options.BatchSize),
		actor:   a,
		events:  events,
		options: options,
		dbPath:  dbPath,
		ctx:     ctx,
	}
}

// Add adds a query to the current batch for eventual execution.
// Returns ErrQueueFull if a size-triggered flush cannot submit to the actor queue.
func (bc *BatchCollector) Add(q Query) error {
	q.async = true

	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	// Start timer if this is the first item
	if len(bc.queries) == 0 {
		bc.startBatchTimer()
	}

	// Add to batch
	bc.queries = append(bc.queries, q)

	bc.events.Emit(Event{Type: EventBatchQueryAdded, BatchSize: len(bc.queries)})

	// Check if we need to flush due to size
	if len(bc.queries) >= bc.options.BatchSize {
		return bc.flushBatch("size_limit")
	}
	return nil
}

// startBatchTimer starts the timeout timer for batch flushing
func (bc *BatchCollector) startBatchTimer() {
	bc.timer = time.AfterFunc(bc.options.BatchTimeout, func() {
		bc.mutex.Lock()
		defer bc.mutex.Unlock()

		if len(bc.queries) > 0 {
			bc.flushBatch("timeout") // error emitted via EventBatchSubmitFailed
		}
		bc.timer = nil
	})
}

// flushBatch processes and submits the current batch (must be called with mutex held).
// Returns ErrQueueFull if the actor queue cannot accept the batch.
func (bc *BatchCollector) flushBatch(reason string) error {
	if len(bc.queries) == 0 {
		return nil
	}

	batchSize := len(bc.queries)
	batchJob := BatchJob{
		Queries:   make([]Query, len(bc.queries)),
		id:        nextJobID(),
		stmtCache: bc.actor.writeCache,
	}
	copy(batchJob.Queries, bc.queries)

	bc.events.Emit(Event{
		Type:        EventBatchFlushed,
		BatchID:     batchJob.id,
		BatchSize:   batchSize,
		BatchReason: reason,
	})

	// Process batch (inline inserts if enabled)
	if bc.options.InlineInserts && batchSize > 1 {
		if combined, ok := bc.inlineInserts(batchJob.Queries); ok {
			bc.events.Emit(Event{
				Type:          EventBatchInlineOptimised,
				BatchID:       batchJob.id,
				OriginalCount: len(batchJob.Queries),
				CombinedCount: len(combined),
			})
			batchJob.Queries = combined
		}
	}

	// Reset batch state
	bc.queries = bc.queries[:0]
	if bc.timer != nil {
		bc.timer.Stop()
		bc.timer = nil
	}

	// Submit to actor queue
	return bc.submitBatch(batchJob)
}

// submitBatch sends the batch to the actor queue, bounded by the submit-step
// timeout (QueueSubmitTimeout). On failure the batch's queries route to the
// dead-letter queue rather than vanishing (refactor §2.4). Returns
// ErrWorkerNotRunning or the submit-step error if submission fails.
func (bc *BatchCollector) submitBatch(batchJob BatchJob) error {
	if !bc.actor.running() {
		bc.events.Emit(Event{Type: EventBatchSubmitFailed, BatchID: batchJob.id, BatchReason: "worker_not_running"})
		bc.routeDropped(batchJob.Queries, ErrWorkerNotRunning)
		return ErrWorkerNotRunning
	}

	if _, err := bc.actor.submit(bc.ctx, bareBatch{batch: batchJob}, DispatchAsync); err != nil {
		bc.events.Emit(Event{Type: EventBatchSubmitFailed, BatchID: batchJob.id, BatchReason: "queue_full"})
		bc.routeDropped(batchJob.Queries, err)
		return err
	}

	bc.events.Emit(Event{Type: EventBatchSubmitted, BatchID: batchJob.id, BatchSize: len(batchJob.Queries)})
	return nil
}

// routeDropped sends a failed flush's queries to the dead-letter queue when a
// route is configured.
func (bc *BatchCollector) routeDropped(queries []Query, err error) {
	if bc.dropToDLQ != nil {
		bc.dropToDLQ(queries, err)
	}
}

// Close flushes any pending batch and stops the timer.
// Returns ErrQueueFull if the final batch cannot be submitted.
func (bc *BatchCollector) Close() error {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	if bc.timer != nil {
		bc.timer.Stop()
		bc.timer = nil
	}

	if len(bc.queries) == 0 {
		return nil
	}

	batchJob := BatchJob{
		Queries:   make([]Query, len(bc.queries)),
		id:        nextJobID(),
		stmtCache: bc.actor.writeCache,
	}
	copy(batchJob.Queries, bc.queries)

	bc.events.Emit(Event{
		Type:        EventBatchFlushed,
		BatchID:     batchJob.id,
		BatchSize:   len(bc.queries),
		BatchReason: "close",
	})

	// Process final batch
	if bc.options.InlineInserts && len(bc.queries) > 1 {
		if combined, ok := bc.inlineInserts(batchJob.Queries); ok {
			bc.events.Emit(Event{
				Type:          EventBatchInlineOptimised,
				BatchID:       batchJob.id,
				OriginalCount: len(batchJob.Queries),
				CombinedCount: len(combined),
			})
			batchJob.Queries = combined
		}
	}

	bc.queries = bc.queries[:0]

	// Synchronous submission for close
	if !bc.actor.running() {
		bc.events.Emit(Event{Type: EventBatchSubmitFailed, BatchID: batchJob.id, BatchReason: "worker_not_running"})
		return ErrWorkerNotRunning
	}

	sink := newPendingResult()
	item := workItem{
		job:      bareBatch{batch: batchJob},
		dispatch: DispatchAsync,
		queuedAt: time.Now(),
		sink:     sink,
	}

	bc.actor.acquire()
	select {
	case bc.actor.queue <- item:
		bc.events.Emit(Event{Type: EventJobQueued, JobID: batchJob.id, JobType: JobTypeBatch})
		<-sink.done // Wait for completion during close
		return nil
	default:
		bc.actor.release()
		bc.events.Emit(Event{Type: EventBatchSubmitFailed, BatchID: batchJob.id, BatchReason: "queue_full"})
		return ErrQueueFull
	}
}

// Discard drops the pending buffer in one shot and returns the dropped queries.
// It stops the flush timer; a later Add starts a fresh batch and timer.
func (bc *BatchCollector) Discard() []Query {
	bc.mutex.Lock()
	defer bc.mutex.Unlock()

	if len(bc.queries) == 0 {
		return nil
	}

	dropped := make([]Query, len(bc.queries))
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
// statement within this limit (refactor §2.10).
const maxBoundParameters = 32766

// inlineInserts attempts to combine multiple INSERT statements with identical
// SQL into single multi-row INSERTs. Each SQL group is split into chunks small
// enough to stay within SQLite's bound-parameter limit before combining, so a
// large group becomes several multi-row INSERTs rather than one oversized one.
func (bc *BatchCollector) inlineInserts(items []Query) ([]Query, bool) {
	if len(items) < 2 {
		return items, false
	}

	// Group queries by SQL to combine similar INSERTs
	queryGroups := make(map[string][]Query)
	var sqlKeys []string

	for _, q := range items {
		if _, exists := queryGroups[q.SQL]; !exists {
			sqlKeys = append(sqlKeys, q.SQL)
		}
		queryGroups[q.SQL] = append(queryGroups[q.SQL], q)
	}

	combined := make([]Query, 0, len(sqlKeys))
	anyCombined := false

	// Process each SQL group, chunked to the parameter budget
	for _, sql := range sqlKeys {
		group := queryGroups[sql]
		if len(group) == 1 {
			combined = append(combined, group[0])
			continue
		}
		for _, chunk := range chunkByParamBudget(group) {
			if len(chunk) == 1 {
				combined = append(combined, chunk[0])
				continue
			}
			if combinedSQL, combinedArgs, ok := bc.combineInsertGroup(chunk); ok {
				combined = append(combined, Query{
					SQL:   combinedSQL,
					Args:  combinedArgs,
					id:    nextJobID(),
					async: true,
				})
				anyCombined = true
			} else {
				combined = append(combined, chunk...)
			}
		}
	}

	return combined, anyCombined
}

// chunkByParamBudget splits a group of identical-SQL queries so that no chunk's
// combined statement binds more than maxBoundParameters parameters. A combined
// statement binds len(chunk) * placeholdersPerTuple parameters; the per-tuple
// count is taken from len(Args) (captured when the query was added, never by
// parsing the SQL), so the whole budget calculation stays off the hot path.
func chunkByParamBudget(group []Query) [][]Query {
	perTuple := len(group[0].Args)
	if perTuple == 0 {
		return [][]Query{group}
	}

	maxPerChunk := maxBoundParameters / perTuple
	if maxPerChunk < 1 {
		maxPerChunk = 1
	}
	if len(group) <= maxPerChunk {
		return [][]Query{group}
	}

	chunks := make([][]Query, 0, (len(group)+maxPerChunk-1)/maxPerChunk)
	for i := 0; i < len(group); i += maxPerChunk {
		end := i + maxPerChunk
		if end > len(group) {
			end = len(group)
		}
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
// placeholder-count invariant rejects shapes that cannot be safely combined: a
// caller-side multi-tuple VALUES, or an UPSERT with a placeholder in its action
// clause both fail the count and route per-statement instead.
func (bc *BatchCollector) combineInsertGroup(queries []Query) (string, []any, bool) {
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
// word in s that stands as a whole word, meaning neither neighbouring byte is a
// SQL identifier character. It returns -1 when there is no such occurrence. This
// lets VALUES detection ignore the keyword when it appears inside an identifier
// such as my_values_table.
func findWord(s, word string) int {
	lower := strings.ToLower(s)
	w := strings.ToLower(word)

	for from := 0; from <= len(lower)-len(w); {
		rel := strings.Index(lower[from:], w)
		if rel == -1 {
			return -1
		}
		i := from + rel

		beforeOK := i == 0 || !isIdentByte(s[i-1])
		after := i + len(w)
		afterOK := after >= len(s) || !isIdentByte(s[after])
		if beforeOK && afterOK {
			return i
		}
		from = i + 1
	}
	return -1
}

// matchParen returns the index of the parenthesis that closes the opening
// parenthesis at index open, tracking nesting depth and ignoring parentheses
// inside single-quoted string literals (where ” escapes a quote). It returns
// -1 if open does not point at '(' or the parentheses are unbalanced.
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
