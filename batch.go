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

// inlineInserts attempts to combine multiple INSERT statements with identical
// SQL into single multi-row INSERTs.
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

	// Process each SQL group
	for _, sql := range sqlKeys {
		group := queryGroups[sql]
		if len(group) == 1 {
			combined = append(combined, group[0])
			continue
		}
		// Try to combine this group
		if combinedSQL, combinedArgs, ok := bc.combineInsertGroup(group); ok {
			combined = append(combined, Query{
				SQL:   combinedSQL,
				Args:  combinedArgs,
				id:    nextJobID(),
				async: true,
			})
			anyCombined = true
		} else {
			combined = append(combined, group...)
		}
	}

	return combined, anyCombined
}

// combineInsertGroup attempts to combine a group of queries with identical SQL
func (bc *BatchCollector) combineInsertGroup(queries []Query) (string, []any, bool) {
	if len(queries) < 2 {
		return "", nil, false
	}

	firstQuery := queries[0]
	upperSQL := strings.ToUpper(firstQuery.SQL)

	// Check if it's an INSERT
	if !strings.HasPrefix(upperSQL, "INSERT") {
		return "", nil, false
	}

	// Reject INSERT...SELECT (cannot be combined)
	if strings.Contains(upperSQL, "SELECT") {
		return "", nil, false
	}

	// Find VALUES keyword and the opening parenthesis after it
	valuesIdx := strings.LastIndex(upperSQL, "VALUES")
	if valuesIdx == -1 {
		return "", nil, false
	}

	// Find the ( after VALUES in the original SQL (preserving case)
	afterValues := firstQuery.SQL[valuesIdx:]
	parenIdx := strings.Index(afterValues, "(")
	if parenIdx == -1 {
		return "", nil, false
	}

	placeholderPattern := afterValues[parenIdx:]

	// Validate placeholder count matches argument count
	expectedPlaceholders := len(firstQuery.Args)
	actualPlaceholders := strings.Count(placeholderPattern, "?")
	if actualPlaceholders != expectedPlaceholders {
		// Pattern extraction likely failed (e.g., parenthesis in string literal)
		return "", nil, false
	}

	// Build the combined query
	repeatingPattern := ", " + placeholderPattern
	estimatedSize := len(firstQuery.SQL) + (len(queries)-1)*len(repeatingPattern)

	var b strings.Builder
	b.Grow(estimatedSize)
	b.WriteString(firstQuery.SQL)

	for i := 1; i < len(queries); i++ {
		b.WriteString(repeatingPattern)
	}

	// Flatten all arguments
	argCount := len(firstQuery.Args)
	args := make([]any, 0, len(queries)*argCount)
	for _, query := range queries {
		args = append(args, query.Args...)
	}

	return b.String(), args, true
}
