package qwr

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryJob(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "replays declarative transaction as one unit",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)
				setupTable(t, manager)

				const jobID = "424242"
				manager.retryQueue.store(JobError{
					JobID:   jobID,
					JobType: JobTypeTransaction,
					Statements: []Statement{
						{SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"first"}},
						{SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"second"}},
					},
					Err: errors.New("database is locked"),
				})

				if err := manager.RetryJob(jobID); err != nil {
					t.Fatalf("RetryJob: %v", err)
				}

				if !eventually(func() bool {
					return readCount(t, manager, "SELECT COUNT(*) FROM users") == 2
				}) {
					t.Fatal("transaction retry did not execute all statements (want 2 rows)")
				}
				if _, found := manager.RetryByID(jobID); found {
					t.Error("backlog entry still present after successful manual retry")
				}
			},
		},
		{
			name: "claim race with scheduler executes once",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: 50 * time.Millisecond}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				const jobID = "7"
				q := query{id: jobID, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"once"}}
				manager.actor.acquire()
				manager.actor.done <- completion{
					job:      bareQuery{query: q},
					result:   jobResult{id: jobID, err: codedError{code: 5, msg: "database is locked"}},
					dispatch: DispatchAsync,
				}

				if !eventually(func() bool { _, found := manager.RetryByID(jobID); return found }) {
					t.Fatal("retryable failure was not captured")
				}

				if err := manager.RetryJob(jobID); err != nil && !errors.Is(err, ErrJobNotFound) {
					t.Fatalf("RetryJob: %v", err)
				}

				time.Sleep(300 * time.Millisecond)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				if n := readCount(t, manager, "SELECT COUNT(*) FROM users"); n != 1 {
					t.Errorf("row count = %d, want 1 (job must execute exactly once)", n)
				}
			},
		},
		{
			name: "isolates arguments from inspected JobError",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				t.Cleanup(func() { closeResource(t, manager) })
				setupTable(t, manager)

				q := query{id: "alias-1", SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{1, "alice"}}
				injectCompletion(manager, bareQuery{query: q},
					jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
				if !eventually(func() bool { _, found := manager.RetryByID("alias-1"); return found }) {
					t.Fatal("failure was not captured in the retry backlog")
				}
				held, _ := manager.RetryByID("alias-1")

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				if err := manager.RetryJob("alias-1"); err != nil {
					t.Fatalf("RetryJob: %v", err)
				}
				held.Statements[0].Args[1] = "EVIL"
				releaseOnce()

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := manager.WaitForIdle(ctx); err != nil {
					t.Fatalf("WaitForIdle: %v", err)
				}

				row, err := manager.Query("SELECT name FROM users WHERE id = 1").ReadRow()
				if err != nil {
					t.Fatalf("read: %v", err)
				}
				var name string
				if err := row.Scan(&name); err != nil {
					t.Fatalf("scan: %v", err)
				}
				if name != "alice" {
					t.Fatalf("retried write used caller-mutated args (name=%q)", name)
				}
			},
		},
		{
			name: "preserves inlined per-row fallback",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				if _, err := manager.Query("INSERT INTO users (id, name) VALUES (2, 'existing')").Exec(); err != nil {
					t.Fatalf("seed: %v", err)
				}

				row1 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{1, "a"}}
				row2 := query{id: nextJobID(), SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{2, "b"}}
				combined := query{
					id:      nextJobID(),
					SQL:     "INSERT INTO users (id, name) VALUES (?, ?), (?, ?)",
					Args:    []any{1, "a", 2, "b"},
					inlined: []query{row1, row2},
				}

				injectCompletion(manager, bareQuery{query: combined},
					jobResult{id: combined.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
				if !eventually(func() bool { _, found := manager.RetryByID(combined.id); return found }) {
					t.Fatal("combined-group failure was not captured in the retry backlog")
				}

				if err := manager.RetryJob(combined.id); err != nil {
					t.Fatalf("RetryJob: %v", err)
				}

				if !eventually(func() bool { return readCount(t, manager, "SELECT COUNT(*) FROM users WHERE id = 1") == 1 }) {
					t.Error("row 1 of the combined group never committed after manual retry")
				}
				if !eventually(func() bool { _, found := manager.ErrorByID(row2.id); return found }) {
					t.Error("failing row not dead-lettered under its own job ID after per-row fallback")
				}
			},
		},
		{
			name: "preserves context tier JobTimeout",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{})
				defer closeResource(t, manager)

				slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
				q := query{id: "manual-ctx-1", SQL: slow}
				injectCompletion(manager, ctxQuery{query: q, ctx: context.Background(), timeout: time.Millisecond},
					jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

				if !eventually(func() bool { _, found := manager.RetryByID("manual-ctx-1"); return found }) {
					t.Fatal("injected failure never reached the retry backlog")
				}
				if err := manager.RetryJob("manual-ctx-1"); err != nil {
					t.Fatalf("RetryJob: %v", err)
				}

				if !eventually(func() bool { _, found := manager.ErrorByID("manual-ctx-1"); return found }) {
					t.Fatal("manually replayed ctx-tier job lost its JobTimeout and completed")
				}
				if je, _ := manager.ErrorByID("manual-ctx-1"); je.Retryable() {
					t.Errorf("timeout failure classified retryable (err=%v); timeouts must be terminal", je.Err)
				}
			},
		},
		{
			name: "preserves context tier TransactionTimeout",
			run: func(t *testing.T) {
				opts := DefaultOptions
				opts.TransactionTimeout = time.Millisecond
				manager := newTestManager(t, opts)
				defer closeResource(t, manager)

				slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
				tx := &Transaction{queries: []query{{SQL: slow}}, id: "manual-tx-1", manager: manager}
				injectCompletion(manager, ctxTx{tx: tx, ctx: context.Background()},
					jobResult{id: "manual-tx-1", err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

				if !eventually(func() bool { _, found := manager.RetryByID("manual-tx-1"); return found }) {
					t.Fatal("injected transaction failure never reached the retry backlog")
				}
				if err := manager.RetryJob("manual-tx-1"); err != nil {
					t.Fatalf("RetryJob: %v", err)
				}

				if !eventually(func() bool { _, found := manager.ErrorByID("manual-tx-1"); return found }) {
					t.Fatal("manually replayed ctx-tier transaction lost its TransactionTimeout and committed")
				}
			},
		},
		{
			name: "wraps underlying error when resubmission fails",
			run: func(t *testing.T) {
				manager := newTestManager(t, Options{WorkerQueueDepth: 1, QueueSubmitTimeout: 10 * time.Millisecond})
				t.Cleanup(func() { closeResource(t, manager) })
				setupTable(t, manager)

				const jobID = "wrap-1"
				manager.retryQueue.store(JobError{
					JobID:      jobID,
					JobType:    JobTypeQuery,
					Statements: []Statement{{SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"a"}}},
					Err:        codedError{code: 5, msg: "database is locked"},
				})

				release := occupyActor(t, manager)
				releaseOnce := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseOnce)

				// Fill the single queue slot so RetryJob's submit times out.
				if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "filler").Async(); err != nil {
					t.Fatalf("Async filler: %v", err)
				}

				var queueFull atomic.Bool
				manager.SubscribeFiltered(func(e Event) {
					if e.Type == EventQueueFull {
						queueFull.Store(true)
					}
				}, QueueEvents())

				err := manager.RetryJob(jobID)
				if !errors.Is(err, ErrRetrySubmissionFailed) {
					t.Errorf("RetryJob err = %v, want ErrRetrySubmissionFailed", err)
				}
				if !errors.Is(err, ErrQueueTimeout) {
					t.Errorf("RetryJob err = %v, want wrapped ErrQueueTimeout", err)
				}
				if !queueFull.Load() {
					t.Error("expected EventQueueFull when RetryJob times out on a saturated queue")
				}
				if _, found := manager.RetryByID(jobID); !found {
					t.Error("entry should be restored to retry backlog after submission failure")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestScheduler(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "stalled resubmit routes to dead-letter queue",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				errorQueue := newErrorQueue(events, nil, "error", 100, "")
				opts := Options{QueueSubmitTimeout: time.Millisecond, MaxSubmitStallDuration: 10 * time.Millisecond}
				a := newActor(nil, 0, events, nil, opts)

				s := newScheduler(a, events, nil, errorQueue,
					RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Millisecond}, opts)
				s.start()
				defer s.stop()

				s.schedule(&retryEntry{
					job:         bareQuery{query: query{id: "1"}},
					jobErr:      JobError{JobID: "1"},
					nextRetryAt: time.Now(),
				})

				if !eventually(func() bool {
					je, found := errorQueue.get("1")
					return found && errors.Is(je.Err, ErrSubmitStalled)
				}) {
					t.Fatal("stalled retry was not routed to the dead-letter queue with ErrSubmitStalled")
				}
			},
		},
		{
			name: "close cancels pending retry without blocking",
			run: func(t *testing.T) {
				eachBackend(t, func(t *testing.T, dsn string) {
					manager, err := New(dsn).
						RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
						Open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}

					injectFailure(manager, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
					if !eventually(func() bool { _, found := manager.RetryByID("1"); return found }) {
						t.Fatal("retryable failure was not captured/scheduled")
					}

					done := make(chan error, 1)
					go func() { done <- manager.Close() }()

					select {
					case err := <-done:
						if err != nil {
							t.Fatalf("close returned error: %v", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("Close hung with a pending retry (deadlock)")
					}
				})
			},
		},
		{
			name: "close moves pending retry out of backlog",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
					ErrorQueue(QueueConfig{MaxSize: 100}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}

				injectFailure(manager, "1", DispatchAsync, codedError{code: 5, msg: "database is locked"})
				if !eventually(func() bool { _, found := manager.RetryByID("1"); return found }) {
					t.Fatal("retryable failure was not captured in the retry backlog")
				}

				if err := manager.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				if _, found := manager.ErrorByID("1"); !found {
					t.Error("pending retry was not routed to the dead-letter queue at Close")
				}
				if _, found := manager.RetryByID("1"); found {
					t.Error("backlog entry still present after Close; the failure is recorded in both queues")
				}
			},
		},
		{
			name: "resubmit non-blocking on saturated queue",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				backlog := newErrorQueue(events, nil, "retry", 100, "")
				dlq := newErrorQueue(events, nil, "dead_letter", 100, "")
				opts := Options{QueueSubmitTimeout: 5 * time.Second}
				config := RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: 10 * time.Millisecond}

				s := newScheduler(newActor(nil, 0, events, nil, opts), events, backlog, dlq, config, opts)
				s.start()
				defer s.stop()

				var mu sync.Mutex
				var sawSubmitFailed bool
				events.subscribe(func(e Event) {
					if e.Type == EventRetrySubmitFailed {
						mu.Lock()
						sawSubmitFailed = true
						mu.Unlock()
					}
				})

				q := query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
				jobErr := queryJobError(q, errors.New("database is locked"), 0)
				backlog.store(jobErr)
				s.schedule(&retryEntry{
					job:         bareQuery{query: q},
					jobErr:      jobErr,
					nextRetryAt: time.Now(),
				})

				if !eventually(func() bool { mu.Lock(); defer mu.Unlock(); return sawSubmitFailed }) {
					t.Fatal("expected EventRetrySubmitFailed immediately on saturated queue")
				}
				if !eventually(func() bool { return len(backlog.all()) == 1 }) {
					t.Fatal("backlog entry not restored after failed placement")
				}
			},
		},
		{
			name: "stale heap entry cannot reclaim restored job",
			run: func(t *testing.T) {
				events := newEventBus(nil)
				defer events.close()

				backlog := newErrorQueue(events, nil, "retry", 10, "")
				a := newActor(nil, 4, events, nil, Options{})
				s := newScheduler(a, events, backlog, nil, RetryQueueConfig{AutoRetry: true, MaxRetries: 3, BaseDelay: time.Second}, Options{})

				q := query{SQL: "INSERT INTO t (v) VALUES (?)", Args: []any{"r1"}, id: nextJobID()}
				jobErr := queryJobError(q, errors.New("database is locked"), 0)
				stale := &retryEntry{job: bareQuery{query: q}, jobErr: jobErr, nextRetryAt: time.Now()}

				backlog.store(jobErr)
				backlog.remove(jobErr.JobID)
				restored := jobErr
				restored.Attempt++
				backlog.store(restored)

				s.resubmit(stale)

				if got := len(a.queue); got != 0 {
					t.Errorf("stale heap entry submitted job (queue len %d)", got)
				}
				if entries := backlog.all(); len(entries) != 1 || entries[0].Attempt != restored.Attempt {
					t.Errorf("backlog = %+v, want attempt %d entry intact", entries, restored.Attempt)
				}
			},
		},
		{
			name: "auto-retry resubmits and clears backlog",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: 20 * time.Millisecond}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				var scheduled, started atomic.Int64
				manager.SubscribeFiltered(func(e Event) {
					switch e.Type {
					case EventRetryScheduled:
						scheduled.Add(1)
					case EventRetryStarted:
						started.Add(1)
					}
				}, RetryEvents())

				id := nextJobID()
				q := query{id: id, SQL: "INSERT INTO users (name) VALUES (?)", Args: []any{"retry-me"}}
				manager.actor.acquire()
				manager.actor.done <- completion{
					job:      bareQuery{query: q},
					result:   jobResult{id: id, err: codedError{code: 5, msg: "database is locked"}},
					dispatch: DispatchAsync,
				}

				if !eventually(func() bool {
					return readCount(t, manager, "SELECT COUNT(*) FROM users WHERE name = ?", "retry-me") == 1
				}) {
					t.Fatal("auto-retry did not resubmit and insert the row")
				}
				if !eventually(func() bool { _, found := manager.RetryByID(id); return !found }) {
					t.Error("backlog entry still present after a successful auto-retry")
				}
				if scheduled.Load() == 0 {
					t.Error("EventRetryScheduled not emitted")
				}
				if started.Load() == 0 {
					t.Error("EventRetryStarted not emitted")
				}
			},
		},
		{
			name: "exhausted retry moves to dead-letter queue",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				var exhausted atomic.Int64
				manager.SubscribeFiltered(func(e Event) { exhausted.Add(1) },
					func(et EventType) bool { return et == EventRetryExhausted })

				id := nextJobID()
				q := query{id: id, SQL: "INSERT INTO t VALUES (1)", retries: 3}
				manager.actor.acquire()
				manager.actor.done <- completion{
					job:      bareQuery{query: q},
					result:   jobResult{id: id, err: codedError{code: 5, msg: "database is locked"}},
					dispatch: DispatchAsync,
				}

				if !eventually(func() bool { _, found := manager.ErrorByID(id); return found }) {
					t.Error("exhausted retry was not moved to the dead-letter queue")
				}
				if _, found := manager.RetryByID(id); found {
					t.Error("exhausted entry is still in the retry backlog")
				}
				if exhausted.Load() == 0 {
					t.Error("EventRetryExhausted not emitted")
				}
			},
		},
		{
			name: "evicted entry still surfaces",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 2, AutoRetry: true, MaxRetries: 3, BaseDelay: 200 * time.Millisecond}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				injectFailure(manager, "job-a", DispatchAsync, codedError{code: 5, msg: "database is locked"})
				if !eventually(func() bool { _, found := manager.RetryByID("job-a"); return found }) {
					t.Fatal("first failure was not captured in the retry backlog")
				}
				injectFailure(manager, "job-b", DispatchAsync, codedError{code: 5, msg: "database is locked"})
				injectFailure(manager, "job-c", DispatchAsync, codedError{code: 5, msg: "database is locked"})
				if !eventually(func() bool { _, found := manager.RetryByID("job-a"); return !found }) {
					t.Fatal("job-a was not evicted by the backlog bound")
				}

				if !eventually(func() bool {
					_, retrying := manager.RetryByID("job-a")
					_, dead := manager.ErrorByID("job-a")
					return retrying || dead
				}) {
					t.Fatal("evicted retryable failure vanished")
				}
			},
		},
		{
			name: "exhausted failure skips retry backlog",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: time.Hour}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				getEvents := collectEvents(manager)

				q := query{id: "exhausted-1", SQL: "INSERT INTO users (id) VALUES (1)", retries: 2}
				manager.routeClassified(queryJobError(q, codedError{code: 5, msg: "database is locked"}, 0), bareQuery{query: q})

				if _, found := manager.ErrorByID("exhausted-1"); !found {
					t.Fatal("exhausted failure was not dead-lettered")
				}
				var stored, removed int
				for _, e := range getEvents() {
					if e.JobID != JobID("exhausted-1") {
						continue
					}
					switch e.Type {
					case EventErrorStored:
						stored++
					case EventErrorRemoved:
						removed++
					}
				}
				if stored != 1 || removed != 0 {
					t.Errorf("exhausted failure transited the retry backlog (EventErrorStored=%d, EventErrorRemoved=%d); want 1 and 0", stored, removed)
				}
			},
		},
		{
			name: "ctx-tier retry detaches from request context",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t), Options{UseContexts: true}).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: 50 * time.Millisecond}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)
				setupTable(t, manager)

				ctx, cancel := context.WithCancel(context.Background())
				q := query{id: "ctx-1", SQL: "INSERT INTO users (id, name) VALUES (?, ?)", Args: []any{9, "z"}}
				injectCompletion(manager, ctxQuery{query: q, ctx: ctx, timeout: 30 * time.Second},
					jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)
				cancel()

				if !eventually(func() bool {
					if readCount(t, manager, "SELECT COUNT(*) FROM users WHERE id = 9") == 1 {
						return true
					}
					if je, found := manager.ErrorByID("ctx-1"); found {
						return !errors.Is(je.Err, context.Canceled)
					}
					return false
				}) {
					je, found := manager.ErrorByID("ctx-1")
					t.Fatalf("retry of a ctx-tier job never re-executed: dead-lettered=%v err=%v", found, je.Err)
				}
			},
		},
		{
			name: "ctx-tier retry preserves JobTimeout",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 100, AutoRetry: true, MaxRetries: 2, BaseDelay: 50 * time.Millisecond}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				slow := "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c LIMIT 1000000) SELECT count(*) FROM c"
				q := query{id: "tier-1", SQL: slow}
				injectCompletion(manager, ctxQuery{query: q, ctx: context.Background(), timeout: time.Millisecond},
					jobResult{id: q.id, err: codedError{code: 5, msg: "database is locked"}}, DispatchAsync)

				if !eventually(func() bool { _, found := manager.ErrorByID("tier-1"); return found }) {
					t.Fatal("retried ctx-tier job lost its JobTimeout and completed")
				}
				if je, _ := manager.ErrorByID("tier-1"); je.Retryable() {
					t.Errorf("timeout failure classified retryable (err=%v); timeouts must be terminal", je.Err)
				}
			},
		},
		{
			name: "disabled retry queue skips scheduler",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 0, AutoRetry: true}).
					Open()
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeResource(t, manager)

				if manager.retryQueue != nil {
					t.Error("expected nil retryQueue when MaxSize is 0")
				}
				if manager.scheduler != nil {
					t.Error("expected nil scheduler when retryQueue is disabled")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestCalculateNextRetry(t *testing.T) {
	base := 10 * time.Second
	busy := codedError{code: 5, msg: "database is locked"}
	constraint := codedError{code: 19, msg: "constraint failed"}

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "caps delay without overflow at high attempt count",
			run: func(t *testing.T) {
				je := JobError{Attempt: 100}
				je.calculateNextRetry(30 * time.Second)

				delay := time.Until(je.NextRetry())
				if delay <= 0 {
					t.Fatalf("delay overflowed to non-positive: %v", delay)
				}
				if delay > 2*maxRetryDelay {
					t.Fatalf("delay not capped: %v (cap ~%v)", delay, maxRetryDelay)
				}
			},
		},
		{
			name: "immediate strategy",
			run: func(t *testing.T) {
				je := JobError{strategy: RetryStrategyImmediate, Attempt: 3}
				before := time.Now()
				je.calculateNextRetry(base)
				if got := je.NextRetry().Sub(before); got > 50*time.Millisecond {
					t.Errorf("immediate delay = %v, want ~0", got)
				}
			},
		},
		{
			name: "linear strategy",
			run: func(t *testing.T) {
				je := JobError{strategy: RetryStrategyLinear, Attempt: 2}
				before := time.Now()
				je.calculateNextRetry(base)
				got := je.NextRetry().Sub(before)
				if got < 22*time.Second || got > 38*time.Second {
					t.Errorf("linear delay at attempt 2 = %v, want within [22s, 38s]", got)
				}
			},
		},
		{
			name: "exponential strategy",
			run: func(t *testing.T) {
				je := JobError{strategy: RetryStrategyExponential, Attempt: 2}
				before := time.Now()
				je.calculateNextRetry(base)
				got := je.NextRetry().Sub(before)
				if got < 29*time.Second || got > 51*time.Second {
					t.Errorf("exponential delay at attempt 2 = %v, want within [29s, 51s]", got)
				}
			},
		},
		{
			name: "NextRetry populated when scheduled and zero when dead-lettered",
			run: func(t *testing.T) {
				manager, err := New(testDSN(t)).
					RetryQueue(RetryQueueConfig{MaxSize: 10, AutoRetry: true, MaxRetries: 3, BaseDelay: time.Hour}).
					Open()
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer closeResource(t, manager)

				injectFailure(manager, "1", DispatchAsync, busy)
				injectFailure(manager, "2", DispatchAsync, constraint)

				var je JobError
				var found bool
				if !eventually(func() bool { je, found = manager.RetryByID("1"); return found }) {
					t.Fatal("retryable failure not captured in the backlog")
				}
				if until := time.Until(je.NextRetry()); until < 30*time.Minute {
					t.Errorf("NextRetry = %v from now, want at least 30m for a 1h base delay", until)
				}

				if !eventually(func() bool { je, found = manager.ErrorByID("2"); return found }) {
					t.Fatal("terminal failure not captured in the dead-letter queue")
				}
				if !je.NextRetry().IsZero() {
					t.Errorf("dead-lettered NextRetry = %v, want zero", je.NextRetry())
				}
			},
		},
		{
			name: "NextRetry zero when auto-retry off",
			run: func(t *testing.T) {
				manager := newTestManager(t, DefaultOptions)
				defer closeResource(t, manager)

				injectFailure(manager, "1", DispatchAsync, busy)

				var je JobError
				var found bool
				if !eventually(func() bool { je, found = manager.RetryByID("1"); return found }) {
					t.Fatal("retryable failure not captured in the backlog")
				}
				if !je.NextRetry().IsZero() {
					t.Errorf("NextRetry = %v with auto-retry off, want zero", je.NextRetry())
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}
