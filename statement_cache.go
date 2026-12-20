package qwr

import (
	"container/list"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// stmtCache caches prepared statements, keyed by the query text, and evicts
// the least recently used statement when it is full. Each statement is handed
// out as a lease with a reference count. An evicted statement is closed only
// after its last lease is released, so a caller is never handed a statement
// that eviction then closes underneath it. The mutex is never held during a
// database call or while an event is emitted.
type stmtCache struct {
	events  *eventBus
	logger  *slog.Logger
	maxSize int

	mu      sync.Mutex
	entries map[string]*list.Element // query text to list element; the element's value is a *cacheEntry
	lru     *list.List               // least recently used at the front, most recently used at the back
	closed  bool
}

// cacheEntry is what each list element holds. It carries the key so that
// eviction can delete the map entry using the list element alone.
type cacheEntry struct {
	key string
	cs  *cachedStmt
}

// cachedStmt is a prepared statement with a reference count. The statement is
// closed only when it has been evicted and its last lease has been released.
// Whichever of those two happens second performs the close.
type cachedStmt struct {
	mu      sync.Mutex
	stmt    *sql.Stmt
	logger  *slog.Logger
	refs    int
	evicted bool
}

func closeCachedStmt(stmt *sql.Stmt, logger *slog.Logger) {
	if err := stmt.Close(); err != nil {
		loggerOrDefault(logger).Warn("qwr: failed to close cached statement", "error", err)
	}
}

// acquire records one more lease on the statement.
func (cs *cachedStmt) acquire() {
	cs.mu.Lock()
	cs.refs++
	cs.mu.Unlock()
}

// release records that one lease has ended. If the statement was evicted
// while leased, and this was the last lease, the statement is closed.
func (cs *cachedStmt) release() {
	cs.mu.Lock()
	cs.refs--
	last := cs.refs == 0 && cs.evicted
	cs.mu.Unlock()
	if last {
		closeCachedStmt(cs.stmt, cs.logger)
	}
}

// evict marks the statement as removed from the cache. If no lease is held,
// the statement is closed at once. Otherwise the last release closes it.
// Calling evict more than once has no further effect.
func (cs *cachedStmt) evict() {
	cs.mu.Lock()
	if cs.evicted {
		cs.mu.Unlock()
		return
	}
	cs.evicted = true
	idle := cs.refs == 0
	cs.mu.Unlock()
	if idle {
		closeCachedStmt(cs.stmt, cs.logger)
	}
}

// stmtLease is a cached statement checked out by one caller. Release it when
// the statement is no longer needed. Releasing straight after the Exec or
// Query call is safe, because database/sql keeps the driver statement alive
// while rows are open or an execution is in progress. Release may be called
// more than once, and on a nil lease.
type stmtLease struct {
	cs       *cachedStmt
	released bool
}

// Stmt returns the prepared statement.
func (l *stmtLease) Stmt() *sql.Stmt {
	return l.cs.stmt
}

// Release ends the lease. The statement is closed once it has also been
// evicted from the cache.
func (l *stmtLease) Release() {
	if l == nil || l.released {
		return
	}
	l.released = true
	l.cs.release()
}

// newStmtCache creates a cache that holds up to options.StmtCacheMaxSize
// statements. A size of zero or less disables caching: it returns a nil
// cache, and callers then execute statements directly without caching.
func newStmtCache(events *eventBus, options Options) (*stmtCache, error) {
	if options.StmtCacheMaxSize <= 0 {
		return nil, nil // caching is disabled
	}

	return &stmtCache{
		events:  events,
		logger:  options.Logger,
		maxSize: options.StmtCacheMaxSize,
		entries: make(map[string]*list.Element),
		lru:     list.New(),
	}, nil
}

// Get returns a lease on the cached statement for query. On a miss it prepares
// the statement and adds it to the cache. The caller must call Release on the
// lease when finished. Get returns ErrCacheClosed after Close, and
// ErrFailedToPrepareStatement wrapping the driver's error when the statement
// cannot be prepared.
func (c *stmtCache) Get(db *sql.DB, query string) (*stmtLease, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrCacheClosed
	}
	if elem, found := c.entries[query]; found {
		c.lru.MoveToBack(elem)
		cs := elem.Value.(*cacheEntry).cs
		cs.acquire()
		c.mu.Unlock()
		c.events.emit(Event{Type: EventCacheHit, CacheQuery: query})
		return &stmtLease{cs: cs}, nil
	}
	c.mu.Unlock()

	// Miss. Prepare outside the lock, so a slow prepare never blocks hits.
	start := time.Now()
	stmt, err := db.Prepare(query)
	prepDuration := time.Since(start)

	if err != nil {
		// Wrap the error so a caller can tell a statement that failed to
		// compile from one that failed to run. The driver's error stays
		// underneath, so classification and errors.As still reach it.
		err = fmt.Errorf("%w: %w", ErrFailedToPrepareStatement, err)
		c.events.emit(Event{Type: EventCachePrepError, CacheQuery: query, Err: err})
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		closeCachedStmt(stmt, c.logger)
		return nil, ErrCacheClosed
	}

	// Another goroutine may have prepared and inserted the same query while
	// this one was preparing. If so, lease that entry and close the
	// duplicate, which nothing else has seen.
	if elem, found := c.entries[query]; found {
		c.lru.MoveToBack(elem)
		cs := elem.Value.(*cacheEntry).cs
		cs.acquire()
		c.mu.Unlock()
		closeCachedStmt(stmt, c.logger)
		c.events.emit(Event{Type: EventCacheHit, CacheQuery: query})
		return &stmtLease{cs: cs}, nil
	}

	// Insert the entry with one lease already held, so that even an immediate
	// eviction cannot close the statement before this caller has used it.
	cs := &cachedStmt{stmt: stmt, logger: c.logger, refs: 1}
	c.entries[query] = c.lru.PushBack(&cacheEntry{key: query, cs: cs})

	// Evict the least recently used entries beyond the maximum size. The
	// entry just inserted is at the back and maxSize is at least one, so it
	// is never its own victim.
	var victims []*cachedStmt
	for len(c.entries) > c.maxSize {
		front := c.lru.Front()
		entry := front.Value.(*cacheEntry)
		c.lru.Remove(front)
		delete(c.entries, entry.key)
		victims = append(victims, entry.cs)
	}
	c.mu.Unlock()

	for _, v := range victims {
		v.evict()
		c.events.emit(Event{Type: EventCacheEvicted})
	}
	c.events.emit(Event{Type: EventCacheMiss, CacheQuery: query, CachePrepTime: prepDuration})

	return &stmtLease{cs: cs}, nil
}

// Clear evicts every cached statement. A statement that is currently leased is
// closed when its lease is released. The rest are closed at once. The cache
// stays in use, and a statement is prepared again the next time it is needed.
func (c *stmtCache) Clear() {
	c.mu.Lock()
	victims := make([]*cachedStmt, 0, len(c.entries))
	for _, elem := range c.entries {
		victims = append(victims, elem.Value.(*cacheEntry).cs)
	}
	c.entries = make(map[string]*list.Element)
	c.lru.Init()
	c.mu.Unlock()

	for _, v := range victims {
		v.evict()
		c.events.emit(Event{Type: EventCacheEvicted})
	}
}

// Close evicts every cached statement and makes every later Get return
// ErrCacheClosed.
func (c *stmtCache) Close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.Clear()
}
