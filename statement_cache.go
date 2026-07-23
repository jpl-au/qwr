package qwr

import (
	"container/list"
	"database/sql"
	"sync"
	"time"
)

// stmtCache is a prepared statement cache with exact LRU eviction, keyed by the
// query string. Entries are handed out as refcounted leases: an evicted
// statement is closed only after its last lease is released, so a caller can
// never be handed a statement that eviction then closes under it. The mutex is
// never held across a database call or an event emit.
type stmtCache struct {
	events  *EventBus
	maxSize int

	mu      sync.Mutex
	entries map[string]*list.Element // query -> element; element value is *cacheEntry
	lru     *list.List               // front = least recently used, back = most recent
	closed  bool
}

// cacheEntry is the LRU element payload: the key is carried so eviction can
// delete the map entry from the list element alone.
type cacheEntry struct {
	key string
	cs  *cachedStmt
}

// cachedStmt wraps a prepared statement with the refcount that defers closing
// until the last lease is released. evict marks the statement for closing;
// whichever of evict and the final release happens second performs the Close.
type cachedStmt struct {
	mu      sync.Mutex
	stmt    *sql.Stmt
	refs    int
	evicted bool
}

// acquire records one more lease holder.
func (cs *cachedStmt) acquire() {
	cs.mu.Lock()
	cs.refs++
	cs.mu.Unlock()
}

// release drops one lease holder, closing the statement if it was evicted
// while leased.
func (cs *cachedStmt) release() {
	cs.mu.Lock()
	cs.refs--
	last := cs.refs == 0 && cs.evicted
	cs.mu.Unlock()
	if last {
		cs.stmt.Close()
	}
}

// evict marks the statement as removed from the cache, closing it immediately
// only when no lease is outstanding. Idempotent.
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
		cs.stmt.Close()
	}
}

// stmtLease is a checked-out cached statement. Release it when done with the
// statement (safe immediately after the Exec/Query call: database/sql keeps
// the driver statement alive while rows are open or an execution is in
// flight). Release is idempotent and nil-safe.
type stmtLease struct {
	cs       *cachedStmt
	released bool
}

// Stmt returns the leased prepared statement.
func (l *stmtLease) Stmt() *sql.Stmt {
	return l.cs.stmt
}

// Release returns the lease; the statement is closed once it has also been
// evicted from the cache.
func (l *stmtLease) Release() {
	if l == nil || l.released {
		return
	}
	l.released = true
	l.cs.release()
}

// newStmtCache creates a prepared statement cache holding up to
// options.StmtCacheMaxSize statements. A non-positive size disables caching
// entirely: it returns a nil cache, and callers fall back to direct
// (uncached) execution.
func newStmtCache(events *EventBus, options Options) (*stmtCache, error) {
	if options.StmtCacheMaxSize <= 0 {
		return nil, nil // caching disabled
	}

	return &stmtCache{
		events:  events,
		maxSize: options.StmtCacheMaxSize,
		entries: make(map[string]*list.Element),
		lru:     list.New(),
	}, nil
}

// Get returns a lease on the cached prepared statement for query, preparing
// and caching it on a miss. The caller must Release the lease when done.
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
		c.events.Emit(Event{Type: EventCacheHit, CacheQuery: query})
		return &stmtLease{cs: cs}, nil
	}
	c.mu.Unlock()

	// Miss: prepare outside the lock so a slow prepare never blocks hits.
	start := time.Now()
	stmt, err := db.Prepare(query)
	prepDuration := time.Since(start)

	if err != nil {
		c.events.Emit(Event{Type: EventCachePrepError, CacheQuery: query, Err: err})
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		stmt.Close()
		return nil, ErrCacheClosed
	}

	// A concurrent miss for the same query may have inserted while we were
	// preparing; lease that entry and discard our never-shared duplicate.
	if elem, found := c.entries[query]; found {
		c.lru.MoveToBack(elem)
		cs := elem.Value.(*cacheEntry).cs
		cs.acquire()
		c.mu.Unlock()
		stmt.Close()
		c.events.Emit(Event{Type: EventCacheHit, CacheQuery: query})
		return &stmtLease{cs: cs}, nil
	}

	// Insert born-leased (refs 1), so even an immediate eviction cannot close
	// the statement before this caller has used it.
	cs := &cachedStmt{stmt: stmt, refs: 1}
	c.entries[query] = c.lru.PushBack(&cacheEntry{key: query, cs: cs})

	// Evict least recently used entries beyond capacity. The just-inserted
	// entry is at the back and maxSize >= 1, so it is never its own victim.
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
		c.events.Emit(Event{Type: EventCacheEvicted})
	}
	c.events.Emit(Event{Type: EventCacheMiss, CacheQuery: query, CachePrepTime: prepDuration})

	return &stmtLease{cs: cs}, nil
}

// Clear evicts every cached statement. Statements checked out on a lease close
// when that lease is released; the rest close immediately. The cache remains
// usable - new statements are prepared on demand.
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
		c.events.Emit(Event{Type: EventCacheEvicted})
	}
}

// Close shuts the cache down: every cached statement is evicted and Get
// returns ErrCacheClosed from then on.
func (c *stmtCache) Close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.Clear()
}
