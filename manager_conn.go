// manager_conn.go owns the database connections: the reader pool, the writer,
// their statement caches, attaching a database at runtime, and the PRAGMAs
// that must run in order with the queued writes. Nothing here decides what
// work runs, only what it runs against.

package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/jpl-au/qwr/profile"
)

// ResetCaches removes every cached prepared statement from both caches and
// frees the memory they held. The caches stay in use, and a statement is
// prepared again the next time it is needed.
func (m *Manager) ResetCaches() {
	if _, cache := m.readerPool(); cache != nil {
		cache.Clear()
	}
	if m.writeStmtCache != nil {
		m.writeStmtCache.Clear()
	}
}

// Attach attaches a database at runtime under the given alias. The ATTACH
// statement runs straight away on the writer, after the writes already queued.
// The reader connector is also updated, so each new reader connection attaches
// the database as the pool opens it. Existing reader connections do not see
// the new database until the pool recycles them. Call ResetReaderPool to
// replace them all at once.
//
// The optional profile sets PRAGMAs on the attached schema. Only its PRAGMA
// settings are used. Its pool settings are ignored, because an attached
// database shares the main connection pools.
//
// Attach returns ErrManagerClosed after Close, ErrAttachNotSupported for a
// manager created with NewSQL, and ErrAttachDuplicateAlias when the alias is
// already in use.
func (m *Manager) Attach(alias, path string, p ...*profile.Profile) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.isSQL {
		return ErrAttachNotSupported
	}

	var prof *profile.Profile
	if len(p) > 0 {
		prof = p[0]
	}

	att, err := newAttachment(alias, path, m.path, prof)
	if err != nil {
		return err
	}

	m.attachMu.Lock()
	defer m.attachMu.Unlock()

	// Reject an alias that is already attached. SQLite compares schema names
	// without regard to case, so the comparison here ignores case too,
	// matching the check Open performs.
	for _, existing := range m.attachments {
		if strings.EqualFold(existing.alias, alias) {
			return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
		}
	}
	if m.readerConnector != nil && m.readerConnector.hasAlias(alias) {
		return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
	}

	// Run the ATTACH and its PRAGMAs on the writer through the actor, on one
	// connection, so that no queued write can run between the ATTACH and the
	// PRAGMAs that follow it.
	if m.writer != nil {
		if err := m.attachOnWriter(att); err != nil {
			return err
		}
	}

	// Update the connectors, so that every new connection attaches the
	// database.
	if m.readerConnector != nil {
		m.readerConnector.addAttachment(att)
	}
	if m.writerConnector != nil {
		m.writerConnector.addAttachment(att)
	}

	// Record the attachment, so the close-time checkpoint includes it.
	m.attachments = append(m.attachments, att)
	return nil
}

// attachOnWriter runs the ATTACH statement and its PRAGMAs through the actor,
// so the attachment runs after the writes already queued. The job holds one
// writer connection for its whole duration, so the worker cannot run another
// statement between the ATTACH and its PRAGMAs.
func (m *Manager) attachOnWriter(att attachment) error {
	// The ATTACH runs on the context path when the manager has opted into
	// contexts, so a stuck ATTACH can be interrupted. The *sql.Conn methods
	// need a context in every case, so the default path uses a background context
	// instead of branching on nil. A background context has a nil Done
	// channel, which makes it exactly as impossible to cancel as passing no
	// context at all.
	//
	// That context governs the ATTACH only, never the wait below. Attach is
	// the one job type whose outcome the manager records. If the wait were
	// abandoned while the job ran on, the ATTACH could commit on the writer
	// connection without m.attachments ever learning of it. That is exactly
	// the phantom attachment the rollback further down exists to prevent.
	// Waiting for the job itself to finish means a cancellation shows up as a
	// failed driver call, and the caller always learns what really happened.
	ctx := m.resolveCtx(nil)
	if ctx == nil {
		ctx = context.Background()
	}

	j := &opJob{
		jobID:  nextJobID(),
		events: m.events,
		exec: func(e execEnv) error {
			conn, err := e.db.Conn(ctx)
			if err != nil {
				return fmt.Errorf("failed to acquire writer connection for attach: %w", err)
			}
			defer func() {
				if closeErr := conn.Close(); closeErr != nil {
					loggerOrDefault(m.options.Logger).Warn("qwr: failed to close writer connection after attach", "error", closeErr)
				}
			}()

			if _, err := conn.ExecContext(ctx, att.attachSQL, att.path); err != nil {
				return fmt.Errorf("failed to attach %q on writer: %w", att.alias, err)
			}

			for _, stmt := range att.schemaStatements {
				if _, err := conn.ExecContext(ctx, stmt); err != nil {
					// Detach again, so the schema is not left attached without
					// the manager knowing. The DETACH uses its own background
					// context. A cancelled context is one of the ways the PRAGMA
					// above can fail, and a DETACH run on that same cancelled
					// context would fail too, leaving exactly the phantom
					// attachment this code exists to prevent. If the DETACH
					// fails anyway, the schema stays attached on the writer
					// connection while m.attachments never records it, and this
					// log line is the only trace of that.
					if _, derr := conn.ExecContext(context.Background(), fmt.Sprintf("DETACH DATABASE %s", att.alias)); derr != nil {
						loggerOrDefault(m.options.Logger).Warn("qwr: failed to detach after pragma failure; the writer connection may keep a phantom attachment",
							"alias", att.alias, "error", derr)
					}
					return fmt.Errorf("failed to apply pragma for %q on writer: %w", att.alias, err)
				}
			}
			return nil
		},
	}

	res, err := m.actor.submitWait(nil, j, DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}

// readerPool returns the reader pool and its statement cache as a matching
// pair. ResetReaderPool can replace both at runtime, so callers must fetch
// them together under readerMu rather than reading the two fields directly.
func (m *Manager) readerPool() (*sql.DB, *stmtCache) {
	m.readerMu.RLock()
	defer m.readerMu.RUnlock()
	return m.reader, m.readStmtCache
}

// Ping reports whether each pool can produce a working connection right now.
// It returns one error per pool, because the writer and the reader are
// independent and callers often treat them differently: a writer that is down
// is usually critical, while a reader that is down only degrades the service.
// Each error is the result of the pool's own *sql.DB.Ping.
//
// writerErr is ErrWriterDisabled when the manager has no writer, and readerErr
// is ErrReaderDisabled when it has no reader pool. Both are ErrManagerClosed
// once the manager is closed. Ping checks reachability only. Use ReaderStats
// and WriterStats to see whether a pool is saturated.
func (m *Manager) Ping() (writerErr, readerErr error) {
	if m.closed.Load() {
		return ErrManagerClosed, ErrManagerClosed
	}

	if m.writer != nil {
		writerErr = m.writer.Ping()
	} else {
		writerErr = ErrWriterDisabled
	}

	if reader, _ := m.readerPool(); reader != nil {
		readerErr = reader.Ping()
	} else {
		readerErr = ErrReaderDisabled
	}

	return writerErr, readerErr
}

// ReaderStats returns the reader pool's sql.DBStats: connection counts, wait
// counts and wait durations, which show whether the pool is saturated. It
// returns the zero value when the manager has no reader pool.
func (m *Manager) ReaderStats() sql.DBStats {
	reader, _ := m.readerPool()
	if reader == nil {
		return sql.DBStats{}
	}
	return reader.Stats()
}

// WriterStats returns the writer pool's sql.DBStats. Its WaitCount and
// WaitDuration show when callers are blocked waiting for the single writer
// connection, either behind the worker or behind a direct Write. It returns
// the zero value when the manager has no writer.
func (m *Manager) WriterStats() sql.DBStats {
	if m.writer == nil {
		return sql.DBStats{}
	}
	return m.writer.Stats()
}

// ResetReaderPool opens a new reader pool with the same connector, swaps it
// in, then drains and closes the old one. Every connection in the new pool
// attaches the databases added with Attach since the old pool was opened.
//
// A read that has already started, such as rows being iterated, finishes
// before the old pool is closed. A read that fetched the old pool just before
// the swap may fail with a "database is closed" error from the driver. That
// read did no harm and can be retried.
func (m *Manager) ResetReaderPool() error {
	if _, _, err := m.checkReader(); err != nil {
		return err
	}
	if m.readerConnector == nil {
		return ErrReaderResetNotSupported
	}

	// Build the new pool and cache before touching the old ones, so a failure
	// here leaves the manager exactly as it was.
	newReader := sql.OpenDB(m.readerConnector)
	m.readerProfile.ApplyPool(newReader)

	if err := newReader.Ping(); err != nil {
		return errors.Join(fmt.Errorf("failed to verify new reader pool: %w", err), newReader.Close())
	}

	newCache, err := newStmtCache(m.events, m.options)
	if err != nil {
		return errors.Join(fmt.Errorf("failed to create reader statement cache: %w", err), newReader.Close())
	}

	// Swap under the lock, so a concurrent read always sees a matching pool
	// and cache. The closed flag is checked again under the same lock. Close
	// fetches the pair it will close under readerMu too. Without this second
	// check, a reset racing Close could install a new pool after Close had
	// already fetched the old one. Close would close only the old pool, and
	// the new one would leak for the life of the process. That interleaving
	// cannot be reproduced reliably in a test, so this ordering argument
	// stands in for one.
	m.readerMu.Lock()
	if m.closed.Load() {
		m.readerMu.Unlock()
		// newCache is nil when the statement cache is disabled. The swap
		// below and Close treat a nil cache the same way.
		if newCache != nil {
			newCache.Close()
		}
		return errors.Join(ErrManagerClosed, newReader.Close())
	}
	oldReader := m.reader
	oldCache := m.readStmtCache
	m.reader = newReader
	m.readStmtCache = newCache
	m.readerMu.Unlock()

	// Close the old pool first. sql.DB.Close waits for in-flight queries to
	// finish. Only then close the old cache, so no statement is closed while
	// a reader is still using it. The reset has already succeeded, so a
	// failure to close the old pool is logged rather than returned.
	if err := oldReader.Close(); err != nil {
		loggerOrDefault(m.options.Logger).Warn("qwr: failed to close old reader pool after reset", "error", err)
	}
	if oldCache != nil {
		oldCache.Close()
	}

	return nil
}

// SetSecureDelete turns the secure_delete PRAGMA on or off. The PRAGMA runs
// through the actor, so it takes effect after the writes already queued. It
// returns ErrManagerClosed after Close and ErrWriterDisabled when the manager
// has no writer.
func (m *Manager) SetSecureDelete(enabled bool) error {
	if err := m.checkWriter(); err != nil {
		return err
	}
	val := "OFF"
	if enabled {
		val = "ON"
	}
	sql := fmt.Sprintf("PRAGMA secure_delete = %s", val)

	ctx := m.resolveCtx(nil)
	j := &opJob{
		jobID:  nextJobID(),
		events: m.events,
		exec: func(e execEnv) error {
			if ctx != nil {
				_, err := e.db.ExecContext(ctx, sql)
				return err
			}
			_, err := e.db.Exec(sql)
			return err
		},
	}

	res, err := m.actor.submitWait(ctx, j, DispatchSync)
	if err != nil {
		return err
	}
	return res.err
}
