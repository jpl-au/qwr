// manager_conn.go owns the database connections themselves: the reader and
// writer pools, their statement caches, runtime attachment, and the PRAGMAs
// that must be ordered against in-flight writes. Nothing here decides what work
// runs, only what it runs against.

package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jpl-au/qwr/profile"
)

// ResetCaches clears all cached prepared statements, freeing memory.
// The cache remains usable - new statements will be prepared on demand.
func (m *Manager) ResetCaches() {
	if _, cache := m.readerPool(); cache != nil {
		cache.Clear()
	}
	if m.writeStmtCache != nil {
		m.writeStmtCache.Clear()
	}
}

// Attach attaches a database at runtime. The ATTACH statement runs immediately
// on the writer connection. The reader connector is updated so new reader
// connections get the attachment automatically as the pool recycles them.
// Call ResetReaderPool to force immediate reader access to the attached database.
//
// An optional profile configures per-schema PRAGMAs for the attached database.
// Only PRAGMA settings are used - pool parameters are ignored.
//
// Not supported for managers created with NewSQL.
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

	// Check for duplicate alias across existing attachments. SQLite schema
	// names are case-insensitive, so compare case-folded, matching the
	// builder's Open-time check.
	for _, existing := range m.attachments {
		if strings.EqualFold(existing.alias, alias) {
			return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
		}
	}
	if m.readerConnector != nil && m.readerConnector.hasAlias(alias) {
		return fmt.Errorf("%w: %q", ErrAttachDuplicateAlias, alias)
	}

	// Run ATTACH + PRAGMAs on the writer using a single raw connection.
	// This prevents the write worker from interleaving between the ATTACH
	// and its per-schema PRAGMAs.
	if m.writer != nil {
		if err := m.attachOnWriter(att); err != nil {
			return err
		}
	}

	// Update connectors so new connections get the attachment
	if m.readerConnector != nil {
		m.readerConnector.addAttachment(att)
	}
	if m.writerConnector != nil {
		m.writerConnector.addAttachment(att)
	}

	// Store for close-time checkpoint
	m.attachments = append(m.attachments, att)
	return nil
}

// attachOnWriter runs ATTACH + per-schema PRAGMAs through the actor so the
// runtime attachment is ordered against in-flight writes. The
// job pins a single writer connection for the duration so the worker cannot
// interleave between the ATTACH and its per-schema PRAGMAs.
func (m *Manager) attachOnWriter(att attachment) error {
	// Attach takes the context path when the manager opted into contexts, so a
	// wedged ATTACH can be interrupted. The *sql.Conn API requires a context
	// either way, so the bare path normalises to Background rather than
	// branching on nil: its Done channel is nil, which makes it exactly as
	// uncancellable as passing no context at all.
	//
	// The context governs execution only, never the wait below. Attach is the
	// one shape whose outcome the manager records: abandoning the wait while the
	// job runs on would let the ATTACH commit on the pooled writer connection
	// while m.attachments never learns of it, which is precisely the phantom
	// attachment the rollback further down exists to prevent. Waiting on the
	// job's own resolution instead means a cancellation surfaces as a failed
	// driver call and the caller always learns the true outcome.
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
			defer conn.Close()

			if _, err := conn.ExecContext(ctx, att.attachSQL, att.path); err != nil {
				return fmt.Errorf("failed to attach %q on writer: %w", att.alias, err)
			}

			for _, stmt := range att.schemaStatements {
				if _, err := conn.ExecContext(ctx, stmt); err != nil {
					// Roll back the ATTACH to avoid a phantom attachment. The
					// rollback keeps its own background context: a cancellation
					// is one of the ways the PRAGMA above fails, and a DETACH
					// issued on the dead context would fail too, leaving exactly
					// the phantom attachment this is here to prevent. A failed
					// DETACH leaves the schema attached on the single writer
					// connection while m.attachments never records it, so this
					// log line is the only trace.
					if _, derr := conn.ExecContext(context.Background(), fmt.Sprintf("DETACH DATABASE %s", att.alias)); derr != nil {
						slog.Warn("qwr: failed to detach after pragma failure; the writer connection may keep a phantom attachment",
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

// readerPool returns the current reader pool and its statement cache as a
// consistent pair. ResetReaderPool can swap both at runtime, so callers must
// fetch them together under readerMu rather than reading the fields directly.
func (m *Manager) readerPool() (*sql.DB, *stmtCache) {
	m.readerMu.RLock()
	defer m.readerMu.RUnlock()
	return m.reader, m.readStmtCache
}

// Ping reports whether each pool can produce a working connection right now,
// returning one error per pool because the writer and reader are independent and
// callers often treat them differently (a down writer is usually critical, a down
// reader only degraded). Each error is the driver's *sql.DB.Ping result.
//
// readerErr is ErrNoReaderConfigured when no reader pool exists. Both errors are
// ErrManagerClosed once the manager is closed. Ping checks reachability only;
// for pool saturation use ReaderStats / WriterStats.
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
		readerErr = ErrNoReaderConfigured
	}

	return writerErr, readerErr
}

// ReaderStats returns the reader pool's sql.DBStats (connection counts, wait
// counts and durations) for saturation monitoring. It returns the zero value
// when no reader pool is configured.
func (m *Manager) ReaderStats() sql.DBStats {
	reader, _ := m.readerPool()
	if reader == nil {
		return sql.DBStats{}
	}
	return reader.Stats()
}

// WriterStats returns the writer pool's sql.DBStats. WaitCount and WaitDuration
// reveal when callers are blocked at the writer pool behind the worker or an
// in-flight Write(). It returns the zero value when the writer is disabled.
func (m *Manager) WriterStats() sql.DBStats {
	if m.writer == nil {
		return sql.DBStats{}
	}
	return m.writer.Stats()
}

// ResetReaderPool creates a new reader pool using the same connector,
// then drains and closes the old one. New connections will include any
// attachments added via Manager.Attach since the pool was last created.
//
// In-flight queries that have already started (rows being iterated) will
// complete before the old resources are released. However, a read that
// grabs the old pool pointer just before the swap may see a transient
// "database is closed" error. This is benign and safe to retry.
func (m *Manager) ResetReaderPool() error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	reader, _ := m.readerPool()
	if reader == nil {
		return ErrReaderDisabled
	}
	if m.readerConnector == nil {
		return errors.New("reader pool reset requires a qwr-managed connector (not available with NewSQL)")
	}

	// Build new resources before touching the old ones. This ensures we
	// don't leave the manager in a broken state if creation fails.
	newReader := sql.OpenDB(m.readerConnector)
	m.readerProfile.ApplyPool(newReader)

	if err := newReader.Ping(); err != nil {
		return errors.Join(fmt.Errorf("failed to verify new reader pool: %w", err), newReader.Close())
	}

	newCache, err := newStmtCache(m.events, m.options)
	if err != nil {
		return errors.Join(fmt.Errorf("failed to create reader statement cache: %w", err), newReader.Close())
	}

	// Swap under the lock so concurrent reads observe a consistent pair. The
	// closed flag is re-checked under the same lock: Close fetches the pair it
	// will tear down under readerMu too, so without this check a reset racing
	// Close could install a fresh pool after Close had already fetched (and
	// would only ever close) the old one, leaking the new pool for the process
	// lifetime. That interleaving cannot be produced deterministically in a
	// test, so this ordering argument is the proof.
	m.readerMu.Lock()
	if m.closed.Load() {
		m.readerMu.Unlock()
		// newCache is nil when the statement cache is disabled, exactly as
		// the swap below and Close treat it.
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

	// Close the old pool first - sql.DB.Close() waits for in-flight
	// queries to finish. Only then close the cache, so no statements
	// are pulled out from under active readers. The reset has already
	// succeeded, so a close failure here is logged rather than returned.
	if err := oldReader.Close(); err != nil {
		slog.Warn("failed to close old reader pool after reset", "error", err)
	}
	if oldCache != nil {
		oldCache.Close()
	}

	return nil
}

// SetSecureDelete enables or disables secure_delete. It runs through the actor
// so it is ordered against in-flight writes.
func (m *Manager) SetSecureDelete(enabled bool) error {
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if m.writer == nil || m.actor == nil {
		return ErrWriterDisabled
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
