package qwr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/jpl-au/qwr/backup"
	"modernc.org/sqlite"
)

// backupConn is the driver connection interface exposing modernc.org/sqlite's
// online backup API.
type backupConn interface {
	NewBackup(string) (*sqlite.Backup, error)
}

// BackupOp is the fluent builder for a database backup.
//
//	err     := db.Backup(dest, backup.API).Write()  // direct, blocks
//	id, err := db.Backup(dest, backup.API).Async()  // queued, fire-and-forget
//	err     := db.Backup(dest, backup.Vacuum).WithContext(ctx).Write()
//
// Available methods:
//   - backup.Default: backup API if available, falling back to VACUUM INTO
//   - backup.API: SQLite's online backup API (less locking)
//   - backup.Vacuum: VACUUM INTO (creates an optimised copy)
//
// The destination must not already exist, except as an empty file (for
// example one pre-created to check permissions).
type BackupOp struct {
	manager *Manager
	dest    string
	method  backup.Method
	ctx     context.Context
}

// Backup builds a backup of the database to the destination path. Run it with a
// terminal verb: Write (direct), Async (queued fire-and-forget), or Submit
// (queued with an AsyncResult handle).
func (m *Manager) Backup(dest string, method backup.Method) *BackupOp {
	return &BackupOp{manager: m, dest: dest, method: method}
}

// WithContext supplies a per-call context. On cancellation the API backup's
// Step loop stops between steps and VACUUM INTO is interrupted; any partial
// destination file is cleaned up so a retry is not blocked.
func (b *BackupOp) WithContext(ctx context.Context) *BackupOp {
	b.ctx = ctx
	return b
}

// Write runs the backup directly, blocking until it completes. For backup.API
// it prefers a reader-pool connection (falling back to the writer); for
// backup.Vacuum it prefers the writer pool, falling back to the reader when
// the writer is disabled: VACUUM INTO only needs read access to the source
// database, so a reader-only manager can still take backups.
func (b *BackupOp) Write() error {
	m := b.manager
	if m.closed.Load() {
		return ErrManagerClosed
	}
	if err := m.validateDest(b.dest); err != nil {
		return err
	}

	apiDB := m.backupDB()
	if apiDB == nil {
		return ErrWriterDisabled
	}
	vacuumDB := m.writer
	if vacuumDB == nil {
		vacuumDB = apiDB
	}

	return b.dispatch(b.effectiveCtx(), apiDB, vacuumDB)
}

// Async queues the backup through the actor and returns its job ID. It runs on
// the writer-pool connection the actor holds; for backup.API this trades the
// reader-pool optimisation for ordering against other writes.
func (b *BackupOp) Async() (JobID, error) {
	m := b.manager
	if err := m.checkWriter(); err != nil {
		return "", err
	}
	if err := m.validateDest(b.dest); err != nil {
		return "", err
	}

	ctx := b.effectiveCtx()
	return m.actor.submit(ctx, b.job(ctx), DispatchAsync)
}

// Submit queues the backup through the actor and returns a handle to observe
// its outcome. Like Async it runs on the writer connection.
func (b *BackupOp) Submit() *AsyncResult[*OpResult] {
	m := b.manager
	if err := m.checkWriter(); err != nil {
		return newAsyncResult[*OpResult](resolvedResult(jobResult{err: err}))
	}
	if err := m.validateDest(b.dest); err != nil {
		return newAsyncResult[*OpResult](resolvedResult(jobResult{err: err}))
	}

	ctx := b.effectiveCtx()
	// Operations carry no statements to replay, so a submit-step failure lives
	// on the handle alone; the handle is the only consumer of an op's outcome.
	sink, _ := m.actor.submitHandle(ctx, b.job(ctx), DispatchAsync)
	return newAsyncResult[*OpResult](sink)
}

// job builds the actor op job for the queued backup paths. It runs on the
// writer connection the actor holds (e.db for both API and VACUUM INTO).
func (b *BackupOp) job(ctx context.Context) *opJob {
	return &opJob{
		jobID:  nextJobID(),
		events: b.manager.events,
		exec: func(e execEnv) error {
			return b.dispatch(ctx, e.db, e.db)
		},
	}
}

// dispatch runs the configured method, using apiDB for the online backup API
// and vacuumDB for VACUUM INTO. On failure any partial destination file the
// backup wrote is cleaned up, so a retry is not blocked by
// ErrBackupDestinationExists.
func (b *BackupOp) dispatch(ctx context.Context, apiDB, vacuumDB *sql.DB) error {
	// Re-validate at run time: submit-time validation may be stale by the time
	// a queued backup executes (another process, or an earlier queued backup to
	// the same path, may own the destination by now). Failing here, before the
	// backup writes anything, means the cleanup below can never touch a file
	// this backup did not write.
	info, statErr := os.Stat(b.dest)
	if statErr == nil && info.Size() > 0 {
		return fmt.Errorf("%w: %s", ErrBackupDestinationExists, b.dest)
	}
	preExisting := statErr == nil

	err := b.run(ctx, apiDB, vacuumDB)
	if err != nil {
		b.cleanupPartialDest(preExisting)
	}
	return err
}

// cleanupPartialDest restores the destination after a failed backup: a file
// the backup created is removed, and a pre-existing (empty, per validateDest)
// file is truncated back to empty rather than deleted.
func (b *BackupOp) cleanupPartialDest(preExisting bool) {
	if preExisting {
		if err := os.Truncate(b.dest, 0); err != nil && !os.IsNotExist(err) {
			loggerOrDefault(b.manager.options.Logger).Debug("qwr: failed to truncate partial backup destination", "dest", b.dest, "error", err)
		}
		return
	}
	if err := os.Remove(b.dest); err != nil && !os.IsNotExist(err) {
		loggerOrDefault(b.manager.options.Logger).Debug("qwr: failed to remove partial backup destination", "dest", b.dest, "error", err)
	}
}

// run executes the configured backup method.
func (b *BackupOp) run(ctx context.Context, apiDB, vacuumDB *sql.DB) error {
	switch b.method {
	case backup.API:
		return b.manager.backupAPI(ctx, b.dest, apiDB)
	case backup.Vacuum:
		return b.manager.backupVacuum(ctx, b.dest, vacuumDB)
	case backup.Default:
		err := b.manager.backupAPI(ctx, b.dest, apiDB)
		if errors.Is(err, ErrBackupDriverUnsupported) {
			b.manager.events.emit(Event{Type: EventBackupFallback, BackupDest: b.dest})
			return b.manager.backupVacuum(ctx, b.dest, vacuumDB)
		}
		return err
	default:
		return fmt.Errorf("%w: %d", ErrBackupInvalidMethod, b.method)
	}
}

// effectiveCtx resolves the backup context. A non-nil result makes the backup
// cancellable but imposes no deadline of its own, for the same reason a
// maintenance operation does not: how long a backup takes is a property of the
// database, not of the caller's request.
func (b *BackupOp) effectiveCtx() context.Context {
	return b.manager.resolveCtx(b.ctx)
}

// validateDest checks if the backup destination is valid.
func (m *Manager) validateDest(dest string) error {
	if info, err := os.Stat(dest); err == nil {
		if info.Size() > 0 {
			return fmt.Errorf("%w: %s", ErrBackupDestinationExists, dest)
		}
	}
	return nil
}

// backupDB returns the database connection to use for an API backup.
// Prefers the reader (less contention), falls back to the writer.
func (m *Manager) backupDB() *sql.DB {
	if reader, _ := m.readerPool(); reader != nil {
		return reader
	}
	return m.writer
}

// backupAPI performs a backup using SQLite's online backup API. The Step loop
// checks ctx between steps so a cancelled backup stops promptly.
func (m *Manager) backupAPI(ctx context.Context, dest string, db *sql.DB) error {
	// pagesPerStep is how many source pages one Step call copies before the
	// loop re-checks ctx. Stepping in bounded chunks is what makes a running
	// backup cancellable at all: Step(-1) would copy every remaining page in
	// a single uninterruptible call. 1024 pages is 4-8MB at qwr's profile
	// page sizes, so the check runs every few milliseconds without
	// measurable Step overhead.
	const pagesPerStep = 1024

	if ctx == nil {
		ctx = context.Background()
	}

	m.events.emit(Event{Type: EventBackupStarted, BackupMethod: "api", BackupDest: dest})

	conn, err := db.Conn(ctx)
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrBackupConnection, err)
		m.events.emit(Event{Type: EventBackupFailed, BackupMethod: "api", BackupDest: dest, Err: err})
		return err
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil {
			loggerOrDefault(m.options.Logger).Warn("qwr: failed to close backup connection", "error", closeErr)
		}
	}()

	err = conn.Raw(func(dc any) error {
		bc, ok := dc.(backupConn)
		if !ok {
			return ErrBackupDriverUnsupported
		}

		bck, err := bc.NewBackup(dest)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBackupInit, err)
		}

		for more := true; more; {
			if err := ctx.Err(); err != nil {
				// Finish is where SQLite reports a failed finalisation; on an
				// error exit the log line is the only trace of a destination
				// left inconsistent.
				if ferr := bck.Finish(); ferr != nil {
					loggerOrDefault(m.options.Logger).Warn("qwr: backup finish failed after cancellation", "dest", dest, "error", ferr)
				}
				return err
			}
			more, err = bck.Step(pagesPerStep)
			if err != nil {
				if ferr := bck.Finish(); ferr != nil {
					loggerOrDefault(m.options.Logger).Warn("qwr: backup finish failed after step error", "dest", dest, "error", ferr)
				}
				return fmt.Errorf("%w: %w", ErrBackupStep, err)
			}
		}

		return bck.Finish()
	})

	if err != nil {
		if !errors.Is(err, ErrBackupDriverUnsupported) {
			m.events.emit(Event{Type: EventBackupFailed, BackupMethod: "api", BackupDest: dest, Err: err})
		}
		return err
	}

	m.events.emit(Event{Type: EventBackupCompleted, BackupMethod: "api", BackupDest: dest})
	return nil
}

// backupVacuum performs a backup using SQLite's VACUUM INTO command.
func (m *Manager) backupVacuum(ctx context.Context, dest string, db *sql.DB) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.events.emit(Event{Type: EventBackupStarted, BackupMethod: "vacuum", BackupDest: dest})

	// SQLite has no parameter binding for VACUUM INTO, so escape single quotes
	// by doubling them to stop a quote in the path breaking out of the string
	// literal.
	escaped := strings.ReplaceAll(dest, "'", "''")
	_, err := db.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s'", escaped))
	if err != nil {
		m.events.emit(Event{Type: EventBackupFailed, BackupMethod: "vacuum", BackupDest: dest, Err: err})
		return fmt.Errorf("%w: %w", ErrBackupFailed, err)
	}

	m.events.emit(Event{Type: EventBackupCompleted, BackupMethod: "vacuum", BackupDest: dest})
	return nil
}
