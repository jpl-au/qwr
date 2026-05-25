package qwr

import (
	"crypto/rand"
	"fmt"
	"path/filepath"
	"testing"
)

// newTestMgr creates an in-memory manager for testing.
// Uses a unique shared in-memory database so reader and writer see the same data
// without interfering with other concurrent tests.
// Caller is responsible for closing the returned manager.
func newTestMgr(t *testing.T, opts Options) *Manager {
	t.Helper()

	mgr, err := New(testDSN(t), opts).Open()
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	return mgr
}

// testDSN returns a unique shared in-memory DSN so each test's reader and
// writer see the same data without interfering with other concurrent tests.
// rand.Text() provides a secure, random string (available from Go 1.24).
func testDSN(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("file:test_%s?mode=memory&cache=shared", rand.Text())
}

// setupTable creates a simple test table.
func setupTable(t *testing.T, mgr *Manager) {
	t.Helper()

	_, err := mgr.Query(
		"CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)",
	).Execute()
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}
}

// dbBackend describes a storage backend tests run against.
type dbBackend struct {
	name string
	dsn  func(t *testing.T) string
}

// backends returns the storage backends used by backend-agnostic tests:
// in-memory (fast, isolated) and file-backed (exercises the real disk path,
// the DSN/connector, and WAL behaviour).
func backends() []dbBackend {
	return []dbBackend{
		{"memory", func(t *testing.T) string {
			return fmt.Sprintf("file:test_%s?mode=memory&cache=shared", rand.Text())
		}},
		{"file", func(t *testing.T) string {
			return filepath.Join(t.TempDir(), "test.db")
		}},
	}
}

// eachBackend runs fn as a subtest against each storage backend.
func eachBackend(t *testing.T, fn func(t *testing.T, dsn string)) {
	t.Helper()
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			fn(t, be.dsn(t))
		})
	}
}
