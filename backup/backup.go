// Package backup defines backup methods for SQLite databases.
package backup

// Method defines the backup method to use.
type Method int

const (
	// Default uses the SQLite backup API if available, otherwise falls back to Vacuum.
	Default Method = iota

	// API uses SQLite's online backup API (sqlite3_backup_*).
	// Less locking - only locks while reading pages, not for entire operation.
	// Better for large databases with concurrent access.
	API

	// Vacuum uses SQLite's VACUUM INTO command.
	// Creates an optimised, defragmented copy.
	// Holds locks for the entire operation but produces a smaller file.
	Vacuum
)

// String returns the name of the backup method.
func (m Method) String() string {
	switch m {
	case Default:
		return "default"
	case API:
		return "api"
	case Vacuum:
		return "vacuum"
	default:
		return "unknown"
	}
}

// Valid reports whether m is a recognised backup method.
func (m Method) Valid() bool {
	switch m {
	case Default, API, Vacuum:
		return true
	}
	return false
}
