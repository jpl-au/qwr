package qwr

import (
	"fmt"
	"net/url"
	"strings"
)

// TxLockMode selects the locking behaviour SQLite applies when a write
// transaction begins. It maps to the modernc.org/sqlite _txlock DSN parameter.
type TxLockMode string

const (
	// TxLockDeferred takes no lock until the transaction's first read or
	// write. A transaction that reads and then writes can fail with
	// SQLITE_BUSY_SNAPSHOT once another connection has written in between,
	// and that failure bypasses the busy handler entirely.
	TxLockDeferred TxLockMode = "deferred"

	// TxLockImmediate takes the write lock at BEGIN, so a competing writer
	// waits on the busy handler instead of failing the transaction later.
	// This is qwr's default.
	TxLockImmediate TxLockMode = "immediate"

	// TxLockExclusive takes the write lock at BEGIN and, outside WAL mode,
	// also keeps other connections from reading for the transaction's
	// lifetime.
	TxLockExclusive TxLockMode = "exclusive"
)

// dsnParam is one resolved DSN query parameter, such as
// {"_txlock", "immediate"}. Keys without an underscore prefix (mode,
// immutable, vfs, ...) are SQLite's own URI parameters; the rest are the
// driver's.
type dsnParam struct {
	key   string
	value string
}

// defaultDSNParams are the driver parameters qwr sets on every connection
// string it builds, for the reader and the writer alike. Each is a deliberate
// departure from the driver's own default:
//
//   - _time_format=sqlite writes time values in a format SQLite's date
//     functions can read. The driver otherwise writes Go's String() format, so
//     date(col) returns null and a timestamp comparison against
//     CURRENT_TIMESTAMP compares two different formats of string.
//   - _dqs=false turns an unresolvable double-quoted identifier into a parse
//     error instead of silently re-reading it as a string literal, so a typo
//     surfaces rather than hides.
//   - _error_rc=true drops the mismatched errmsg that the legacy mode
//     concatenates onto a synthesised error (the reason an open failure can
//     report "out of memory" for SQLITE_CANTOPEN). It improves every error
//     string, and with it the string-matching fallback ClassifyError uses for
//     drivers that expose no error code.
//   - _txlock=immediate takes the write lock at BEGIN, so a read-then-write
//     transaction cannot fail with SQLITE_BUSY_SNAPSHOT after another process
//     has written. qwr already pins the writer to a single connection, so it
//     costs nothing in-process. Read transactions are unaffected: the driver
//     applies the mode only when the transaction is not read-only, and qwr's
//     only read-side BEGIN is read-only.
//
// A path that sets one of these keys in its own query string keeps its value;
// see resolveDSNParams.
var defaultDSNParams = []dsnParam{
	{"_time_format", "sqlite"},
	{"_dqs", "false"},
	{"_error_rc", "true"},
	{"_txlock", string(TxLockImmediate)},
}

// resolveDSNParams merges qwr's defaults with the parameters set on the
// builder and with the query string the database path already carries, in one
// fixed precedence:
//
//  1. defaultDSNParams are the base.
//  2. A builder method (TxLock, Immutable, VFS, Param) overrides a default.
//  3. A key the path's own query string already sets wins over a qwr default,
//     which is what makes the defaults configurable. Setting the same key both
//     in the path and on the builder is refused rather than silently resolved
//     one way or the other.
//
// Only a file: path can carry parameters at all: fileURI percent-encodes a
// plain path's '?' into the filename, so a plain path has no query string.
//
// A key counts as set by the path even when it carries no value: the driver
// reads "?_txlock" as an empty _txlock and applies no locking mode, so qwr
// steps back and emits neither. Emitting its own value alongside would not
// help, since the driver takes the first occurrence of a key.
func resolveDSNParams(path string, explicit []dsnParam) ([]dsnParam, error) {
	// SQLite's URI parser stops at the first '#', so a fragment truncates the
	// filename and hides every parameter appended after it: the file-selecting
	// keys (mode, vfs, immutable) would silently vanish while the driver, which
	// splits on '?' itself, still applied the rest. qwr cannot honour that, so
	// refuse it rather than open a different file than the caller named.
	if strings.HasPrefix(path, "file:") && strings.Contains(path, "#") {
		return nil, fmt.Errorf("%w: %q (percent-encode it as %%23 to use it in a filename)", ErrDSNPathFragment, path)
	}

	inPath, err := dsnPathKeys(path)
	if err != nil {
		return nil, err
	}

	explicitKeys := make(map[string]bool, len(explicit))
	for _, p := range explicit {
		if inPath[p.key] {
			return nil, fmt.Errorf("%w: %q", ErrDSNParamConflict, p.key)
		}
		explicitKeys[p.key] = true
	}

	resolved := make([]dsnParam, 0, len(defaultDSNParams)+len(explicit))
	for _, p := range defaultDSNParams {
		if explicitKeys[p.key] || inPath[p.key] {
			continue
		}
		resolved = append(resolved, p)
	}
	return append(resolved, explicit...), nil
}

// dsnPathKeys returns the set of query-string keys a file: URI path already
// carries. An unparsable query string is reported here rather than left to
// fail later inside the driver, which parses it the same way.
func dsnPathKeys(path string) (map[string]bool, error) {
	if !strings.HasPrefix(path, "file:") {
		return nil, nil
	}
	_, after, ok := strings.Cut(path, "?")
	if !ok {
		return nil, nil
	}
	values, err := url.ParseQuery(after)
	if err != nil {
		return nil, fmt.Errorf("database path %q has an unparsable query string: %w", path, err)
	}
	keys := make(map[string]bool, len(values))
	for key := range values {
		keys[key] = true
	}
	return keys, nil
}

// paramValue returns the value resolved for key, and whether it was set.
func paramValue(params []dsnParam, key string) (string, bool) {
	for _, p := range params {
		if p.key == key {
			return p.value, true
		}
	}
	return "", false
}
