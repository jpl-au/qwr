package profile

import "time"

// ReadLight targets low-memory environments or applications with infrequent
// reads. 5 connections and a 30MB cache keep the footprint small at the
// cost of reduced concurrency under load.
func ReadLight() *Profile {
	return New().
		WithMaxOpenConns(5).
		WithMaxIdleConns(2).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-30720). // 30MB
		WithPageSize(4096).
		WithMMapSize(134217728). // 128MB
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumIncremental).
		WithRecursiveTriggers(true)
}

// ReadBalanced is the recommended default for most applications. 10
// connections with a 75MB cache handles moderate concurrency without
// excessive memory use.
func ReadBalanced() *Profile {
	return New().
		WithMaxOpenConns(10).
		WithMaxIdleConns(5).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-76800). // 75MB
		WithPageSize(4096).
		WithMMapSize(268435456). // 256MB
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumIncremental).
		WithRecursiveTriggers(true)
}

// ReadHeavy targets high-concurrency workloads where many goroutines
// read simultaneously. 25 connections and a 150MB cache reduce contention
// at the cost of higher memory use. Only worthwhile when read concurrency
// is the bottleneck.
func ReadHeavy() *Profile {
	return New().
		WithMaxOpenConns(25).
		WithMaxIdleConns(12).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-153600). // 150MB
		WithPageSize(4096).
		WithMMapSize(536870912). // 512MB
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumIncremental).
		WithRecursiveTriggers(true)
}

// ReadOnly targets databases that qwr does not own: another application's
// file, a snapshot, or anything opened for inspection rather than for
// managing. Unlike the other read profiles it sets no page_size, no
// auto_vacuum and no journal_mode, so [Profile.InitStatements] is empty and
// opening the database writes nothing to it.
//
// Pair it with a read-only DSN and no writer:
//
//	manager, err := qwr.New("file:/path/to/foreign.db?mode=ro").
//	    EnableWriter(false).
//	    Reader(profile.ReadOnly()).
//	    Open()
//
// The query_only pragma is set as a second line of defence, so a stray write
// fails on the connection rather than reaching the file.
func ReadOnly() *Profile {
	return New().
		WithMaxOpenConns(4).
		WithMaxIdleConns(2).
		WithConnMaxLifetime(time.Hour).
		WithCacheSize(-30720). // 30MB
		WithMMapSize(134217728).
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithQueryOnly(true)
}

// WriteLight targets low-memory environments or applications with
// infrequent writes. Uses 4096 page size and incremental auto-vacuum,
// trading write throughput for a smaller on-disk footprint.
func WriteLight() *Profile {
	return New().
		WithMaxOpenConns(1). // SQLite single writer constraint
		WithMaxIdleConns(1).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-51200). // 50MB
		WithPageSize(4096).
		WithMMapSize(134217728). // 128MB
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumIncremental).
		WithRecursiveTriggers(true)
}

// WriteBalanced is the recommended default for most applications. Uses
// 8192 page size for better write throughput and disables auto-vacuum
// to avoid write amplification. The larger page size is the primary
// performance differentiator over WriteLight.
func WriteBalanced() *Profile {
	return New().
		WithMaxOpenConns(1). // SQLite single writer constraint
		WithMaxIdleConns(1).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-102400). // 100MB
		WithPageSize(8192).
		WithMMapSize(268435456). // 256MB
		WithBusyTimeout(5000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumNone).
		WithRecursiveTriggers(true)
}

// WriteHeavy targets high-volume write workloads. Uses the same 8192
// page size as Balanced but doubles the cache and mmap sizes, and
// increases busy_timeout. The extra memory helps when the working set
// exceeds Balanced's cache - otherwise performance is identical.
func WriteHeavy() *Profile {
	return New().
		WithMaxOpenConns(1). // SQLite single writer constraint
		WithMaxIdleConns(1).
		WithConnMaxLifetime(time.Hour).
		WithJournalMode(JournalWal).
		WithSynchronous(SyncNormal).
		WithForeignKeys(true).
		WithCacheSize(-204800). // 200MB
		WithPageSize(8192).
		WithMMapSize(536870912). // 512MB
		WithBusyTimeout(10000).
		WithTempStore(TempStoreMemory).
		WithAutoVacuum(AutoVacuumNone).
		WithRecursiveTriggers(true)
}

// Attached creates a profile for an attached database. Only PRAGMA settings
// are meaningful for attached databases - connection pool parameters
// (MaxOpenConns, MaxIdleConns, ConnMaxLifetime) are ignored because attached
// databases share the main connection pool.
func Attached() *Profile {
	return New()
}
