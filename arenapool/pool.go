// Package arenapool manages reusable anonymous mmap arenas with exact-size
// pooling, resident-only page scrubbing via mincore, MADV_DONTNEED reclamation,
// and memlife accounting.
//
// On common Unix platforms, allocations in [MinPooledSize, MaxPooledSingleSize]
// are reused across Allocate/Release cycles without triggering repeated OS
// zero-fill soft page faults; Release zeroes only OS pages already resident in
// RAM via mincore so virgin tail pages stay untouched and prior contents never
// leak. On non-Unix platforms, Allocate falls back to pointer-free Go-heap
// byte slices.
package arenapool

import "github.com/thesyncim/vibemem/memlife"

const (
	// DefaultMinPooledSize keeps small mappings on the direct mmap/munmap path
	// while pooling larger arenas starting at 3 MiB.
	DefaultMinPooledSize = 3 << 20
	// DefaultMaxPooledSingleSize caps any single pooled arena at 128 MiB.
	DefaultMaxPooledSingleSize = 128 << 20
	// DefaultMaxPooledBytes caps total idle mapped bytes retained in the pool.
	DefaultMaxPooledBytes = 256 << 20
	// DefaultMaxPooledEntries caps the number of idle arenas retained.
	DefaultMaxPooledEntries = 8
)

// Options configures a Pool. Zero values select the corresponding defaults.
type Options struct {
	MinPooledSize       int
	MaxPooledSingleSize int
	MaxPooledBytes      int64
	MaxPooledEntries    int
	// Tag selects the memlife.Tag charged for live mmap bytes. Zero selects
	// memlife.TagStoreIOArena.
	Tag memlife.Tag
}

func (o Options) normalized() Options {
	if o.MinPooledSize <= 0 {
		o.MinPooledSize = DefaultMinPooledSize
	}
	if o.MaxPooledSingleSize <= 0 {
		o.MaxPooledSingleSize = DefaultMaxPooledSingleSize
	}
	if o.MaxPooledSingleSize < o.MinPooledSize {
		o.MaxPooledSingleSize = o.MinPooledSize
	}
	if o.MaxPooledBytes <= 0 {
		o.MaxPooledBytes = DefaultMaxPooledBytes
	}
	if o.MaxPooledEntries <= 0 {
		o.MaxPooledEntries = DefaultMaxPooledEntries
	}
	if o.Tag == 0 {
		o.Tag = memlife.TagStoreIOArena
	}
	return o
}

// PoolStats reports a point-in-time snapshot of a Pool's idle set and lifetime
// exact-size hit/miss counters.
type PoolStats struct {
	Count     int
	IdleBytes uint64
	Hits      uint64
	Misses    uint64
}

// Default is the process-wide arena pool backed by memlife.TagStoreIOArena.
var Default = NewPool(Options{})

// MappedBytes returns the live bytes of anonymous arena memory currently
// mapped outside the Go heap under memlife.TagStoreIOArena. It is a single
// atomic load and is zero on heap-fallback platforms.
func MappedBytes() uint64 {
	return memlife.LiveBytes(memlife.TagStoreIOArena)
}

// Allocate returns an anonymous read/write mapping of size bytes from Default.
func Allocate(size int) ([]byte, error) { return Default.Allocate(size) }

// Release returns a mapping obtained from Default to the bounded idle pool
// after clearing only resident OS pages, or unmaps it directly if ineligible.
func Release(arena []byte) error { return Default.Release(arena) }

// ReleaseDirectUnmap immediately unmaps a mapping obtained from Default
// without clearing resident pages or returning it to the idle pool.
func ReleaseDirectUnmap(arena []byte) error { return Default.ReleaseDirectUnmap(arena) }

// Reclaim advises the OS kernel to discard physical backing pages for region.
func Reclaim(region []byte) { reclaimRegion(region) }

// Drain unmaps every idle pooled arena in Default. On error it retains any
// un-unmapped arenas in the pool and returns the first error encountered.
func Drain() error { return Default.Drain() }

// Stats returns a snapshot of Default's idle count, bytes, hits, and misses.
func Stats() PoolStats { return Default.Stats() }
