// Package vibemem provides a pure-Go, zero-unsafe, zero-CGO off-heap memory
// allocator suite: a jemalloc-style sharded Allocator with segregated size
// classes and OS RSS reclamation, fixed-slot Slab and TieredSlab allocators,
// an off-heap growable ByteVec, and a hardware MMU mprotect(PROT_NONE)
// guard-page sanitizer enabled with -tags memguard.
package vibemem

import "errors"

var (
	// ErrClosed is returned when operating on a closed Allocator or Slab.
	ErrClosed = errors.New("vibemem: allocator or slab closed")
	// ErrDoubleFree is returned when freeing an already-freed, zero, or invalid handle.
	ErrDoubleFree = errors.New("vibemem: double free")
	// ErrInvalidSize is returned for non-positive, overflowing, or out-of-range sizes.
	ErrInvalidSize = errors.New("vibemem: invalid allocation size")
	// ErrLeakDetected is returned by Close when live allocations remain unfreed.
	ErrLeakDetected = errors.New("vibemem: leaked allocations on close")
	// ErrCanaryCorrupt is returned by Free when a redzone canary byte was overwritten.
	ErrCanaryCorrupt = errors.New("vibemem: redzone canary corrupted")
	// ErrStaleHandle is returned when an allocation handle no longer matches live state.
	ErrStaleHandle = errors.New("vibemem: stale allocation handle")
)
