package memlife

import (
	"math"
	"unsafe"
)

// Scalar constrains element types that can be safely viewed as typed slices
// over aligned byte slabs without GC pointers.
type Scalar interface {
	~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 | ~int64 | ~uint64 | ~float32 | ~float64
}

// TypedLease owns a SlabLease projected as a clipped []T view.
// All unsafe.Slice usage is encapsulated inside this file so callers remain
// free of unsafe imports. Release is idempotent.
type TypedLease[T Scalar] struct {
	lease SlabLease
	view  []T
}

// Slice returns the typed slice view for this lease, or nil after Release.
func (l TypedLease[T]) Slice() []T {
	return l.view
}

// Len returns the number of elements in the typed slice view, or 0 after Release.
func (l TypedLease[T]) Len() int {
	return len(l.view)
}

// Valid reports whether this lease currently owns an active SlabLease.
func (l TypedLease[T]) Valid() bool {
	return l.lease.Valid()
}

// IsOffHeap reports whether the underlying lease is backed by an OffHeapSlab
// slot or an anonymous mmap spill mapping.
func (l TypedLease[T]) IsOffHeap() bool {
	return l.lease.IsOffHeap()
}

// IsSpill reports whether the underlying lease is backed by an oversized spill
// mapping.
func (l TypedLease[T]) IsSpill() bool {
	return l.lease.IsSpill()
}

// Release poisons (under -race / -tags bufpoison) and releases the underlying
// SlabLease, clearing the typed slice view. Calling Release more than once on
// the same TypedLease is a safe no-op.
func (l *TypedLease[T]) Release() {
	l.lease.Release()
	l.view = nil
}

func typedByteLen[T Scalar](count int) int {
	if count < 0 {
		panic("memlife: negative typed lease count")
	}
	if count == 0 {
		return 0
	}
	var zero T
	elemSize := int(unsafe.Sizeof(zero))
	if count > math.MaxInt/elemSize {
		panic("memlife: typed lease size overflow")
	}
	return count * elemSize
}

func bytesAsTyped[T Scalar](buf []byte, count int) []T {
	byteLen := typedByteLen[T](count)
	if count == 0 {
		return nil
	}
	if len(buf) < byteLen {
		panic("memlife: slab lease smaller than typed slice")
	}
	var zero T
	align := unsafe.Alignof(zero)
	ptr := unsafe.Pointer(unsafe.SliceData(buf))
	if uintptr(ptr)%align != 0 {
		panic("memlife: slab lease misaligned for typed slice")
	}
	return unsafe.Slice((*T)(ptr), count)
}

// LeaseAsTyped wraps lease as a TypedLease[T] viewing its first count elements.
// Ownership transfers to the returned TypedLease[T] on success; callers must
// release only the returned TypedLease[T] and must not also release lease.
//
// Panics if count is negative, count*sizeof(T) overflows int, len(lease.Bytes())
// is smaller than count*sizeof(T), or the base address is not aligned for T.
// On panic, lease is not released.
func LeaseAsTyped[T Scalar](lease SlabLease, count int) (TypedLease[T], []T) {
	view := bytesAsTyped[T](lease.Bytes(), count)
	return TypedLease[T]{
		lease: lease,
		view:  view,
	}, view
}

// AcquireTyped acquires count elements of T from slab and returns both the
// owning TypedLease[T] and its clipped []T view (len == cap == count).
//
// Reused slab slots and pooled spill mappings may contain prior data (or
// 0xDB poison bytes in -race / -tags bufpoison builds). Returns a zero
// TypedLease[T] and nil when slab is nil or count is 0.
// Panics if count is negative or count*sizeof(T) overflows int.
//
// Warm slab-tier and pooled-spill paths perform 0 B/op, 0 allocs/op.
func AcquireTyped[T Scalar](slab *TieredSlab, count int) (TypedLease[T], []T) {
	byteLen := typedByteLen[T](count)
	if slab == nil || count == 0 {
		return TypedLease[T]{}, nil
	}
	lease := slab.Acquire(byteLen)
	var zero T
	align := unsafe.Alignof(zero)
	buf := lease.Bytes()
	if len(buf) < byteLen {
		lease.Release()
		panic("memlife: slab lease smaller than typed slice")
	}
	ptr := unsafe.Pointer(unsafe.SliceData(buf))
	if uintptr(ptr)%align != 0 {
		lease.Release()
		panic("memlife: slab lease misaligned for typed slice")
	}
	view := unsafe.Slice((*T)(ptr), count)
	return TypedLease[T]{
		lease: lease,
		view:  view,
	}, view
}
