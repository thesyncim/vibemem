package vibemem

import (
	"cmp"
	"slices"
	"sync/atomic"
)

// SlabTier configures a fixed-size Slab tier inside a TieredSlab.
type SlabTier struct {
	Size     int
	Capacity int
}

type slabTierEntry struct {
	slotSize int
	slab     *Slab
}

const (
	leaseKindNone uint8 = iota
	leaseKindSlab
	leaseKindSpill
	leaseKindHeap
)

// SlabLease owns a single borrowed buffer from a TieredSlab.
// It is a value type so steady-state slab acquire/release performs zero heap
// allocations. Release is idempotent.
type SlabLease struct {
	parent *TieredSlab
	buf    []byte
	raw    []byte // full mmap mapping when kind == leaseKindSpill
	handle SlabHandle
	tier   int
	kind   uint8
}

// Bytes returns the clipped buffer view for this lease, or nil after Release.
func (l SlabLease) Bytes() []byte {
	return l.buf
}

// IsOffHeap reports whether this lease is backed by a Slab slot or an anonymous
// mmap spill mapping rather than a Go-heap fallback or empty lease.
func (l SlabLease) IsOffHeap() bool {
	return l.kind == leaseKindSlab || l.kind == leaseKindSpill
}

// IsSpill reports whether this lease is backed by an anonymous mmap spill mapping.
func (l SlabLease) IsSpill() bool {
	return l.kind == leaseKindSpill
}

// Release returns the underlying buffer to its owning tier or unmaps a spill
// mapping. Calling Release more than once on the same SlabLease is a safe no-op.
func (l *SlabLease) Release() {
	switch l.kind {
	case leaseKindNone:
		return
	case leaseKindSlab:
		if l.parent != nil && l.tier >= 0 && l.tier < len(l.parent.tiers) {
			_ = l.parent.tiers[l.tier].slab.Free(l.handle)
		}
	case leaseKindSpill:
		if cap(l.raw) > 0 {
			_ = mmapRelease(l.raw)
			l.parent.spillBytes.Add(-int64(cap(l.raw)))
			l.parent.spillCount.Add(-1)
		}
	case leaseKindHeap:
		if l.parent != nil {
			l.parent.heapFallbacks.Add(-1)
		}
	}
	*l = SlabLease{}
}

// TieredSlab manages sorted size-classed Slab tiers with automatic anonymous
// mmap spill for oversized requests and a safe Go-heap fallback when slabs or
// mmap are exhausted or closed.
type TieredSlab struct {
	tiers         []slabTierEntry
	closed        atomic.Bool
	spillCount    atomic.Int64
	spillBytes    atomic.Int64
	heapFallbacks atomic.Int64
}

// NewTieredSlab allocates the configured size-classed off-heap slabs.
// Tiers may be passed in any order and are sorted by Size ascending.
// When threadSafe is true, slab operations are safe for concurrent use.
func NewTieredSlab(tiers []SlabTier, threadSafe bool) (*TieredSlab, error) {
	sorted := make([]SlabTier, len(tiers))
	copy(sorted, tiers)
	slices.SortFunc(sorted, func(a, b SlabTier) int {
		return cmp.Compare(a.Size, b.Size)
	})

	entries := make([]slabTierEntry, 0, len(sorted))
	closeCreated := func() {
		for _, e := range entries {
			_ = e.slab.Close()
		}
	}
	for _, cfg := range sorted {
		if cfg.Size <= 0 || cfg.Capacity <= 0 {
			closeCreated()
			return nil, ErrInvalidSize
		}
		slab, err := NewSlab(cfg.Size, cfg.Capacity, threadSafe)
		if err != nil {
			closeCreated()
			return nil, err
		}
		entries = append(entries, slabTierEntry{
			slotSize: slab.SlotSize(),
			slab:     slab,
		})
	}
	return &TieredSlab{tiers: entries}, nil
}

// TierCount returns the number of configured Slab tiers.
func (s *TieredSlab) TierCount() int {
	if s == nil {
		return 0
	}
	return len(s.tiers)
}

// TierStats returns the aligned slot size, total slot capacity, and currently
// leased slot count for tier index i.
func (s *TieredSlab) TierStats(i int) (slotSize, capacity, live int, ok bool) {
	if s == nil || i < 0 || i >= len(s.tiers) {
		return 0, 0, 0, false
	}
	slab := s.tiers[i].slab
	return slab.SlotSize(), slab.Capacity(), slab.LiveSlots(), true
}

// SpillStats returns the count and total mapped bytes of active mmap spill allocations.
func (s *TieredSlab) SpillStats() (count, bytes uint64) {
	if s == nil {
		return 0, 0
	}
	return uint64(max(s.spillCount.Load(), 0)), uint64(max(s.spillBytes.Load(), 0))
}

// Acquire returns a SlabLease whose clipped slice has length size.
//
// Allocation order:
//  1. Smallest configured Slab tier with slotSize >= size (0 allocs).
//  2. Larger Slab tier if the exact-fit tier is exhausted (0 allocs).
//  3. Anonymous mmap spill for oversized requests.
//  4. Go-heap fallback if slabs or mmap are exhausted or closed.
func (s *TieredSlab) Acquire(size int) SlabLease {
	if s == nil || size <= 0 {
		return SlabLease{}
	}
	if !s.closed.Load() {
		matched := false
		for i := range s.tiers {
			if size <= s.tiers[i].slotSize {
				matched = true
				if h, slot, ok := s.tiers[i].slab.Alloc(); ok {
					return SlabLease{
						parent: s,
						buf:    slot[:size:size],
						handle: h,
						tier:   i,
						kind:   leaseKindSlab,
					}
				}
			}
		}
		if !matched && outsideHeap {
			if raw, err := mmapAlloc(size); err == nil {
				s.spillCount.Add(1)
				s.spillBytes.Add(int64(cap(raw)))
				return SlabLease{
					parent: s,
					buf:    raw[:size:size],
					raw:    raw,
					kind:   leaseKindSpill,
				}
			}
		}
	}
	buf := make([]byte, size)
	s.heapFallbacks.Add(1)
	return SlabLease{
		parent: s,
		buf:    buf[:size:size],
		kind:   leaseKindHeap,
	}
}

// AcquireTier attempts to reserve a slot strictly from tier index tier without
// overflowing to larger tiers, spilling to mmap, or allocating on the Go heap.
func (s *TieredSlab) AcquireTier(tier, size int) (SlabLease, bool) {
	if s == nil || size <= 0 || tier < 0 || tier >= len(s.tiers) || s.closed.Load() {
		return SlabLease{}, false
	}
	entry := s.tiers[tier]
	if size > entry.slotSize {
		return SlabLease{}, false
	}
	h, slot, ok := entry.slab.Alloc()
	if !ok {
		return SlabLease{}, false
	}
	return SlabLease{
		parent: s,
		buf:    slot[:size:size],
		handle: h,
		tier:   tier,
		kind:   leaseKindSlab,
	}, true
}

// Close closes all underlying Slab tiers. Idempotent; returns the first error encountered.
func (s *TieredSlab) Close() error {
	if s == nil {
		return nil
	}
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	var firstErr error
	for i := range s.tiers {
		if err := s.tiers[i].slab.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
