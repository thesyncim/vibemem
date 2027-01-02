package memlife

import (
	"cmp"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibekit/bufpoison"
)

const (
	// DefaultMinSpillPoolBytes is the minimum oversized spill size retained
	// in TieredSlab's warm idle spill pool (1 MiB). Smaller spills unmap
	// immediately on Release so LiveBytes returns to baseline without waiting
	// for Close.
	DefaultMinSpillPoolBytes = 1 << 20
	// DefaultMaxSpillPoolSingleBytes caps any single pooled spill mapping
	// (256 MiB). Larger spills are mapped and unmapped directly.
	DefaultMaxSpillPoolSingleBytes = 256 << 20
	// DefaultMaxSpillIdleBytes caps total idle spill bytes retained inside a
	// single TieredSlab (512 MiB).
	DefaultMaxSpillIdleBytes = 512 << 20
	// DefaultMaxSpillIdleEntries caps the number of idle spill mappings
	// retained inside a single TieredSlab.
	DefaultMaxSpillIdleEntries = 16
)

// SlabTier configures a fixed-size OffHeapSlab tier inside a TieredSlab.
type SlabTier struct {
	Size     int
	Capacity int
}

type slabTierEntry struct {
	slotSize int
	slab     *OffHeapSlab
}

type spillSlot struct {
	raw     []byte
	trackID uint64
}

type spillPool struct {
	mu        sync.Mutex
	entries   [DefaultMaxSpillIdleEntries]spillSlot
	count     int
	idleBytes int64
	hits      uint64
	misses    uint64
	evictions uint64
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
	parent  *TieredSlab
	buf     []byte
	raw     []byte // full page-rounded mapping when kind == leaseKindSpill
	handle  SlabHandle
	trackID uint64
	tier    int
	kind    uint8
}

// Bytes returns the clipped buffer view for this lease, or nil after Release.
func (l SlabLease) Bytes() []byte {
	return l.buf
}

// Valid reports whether this lease currently owns a live buffer.
func (l SlabLease) Valid() bool {
	return l.kind != leaseKindNone
}

// IsOffHeap reports whether this lease is backed by an OffHeapSlab slot or an
// anonymous mmap spill region rather than a Go-heap fallback or empty lease.
func (l SlabLease) IsOffHeap() bool {
	return l.kind == leaseKindSlab || l.kind == leaseKindSpill
}

// IsSpill reports whether this lease is backed by an oversized spill mapping.
func (l SlabLease) IsSpill() bool {
	return l.kind == leaseKindSpill
}

// Release returns the underlying buffer to its owning tier, returns a large
// spill mapping to TieredSlab's bounded idle pool (or unmaps it), or
// uncharges a Go-heap fallback. Calling Release more than once on the same
// SlabLease is a safe no-op.
func (l *SlabLease) Release() {
	switch l.kind {
	case leaseKindNone:
		return
	case leaseKindSlab:
		if l.parent != nil && l.tier >= 0 && l.tier < len(l.parent.tiers) {
			_ = l.parent.tiers[l.tier].slab.Free(l.handle)
		}
	case leaseKindSpill:
		if l.parent != nil && cap(l.raw) > 0 {
			l.parent.releaseSpill(l.raw, l.trackID)
		}
	case leaseKindHeap:
		if l.parent != nil && cap(l.buf) > 0 {
			bufpoison.Fill(l.buf)
			RecordFree(l.parent.tag, l.trackID, uint64(cap(l.buf)))
		}
	}
	*l = SlabLease{}
}

// TieredSlab manages sorted size-classed OffHeapSlab tiers with a bounded
// anonymous mmap spill pool for oversized analytical vectors (1 MiB..256 MiB
// reused at 0 Go heap allocs/op warm) and a safe Go-heap fallback when slabs
// or mmap are exhausted or unavailable.
//
// All active slabs, spills, and heap fallbacks are charged to tag via memlife
// counters.
type TieredSlab struct {
	tag    Tag
	tiers  []slabTierEntry
	spills spillPool
	closed atomic.Bool
}

// NewTieredSlab allocates the configured size-classed off-heap slabs charged
// to tag. Tiers may be passed in any order and are sorted by Size ascending.
// When threadSafe is true, slab operations are safe for concurrent use.
func NewTieredSlab(tag Tag, tiers []SlabTier, threadSafe bool) (*TieredSlab, error) {
	if !validTag(tag) {
		return nil, ErrInvalidSize
	}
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
		slab, err := NewOffHeapSlab(tag, cfg.Size, cfg.Capacity, threadSafe)
		if err != nil {
			closeCreated()
			return nil, err
		}
		entries = append(entries, slabTierEntry{
			slotSize: slab.SlotSize(),
			slab:     slab,
		})
	}
	return &TieredSlab{
		tag:   tag,
		tiers: entries,
	}, nil
}

// Tag returns the memlife Tag charged for all allocations made by s.
func (s *TieredSlab) Tag() Tag {
	if s == nil {
		return NumTags
	}
	return s.tag
}

// TierCount returns the number of configured OffHeapSlab tiers.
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

// SpillStats returns the current idle spill entry count, total idle spill
// bytes, and cumulative hit, miss, and eviction counters for oversized spills.
func (s *TieredSlab) SpillStats() (idleCount int, idleBytes uint64, hits, misses, evictions uint64) {
	if s == nil {
		return 0, 0, 0, 0, 0
	}
	s.spills.mu.Lock()
	idleCount = s.spills.count
	idleBytes = uint64(max(s.spills.idleBytes, 0))
	hits = s.spills.hits
	misses = s.spills.misses
	evictions = s.spills.evictions
	s.spills.mu.Unlock()
	return idleCount, idleBytes, hits, misses, evictions
}

// Acquire returns a SlabLease whose clipped slice has length size.
//
// Allocation order:
//  1. Smallest configured OffHeapSlab tier with slotSize >= size (0 allocs).
//  2. Larger OffHeapSlab tier if the exact-fit tier is exhausted (0 allocs).
//  3. Bounded anonymous mmap spill pool for oversized requests (1 MiB..256 MiB
//     retained warm at 0 Go heap allocs/op; smaller or >256 MiB spills map and
//     unmap directly).
//  4. Tracked Go-heap fallback if slabs or mmap are exhausted or unavailable.
//
// Requests with size <= 0 return an empty zero-allocation SlabLease.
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
		if !matched {
			if raw, trackID, ok := s.acquireSpill(size); ok {
				return SlabLease{
					parent:  s,
					buf:     raw[:size:size],
					raw:     raw,
					trackID: trackID,
					kind:    leaseKindSpill,
				}
			}
		}
	}
	buf := make([]byte, size)
	trackID := RecordAlloc(s.tag, uint64(cap(buf)))
	return SlabLease{
		parent:  s,
		buf:     buf[:size:size],
		trackID: trackID,
		kind:    leaseKindHeap,
	}
}

func (s *TieredSlab) acquireSpill(size int) ([]byte, uint64, bool) {
	rounded, err := roundUpPageSize(size)
	if err != nil || rounded == 0 {
		return nil, 0, false
	}
	poolable := rounded >= DefaultMinSpillPoolBytes && rounded <= DefaultMaxSpillPoolSingleBytes
	if poolable {
		maxFit := math.MaxInt
		if rounded <= math.MaxInt/2 {
			maxFit = rounded * 2
		}
		s.spills.mu.Lock()
		bestIdx := -1
		bestCap := math.MaxInt
		for i := range s.spills.count {
			c := cap(s.spills.entries[i].raw)
			if c == rounded {
				bestIdx = i
				break
			}
			if c > rounded && c <= maxFit && c < bestCap {
				bestIdx = i
				bestCap = c
			}
		}
		if bestIdx >= 0 {
			slot := s.spills.entries[bestIdx]
			last := s.spills.count - 1
			s.spills.entries[bestIdx] = s.spills.entries[last]
			s.spills.entries[last] = spillSlot{}
			s.spills.count = last
			s.spills.idleBytes -= int64(cap(slot.raw))
			s.spills.hits++
			s.spills.mu.Unlock()
			return slot.raw, slot.trackID, true
		}
		s.spills.misses++
		s.spills.mu.Unlock()
	}

	raw, err := mmapAlloc(s.tag, rounded)
	if err != nil || cap(raw) == 0 {
		return nil, 0, false
	}
	var trackID uint64
	if DebugTrackingEnabled() {
		trackID = TrackDebugAlloc(s.tag, uint64(cap(raw)))
	}
	return raw, trackID, true
}

func (s *TieredSlab) releaseSpill(raw []byte, trackID uint64) {
	c := cap(raw)
	poolable := c >= DefaultMinSpillPoolBytes && c <= DefaultMaxSpillPoolSingleBytes && !s.closed.Load()
	if poolable {
		bufpoison.Fill(raw)
		var evicted [DefaultMaxSpillIdleEntries]spillSlot
		nEvicted := 0

		s.spills.mu.Lock()
		if !s.closed.Load() {
			for s.spills.count > 0 &&
				(s.spills.count >= DefaultMaxSpillIdleEntries ||
					s.spills.idleBytes+int64(c) > DefaultMaxSpillIdleBytes) {
				evicted[nEvicted] = s.spills.entries[0]
				nEvicted++
				copy(s.spills.entries[:], s.spills.entries[1:s.spills.count])
				s.spills.count--
				s.spills.entries[s.spills.count] = spillSlot{}
				s.spills.idleBytes -= int64(cap(evicted[nEvicted-1].raw))
				s.spills.evictions++
			}
			s.spills.entries[s.spills.count] = spillSlot{raw: raw, trackID: trackID}
			s.spills.count++
			s.spills.idleBytes += int64(c)
			s.spills.mu.Unlock()

			for i := range nEvicted {
				slot := evicted[i]
				if err := mmapRelease(s.tag, slot.raw); err == nil {
					if slot.trackID != 0 {
						TrackDebugFree(s.tag, slot.trackID)
					}
				} else {
					s.requeueSpill(slot)
				}
			}
			return
		}
		s.spills.mu.Unlock()
	}

	if err := mmapRelease(s.tag, raw); err == nil && trackID != 0 {
		TrackDebugFree(s.tag, trackID)
	}
}

func (s *TieredSlab) requeueSpill(slot spillSlot) {
	s.spills.mu.Lock()
	if s.spills.count < DefaultMaxSpillIdleEntries {
		s.spills.entries[s.spills.count] = slot
		s.spills.count++
		s.spills.idleBytes += int64(cap(slot.raw))
	}
	s.spills.mu.Unlock()
}

// PurgeSpill unmaps all idle spill mappings currently retained in s and
// returns the first unmap error encountered, retaining any failed entries for
// retry.
func (s *TieredSlab) PurgeSpill() error {
	if s == nil {
		return nil
	}
	var drained [DefaultMaxSpillIdleEntries]spillSlot
	s.spills.mu.Lock()
	n := s.spills.count
	copy(drained[:n], s.spills.entries[:n])
	clear(s.spills.entries[:n])
	s.spills.count = 0
	s.spills.idleBytes = 0
	s.spills.mu.Unlock()

	var firstErr error
	for i := range n {
		slot := drained[i]
		if err := mmapRelease(s.tag, slot.raw); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			s.requeueSpill(slot)
			continue
		}
		if slot.trackID != 0 {
			TrackDebugFree(s.tag, slot.trackID)
		}
	}
	return firstErr
}

// AcquireTier attempts to reserve a slot strictly from tier index tier without
// overflowing to larger tiers, spilling to mmap, or allocating on the Go heap.
// Returns a zero SlabLease and false if the slab is closed, tier is out of
// range, size <= 0 or exceeds the tier's slot size, or the tier is exhausted.
// Warm calls perform zero heap allocations.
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

// Close unmaps all idle spill mappings and closes all underlying OffHeapSlab
// tiers. Idempotent; returns the first error encountered.
func (s *TieredSlab) Close() error {
	if s == nil {
		return nil
	}
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	var firstErr error
	if err := s.PurgeSpill(); err != nil && firstErr == nil {
		firstErr = err
	}
	for i := range s.tiers {
		if err := s.tiers[i].slab.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
