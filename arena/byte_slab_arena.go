// Package arena provides zero-unsafe bump-allocated byte slab arenas and
// generational slice recyclers for pointer-free scratch storage.
package arena

import (
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// DefaultByteSlabMinBytes is the initial dynamic slab size for ByteSlabArena.
	DefaultByteSlabMinBytes = 4 << 10
	// DefaultByteSlabMaxBytes caps standard bump-allocated slabs so tail slack
	// stays bounded while avoiding per-cell allocations. Single allocations
	// larger than this receive exact-sized dedicated slices.
	DefaultByteSlabMaxBytes = 256 << 10
)

// byteSlabExtra holds cold oversized-slab state and optional off-heap slab
// leases (1:1 with ByteSlabArena.slabs; zero marks a heap-backed slab) so small
// arenas avoid pointer and lease overhead.
type byteSlabExtra struct {
	largeSlabs [][]byte
	leases     []memlife.SlabLease
	largeUsed  int
}

// ByteSlabArena is a zero-unsafe bump allocator backed by immutable slabs.
// Because previously filled slabs never reallocate or move as the arena grows,
// subslices returned for earlier cells or strings never pin abandoned
// pre-growth backing arrays on the Go heap.
//
// The zero value is ready to use. When EnableOffHeap is configured by a
// strictly scoped owner that calls Release, standard slabs matching the
// configured tier's slot size are leased from the supplied memlife.TieredSlab
// (with clean Go-heap fallback when exhausted or unavailable). Reset retains
// warmed slabs for zero-alloc reuse; Release returns every leased slot and
// drops all backing storage. Not safe for concurrent use.
type ByteSlabArena struct {
	slabs        [][]byte       // standard bump-allocated slabs (4 KiB -> 256 KiB cap, or single exact slab via ResetExact)
	extra        *byteSlabExtra // lazy oversized slabs + off-heap handles
	pool         *memlife.TieredSlab
	activeSlab   int // index into slabs for the current bump slab
	dataLen      int // exact total logical payload bytes written across all slabs
	dataCap      int // exact total byte capacity across slabs + extra.largeSlabs
	poolTier     int
	poolSlotSize int
}

// EnableOffHeap configures a strictly scoped ByteSlabArena to lease standard
// slabs of tier's slot size from pool instead of allocating them on the Go
// heap. Passing nil disables off-heap leasing. Callers must call Release when
// done so every leased slot is returned.
func (a *ByteSlabArena) EnableOffHeap(pool *memlife.TieredSlab, tier int) {
	if a == nil {
		return
	}
	if pool == nil {
		a.pool = nil
		a.poolTier = 0
		a.poolSlotSize = 0
		return
	}
	slotSize, _, _, ok := pool.TierStats(tier)
	if !ok || slotSize <= 0 {
		a.pool = nil
		a.poolTier = 0
		a.poolSlotSize = 0
		return
	}
	a.pool = pool
	a.poolTier = tier
	a.poolSlotSize = slotSize
}

// Len returns the total logical payload bytes written since construction or
// the last Reset.
func (a *ByteSlabArena) Len() int {
	if a == nil {
		return 0
	}
	return a.dataLen
}

// Cap returns the total byte capacity across standard and oversized slabs.
func (a *ByteSlabArena) Cap() int {
	if a == nil {
		return 0
	}
	return a.dataCap
}

// SlabCount returns the number of standard slabs currently retained.
func (a *ByteSlabArena) SlabCount() int {
	if a == nil {
		return 0
	}
	return len(a.slabs)
}

// LargeSlabCount returns the number of oversized slabs currently retained.
func (a *ByteSlabArena) LargeSlabCount() int {
	if a == nil || a.extra == nil {
		return 0
	}
	return len(a.extra.largeSlabs)
}

func (a *ByteSlabArena) ensureExtra() *byteSlabExtra {
	if a.extra == nil {
		a.extra = new(byteSlabExtra)
	}
	return a.extra
}

func (a *ByteSlabArena) releaseHandles() {
	if a == nil || a.extra == nil || len(a.extra.leases) == 0 {
		return
	}
	for i := range a.extra.leases {
		a.extra.leases[i].Release()
	}
	a.extra.leases = nil
}

// Reset rewinds the arena while retaining warmed slabs and off-heap leases for
// zero-allocation reuse.
func (a *ByteSlabArena) Reset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		a.slabs[i] = a.slabs[i][:0]
	}
	if a.extra != nil {
		for i := range a.extra.largeSlabs {
			a.extra.largeSlabs[i] = a.extra.largeSlabs[i][:0]
		}
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
}

// ScrubAndReset zeros every used byte in all slabs before resetting lengths to
// zero so retained slabs cannot keep stale data across reuse boundaries while
// preserving warmed capacity and leased off-heap handles.
func (a *ByteSlabArena) ScrubAndReset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		clear(a.slabs[i])
		a.slabs[i] = a.slabs[i][:0]
	}
	if a.extra != nil {
		for i := range a.extra.largeSlabs {
			clear(a.extra.largeSlabs[i])
			a.extra.largeSlabs[i] = a.extra.largeSlabs[i][:0]
		}
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
}

// Release returns every leased off-heap slot and drops all backing storage.
// It is idempotent, including across shallow value copies.
func (a *ByteSlabArena) Release() {
	if a == nil {
		return
	}
	a.releaseHandles()
	*a = ByteSlabArena{}
}

// ResetExact prepares a contiguous single-slab fast path when the caller knows
// the exact payload size upfront. When the first retained slab already fits
// need, zero allocations occur.
func (a *ByteSlabArena) ResetExact(need int) {
	a.Reset()
	if need <= 0 {
		return
	}
	if len(a.slabs) > 0 && cap(a.slabs[0]) >= need {
		if a.extra != nil && len(a.extra.leases) > 1 {
			for i := 1; i < len(a.extra.leases); i++ {
				a.extra.leases[i].Release()
			}
			a.extra.leases = a.extra.leases[:1]
		}
		if len(a.slabs) > 1 {
			a.slabs = a.slabs[:1]
			if a.extra != nil {
				a.extra.largeSlabs = nil
				a.extra.largeUsed = 0
			}
			a.dataCap = cap(a.slabs[0])
		}
		return
	}
	a.releaseHandles()
	a.slabs = [][]byte{make([]byte, 0, need)}
	if a.extra != nil {
		a.extra.largeSlabs = nil
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
	a.dataCap = need
}

// Alloc reserves need contiguous bytes from an immutable slab without ever
// reallocating or moving previously filled slabs. The returned slice has
// len == cap == need so callers cannot accidentally append into neighbor cells.
func (a *ByteSlabArena) Alloc(need int) []byte {
	if need <= 0 {
		return nil
	}
	if a.activeSlab < len(a.slabs) {
		slab := a.slabs[a.activeSlab]
		if cap(slab)-len(slab) >= need {
			start := len(slab)
			end := start + need
			a.slabs[a.activeSlab] = slab[:end]
			a.dataLen += need
			return slab[start:end:end]
		}
	}
	if need > DefaultByteSlabMaxBytes {
		return a.allocLargeSlab(need)
	}
	return a.allocSlow(need)
}

//go:noinline
func (a *ByteSlabArena) allocLargeSlab(need int) []byte {
	ex := a.ensureExtra()
	idx := ex.largeUsed
	// Reuse any warmed unused large slab that fits to avoid churning large
	// allocations when oversized cells arrive in a different order across runs.
	for i := idx; i < len(ex.largeSlabs); i++ {
		if cap(ex.largeSlabs[i]) >= need {
			if i != idx {
				ex.largeSlabs[idx], ex.largeSlabs[i] = ex.largeSlabs[i], ex.largeSlabs[idx]
			}
			slab := ex.largeSlabs[idx][:need]
			ex.largeSlabs[idx] = slab
			ex.largeUsed++
			a.dataLen += need
			return slab[:need:need]
		}
	}
	if idx < len(ex.largeSlabs) {
		oldCap := cap(ex.largeSlabs[idx])
		ex.largeSlabs[idx] = make([]byte, need)
		a.dataCap += need - oldCap
	} else {
		ex.largeSlabs = append(ex.largeSlabs, make([]byte, need))
		a.dataCap += need
	}
	ex.largeUsed++
	slab := ex.largeSlabs[idx]
	a.dataLen += need
	return slab[:need:need]
}

//go:noinline
func (a *ByteSlabArena) allocSlow(need int) []byte {
	// Reuse a warmed subsequent slab if one fits; swap with the earliest empty
	// slot at or after activeSlab so no warmed slab is orphaned behind activeSlab.
	for next := a.activeSlab + 1; next < len(a.slabs); next++ {
		slab := a.slabs[next]
		if cap(slab)-len(slab) >= need {
			target := next
			if len(a.slabs[a.activeSlab]) == 0 {
				target = a.activeSlab
				a.slabs[target], a.slabs[next] = a.slabs[next], a.slabs[target]
			} else if next > a.activeSlab+1 && len(a.slabs[a.activeSlab+1]) == 0 {
				target = a.activeSlab + 1
				a.slabs[target], a.slabs[next] = a.slabs[next], a.slabs[target]
			}
			if target != next && a.extra != nil && len(a.extra.leases) > max(target, next) {
				a.extra.leases[target], a.extra.leases[next] = a.extra.leases[next], a.extra.leases[target]
			}
			a.activeSlab = target
			slab = a.slabs[target]
			start := len(slab)
			end := start + need
			a.slabs[target] = slab[:end]
			a.dataLen += need
			return slab[start:end:end]
		}
	}

	slabSize := DefaultByteSlabMinBytes
	if len(a.slabs) > 0 {
		prevCap := cap(a.slabs[len(a.slabs)-1])
		if a.activeSlab < len(a.slabs) && cap(a.slabs[a.activeSlab]) > prevCap {
			prevCap = cap(a.slabs[a.activeSlab])
		}
		if prevCap >= DefaultByteSlabMaxBytes {
			slabSize = DefaultByteSlabMaxBytes
		} else if prevCap*2 > slabSize {
			slabSize = prevCap * 2
		}
	}
	if slabSize > DefaultByteSlabMaxBytes {
		slabSize = DefaultByteSlabMaxBytes
	}
	if slabSize < need {
		slabSize = need
	}
	var (
		slab  []byte
		lease memlife.SlabLease
	)
	if a.pool != nil && slabSize == a.poolSlotSize && slabSize >= need {
		if l, ok := a.pool.AcquireTier(a.poolTier, a.poolSlotSize); ok {
			buf := l.Bytes()
			slab = buf[:need:a.poolSlotSize]
			lease = l
		}
	}
	if slab == nil {
		slab = make([]byte, need, slabSize)
	}
	a.activeSlab = len(a.slabs)
	a.slabs = append(a.slabs, slab)
	if lease.IsOffHeap() {
		ex := a.ensureExtra()
		for len(ex.leases) < a.activeSlab {
			ex.leases = append(ex.leases, memlife.SlabLease{})
		}
		ex.leases = append(ex.leases, lease)
	} else if a.extra != nil && len(a.extra.leases) > 0 {
		a.extra.leases = append(a.extra.leases, memlife.SlabLease{})
	}
	a.dataCap += slabSize
	a.dataLen += need
	return slab[:need:need]
}

// AppendBytes copies src into an immutable arena subslice and returns it.
func (a *ByteSlabArena) AppendBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := a.Alloc(len(src))
	copy(dst, src)
	return dst
}

// AppendString copies s into an immutable arena slab and returns a string view
// aliasing those bytes without an extra heap allocation.
func (a *ByteSlabArena) AppendString(s string) string {
	if len(s) == 0 {
		return ""
	}
	dst := a.Alloc(len(s))
	copy(dst, s)
	return byteview.String(dst)
}
