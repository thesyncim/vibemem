package memlife

// InlineLeaseGroupCap is the number of leases stored inline inside a
// LeaseGroup before spilling to a heap-allocated overflow slice.
const InlineLeaseGroupCap = 8

// LeaseGroup is a value-typed owner for a batch of SlabLeases released
// together in LIFO order via ReleaseAll.
//
// Up to InlineLeaseGroupCap (8) leases are stored inline so typical query
// lifetimes incur zero slice heap allocations. Safe to embed directly in
// query result or scratch structs. Do not copy a non-empty LeaseGroup. Not
// safe for concurrent use.
type LeaseGroup struct {
	inline   [InlineLeaseGroupCap]SlabLease
	nInline  int
	overflow []SlabLease
}

// Add transfers ownership of l to g. Empty zero leases are ignored so they do
// not consume inline capacity.
func (g *LeaseGroup) Add(l SlabLease) {
	if !l.Valid() {
		return
	}
	if g.nInline < len(g.inline) {
		g.inline[g.nInline] = l
		g.nInline++
		return
	}
	g.overflow = append(g.overflow, l)
}

// AcquireBytes acquires n bytes from slab, transfers ownership to g, and
// returns both the lease (for inspection such as IsOffHeap/IsSpill; do not
// release it separately) and its clipped []byte view.
func (g *LeaseGroup) AcquireBytes(slab *TieredSlab, n int) (SlabLease, []byte) {
	if g == nil {
		panic("memlife: nil LeaseGroup")
	}
	l := slab.Acquire(n)
	g.Add(l)
	return l, l.Bytes()
}

// GroupAcquireTyped acquires count elements of T from slab, transfers
// ownership to g, and returns the clipped []T view (len == cap == count).
//
// Warm calls with <= InlineLeaseGroupCap leases hitting slab tiers or pooled
// spills perform 0 B/op, 0 allocs/op.
func GroupAcquireTyped[T Scalar](g *LeaseGroup, slab *TieredSlab, count int) []T {
	if g == nil {
		panic("memlife: nil LeaseGroup")
	}
	tl, view := AcquireTyped[T](slab, count)
	g.Add(tl.lease)
	return view
}

// Len returns the number of leases currently owned by g.
func (g *LeaseGroup) Len() int {
	if g == nil {
		return 0
	}
	return g.nInline + len(g.overflow)
}

// ReleaseAll releases all owned leases in LIFO order, clears all stored
// references, and leaves g empty and reusable with zero allocations. Calling
// ReleaseAll on an empty or nil LeaseGroup is a safe no-op.
func (g *LeaseGroup) ReleaseAll() {
	if g == nil {
		return
	}
	for i := len(g.overflow) - 1; i >= 0; i-- {
		g.overflow[i].Release()
	}
	if len(g.overflow) > 0 {
		clear(g.overflow)
		g.overflow = g.overflow[:0]
	}
	for i := g.nInline - 1; i >= 0; i-- {
		g.inline[i].Release()
	}
	g.nInline = 0
}
