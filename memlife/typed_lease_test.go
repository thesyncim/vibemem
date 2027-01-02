package memlife

import (
	"math"
	"sync"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibekit/bufpoison"
)

func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("%s did not panic", name)
		}
	}()
	fn()
}

func checkScalarRoundTrip[T Scalar](t *testing.T, ts *TieredSlab, count int, makeVal func(int) T) {
	t.Helper()
	tl, s := AcquireTyped[T](ts, count)
	if !tl.Valid() || tl.Len() != count || len(s) != count || cap(s) != count {
		t.Fatalf("unexpected shape: valid=%v tl.Len=%d len=%d cap=%d want=%d", tl.Valid(), tl.Len(), len(s), cap(s), count)
	}
	for i := range count {
		s[i] = makeVal(i)
	}
	view := tl.Slice()
	for i := range count {
		if view[i] != makeVal(i) {
			t.Fatalf("mismatch at %d: got %v want %v", i, view[i], makeVal(i))
		}
	}
	tl.Release()
	tl.Release()
	if tl.Valid() || tl.Len() != 0 || tl.Slice() != nil {
		t.Fatalf("post-Release state not cleared: valid=%v len=%d slice=%v", tl.Valid(), tl.Len(), tl.Slice())
	}
}

func TestTypedLeaseAllScalars(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 1024, Capacity: 4},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagQueryScratch)
	}()

	type namedU64 uint64
	checkScalarRoundTrip(t, ts, 32, func(i int) int8 { return int8(i - 10) })
	checkScalarRoundTrip(t, ts, 32, func(i int) uint8 { return uint8(i * 3) })
	checkScalarRoundTrip(t, ts, 32, func(i int) int16 { return int16(i * 17) })
	checkScalarRoundTrip(t, ts, 32, func(i int) uint16 { return uint16(i * 23) })
	checkScalarRoundTrip(t, ts, 32, func(i int) int32 { return int32(i * 1001) })
	checkScalarRoundTrip(t, ts, 32, func(i int) uint32 { return uint32(i * 2003) })
	checkScalarRoundTrip(t, ts, 32, func(i int) int64 { return int64(i) * -100003 })
	checkScalarRoundTrip(t, ts, 32, func(i int) uint64 { return uint64(i) * 1000003 })
	checkScalarRoundTrip(t, ts, 32, func(i int) float32 { return float32(i) + 0.25 })
	checkScalarRoundTrip(t, ts, 32, func(i int) float64 { return float64(i) + 0.125 })
	checkScalarRoundTrip(t, ts, 32, func(i int) namedU64 { return namedU64(i + 77) })
}

func TestTypedLeaseEdgeCasesAndPanics(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 128, Capacity: 2},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		got := TagSnapshot(TagQueryScratch)
		if got.LiveBytes != 0 || got.LiveAllocs != 0 || got.UseAfterClose != 0 || len(Leaks(0, TagQueryScratch)) != 0 {
			t.Errorf("unexpected lifecycle state after Close: %+v leaks=%+v", got, Leaks(0, TagQueryScratch))
		}
	}()

	// Zero count & nil slab.
	z1, zs1 := AcquireTyped[int64](ts, 0)
	if z1.Valid() || z1.Len() != 0 || zs1 != nil {
		t.Fatalf("AcquireTyped(0) unexpected state: valid=%v len=%d", z1.Valid(), z1.Len())
	}
	z1.Release()

	z2, zs2 := AcquireTyped[int64](nil, 16)
	if z2.Valid() || z2.Len() != 0 || zs2 != nil {
		t.Fatalf("AcquireTyped(nil, 16) unexpected state: valid=%v len=%d", z2.Valid(), z2.Len())
	}

	// LeaseAsTyped with count==0 still owns and releases the underlying lease.
	raw := ts.Acquire(64)
	tlZero, sZero := LeaseAsTyped[uint64](raw, 0)
	if !tlZero.Valid() || tlZero.Len() != 0 || sZero != nil {
		t.Fatalf("LeaseAsTyped(live, 0) unexpected state: valid=%v len=%d", tlZero.Valid(), tlZero.Len())
	}
	if _, _, live, _ := ts.TierStats(0); live != 1 {
		t.Fatalf("live slots = %d, want 1", live)
	}
	tlZero.Release()
	if _, _, live, _ := ts.TierStats(0); live != 0 {
		t.Fatalf("live slots after Release = %d, want 0", live)
	}

	// Negative and overflow panics.
	mustPanic(t, "negative AcquireTyped", func() { _, _ = AcquireTyped[int64](ts, -1) })
	mustPanic(t, "overflow AcquireTyped int64", func() { _, _ = AcquireTyped[int64](ts, math.MaxInt/8+1) })
	mustPanic(t, "overflow AcquireTyped int32", func() { _, _ = AcquireTyped[int32](ts, math.MaxInt/4+1) })
	mustPanic(t, "overflow AcquireTyped int16", func() { _, _ = AcquireTyped[int16](ts, math.MaxInt/2+1) })

	// Short buffer panic (caller keeps ownership of lShort and releases it).
	lShort := ts.Acquire(12)
	mustPanic(t, "short LeaseAsTyped", func() { _, _ = LeaseAsTyped[int64](lShort, 2) })
	lShort.Release()

	// Misaligned buffer panic.
	aligned := make([]byte, 32)
	if uintptr(unsafe.Pointer(&aligned[1]))%unsafe.Alignof(int64(0)) == 0 {
		t.Fatal("expected offset 1 to be misaligned for int64")
	}
	mustPanic(t, "misaligned LeaseAsTyped", func() {
		_, _ = LeaseAsTyped[int64](SlabLease{buf: aligned[1:], kind: leaseKindHeap}, 2)
	})

	// Double-free on a copied TypedLease backed by OffHeapSlab records DoubleFrees.
	tl1, _ := AcquireTyped[int64](ts, 8)
	tlCopy := tl1
	tl1.Release()
	tlCopy.Release()
	if got := TagSnapshot(TagQueryScratch).DoubleFrees; got != 1 {
		t.Fatalf("DoubleFrees = %d, want 1", got)
	}
}

func TestTypedLeasePoisonOnRelease(t *testing.T) {
	Reset()
	defer Reset()

	ts, err := NewTieredSlab(TagStorageSlab, []SlabTier{
		{Size: 128, Capacity: 1},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagStorageSlab)
	}()

	checkPoison := func(name string, saved []uint64) {
		t.Helper()
		const poisonU64 uint64 = 0xDBDBDBDBDBDBDBDB
		if bufpoison.Enabled {
			for i, v := range saved {
				if v != poisonU64 {
					t.Fatalf("%s: saved[%d] = %#x, want poison %#x", name, i, v, poisonU64)
				}
			}
		} else if saved[0] != 0x1122334455667788 {
			t.Fatalf("%s: non-poison build mutated saved[0] = %#x", name, saved[0])
		}
	}

	// 1. Slab tier lease.
	tlSlab, sSlab := AcquireTyped[uint64](ts, 8)
	if !tlSlab.IsOffHeap() || tlSlab.IsSpill() {
		t.Fatalf("expected slab lease, got offheap=%v spill=%v", tlSlab.IsOffHeap(), tlSlab.IsSpill())
	}
	// Hold the single slot so next acquire triggers Go-heap fallback.
	for i := range sSlab {
		sSlab[i] = 0x1122334455667788
	}

	// 2. Go-heap fallback lease.
	tlHeap, sHeap := AcquireTyped[uint64](ts, 8)
	if tlHeap.IsOffHeap() || tlHeap.IsSpill() {
		t.Fatalf("expected heap fallback, got offheap=%v spill=%v", tlHeap.IsOffHeap(), tlHeap.IsSpill())
	}
	for i := range sHeap {
		sHeap[i] = 0x1122334455667788
	}

	// 3. Pooled large spill lease (1 MiB).
	tlSpill, sSpill := AcquireTyped[uint64](ts, (1<<20)/8)
	if !tlSpill.IsOffHeap() || !tlSpill.IsSpill() {
		t.Fatalf("expected spill lease, got offheap=%v spill=%v", tlSpill.IsOffHeap(), tlSpill.IsSpill())
	}
	sSpill[0] = 0x1122334455667788
	sSpill[len(sSpill)-1] = 0x1122334455667788

	tlSlab.Release()
	tlHeap.Release()
	tlSpill.Release()

	checkPoison("slab", sSlab)
	checkPoison("heap", sHeap)
	checkPoison("spill", sSpill[:1])
	if bufpoison.Enabled && sSpill[len(sSpill)-1] != 0xDBDBDBDBDBDBDBDB {
		t.Fatalf("spill tail not poisoned: %#x", sSpill[len(sSpill)-1])
	}
}

func TestLeaseGroupLifecycleLIFOAndReuse(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 64, Capacity: 20},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagQueryScratch)
	}()

	var g LeaseGroup
	// Nil group helpers.
	var nilG *LeaseGroup
	if nilG.Len() != 0 {
		t.Fatalf("nilG.Len() = %d, want 0", nilG.Len())
	}
	nilG.ReleaseAll()
	mustPanic(t, "nil AcquireBytes", func() { _, _ = nilG.AcquireBytes(ts, 8) })
	mustPanic(t, "nil GroupAcquireTyped", func() { _ = GroupAcquireTyped[int64](nilG, ts, 1) })

	// Empty leases must be ignored and not consume inline slots.
	g.Add(SlabLease{})
	if l0, b0 := g.AcquireBytes(ts, 0); l0.Valid() || b0 != nil {
		t.Fatalf("AcquireBytes(0) returned valid=%v len=%d", l0.Valid(), len(b0))
	}
	if s0 := GroupAcquireTyped[int64](&g, ts, 0); s0 != nil {
		t.Fatalf("GroupAcquireTyped(0) returned non-nil slice")
	}
	if g.Len() != 0 {
		t.Fatalf("empty leases consumed slots: Len=%d", g.Len())
	}

	// Acquire 12 leases (8 inline + 4 overflow) and record their slot indices.
	slotOrder := make([]uint32, 12)
	for i := range 12 {
		if i%2 == 0 {
			l, b := g.AcquireBytes(ts, 32)
			b[0] = byte(i)
			slotOrder[i] = uint32(l.handle)
		} else {
			s := GroupAcquireTyped[int64](&g, ts, 4)
			s[0] = int64(i)
			if i-1 < InlineLeaseGroupCap {
				slotOrder[i] = uint32(g.inline[i].handle)
			} else {
				slotOrder[i] = uint32(g.overflow[i-InlineLeaseGroupCap].handle)
			}
		}
	}
	if g.Len() != 12 {
		t.Fatalf("Len = %d, want 12", g.Len())
	}

	g.ReleaseAll()
	g.ReleaseAll()
	if g.Len() != 0 || g.nInline != 0 || len(g.overflow) != 0 {
		t.Fatalf("post-ReleaseAll state len=%d nInline=%d overflow=%d", g.Len(), g.nInline, len(g.overflow))
	}
	// Verify all inline and cleared overflow references are zeroed.
	for i := range g.inline {
		if g.inline[i].parent != nil || g.inline[i].buf != nil || g.inline[i].raw != nil || g.inline[i].Valid() {
			t.Fatalf("inline[%d] not cleared after ReleaseAll", i)
		}
	}
	ov := g.overflow[:cap(g.overflow)]
	for i := range ov {
		if ov[i].parent != nil || ov[i].buf != nil || ov[i].raw != nil || ov[i].Valid() {
			t.Fatalf("overflow[%d] not cleared after ReleaseAll", i)
		}
	}

	// Because OffHeapSlab's free list is LIFO and ReleaseAll frees in LIFO order
	// (11 down to 0), re-acquiring 12 slots returns slotOrder[0..11] in exact order.
	for i := range 12 {
		l := ts.Acquire(32)
		gotIdx := uint32(l.handle)
		l.Release()
		if gotIdx != slotOrder[i] {
			t.Fatalf("LIFO mismatch at acquire %d: got slot %d, want %d", i, gotIdx, slotOrder[i])
		}
		// Immediately re-acquire to consume the stack in order.
		g.Add(ts.Acquire(32))
	}
	// Re-check LIFO order using acquired handles directly before releasing.
	g.ReleaseAll()
	var gotOrder [12]uint32
	for i := range 12 {
		l := ts.Acquire(32)
		gotOrder[i] = uint32(l.handle)
		g.Add(l)
	}
	for i := range 12 {
		if gotOrder[i] != slotOrder[i] {
			t.Fatalf("full LIFO check at %d: got slot %d, want %d", i, gotOrder[i], slotOrder[i])
		}
	}
	g.ReleaseAll()
}

func TestLeaseGroupInlineZeroAllocs(t *testing.T) {
	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 256, Capacity: 16},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer ts.Close()

	var g LeaseGroup
	allocs := testing.AllocsPerRun(500, func() {
		for range 4 {
			_, b := g.AcquireBytes(ts, 128)
			b[0] = 1
			s := GroupAcquireTyped[int64](&g, ts, 16)
			s[0] = 2
		}
		if g.Len() != InlineLeaseGroupCap {
			t.Fatalf("Len = %d, want %d", g.Len(), InlineLeaseGroupCap)
		}
		g.ReleaseAll()
	})
	if allocs != 0 {
		t.Fatalf("LeaseGroup (8 inline leases) allocs = %v, want 0", allocs)
	}
}

func TestAcquireTypedWarmZeroAllocs(t *testing.T) {
	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 4096, Capacity: 4},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer ts.Close()

	allocs := testing.AllocsPerRun(500, func() {
		tl, s := AcquireTyped[int64](ts, 256)
		s[0] = 42
		s[255] = 99
		tl.Release()
	})
	if allocs != 0 {
		t.Fatalf("AcquireTyped warm slab allocs = %v, want 0", allocs)
	}

	// Warm large analytical spill (1 MiB) also allocates 0 Go heap objects.
	warm, ws := AcquireTyped[float64](ts, (1<<20)/8)
	ws[0] = 1.5
	warm.Release()
	spillAllocs := testing.AllocsPerRun(100, func() {
		tl, s := AcquireTyped[float64](ts, (1<<20)/8)
		s[0] = 3.5
		s[len(s)-1] = 7.5
		tl.Release()
	})
	if spillAllocs != 0 {
		t.Fatalf("AcquireTyped warm 1 MiB spill allocs = %v, want 0", spillAllocs)
	}
}

func TestTieredSlabLargeAnalyticalSpillRetentionAndBounds(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagStorageSlab, []SlabTier{
		{Size: 4096, Capacity: 2},
	}, true)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagStorageSlab)
	}()

	// Verify 1 MiB, 8 MiB, 64 MiB, and 256 MiB reuse cleanly and hit spill pool.
	sizes := []int{1 << 20, 8 << 20, 64 << 20, 256 << 20}
	for _, sz := range sizes {
		l1, s1 := AcquireTyped[uint64](ts, sz/8)
		if !l1.IsOffHeap() || !l1.IsSpill() || len(s1) != sz/8 {
			t.Fatalf("size=%d unexpected lease: offheap=%v spill=%v len=%d", sz, l1.IsOffHeap(), l1.IsSpill(), len(s1))
		}
		s1[0] = uint64(sz)
		s1[len(s1)-1] = uint64(sz) + 1
		l1.Release()

		_, _, hitsBefore, _, _ := ts.SpillStats()
		l2, s2 := AcquireTyped[uint64](ts, sz/8)
		s2[0] = 1
		l2.Release()
		_, _, hitsAfter, _, _ := ts.SpillStats()
		if hitsAfter != hitsBefore+1 {
			t.Fatalf("size=%d expected spill pool hit: before=%d after=%d", sz, hitsBefore, hitsAfter)
		}
	}

	idleCount, idleBytes, _, _, _ := ts.SpillStats()
	wantIdle := uint64((1 + 8 + 64 + 256) << 20)
	if idleCount != 4 || idleBytes != wantIdle {
		t.Fatalf("idle = (%d, %d), want (4, %d)", idleCount, idleBytes, wantIdle)
	}

	// PurgeSpill returns idle spill memory immediately while leaving tiers open.
	if err := ts.PurgeSpill(); err != nil {
		t.Fatalf("PurgeSpill: %v", err)
	}
	idleCount, idleBytes, _, _, _ = ts.SpillStats()
	if idleCount != 0 || idleBytes != 0 {
		t.Fatalf("after PurgeSpill idle = (%d, %d), want (0, 0)", idleCount, idleBytes)
	}

	// Verify bounded idle retention: two 256 MiB + one 1 MiB must evict oldest 256 MiB.
	bigA := ts.Acquire(256 << 20)
	bigB := ts.Acquire(256 << 20)
	small := ts.Acquire(1 << 20)
	bigA.Release()
	bigB.Release()
	small.Release()

	idleCount, idleBytes, _, _, evictions := ts.SpillStats()
	if evictions == 0 || idleBytes > DefaultMaxSpillIdleBytes || idleCount > DefaultMaxSpillIdleEntries {
		t.Fatalf("bounds violated: count=%d idleBytes=%d max=%d evictions=%d",
			idleCount, idleBytes, DefaultMaxSpillIdleBytes, evictions)
	}

	// Requests above DefaultMaxSpillPoolSingleBytes (256 MiB) are not retained.
	if err := ts.PurgeSpill(); err != nil {
		t.Fatalf("PurgeSpill: %v", err)
	}
	over := ts.Acquire(DefaultMaxSpillPoolSingleBytes + (1 << 20))
	if !over.IsSpill() {
		t.Fatal("oversized request did not spill")
	}
	over.Release()
	idleCount, idleBytes, _, _, _ = ts.SpillStats()
	if idleCount != 0 || idleBytes != 0 {
		t.Fatalf(">256MiB spill was retained: count=%d bytes=%d", idleCount, idleBytes)
	}

	// Hold a pooled spill past Close and verify Release unmaps directly without leak.
	late := ts.Acquire(1 << 20)
	if err := ts.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	late.Release()
	if got := LiveBytes(TagStorageSlab); got != 0 {
		t.Fatalf("LiveBytes after late Release = %d, want 0", got)
	}
	AssertNoLeaks(t, TagStorageSlab)
}

func TestTieredSlabLargeConfiguredTier(t *testing.T) {
	Reset()
	defer Reset()

	ts, err := NewTieredSlab(TagStorageSlab, []SlabTier{
		{Size: 8 << 20, Capacity: 2},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		if got := LiveBytes(TagStorageSlab); got != 0 {
			t.Fatalf("LiveBytes after Close = %d, want 0", got)
		}
		AssertNoLeaks(t, TagStorageSlab)
	}()

	allocs := testing.AllocsPerRun(50, func() {
		tl, s := AcquireTyped[int64](ts, (8<<20)/8)
		s[0] = 7
		s[len(s)-1] = 9
		tl.Release()
	})
	if allocs != 0 {
		t.Fatalf("8 MiB configured tier allocs = %v, want 0", allocs)
	}
}

func TestTypedLeaseAndLeaseGroupConcurrentRace(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 1024, Capacity: 16},
	}, true)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagQueryScratch)
	}()

	var wg sync.WaitGroup
	for gID := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var g LeaseGroup
			for i := range 50 {
				s1 := GroupAcquireTyped[int64](&g, ts, 32)
				s1[0] = int64(id)
				s1[31] = int64(i)
				_, b := g.AcquireBytes(ts, 256)
				b[0] = byte(id)
				b[255] = byte(i)
				if i%10 == 0 {
					big := GroupAcquireTyped[uint32](&g, ts, (1<<20)/4)
					big[0] = uint32(id)
					big[len(big)-1] = uint32(i)
				}
				g.ReleaseAll()
			}
		}(gID)
	}
	wg.Wait()
}

func BenchmarkAcquireTyped(b *testing.B) {
	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 4096, Capacity: 4},
		{Size: 65536, Capacity: 4},
	}, false)
	if err != nil {
		b.Fatal(err)
	}
	defer ts.Close()

	for _, tc := range []struct {
		name  string
		count int
	}{
		{name: "int64_4KiB", count: 512},
		{name: "int64_64KiB", count: 8192},
		{name: "int64_1MiB", count: (1 << 20) / 8},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tl, s := AcquireTyped[int64](ts, tc.count)
			s[0] = 1
			tl.Release()

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tl, s := AcquireTyped[int64](ts, tc.count)
				s[0] = 1
				tl.Release()
			}
		})
	}
	// Also verify float64_1MiB directly.
	b.Run("float64_1MiB", func(b *testing.B) {
		count := (1 << 20) / 8
		tl, s := AcquireTyped[float64](ts, count)
		s[0] = 1.5
		tl.Release()

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			tl, s := AcquireTyped[float64](ts, count)
			s[0] = 1.5
			tl.Release()
		}
	})
}

func BenchmarkLeaseGroup(b *testing.B) {
	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 256, Capacity: 16},
	}, false)
	if err != nil {
		b.Fatal(err)
	}
	defer ts.Close()

	var g LeaseGroup
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for range 4 {
			_, buf := g.AcquireBytes(ts, 128)
			buf[0] = 1
			s := GroupAcquireTyped[int64](&g, ts, 16)
			s[0] = 2
		}
		g.ReleaseAll()
	}
}

func BenchmarkTieredSlabLargeSpill(b *testing.B) {
	ts, err := NewTieredSlab(TagStorageSlab, []SlabTier{
		{Size: 4096, Capacity: 2},
	}, true)
	if err != nil {
		b.Fatal(err)
	}
	defer ts.Close()

	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "1MiB", size: 1 << 20},
		{name: "8MiB", size: 8 << 20},
		{name: "64MiB", size: 64 << 20},
		{name: "256MiB", size: 256 << 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			l := ts.Acquire(tc.size)
			l.Bytes()[0] = 1
			l.Release()

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				l := ts.Acquire(tc.size)
				l.Bytes()[0] = 1
				l.Release()
			}
		})
	}
}
