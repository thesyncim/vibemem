package arena

import (
	"bytes"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibemem/memlife"
)

func TestByteSlabArenaMultiSlabAndOversized(t *testing.T) {
	var a ByteSlabArena

	// 1. Allocate > 1 MiB of small cells so geometric slabs grow 4 KiB -> 256 KiB cap.
	const smallCells = 600
	const cellSize = 2048
	saved := make([][]byte, 0, smallCells+3)
	expected := make([][]byte, 0, smallCells+3)
	for i := range smallCells {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, cellSize)
		owned := a.AppendBytes(payload)
		clear(payload)
		saved = append(saved, owned)
		expected = append(expected, bytes.Repeat([]byte{byte('a' + (i % 26))}, cellSize))
	}

	// 2. Allocate two oversized cells (> 256 KiB) into exact-sized largeSlabs.
	big1 := bytes.Repeat([]byte("X"), 300<<10)
	big2 := bytes.Repeat([]byte("Y"), 420<<10)
	saved = append(saved, a.AppendBytes(big1), a.AppendBytes(big2))
	clear(big1)
	clear(big2)
	expected = append(expected, bytes.Repeat([]byte("X"), 300<<10), bytes.Repeat([]byte("Y"), 420<<10))

	// 3. AppendString preserves immutable bytes without reallocation.
	s := a.AppendString("vibemem-immutable-string")
	if s != "vibemem-immutable-string" {
		t.Fatalf("AppendString = %q", s)
	}
	if a.SlabCount() < 4 {
		t.Fatalf("expected multi-slab growth, got %d slabs", a.SlabCount())
	}
	if a.LargeSlabCount() != 2 {
		t.Fatalf("LargeSlabCount = %d, want 2", a.LargeSlabCount())
	}
	for i, slab := range a.slabs {
		if cap(slab) > DefaultByteSlabMaxBytes {
			t.Fatalf("standard slab %d cap=%d exceeds max=%d", i, cap(slab), DefaultByteSlabMaxBytes)
		}
	}
	wantLen := smallCells*cellSize + (300 << 10) + (420 << 10) + len(s)
	if a.Len() != wantLen {
		t.Fatalf("Len() = %d, want %d", a.Len(), wantLen)
	}
	for i := range saved {
		if !bytes.Equal(saved[i], expected[i]) {
			t.Fatalf("cell %d corrupted across slab growth", i)
		}
	}

	// 4. ScrubAndReset zeros used bytes and retains warmed capacity.
	prevCap := a.Cap()
	a.ScrubAndReset()
	if a.Len() != 0 || a.Cap() != prevCap {
		t.Fatalf("after ScrubAndReset: len=%d cap=%d, want 0/%d", a.Len(), a.Cap(), prevCap)
	}
	for _, slab := range a.slabs {
		full := slab[:cap(slab)]
		for i, b := range full {
			if b != 0 {
				t.Fatalf("slab byte %d not scrubbed: %d", i, b)
			}
		}
	}
	a.Release()
	if a.Cap() != 0 || a.SlabCount() != 0 || a.LargeSlabCount() != 0 {
		t.Fatalf("after Release: cap=%d slabs=%d large=%d", a.Cap(), a.SlabCount(), a.LargeSlabCount())
	}
}

func TestByteSlabArenaZeroAllocsWarmAndResetExact(t *testing.T) {
	var a ByteSlabArena
	payload := []byte("hello-arena-zero-alloc")
	const str = "immutable-view"

	// Warm once.
	a.Reset()
	_ = a.AppendBytes(payload)
	_ = a.AppendString(str)

	if allocs := testing.AllocsPerRun(500, func() {
		a.Reset()
		got := a.AppendBytes(payload)
		s := a.AppendString(str)
		if len(got) != len(payload) || len(s) != len(str) {
			t.Fatal("unexpected length")
		}
	}); allocs != 0 {
		t.Fatalf("warm ByteSlabArena allocs = %v, want 0", allocs)
	}

	// ResetExact reuses slabs[0] with zero allocations when it already fits.
	a.ResetExact(1024)
	if allocs := testing.AllocsPerRun(500, func() {
		a.ResetExact(1024)
		_ = a.Alloc(512)
	}); allocs != 0 {
		t.Fatalf("warm ResetExact allocs = %v, want 0", allocs)
	}
	a.Release()
}

func TestByteSlabArenaOffHeapLifecycleAndZeroLeak(t *testing.T) {
	before := memlife.Snapshot()
	pool, err := memlife.NewTieredSlab(
		memlife.TagQueryScratch,
		[]memlife.SlabTier{{Size: DefaultByteSlabMaxBytes, Capacity: 16}},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatal(err)
		}
		memlife.AssertDeltaZero(t, before, memlife.TagQueryScratch)
	}()

	// 1. Small allocations (< 256 KiB) never touch the off-heap slab pool.
	var small ByteSlabArena
	small.EnableOffHeap(pool, 0)
	for range 16 {
		_ = small.Alloc(256)
	}
	if _, _, live, _ := pool.TierStats(0); live != 0 {
		t.Fatalf("small arena touched off-heap slab pool: live=%d", live)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		small.Reset()
		for range 16 {
			_ = small.Alloc(256)
		}
	}); allocs != 0 {
		t.Fatalf("warm small ByteSlabArena allocs = %v, want 0", allocs)
	}
	small.Release()

	// 2. Multi-slab growth reaching 256 KiB leases from pool.
	var a ByteSlabArena
	a.EnableOffHeap(pool, 0)
	payload := bytes.Repeat([]byte("M"), 64<<10)
	var saved [][]byte
	for range 16 {
		saved = append(saved, a.AppendBytes(payload))
	}
	_, _, liveAfterGrow, _ := pool.TierStats(0)
	if liveAfterGrow == 0 {
		t.Fatal("expected off-heap slab slots leased after 1 MiB growth")
	}
	for i, s := range saved {
		if !bytes.Equal(s, payload) {
			t.Fatalf("chunk %d corrupted across off-heap slab growth", i)
		}
	}

	// 3. ScrubAndReset preserves leases cleanly with 0 allocs warm.
	a.ScrubAndReset()
	if _, _, live, _ := pool.TierStats(0); live != liveAfterGrow {
		t.Fatalf("ScrubAndReset changed live=%d, want %d", live, liveAfterGrow)
	}
	if allocs := testing.AllocsPerRun(20, func() {
		a.Reset()
		for range 16 {
			_ = a.AppendBytes(payload)
		}
	}); allocs != 0 {
		t.Fatalf("warm off-heap ByteSlabArena allocs = %v, want 0", allocs)
	}

	// 4. Value copy + repeated Release is idempotent with zero double-frees.
	dup := a
	a.Release()
	dup.Release()
	a.Release()
	if _, _, live, _ := pool.TierStats(0); live != 0 {
		t.Fatalf("after Release live=%d, want 0", live)
	}
}

func TestByteSlabArenaConcurrentIndependent(t *testing.T) {
	before := memlife.Snapshot()
	pool, err := memlife.NewTieredSlab(
		memlife.TagQueryScratch,
		[]memlife.SlabTier{{Size: DefaultByteSlabMaxBytes, Capacity: 8}},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatal(err)
		}
		memlife.AssertDeltaZero(t, before, memlife.TagQueryScratch)
	}()

	var wg sync.WaitGroup
	for id := range 16 {
		wg.Go(func() {
			var a ByteSlabArena
			a.EnableOffHeap(pool, 0)
			defer a.Release()
			block := bytes.Repeat([]byte{byte(id + 1)}, 64<<10)
			for range 4 {
				a.Reset()
				var refs [][]byte
				for range 12 {
					refs = append(refs, a.AppendBytes(block))
				}
				for _, r := range refs {
					if !bytes.Equal(r, block) {
						t.Errorf("goroutine %d saw corrupted bytes", id)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}

func TestGenPoolLifecycleAndZeroAllocs(t *testing.T) {
	if got := ChunkCap(0, 10, 64, 1024); got != 64 {
		t.Fatalf("ChunkCap(0,10,64,1024) = %d, want 64", got)
	}
	if got := ChunkCap(128, 10, 64, 1024); got != 256 {
		t.Fatalf("ChunkCap(128,10,64,1024) = %d, want 256", got)
	}
	if got := ChunkCap(1024, 10, 64, 1024); got != 1024 {
		t.Fatalf("ChunkCap(1024,10,64,1024) = %d, want 1024", got)
	}
	if got := ChunkCap(1024, 4096, 64, 1024); got != 4096 {
		t.Fatalf("ChunkCap(1024,4096,64,1024) = %d, want 4096", got)
	}
	if got := ChunkCap(math.MaxInt, 10, 64, 1024); got != 1024 {
		t.Fatalf("ChunkCap overflow = %d, want 1024", got)
	}

	var p GenPool[byte]
	// Empty chunk returns straight to free list for immediate reuse.
	empty := make([]byte, 0, 128)
	p.Retire(empty)
	if p.FreeCount() != 1 || p.RetiredCount() != 0 {
		t.Fatalf("after empty Retire: free=%d retired=%d", p.FreeCount(), p.RetiredCount())
	}
	got := p.Take(10, 64, 64, 1024)
	if cap(got) != 128 || len(got) != 0 {
		t.Fatalf("Take empty reuse: len=%d cap=%d", len(got), cap(got))
	}

	// Non-empty chunks wait for Recycle; smaller-than-installed chunks are dropped.
	small := make([]byte, 16, 64)
	c1 := make([]byte, 128, 256)
	c2 := make([]byte, 128, 256)
	p.Retire(small)
	p.Retire(c1)
	p.Retire(c2)
	if p.RetiredCount() != 3 {
		t.Fatalf("RetiredCount = %d, want 3", p.RetiredCount())
	}
	p.Recycle(256)
	if p.Peak() != 3 || p.FreeCount() != 2 || p.RetiredCount() != 0 {
		t.Fatalf("after Recycle: peak=%d free=%d retired=%d", p.Peak(), p.FreeCount(), p.RetiredCount())
	}

	// Warm Retire/Take/Recycle cycle allocates zero bytes.
	chunk := make([]byte, 0, 256)
	if allocs := testing.AllocsPerRun(500, func() {
		p.Retire(chunk[:128])
		p.Recycle(256)
		chunk = p.Take(128, 128, 64, 256)
	}); allocs != 0 {
		t.Fatalf("warm GenPool cycle allocs = %v, want 0", allocs)
	}

	p.Drop()
	if p.Peak() != 0 || p.FreeCount() != 0 || p.RetiredCount() != 0 {
		t.Fatal("Drop did not clear pool")
	}
}
