package vibemem

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSizeClasses(t *testing.T) {
	cases := []struct {
		size int
		want int
		ok   bool
	}{
		{-1, 0, false},
		{0, 0, false},
		{1, 0, true},
		{64, 0, true},
		{65, 1, true},
		{128, 1, true},
		{129, 2, true},
		{256, 2, true},
		{512, 3, true},
		{1024, 4, true},
		{2048, 5, true},
		{4096, 6, true},
		{8192, 7, true},
		{16384, 8, true},
		{32768, 9, true},
		{65536, 10, true},
		{131072, 11, true},
		{262144, 12, true},
		{524288, 13, true},
		{1048576, 14, true},
		{1048577, 0, false},
		{4 << 20, 0, false},
	}
	for _, tc := range cases {
		got, ok := SizeClassIndex(tc.size)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("SizeClassIndex(%d) = (%d, %v), want (%d, %v)", tc.size, got, ok, tc.want, tc.ok)
		}
		if ok && SizeClassBytes(got) < tc.size {
			t.Fatalf("SizeClassBytes(%d) = %d < %d", got, SizeClassBytes(got), tc.size)
		}
	}
	if SizeClassBytes(-1) != 0 || SizeClassBytes(NumSizeClasses) != 0 {
		t.Fatal("SizeClassBytes out of bounds returned non-zero")
	}
}

func TestAllocatorAllClassesAndLarge(t *testing.T) {
	a := New()
	defer func() {
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	sizes := []int{
		1, 17, 64, 65, 128, 255, 256, 512, 1024, 2048, 4096, 8192,
		16384, 32768, 65536, 131072, 262144, 524288, 1048576,
		1048576 + 1, 2 << 20, (2 << 20) + 123,
	}
	handles := make([]Handle, 0, len(sizes))
	for i, sz := range sizes {
		h, b, err := a.Alloc(sz)
		if err != nil {
			t.Fatalf("Alloc(%d): %v", sz, err)
		}
		if h == 0 {
			t.Fatalf("Alloc(%d) returned zero handle", sz)
		}
		if len(b) != sz || cap(b) != sz {
			t.Fatalf("Alloc(%d) slice len=%d cap=%d, want %d/%d", sz, len(b), cap(b), sz, sz)
		}
		fill := byte(i + 1)
		b[0] = fill
		b[sz-1] = ^fill
		handles = append(handles, h)
	}

	st := a.Stats()
	if st.LiveObjects != uint64(len(sizes)) {
		t.Fatalf("LiveObjects = %d, want %d", st.LiveObjects, len(sizes))
	}
	if !MemguardEnabled() && st.LargeAllocs != 3 {
		t.Fatalf("LargeAllocs = %d, want 3", st.LargeAllocs)
	}

	for i, h := range handles {
		b, ok := a.Bytes(h)
		if !ok {
			t.Fatalf("Bytes(%#x) failed", h)
		}
		fill := byte(i + 1)
		if b[0] != fill && len(b) > 1 {
			t.Fatalf("corruption at index 0 (size=%d)", len(b))
		}
		if b[len(b)-1] != ^fill {
			t.Fatalf("corruption at tail index %d (size=%d)", i, len(b))
		}
		if err := a.Free(h); err != nil {
			t.Fatalf("Free(%#x): %v", h, err)
		}
		if _, ok := a.Bytes(h); ok {
			t.Fatalf("Bytes(%#x) succeeded after Free", h)
		}
	}
	a.AssertNoLeaks(t)
}

func TestAllocatorInvalidArgsAndZeroLease(t *testing.T) {
	a := New()
	defer a.Close()

	if _, _, err := a.Alloc(0); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(0) = %v, want ErrInvalidSize", err)
	}
	if _, _, err := a.Alloc(-8); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(-8) = %v, want ErrInvalidSize", err)
	}
	if _, err := a.Acquire(-1); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Acquire(-1) = %v, want ErrInvalidSize", err)
	}
	l, err := a.Acquire(0)
	if err != nil || l.Valid() || l.Bytes() != nil {
		t.Fatalf("Acquire(0) = (%+v, %v), want empty nil", l, err)
	}
	l.Release()
	l.Release()

	if _, ok := a.Bytes(0); ok {
		t.Fatal("Bytes(0) succeeded")
	}
}

func TestAllocatorDoubleFreeAndStaleHandle(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard panics on double free (verified via subprocess in memguard_test.go)")
	}
	a := New()
	defer a.Close()

	if err := a.Free(0); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(0) = %v, want ErrDoubleFree", err)
	}

	h, b, err := a.AllocWithShard(3, 64)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	for i := range b {
		b[i] = 0x5A
	}
	if err := a.Free(h); err != nil {
		t.Fatalf("Free: %v", err)
	}
	if PoisonEnabled {
		for i, v := range b {
			if v != PoisonPattern {
				t.Fatalf("poisoned byte %d = 0x%02x, want 0x%02x", i, v, PoisonPattern)
			}
		}
	}

	if _, ok := a.Bytes(h); ok {
		t.Fatal("Bytes(stale) succeeded after Free")
	}
	if err := a.Free(h); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("second Free = %v, want ErrDoubleFree", err)
	}

	// Reallocate on same shard; slot is reused with bumped generation.
	h2, _, err := a.AllocWithShard(3, 64)
	if err != nil {
		t.Fatalf("realloc: %v", err)
	}
	if h2 == h {
		t.Fatalf("reused handle %#x equals stale handle", h2)
	}
	if _, ok := a.Bytes(h); ok {
		t.Fatal("Bytes(stale) succeeded after slot reuse")
	}
	if err := a.Free(h); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(stale) after reuse = %v, want ErrDoubleFree", err)
	}

	// Lease double release on same variable is idempotent; copied alias triggers double free.
	lease, err := a.AcquireWithShard(3, 128)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	alias := lease
	lease.Release()
	lease.Release()
	if lease.Valid() || lease.Bytes() != nil {
		t.Fatal("released lease still valid")
	}
	if err := a.Free(alias.Handle()); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(alias) = %v, want ErrDoubleFree", err)
	}

	// Large direct-mmap double free.
	hl, _, err := a.Alloc(2 << 20)
	if err != nil {
		t.Fatalf("Alloc large: %v", err)
	}
	if err := a.Free(hl); err != nil {
		t.Fatalf("Free large: %v", err)
	}
	if err := a.Free(hl); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("double Free large = %v, want ErrDoubleFree", err)
	}

	if err := a.Free(h2); err != nil {
		t.Fatalf("Free(h2): %v", err)
	}

	st := a.Stats()
	if st.LiveObjects != 0 {
		t.Fatalf("LiveObjects = %d, want 0", st.LiveObjects)
	}
	if st.DoubleFrees != 5 {
		t.Fatalf("DoubleFrees = %d, want 5", st.DoubleFrees)
	}
	if st.StaleHandles != 2 {
		t.Fatalf("StaleHandles = %d, want 2", st.StaleHandles)
	}
}

func TestAllocatorConcurrentDoubleFreeRace(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard panics on double free")
	}
	a := New()
	defer a.Close()

	for range 200 {
		h, _, err := a.Alloc(256)
		if err != nil {
			t.Fatalf("Alloc: %v", err)
		}
		var okCount, dupCount atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				err := a.Free(h)
				if err == nil {
					okCount.Add(1)
				} else if errors.Is(err, ErrDoubleFree) {
					dupCount.Add(1)
				} else {
					t.Errorf("unexpected Free error: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()
		if okCount.Load() != 1 || dupCount.Load() != 7 {
			t.Fatalf("concurrent double-free ok=%d dup=%d, want 1/7", okCount.Load(), dupCount.Load())
		}
	}
	st := a.Stats()
	if st.LiveObjects != 0 || st.DoubleFrees != 200*7 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestAllocatorRedzoneCanaryDetection(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard tests its own gap canary in memguard_test.go")
	}
	a := New(WithRedzoneCanary(true))
	defer a.Close()

	h, b, err := a.AllocWithShard(0, 50)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	if len(b) != 50 || cap(b) != 50 {
		t.Fatalf("slice len=%d cap=%d, want 50/50", len(b), cap(b))
	}

	// Simulate a 1-byte trailing overwrite directly in the backing extent.
	shard, class, extIdx, slot, _ := splitHandle(h)
	ext := &a.shards[shard].classes[class].extents[extIdx]
	overrunPos := int(slot)*ext.slotSize + 50
	ext.data[overrunPos] ^= 0xFF

	err = a.Free(h)
	if !errors.Is(err, ErrCanaryCorrupt) {
		t.Fatalf("Free after redzone overwrite = %v, want ErrCanaryCorrupt", err)
	}
	if got := a.Stats().CanaryViolations; got != 1 {
		t.Fatalf("CanaryViolations = %d, want 1", got)
	}

	// Strict mode panics on canary overwrite.
	strict := New(WithRedzoneCanary(true), WithStrictMode(true))
	defer strict.Close()
	hs, _, err := strict.AllocWithShard(1, 37)
	if err != nil {
		t.Fatalf("strict Alloc: %v", err)
	}
	sh, cl, ei, sl, _ := splitHandle(hs)
	sext := &strict.shards[sh].classes[cl].extents[ei]
	sext.data[int(sl)*sext.slotSize+37+5] ^= 0x01

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = strict.Free(hs)
	}()
	if recovered == nil {
		t.Fatal("expected panic on redzone corruption in strict mode")
	}

	// Large direct-mmap canary overwrite detection.
	hl, _, err := a.Alloc(MaxSizeClassBytes + 128)
	if err != nil {
		t.Fatalf("Alloc large: %v", err)
	}
	a.large.mu.Lock()
	entry := a.large.live[hl]
	entry.data[entry.reqSize+3] ^= 0x77
	a.large.mu.Unlock()
	if err := a.Free(hl); !errors.Is(err, ErrCanaryCorrupt) {
		t.Fatalf("large Free after redzone overwrite = %v, want ErrCanaryCorrupt", err)
	}
}

func TestAllocatorLeakDetectionOnClose(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard panics on leak in Close (verified via subprocess in memguard_test.go)")
	}
	a := New()
	h1, _, err := a.Alloc(128)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	_, _, err = a.Alloc(2 << 20)
	if err != nil {
		t.Fatalf("Alloc large: %v", err)
	}
	_ = h1
	if err := a.Close(); !errors.Is(err, ErrLeakDetected) {
		t.Fatalf("Close with 2 leaks = %v, want ErrLeakDetected", err)
	}
	// OS mappings must still be completely reclaimed after Close.
	if st := a.Stats(); st.MappedBytes != 0 || st.Extents != 0 || st.LargeAllocs != 0 {
		t.Fatalf("Close leaked mapped resources: %+v", st)
	}
	// Idempotent second Close.
	if err := a.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
}

func TestAllocatorPurgeAndExtentGrowthDecay(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard uses per-allocation mmap pages with quarantine")
	}
	a := New(WithMaxEmptyExtentsPerBin(1))
	defer a.Close()

	// 4096 * 64 B = 256 KiB (1 extent). Allocate 3 full extents on shard 0.
	const count = 4096 * 3
	handles := make([]Handle, count)
	for i := range count {
		h, b, err := a.AllocWithShard(0, 64)
		if err != nil {
			t.Fatalf("Alloc %d: %v", i, err)
		}
		b[0] = byte(i)
		handles[i] = h
	}
	stPeak := a.Stats()
	if stPeak.Extents != 3 {
		t.Fatalf("peak Extents = %d, want 3", stPeak.Extents)
	}

	// Free all; 2 excess empty extents are reclaimed immediately, 1 kept warm.
	for _, h := range handles {
		if err := a.Free(h); err != nil {
			t.Fatalf("Free: %v", err)
		}
	}
	stWarm := a.Stats()
	if stWarm.LiveObjects != 0 {
		t.Fatalf("LiveObjects = %d, want 0", stWarm.LiveObjects)
	}
	if stWarm.Extents != 1 {
		t.Fatalf("warm Extents = %d, want 1", stWarm.Extents)
	}
	if stWarm.ReclaimedExtents != 2 {
		t.Fatalf("ReclaimedExtents = %d, want 2", stWarm.ReclaimedExtents)
	}

	// Purge reclaims the final warm extent via madvise + munmap.
	reclaimed := a.Purge()
	if reclaimed != 1 {
		t.Fatalf("Purge() = %d, want 1", reclaimed)
	}
	stPurged := a.Stats()
	if stPurged.Extents != 0 || stPurged.MappedBytes != 0 || stPurged.ReclaimedExtents != 3 {
		t.Fatalf("post-Purge stats = %+v", stPurged)
	}

	// Re-grow after Purge: stale handles from the previous extent incarnation MUST fail.
	hNew, _, err := a.AllocWithShard(0, 64)
	if err != nil {
		t.Fatalf("re-Alloc after Purge: %v", err)
	}
	if _, ok := a.Bytes(handles[0]); ok {
		t.Fatalf("stale handle %#x matched recycled extent!", handles[0])
	}
	if err := a.Free(handles[0]); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(stale from purged extent) = %v, want ErrDoubleFree", err)
	}
	if err := a.Free(hNew); err != nil {
		t.Fatalf("Free(hNew): %v", err)
	}
	a.Purge()
	stFinal := a.Stats()
	if stFinal.LiveObjects != 0 || stFinal.MappedBytes != 0 || stFinal.DoubleFrees != 1 || stFinal.CanaryViolations != 0 {
		t.Fatalf("unexpected final stats: %+v", stFinal)
	}
}

func TestAllocatorConcurrentStormRace(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("reduced storm runs in memguard_test.go to stay within OS mmap limits")
	}
	a := New()
	defer func() {
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	sizes := []int{16, 64, 128, 256, 512, 1024, 4096, 16384, 65536, 262144, (1 << 20) + 4096}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			const window = 8
			live := make([]Handle, 0, window)
			tags := make([]uint64, 0, window)
			for i := range 250 {
				sz := sizes[(gid*7+i)%len(sizes)]
				h, b, err := a.Alloc(sz)
				if err != nil {
					t.Errorf("Alloc(%d): %v", sz, err)
					return
				}
				tag := uint64(gid)<<32 | uint64(i)
				binary.LittleEndian.PutUint64(b[:8], tag)
				b[sz-1] = byte(gid ^ i)
				live = append(live, h)
				tags = append(tags, tag)

				if len(live) >= window || i%5 == 0 {
					idx := i % len(live)
					vh := live[idx]
					vt := tags[idx]
					vb, ok := a.Bytes(vh)
					if !ok {
						t.Errorf("Bytes(%#x) failed while live", vh)
						return
					}
					if binary.LittleEndian.Uint64(vb[:8]) != vt {
						t.Errorf("data corruption: got %#x want %#x", binary.LittleEndian.Uint64(vb[:8]), vt)
						return
					}
					if err := a.Free(vh); err != nil {
						t.Errorf("Free(%#x): %v", vh, err)
						return
					}
					live = append(live[:idx], live[idx+1:]...)
					tags = append(tags[:idx], tags[idx+1:]...)
				}
				if i%100 == 0 {
					a.Purge()
				}
			}
			for _, h := range live {
				if err := a.Free(h); err != nil {
					t.Errorf("cleanup Free: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	a.Purge()
	a.AssertNoLeaks(t)
}

func TestAllocatorZeroAllocsWarmPath(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard captures stack traces and allocates metadata per call")
	}
	a := New()
	defer a.Close()

	// Warm shard 0 and default pickShard path.
	h, _, err := a.Alloc(64)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Free(h); err != nil {
		t.Fatal(err)
	}
	h, _, err = a.AllocWithShard(0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Free(h); err != nil {
		t.Fatal(err)
	}

	allocsDefault := testing.AllocsPerRun(1000, func() {
		h, b, err := a.Alloc(64)
		if err != nil {
			t.Fatal(err)
		}
		b[0] = 1
		if err := a.Free(h); err != nil {
			t.Fatal(err)
		}
	})
	if allocsDefault != 0 {
		t.Fatalf("Alloc/Free warm allocs = %v, want 0", allocsDefault)
	}

	allocsLease := testing.AllocsPerRun(1000, func() {
		l, err := a.AcquireWithShard(0, 4096)
		if err != nil {
			t.Fatal(err)
		}
		l.Bytes()[0] = 2
		l.Release()
	})
	if allocsLease != 0 {
		t.Fatalf("AcquireWithShard/Release warm allocs = %v, want 0", allocsLease)
	}

	// Canary mode must also stay 0 allocs/op on warm path.
	ac := New(WithRedzoneCanary(true))
	defer ac.Close()
	allocsCanary := testing.AllocsPerRun(1000, func() {
		l, err := ac.AcquireWithShard(0, 64)
		if err != nil {
			t.Fatal(err)
		}
		l.Bytes()[0] = 3
		l.Release()
	})
	if allocsCanary != 0 {
		t.Fatalf("canary AcquireWithShard/Release warm allocs = %v, want 0", allocsCanary)
	}
}

func TestAllocatorZeroGCHeapImpact(t *testing.T) {
	if !OutsideHeap() {
		t.Skip("platform uses heap fallback")
	}
	if MemguardEnabled() {
		t.Skip("memguard allocates per-entry metadata for sanitizer tracking")
	}
	a := New()
	defer a.Close()

	// Warm up one extent per class first so metadata slices exist.
	const chunkSize = 256 << 10 // 256 KiB
	const chunks = 512          // 128 MiB total off-heap payload
	handles := make([]Handle, 0, chunks)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := range chunks {
		h, b, err := a.AllocWithShard(i%NumShards, chunkSize)
		if err != nil {
			t.Fatalf("Alloc(%d): %v", i, err)
		}
		// Fault in every OS page.
		for off := 0; off < len(b); off += 4096 {
			b[off] = byte(i)
		}
		handles = append(handles, h)
	}

	runtime.ReadMemStats(&after)
	heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	gcDelta := after.NumGC - before.NumGC

	t.Logf("128 MiB off-heap: mappedBytes=%d MiB, goHeapDelta=%d B, gcCyclesDelta=%d",
		a.Stats().MappedBytes>>20, heapDelta, gcDelta)

	if gcDelta != 0 {
		t.Fatalf("NumGC increased by %d while holding 128 MiB off-heap, want 0", gcDelta)
	}
	if heapDelta > 4<<20 {
		t.Fatalf("Go HeapAlloc grew by %d bytes while allocating 128 MiB off-heap (want << 128 MiB)", heapDelta)
	}

	for _, h := range handles {
		if err := a.Free(h); err != nil {
			t.Fatalf("Free: %v", err)
		}
	}
	a.Purge()
	a.AssertNoLeaks(t)
}

func FuzzAllocator(f *testing.F) {
	f.Add([]byte{1, 64, 0, 1, 128, 2, 100, 0, 3, 255})
	f.Add([]byte{1, 0, 1, 0, 2, 0, 3, 0, 4, 0})
	f.Fuzz(func(t *testing.T, ops []byte) {
		if MemguardEnabled() {
			// Keep fuzz iterations fast and bounded under memguard.
			if len(ops) > 64 {
				ops = ops[:64]
			}
		}
		a := New(WithRedzoneCanary(!MemguardEnabled()))
		defer func() {
			_ = a.Close()
		}()

		type slot struct {
			h       Handle
			pattern []byte
		}
		var live []slot
		for i := 0; i+1 < len(ops); i += 2 {
			op := ops[i] % 6
			arg := int(ops[i+1])
			switch op {
			case 0, 1: // Alloc small/medium
				sz := (arg % 4096) + 1
				h, b, err := a.Alloc(sz)
				if err != nil {
					t.Fatalf("Alloc(%d): %v", sz, err)
				}
				pat := make([]byte, sz)
				pat[0] = byte(arg)
				pat[sz-1] = byte(arg ^ 0x5A)
				copy(b, pat)
				live = append(live, slot{h: h, pattern: pat})
			case 2: // Alloc large (> 1 MiB) occasionally
				if arg%16 == 0 {
					sz := MaxSizeClassBytes + 1 + arg
					h, b, err := a.Alloc(sz)
					if err != nil {
						t.Fatalf("Alloc large(%d): %v", sz, err)
					}
					b[0] = byte(arg)
					b[sz-1] = byte(^arg)
					live = append(live, slot{h: h, pattern: []byte{byte(arg), byte(^arg)}})
				}
			case 3: // Verify and Free
				if len(live) == 0 {
					continue
				}
				idx := arg % len(live)
				s := live[idx]
				b, ok := a.Bytes(s.h)
				if !ok {
					t.Fatalf("Bytes failed on live handle %#x", s.h)
				}
				if len(s.pattern) == len(b) {
					if !bytes.Equal(b, s.pattern) {
						t.Fatalf("payload mismatch for handle %#x", s.h)
					}
				} else if b[0] != s.pattern[0] || b[len(b)-1] != s.pattern[1] {
					t.Fatalf("large payload mismatch for handle %#x", s.h)
				}
				if err := a.Free(s.h); err != nil {
					t.Fatalf("Free(%#x): %v", s.h, err)
				}
				if !MemguardEnabled() {
					if _, ok := a.Bytes(s.h); ok {
						t.Fatalf("stale handle %#x stayed valid", s.h)
					}
				}
				live[idx] = live[len(live)-1]
				live = live[:len(live)-1]
			case 4: // Verify random live handle
				if len(live) == 0 {
					continue
				}
				s := live[arg%len(live)]
				if _, ok := a.Bytes(s.h); !ok {
					t.Fatalf("Bytes failed for live handle %#x", s.h)
				}
			case 5: // Purge
				a.Purge()
			}
		}
		for _, s := range live {
			if err := a.Free(s.h); err != nil {
				t.Fatalf("final Free(%#x): %v", s.h, err)
			}
		}
		a.Purge()
		a.AssertNoLeaks(t)
	})
}

func BenchmarkAllocator(b *testing.B) {
	sizes := []int{64, 4096, 65536, 262144}
	for _, sz := range sizes {
		name := fmt.Sprintf("%dB", sz)
		b.Run("Allocator/Single/"+name, func(b *testing.B) {
			a := New()
			defer a.Close()
			h, _, err := a.AllocWithShard(0, sz)
			if err != nil {
				b.Fatal(err)
			}
			_ = a.Free(h)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h, buf, err := a.AllocWithShard(0, sz)
				if err != nil {
					b.Fatal(err)
				}
				buf[0] = 1
				if err := a.Free(h); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run("Slab/Single/"+name, func(b *testing.B) {
			s, err := NewSlab(sz, 64, false)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			h, _, _ := s.Alloc()
			_ = s.Free(h)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h, buf, ok := s.Alloc()
				if !ok {
					b.Fatal("slab full")
				}
				buf[0] = 1
				if err := s.Free(h); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run("MakeSlice/Single/"+name, func(b *testing.B) {
			b.ReportAllocs()
			var sink byte
			for range b.N {
				buf := make([]byte, sz)
				buf[0] = 1
				sink ^= buf[0]
			}
			_ = sink
		})

		b.Run("Allocator/Parallel16/"+name, func(b *testing.B) {
			a := New()
			defer a.Close()
			b.SetParallelism(16)
			b.ReportAllocs()
			b.ResetTimer()
			var seq atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				shard := int(seq.Add(1)-1) & (NumShards - 1)
				for pb.Next() {
					h, buf, err := a.AllocWithShard(shard, sz)
					if err != nil {
						b.Fatal(err)
					}
					buf[0] = 1
					if err := a.Free(h); err != nil {
						b.Fatal(err)
					}
				}
			})
		})

		b.Run("Slab/Parallel16/"+name, func(b *testing.B) {
			s, err := NewSlab(sz, 128, true)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			b.SetParallelism(16)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					h, buf, ok := s.Alloc()
					if !ok {
						continue
					}
					buf[0] = 1
					if err := s.Free(h); err != nil {
						b.Fatal(err)
					}
				}
			})
		})

		b.Run("MakeSlice/Parallel16/"+name, func(b *testing.B) {
			b.SetParallelism(16)
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				var sink byte
				for pb.Next() {
					buf := make([]byte, sz)
					buf[0] = 1
					sink ^= buf[0]
				}
				_ = sink
			})
		})
	}
}
