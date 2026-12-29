package vibemem

import (
	"math/rand"
	"runtime"
	"sync"
	"testing"
)

func TestPartialExtentIndex(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("guard allocations do not use class bins")
	}
	const size = 64 << 10
	class, _ := SizeClassIndex(size)
	width := extentSizeTable[class] / size
	a := New(WithMaxEmptyExtentsPerBin(2))
	defer a.Close()
	bin := &a.shards[0].classes[class]
	check := func() {
		t.Helper()
		// Single owner, no concurrent mutation. Stack positions share
		// directory storage, so check that all memberships are disjoint.
		var seen [8]bool
		mark := func(id uint16) {
			if int(id) >= len(bin.extents) || seen[id] {
				t.Fatalf("invalid or duplicate index %d", id)
			}
			seen[id] = true
		}
		for pos := range bin.free {
			id := bin.extents[pos].freeID
			mark(id)
			if bin.extents[id].data != nil {
				t.Fatal("mapped free descriptor")
			}
		}
		for pos := range bin.empty {
			id := bin.extents[pos].emptyID
			mark(id)
			e := &bin.extents[id]
			if e.data == nil || e.live != 0 {
				t.Fatal("invalid empty descriptor")
			}
		}
		for pos := range bin.partial {
			id := bin.extents[pos].partialID
			mark(id)
			e := &bin.extents[id]
			if int(e.partPos) != pos || e.live == 0 || e.live >= e.capacity || e.data == nil {
				t.Fatalf("bad entry %d at %d, position=%d live=%d", id, pos, e.partPos, e.live)
			}
		}
		for id := range bin.extents {
			e := &bin.extents[id]
			if seen[id] != (e.data == nil || e.live < e.capacity) {
				t.Fatalf("wrong membership for descriptor %d", id)
			}
			if e.live > 0 && e.live < e.capacity {
				if int(e.partPos) >= bin.partial || int(bin.extents[e.partPos].partialID) != id {
					t.Fatalf("missing partial extent %d", id)
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(42))
	live := make([]Handle, 0, width*8)
	add := func() {
		h, _, err := a.AllocWithShard(0, size)
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, h)
		check()
	}
	drop := func(i int) {
		if err := a.Free(live[i]); err != nil {
			t.Fatal(err)
		}
		live[i] = live[len(live)-1]
		live = live[:len(live)-1]
		check()
	}
	for round := range 12 {
		for len(live) < cap(live) {
			add()
		}
		for range 100 {
			drop(rng.Intn(len(live)))
			drop(rng.Intn(len(live)))
			add()
			add()
		}
		for len(live) > 0 {
			drop(rng.Intn(len(live)))
		}
		if round%2 == 0 {
			a.Purge()
			check()
		}
	}
	a.AssertNoLeaks(t)
}

func TestRemapMetadataBound(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("no class bins")
	}
	for _, size := range []int{64, 4096, 65536} {
		a := New(WithMaxEmptyExtentsPerBin(0))
		class, _ := SizeClassIndex(size)
		bin := &a.shards[0].classes[class]
		count := extentSizeTable[class] / size * 10
		handles := make([]Handle, count)
		for round := range 3 {
			for i, old := range handles {
				h, p, err := a.AllocWithShard(0, size-round)
				if err != nil {
					t.Fatal(err)
				}
				if len(p) != size-round || cap(p) != len(p) {
					t.Fatal("unclipped")
				}
				if _, ok := a.Bytes(old); ok {
					t.Fatal("stale handle after remap")
				}
				handles[i] = h
			}
			for _, h := range handles {
				if err := a.Free(h); err != nil {
					t.Fatal(err)
				}
			}
			if bin.free != len(bin.extents) || bin.empty != 0 || bin.partial != 0 {
				t.Fatal("unbalanced descriptor lists")
			}
			for _, e := range bin.extents {
				if e.data != nil {
					t.Fatal("mapping retained")
				}
			}
			if round == 1 {
				a.Purge()
			}
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConcurrentRemapHandoff(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("no class bins")
	}
	a := New(WithMaxEmptyExtentsPerBin(0))
	defer a.Close()
	// Hand ownership to consumers on other goroutines, while a separate
	// maintenance loop reclaims metadata and samples the live counters.
	queue := make(chan Handle, 32)
	var producers, consumers sync.WaitGroup
	stop := make(chan struct{})
	consumers.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				a.Stats()
				a.Purge()
				runtime.Gosched()
			}
		}
	})
	for range 4 {
		consumers.Go(func() {
			for h := range queue {
				p, ok := a.Bytes(h)
				if !ok || len(p) != 65536 || p[0] != byte(h) || p[len(p)-1] != byte(h>>8) {
					t.Error("corrupt handoff")
				}
				if err := a.Free(h); err != nil {
					t.Error(err)
				}
				if _, ok := a.Bytes(h); ok {
					t.Error("stale handle")
				}
			}
		})
	}
	for i := range 8 {
		producers.Go(func() {
			for range 256 {
				h, p, err := a.AllocWithShard(i%2, 65536)
				if err != nil {
					t.Error(err)
					return
				}
				p[0], p[len(p)-1] = byte(h), byte(h>>8)
				queue <- h
			}
		})
	}
	producers.Wait()
	close(queue)
	close(stop)
	consumers.Wait()
	a.Purge()
	if s := a.Stats(); s.LiveObjects != 0 || s.MappedBytes != 0 || s.TotalAllocs != 2048 || s.TotalFrees != 2048 {
		t.Fatal(s)
	}
}

func TestSlotWordBoundaries(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("no class bins")
	}
	for class, size := range sizeClassTable {
		a := New(WithMaxEmptyExtentsPerBin(0))
		count := extentSizeTable[class] / size
		hs := make([]Handle, count)
		for i := range hs {
			h, p, err := a.AllocWithShard(0, size)
			if err != nil {
				t.Fatal(err)
			}
			if len(p) != size || cap(p) != size {
				t.Fatal("unclipped payload")
			}
			p[0], p[size-1] = byte(i), byte(i+1)
			hs[i] = h
		}
		bin := &a.shards[0].classes[class]
		if &bin.extents[0] != &bin.first[0] || bin.partial != 0 {
			t.Fatal("first extent should be inline and full")
		}
		ext := &bin.extents[0]
		if len(ext.data) != extentSizeTable[class] || cap(ext.data) < len(ext.data)+8*count || a.Stats().MappedBytes != uint64(cap(ext.data)) {
			t.Fatal("mapping accounting")
		}
		for i, h := range hs {
			p, ok := a.Bytes(h)
			if !ok || p[0] != byte(i) || p[size-1] != byte(i+1) {
				t.Fatalf("class %d slot %d", class, i)
			}
		}
		h := hs[count-1]
		if err := a.Free(h); err != nil {
			t.Fatal(err)
		}
		sh, cl, id, slot, gen := splitHandle(h)
		guessed := makeHandle(sh, cl, id, slot, nextGen(gen))
		if _, ok := a.Bytes(guessed); ok {
			t.Fatal("free-list link exposed as a size")
		}
		if err := a.Free(guessed); err != ErrDoubleFree {
			t.Fatalf("free link: %v", err)
		}
		replacement, p, err := a.AllocWithShard(0, size-1)
		if err != nil || replacement != guessed || cap(p) != size-1 {
			t.Fatalf("reuse: %x %v", replacement, err)
		}
		hs[count-1] = replacement
		for _, h := range hs {
			if err := a.Free(h); err != nil {
				t.Fatal(err)
			}
		}
		if s := a.Stats(); s.MappedBytes != 0 || s.LiveObjects != 0 || s.TotalAllocs != s.TotalFrees || s.LiveBytes != 0 {
			t.Fatal(s)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRemapZeroHeap(t *testing.T) {
	if !OutsideHeap() || MemguardEnabled() {
		t.Skip("normal mmap path only")
	}
	a := New(WithMaxEmptyExtentsPerBin(0))
	defer a.Close()
	for _, size := range []int{64, 4096, MaxSizeClassBytes} {
		n := testing.AllocsPerRun(100, func() {
			h, p, err := a.AllocWithShard(0, size)
			if err != nil {
				panic(err)
			}
			p[size-1] = 1
			if err := a.Free(h); err != nil {
				panic(err)
			}
		})
		if n != 0 {
			t.Fatalf("size %d: %v heap allocations per remap", size, n)
		}
	}
}

// Compare with construction itself so this test isolates directory and slot
// allocations. AllocsPerRun performs an unmeasured warmup of the OS registry.
func TestFirstExtentHeapCost(t *testing.T) {
	if !OutsideHeap() || MemguardEnabled() {
		t.Skip("requires normal mmap path")
	}
	measure := func(use bool) float64 {
		return testing.AllocsPerRun(25, func() {
			a := New()
			if use {
				h, _, err := a.AllocWithShard(0, 64)
				if err != nil {
					panic(err)
				}
				if err := a.Free(h); err != nil {
					panic(err)
				}
			}
			if err := a.Close(); err != nil {
				panic(err)
			}
		})
	}
	empty, first := measure(false), measure(true)
	if first > empty {
		t.Fatalf("first extent added heap allocations: empty=%g first=%g", empty, first)
	}
}
