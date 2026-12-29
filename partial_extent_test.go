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
		// Single owner, no concurrent mutation.
		for pos, id := range bin.partialExtID {
			e := &bin.extents[id]
			if int(e.partPos) != pos || e.live == 0 || e.live >= e.capacity || e.data == nil {
				t.Fatalf("bad entry %d at %d, position=%d live=%d", id, pos, e.partPos, e.live)
			}
		}
		for id := range bin.extents {
			e := &bin.extents[id]
			if e.live > 0 && e.live < e.capacity {
				if int(e.partPos) >= len(bin.partialExtID) || int(bin.partialExtID[e.partPos]) != id {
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
			cached := 0
			for _, e := range bin.extents {
				if e.data != nil {
					t.Fatal("mapping retained")
				}
				if e.free != nil {
					cached++
				}
			}
			want := 8
			if size == 64 {
				want = 1
			}
			if cached != want {
				t.Fatalf("cached %d, want %d", cached, want)
			}
			if round == 1 {
				a.Purge()
				for _, e := range bin.extents {
					if e.free != nil || e.gens != nil || e.reqSizes != nil {
						t.Fatal("purge retained metadata")
					}
				}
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
