package scratchlease

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/thesyncim/vibemem/memlife"
)

func TestLeaseOverlap(t *testing.T) {
	var p WithFirst[[32]byte]
	var wg sync.WaitGroup
	for id := 1; id <= 24; id++ {
		wg.Go(func() {
			for range 100 {
				b := p.Acquire()
				if *b != [32]byte{} {
					t.Error("uncleared lease")
					return
				}
				b[0] = byte(id)
				runtime.Gosched()
				if b[0] != byte(id) {
					t.Error("shared lease")
					return
				}
				p.Release(b)
			}
		})
	}
	wg.Wait()
}

func TestBounded(t *testing.T) {
	var p Pool[int]
	var xs [33]int
	for i := range xs {
		if p.Put(&xs[i]) != (i < 32) {
			t.Fatal(i)
		}
	}
	for i := range xs[:32] {
		if p.Get() != &xs[i] {
			t.Fatal(i)
		}
	}
	if p.Get() != nil || p.Put(nil) {
		t.Fatal("empty pool")
	}
}

func TestPoolConcurrentNoSpillAndZeroAllocs(t *testing.T) {
	for _, workers := range []int{16, 32} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			var p Pool[[32]byte]
			for range workers {
				if !p.Put(new([32]byte)) {
					t.Fatal("expected initial Put success")
				}
			}

			var checkedOut [32]*[32]byte
			if got := testing.AllocsPerRun(100, func() {
				for i := range workers {
					v := p.Get()
					if v == nil {
						t.Fatalf("warm Get %d returned nil", i)
					}
					checkedOut[i] = v
				}
				for i := range workers {
					if !p.Put(checkedOut[i]) {
						t.Fatalf("warm Put %d spilled", i)
					}
					checkedOut[i] = nil
				}
			}); got != 0 {
				t.Fatalf("warm %d-slot Pool Get/Put allocs = %v, want 0", workers, got)
			}

			for round := range 64 {
				ptrs := make([]*[32]byte, workers)
				var wg sync.WaitGroup
				for id := range workers {
					wg.Go(func() {
						v := p.Get()
						if v == nil {
							t.Errorf("round %d worker %d: Get returned nil", round, id)
							return
						}
						v[0] = byte(id + 1)
						ptrs[id] = v
					})
				}
				wg.Wait()

				seen := make(map[*[32]byte]struct{}, workers)
				for id, v := range ptrs {
					if v == nil {
						t.Fatalf("round %d worker %d: missing buffer", round, id)
					}
					if v[0] != byte(id+1) {
						t.Fatalf("round %d worker %d: got marker %d, want %d", round, id, v[0], id+1)
					}
					if _, dup := seen[v]; dup {
						t.Fatalf("round %d worker %d: duplicate buffer pointer %p", round, id, v)
					}
					seen[v] = struct{}{}
				}

				for id, v := range ptrs {
					wg.Go(func() {
						if !p.Put(v) {
							t.Errorf("round %d worker %d: Put spilled", round, id)
						}
					})
				}
				wg.Wait()
			}
		})
	}
}

func TestWithFirstDoubleFreeAndNilRelease(t *testing.T) {
	before := memlife.TagSnapshot(memlife.TagScratchLease)
	var p WithFirst[[16]byte]

	p.Release(nil)
	if got := memlife.TagSnapshot(memlife.TagScratchLease).DoubleFrees - before.DoubleFrees; got != 1 {
		t.Fatalf("nil Release doubleFrees delta = %d, want 1", got)
	}

	b := p.Acquire()
	b[0] = 0x5A
	p.Release(b)
	if *b != [16]byte{} {
		t.Fatal("Release did not zero inline buffer")
	}
	p.Release(b)
	if got := memlife.TagSnapshot(memlife.TagScratchLease).DoubleFrees - before.DoubleFrees; got != 2 {
		t.Fatalf("duplicate inline Release doubleFrees delta = %d, want 2", got)
	}
}
