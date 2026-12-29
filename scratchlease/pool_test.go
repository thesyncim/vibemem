package scratchlease

import (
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
	var xs [9]int
	for i := range xs {
		if p.Put(&xs[i]) != (i < 8) {
			t.Fatal(i)
		}
	}
	for i := range xs[:8] {
		if p.Get() != &xs[i] {
			t.Fatal(i)
		}
	}
	if p.Get() != nil || p.Put(nil) {
		t.Fatal("empty pool")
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
