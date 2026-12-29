package scratchlease

import (
	"runtime"
	"sync"
	"testing"
)

func TestElasticBounded(t *testing.T) {
	var p Elastic[int]
	var xs [65]int
	if p.Put(nil) || p.Get() != nil {
		t.Fatal("nonempty zero value")
	}
	for i := range xs {
		if p.Put(&xs[i]) != (i < 64) {
			t.Fatalf("unexpected retention at %d", i)
		}
		if i < 8 && p.extra != nil {
			t.Fatal("allocated overflow for inline slots")
		}
	}
	runtime.GC()
	for i := 63; i >= 0; i-- {
		if p.Get() != &xs[i] {
			t.Fatalf("miss at %d", i)
		}
	}
	if p.Get() != nil || p.inline != [8]*int{} || *p.extra != [56]*int{} {
		t.Fatal("checkout left retained pointers")
	}
}

func TestWithFirstSurge(t *testing.T) {
	var p WithFirst[[32]byte]
	var leases [64]*[32]byte
	if n := testing.AllocsPerRun(100, func() {
		for i := range leases {
			b := p.Acquire()
			if *b != [32]byte{} {
				t.Fatal("uncleared lease")
			}
			b[0] = byte(i + 1)
			leases[i] = b
		}
		for i, b := range leases {
			if b[0] != byte(i+1) {
				t.Fatal("shared lease")
			}
			p.Release(b)
		}
	}); n != 0 {
		t.Fatalf("64 warm leases: %g allocations", n)
	}
}

func TestElasticConcurrentRaceAndZeroAllocs(t *testing.T) {
	var p Elastic[[32]byte]
	buf := new([32]byte)
	if !p.Put(buf) {
		t.Fatal("expected Put success")
	}
	if got := testing.AllocsPerRun(200, func() {
		v := p.Get()
		if v == nil {
			t.Fatal("expected non-nil Get")
		}
		if !p.Put(v) {
			t.Fatal("expected Put success")
		}
	}); got != 0 {
		t.Fatalf("warm Elastic Get/Put allocs = %v, want 0", got)
	}

	var wg sync.WaitGroup
	for id := range 16 {
		wg.Go(func() {
			local := new([32]byte)
			for range 500 {
				v := p.Get()
				if v == nil {
					v = local
				}
				v[0] = byte(id)
				if v[0] != byte(id) {
					t.Error("concurrent corruption")
					return
				}
				p.Put(v)
			}
		})
	}
	wg.Wait()
}
