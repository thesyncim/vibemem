package vibemem

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestLocalSlabLifecycle(t *testing.T) {
	var s LocalSlab
	if err := s.Init(math.MaxInt, 2); err != ErrInvalidSize {
		t.Fatal(err)
	}
	if err := s.Init(13, 65); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Init(1, 1); err == nil {
		t.Fatal("overwrote live slab")
	}
	var hs [65]SlabHandle
	for i := range hs {
		h, p, ok := s.Alloc()
		if !ok || len(p) != 16 || cap(p) != 16 {
			t.Fatal(i)
		}
		p[0] = byte(i)
		hs[i] = h
	}
	if _, _, ok := s.Alloc(); ok {
		t.Fatal("capacity exceeded")
	}
	for i := range hs {
		j := i * 17 % 65
		if err := s.Free(hs[j]); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Bytes(hs[j]); ok {
			t.Fatal("stale handle")
		}
	}
	for range hs {
		h, _, ok := s.Alloc()
		if !ok {
			t.Fatal("missing slot")
		}
		idx, _ := splitSlabHandle(h)
		if h == hs[idx] {
			t.Fatal("generation reused")
		}
	}
	if s.LiveSlots() != 65 {
		t.Fatal(s.LiveSlots())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s.CapBytes() != 0 || s.LiveSlots() != 0 || s.Free(hs[0]) != ErrClosed {
		t.Fatal("close")
	}
}

func localCycle() {
	var s LocalSlab
	if err := s.Init(64, 4096); err != nil {
		panic(err)
	}
	h, p, ok := s.Alloc()
	if !ok {
		panic("empty")
	}
	p[0] = 1
	if err := s.Free(h); err != nil {
		panic(err)
	}
	if err := s.Close(); err != nil {
		panic(err)
	}
}

func TestLocalSlabHeap(t *testing.T) {
	if !OutsideHeap() {
		t.Skip("heap fallback")
	}
	if n := testing.AllocsPerRun(100, localCycle); n != 0 {
		t.Fatalf("%v allocs/cycle", n)
	}
}

func BenchmarkLocalCycle(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		localCycle()
	}
}

func BenchmarkLocalWorker(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var s LocalSlab
		if err := s.Init(4096, 64); err != nil {
			b.Error(err)
			return
		}
		defer s.Close()
		for pb.Next() {
			h, p, ok := s.Alloc()
			if !ok {
				b.Error("empty")
				return
			}
			p[0] = 1
			if err := s.Free(h); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestLocalSlabReissue(t *testing.T) {
	var s LocalSlab
	if err := s.Init(128, 2); err != nil {
		t.Fatal(err)
	}
	h, p, _ := s.Alloc()
	other, q, _ := s.Alloc()
	q[0] = 27
	addr := &p[0]
	if n := testing.AllocsPerRun(100, func() {
		old := h
		var ok bool
		h, p, ok = s.Reissue(old)
		if !ok || h == old || &p[0] != addr || s.LiveSlots() != 2 || q[0] != 27 {
			panic("slot changed")
		}
		if _, _, ok := s.Reissue(old); ok {
			panic("stale handle")
		}
	}); n != 0 {
		t.Fatal(n)
	}
	if s.Free(h) != nil || s.Free(other) != nil {
		t.Fatal("release failed")
	}
	if _, _, ok := s.Reissue(h); ok {
		t.Fatal("returned freed slot")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := s.Reissue(h); ok {
		t.Fatal("returned closed slot")
	}
}

func TestLocalSlabWordIdentity(t *testing.T) {
	var s LocalSlab
	if err := s.Init(127, 3); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var handles [3]SlabHandle
	for i := range handles {
		h, p, ok := s.Alloc()
		if !ok {
			t.Fatal("empty")
		}
		handles[i] = h
		p[0] = byte(i)
	}
	if err := s.Free(handles[1]); err != nil {
		t.Fatal(err)
	}
	if err := s.Free(handles[2]); err != nil {
		t.Fatal(err)
	}
	// Check both a next-index link and the end marker. Even a guessed
	// next generation cannot resolve a slot before it is allocated.
	for i := range 3 {
		for _, gen := range []uint32{0, 2, math.MaxUint32} {
			h := makeSlabHandle(uint32(i), gen)
			if _, ok := s.Bytes(h); ok {
				t.Fatal("resolved", h)
			}
			if _, _, ok := s.Reissue(h); ok {
				t.Fatal("reissued", h)
			}
		}
	}
	for i := 2; i >= 1; i-- {
		h, _, ok := s.Alloc()
		if !ok || h != makeSlabHandle(uint32(i), 2) {
			t.Fatal(h)
		}
		handles[i] = h
	}
	// The last generation wraps to one without changing the index.
	h := makeSlabHandle(2, math.MaxUint32)
	binary.LittleEndian.PutUint64(s.meta(2), uint64(h))
	next, p, ok := s.Reissue(h)
	if !ok || next != makeSlabHandle(2, 1) || cap(p) != 128 {
		t.Fatal(next, ok)
	}
	handles[2] = next
	for _, h := range handles {
		if err := s.Free(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, h := range handles {
		if _, ok := s.Bytes(h); ok {
			t.Fatal("closed")
		}
		if _, _, ok := s.Reissue(h); ok {
			t.Fatal("closed")
		}
	}
}
