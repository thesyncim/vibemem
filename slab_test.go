package vibemem

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestSlabLifecycleAndPoison(t *testing.T) {
	if _, err := NewSlab(0, 4, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("zero slotSize = %v, want ErrInvalidSize", err)
	}
	if _, err := NewSlab(64, 0, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("zero capacity = %v, want ErrInvalidSize", err)
	}
	if _, err := NewSlab(math.MaxInt, 1, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("overflow slotSize = %v, want ErrInvalidSize", err)
	}

	s, err := NewSlab(13, 4, false)
	if err != nil {
		t.Fatalf("NewSlab: %v", err)
	}
	if s.SlotSize() != 16 || s.Capacity() != 4 {
		t.Fatalf("SlotSize=%d Capacity=%d, want 16/4", s.SlotSize(), s.Capacity())
	}

	handles := make([]SlabHandle, 4)
	for i := range handles {
		h, b, ok := s.Alloc()
		if !ok || h == 0 || len(b) != 16 || cap(b) != 16 {
			t.Fatalf("Alloc %d unexpected: h=%#x len=%d cap=%d ok=%v", i, h, len(b), cap(b), ok)
		}
		b[0] = byte(i + 1)
		handles[i] = h
	}
	if _, _, ok := s.Alloc(); ok {
		t.Fatal("Alloc on full slab succeeded")
	}

	stale := handles[3]
	view, ok := s.Bytes(stale)
	if !ok {
		t.Fatal("Bytes(stale) failed before Free")
	}
	if err := s.Free(stale); err != nil {
		t.Fatalf("Free: %v", err)
	}
	if PoisonEnabled {
		for i, v := range view {
			if v != PoisonPattern {
				t.Fatalf("poison byte %d = 0x%02x, want 0x%02x", i, v, PoisonPattern)
			}
		}
	}
	if _, ok := s.Bytes(stale); ok {
		t.Fatal("Bytes(stale) succeeded after Free")
	}
	if err := s.Free(stale); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("double Free = %v, want ErrDoubleFree", err)
	}
	if s.DoubleFrees() != 1 {
		t.Fatalf("DoubleFrees = %d, want 1", s.DoubleFrees())
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestSlabConcurrentRace(t *testing.T) {
	s, err := NewSlab(64, 256, true)
	if err != nil {
		t.Fatalf("NewSlab: %v", err)
	}
	defer s.Close()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id byte) {
			defer wg.Done()
			for i := range 200 {
				h, b, ok := s.Alloc()
				if !ok {
					t.Errorf("Alloc failed at g=%d i=%d", id, i)
					return
				}
				b[0] = id
				b[len(b)-1] = byte(i)
				v, ok := s.Bytes(h)
				if !ok || v[0] != id || v[len(v)-1] != byte(i) {
					t.Errorf("Bytes mismatch at g=%d i=%d", id, i)
					return
				}
				if err := s.Free(h); err != nil {
					t.Errorf("Free: %v", err)
					return
				}
			}
		}(byte(g + 1))
	}
	wg.Wait()
	if s.LiveSlots() != 0 {
		t.Fatalf("LiveSlots = %d, want 0", s.LiveSlots())
	}
}

func TestTieredSlabSpillAndZeroAllocs(t *testing.T) {
	ts, err := NewTieredSlab([]SlabTier{
		{Size: 256, Capacity: 2},
		{Size: 64, Capacity: 2},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer ts.Close()

	if ts.TierCount() != 2 {
		t.Fatalf("TierCount = %d, want 2", ts.TierCount())
	}
	l0 := ts.Acquire(32)
	l1 := ts.Acquire(64)
	if !l0.IsOffHeap() || l0.IsSpill() {
		t.Fatalf("l0 flags unexpected")
	}
	if _, ok := ts.AcquireTier(0, 32); ok {
		t.Fatal("AcquireTier(0) succeeded when full")
	}
	lSpill := ts.Acquire(8192)
	if outsideHeap && (!lSpill.IsOffHeap() || !lSpill.IsSpill()) {
		t.Fatalf("expected spill lease on unix")
	}
	l0.Release()
	l0.Release()
	l1.Release()
	lSpill.Release()
	if cnt, _ := ts.SpillStats(); cnt != 0 {
		t.Fatalf("SpillStats count = %d, want 0", cnt)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		l := ts.Acquire(48)
		l.Bytes()[0] = 7
		l.Release()
	})
	if allocs != 0 {
		t.Fatalf("TieredSlab warm Acquire/Release allocs = %v, want 0", allocs)
	}
}

func TestByteVecOffHeapAndReset(t *testing.T) {
	a := New()
	defer a.Close()

	v := NewByteVec(a)
	v.Reserve(8, 32)
	for i := range 100 {
		v.AppendString(fmt.Sprintf("entry-%04d", i))
	}
	if v.Len() != 100 {
		t.Fatalf("Len = %d, want 100", v.Len())
	}
	if !bytes.Equal(v.At(99), []byte("entry-0099")) {
		t.Fatalf("At(99) = %q", v.At(99))
	}

	if !MemguardEnabled() {
		allocs := testing.AllocsPerRun(200, func() {
			v.Reset()
			for range 10 {
				v.AppendString("warm")
			}
		})
		if allocs != 0 {
			t.Fatalf("ByteVec Reset/Append warm allocs = %v, want 0", allocs)
		}
	}

	v.Release()
	v.Release()
	a.AssertNoLeaks(t)
}

func TestSlabRejectsUnoccupiedGeneration(t *testing.T) {
	s, err := NewSlab(16, 65, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := func(h SlabHandle) {
		if _, ok := s.Bytes(h); ok {
			t.Fatal("unoccupied slot visible")
		}
		if err := s.Free(h); !errors.Is(err, ErrDoubleFree) {
			t.Fatalf("free=%v", err)
		}
	}
	check(makeSlabHandle(64, 1))
	h, _, ok := s.Alloc()
	if !ok {
		t.Fatal("allocation failed")
	}
	if err := s.Free(h); err != nil {
		t.Fatal(err)
	}
	i, g := splitSlabHandle(h)
	check(makeSlabHandle(i, g+1))
	if s.LiveSlots() != 0 || s.DoubleFrees() != 2 {
		t.Fatal("invalid counters")
	}
}
