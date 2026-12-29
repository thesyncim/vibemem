package vibemem

import (
	"math"
	"sync/atomic"
	"testing"
)

func TestBatchSlabLifetimes(t *testing.T) {
	for _, count := range []int{1, 2, 24, 63, 64} {
		var s BatchSlab
		for _, cfg := range [][2]int{{0, 1}, {1, 0}, {1, 65}, {math.MaxInt / 2, 4}} {
			if err := s.Init(cfg[0], cfg[1]); err != ErrInvalidSize {
				t.Fatal(err)
			}
		}
		if err := s.Init(4096, count); err != nil {
			t.Fatal(err)
		}
		if s.CapBytes() < count*4096 {
			t.Fatal(s.CapBytes())
		}
		var prev BatchID
		for round := range 5 {
			id, err := s.Begin()
			if err != nil || id == 0 || id == prev || s.LiveSlots() != count {
				t.Fatal(id, err)
			}
			if _, err := s.Begin(); err != ErrBatchBusy {
				t.Fatal(err)
			}
			if s.Close() != ErrLeakDetected {
				t.Fatal("closed live group")
			}
			if s.Release(prev, 0) != ErrStaleHandle {
				t.Fatal("old group")
			}
			if _, ok := s.Bytes(prev, 0); ok {
				t.Fatal("stale view")
			}
			for _, i := range []int{-1, count, 64, math.MaxInt} {
				if _, ok := s.Bytes(id, i); ok || s.Release(id, i) != ErrDoubleFree {
					t.Fatal(i)
				}
			}
			for i := range count {
				p, ok := s.Bytes(id, i)
				if !ok || len(p) != 4096 || cap(p) != 4096 {
					t.Fatal(i)
				}
				p[0], p[4095] = byte(i), byte(round)
			}
			for i := range count {
				j := count - 1 - i
				p, ok := s.Bytes(id, j)
				if !ok || p[0] != byte(j) || p[4095] != byte(round) {
					t.Fatal(i)
				}
				if err := s.Release(id, j); err != nil {
					t.Fatal(err)
				}
				if _, ok := s.Bytes(id, j); ok || s.Release(id, j) != ErrDoubleFree {
					t.Fatal("released view")
				}
				if s.LiveSlots() != count-1-i {
					t.Fatal(s.LiveSlots())
				}
			}
			prev = id
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Begin(); err != ErrClosed {
			t.Fatal(err)
		}
		if err := s.Init(1, 1); err != ErrInvalidSize {
			t.Fatal("rebound")
		}
	}
}

func TestBatchSlabHeap(t *testing.T) {
	var s BatchSlab
	if err := s.Init(65, 24); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n := testing.AllocsPerRun(100, func() {
		id, err := s.Begin()
		if err != nil {
			panic(err)
		}
		for i := range 24 {
			p, ok := s.Bytes(id, i)
			if !ok {
				panic("missing view")
			}
			p[0] = 1
			if err := s.Release(id, i); err != nil {
				panic(err)
			}
		}
	}); n != 0 {
		t.Fatal(n)
	}
}

// BenchmarkBatchSessionChurn keeps the 128-entry replacement trace unchanged.
// The 24 scratch buffers have a common start and independent out-of-order
// completions. Their storage is included in the reserved byte count.
func BenchmarkBatchSessionChurn(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	var reserved atomic.Int64
	var worker atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		shard := int(worker.Add(1) - 1)
		var live [128]WorkerHandle
		var burst BatchSlab
		if err := burst.Init(65536, 24); err != nil {
			b.Error(err)
			return
		}
		sizes := [...]int{80, 256, 1500, 4096, 4097, 16384, 16385, 65536}
		var a Worker
		var c WorkerConfig
		for _, size := range sizes {
			class, _ := SizeClassIndex(size)
			c.Slots[class] = 128
		}

		if err := a.Init(c); err != nil {
			_ = burst.Close()
			b.Error(err)
			return
		}
		defer func() {
			stats := a.Stats()
			reserved.Add(int64(stats.PayloadBytes + stats.MetadataBytes + burst.CapBytes()))

			if err := burst.Close(); err != nil {
				b.Error(err)
			}
			if err := a.Close(); err != nil {
				b.Error(err)
			}
		}()
		rng := uint32(shard + 1)
		next := func() uint32 { rng = rng*1664525 + 1013904223; return rng >> 8 }
		alloc := func(size int) WorkerHandle {
			h, p, err := a.Alloc(size)
			if err != nil {
				b.Error(err)
				return 0
			}
			p[0], p[size-1] = 1, 2
			return h
		}
		drop := func(h WorkerHandle) {
			if h != 0 {
				if err := a.Free(h); err != nil {
					b.Error(err)
				}
			}
		}
		for i := range live {
			live[i] = alloc(4096)
		}
		for pb.Next() {
			for range 32 {
				i := next() % 128
				drop(live[i])
				live[i] = alloc(sizes[next()%8])
			}
			id, err := burst.Begin()
			if err != nil {
				b.Error(err)
				return
			}
			for i := range 24 {
				p, ok := burst.Bytes(id, i)
				if !ok {
					b.Error("missing buffer")
					return
				}
				p[0], p[65535] = 1, 2
			}
			for i := range 24 {
				if err := burst.Release(id, i*7%24); err != nil {
					b.Error(err)
					return
				}
			}
		}
		for _, h := range live {
			drop(h)
		}
	})
	b.StopTimer()

	b.ReportMetric(float64(reserved.Load()), "reserved-B")
}

// BenchmarkFixedSessionChurn reserves the maximum size for each persistent
// position with a cache-line gap. It uses the same requests, touches,
// generations, burst sizes and release order as BenchmarkBatchSessionChurn.
// This trades a larger reservation for in-place replacement.
func BenchmarkFixedSessionChurn(b *testing.B) {
	benchmarkSlabSessions(b, false)
}

// BenchmarkSplitSessionChurn budgets 32 large buffers for 128 persistent
// positions. Requests in different tiers get a fresh slot in the destination
// before releasing the old one. A full tier must fail the benchmark.
func BenchmarkSplitSessionChurn(b *testing.B) {
	benchmarkSlabSessions(b, true)
}

func benchmarkSlabSessions(b *testing.B, split bool) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	var worker, reserved atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		rng := uint32(worker.Add(1))
		next := func() uint32 { rng = rng*1664525 + 1013904223; return rng >> 8 }
		sizes := [...]int{80, 256, 1500, 4096, 4097, 16384, 16385, 65536}
		var live [128]SlabHandle
		var persistent, large LocalSlab
		var tier [128]bool
		width := 65536 + 128
		if split {
			width = 16384 + 128
			if err := large.Init(65536+128, 32); err != nil {
				b.Error(err)
				return
			}
			defer large.Close()
		}
		var burst BatchSlab
		if err := persistent.Init(width, len(live)); err != nil {
			b.Error(err)
			return
		}
		defer persistent.Close()
		if err := burst.Init(65536, 24); err != nil {
			b.Error(err)
			return
		}
		defer burst.Close()
		reserved.Add(int64(persistent.CapBytes() + burst.CapBytes() + large.CapBytes()))
		for i := range live {
			h, p, ok := persistent.Alloc()
			if !ok {
				b.Error("capacity")
				return
			}
			p[0], p[4095] = 1, 2
			live[i] = h
		}
		for pb.Next() {
			// A fixed-size pool needs no tier selection or per-position
			// tier tags. Keep the two inner loops separate so the fixed
			// policy only pays for the information it uses.
			if !split {
				for range 32 {
					i := next() % 128
					size := sizes[next()%8]
					h, p, ok := persistent.Reissue(live[i])
					if !ok {
						b.Error("stale session")
						return
					}
					live[i] = h
					p = p[:size:size]
					p[0], p[size-1] = 1, 2
				}
			} else {
				for range 32 {
					i := next() % 128
					size := sizes[next()%8]
					dst := &persistent
					nextLarge := size > width
					if nextLarge {
						dst = &large
					}
					var h SlabHandle
					var p []byte
					var ok bool
					if nextLarge == tier[i] {
						h, p, ok = dst.Reissue(live[i])
					} else {
						h, p, ok = dst.Alloc()
						if !ok {
							b.Error("tier capacity")
							return
						}
						src := &persistent
						if tier[i] {
							src = &large
						}
						if err := src.Free(live[i]); err != nil {
							b.Error(err)
							return
						}
						tier[i] = nextLarge
					}
					if !ok {
						b.Error("stale session")
						return
					}
					live[i] = h
					p = p[:size:size]
					p[0], p[size-1] = 1, 2
				}
			}
			id, err := burst.Begin()
			if err != nil {
				b.Error(err)
				return
			}
			for i := range 24 {
				p, ok := burst.Bytes(id, i)
				if !ok {
					b.Error("missing buffer")
					return
				}
				p[0], p[65535] = 1, 2
			}
			for i := range 24 {
				if err := burst.Release(id, i*7%24); err != nil {
					b.Error(err)
					return
				}
			}
		}
		for i, h := range live {
			src := &persistent
			if tier[i] {
				src = &large
			}
			if err := src.Free(h); err != nil {
				b.Error(err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(reserved.Load()), "reserved-B")
}
