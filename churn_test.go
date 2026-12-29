package vibemem

import (
	"sync/atomic"
	"testing"
)

// Force actual unmaps, including a request above the largest size class.
func BenchmarkRemap(b *testing.B) {
	if !OutsideHeap() || MemguardEnabled() || PoisonEnabled {
		b.Skip("normal mmap build only")
	}
	for name, size := range map[string]int{"small": 64, "page": 4096, "large": MaxSizeClassBytes + 1} {
		b.Run(name, func(b *testing.B) {
			a := New(WithMaxEmptyExtentsPerBin(0))
			defer a.Close()
			cycle := func() {
				h, p, err := a.AllocWithShard(0, size)
				if err != nil {
					b.Fatal(err)
				}
				p[0], p[len(p)-1] = 1, 2
				if err := a.Free(h); err != nil {
					b.Fatal(err)
				}
			}
			cycle()
			b.ReportAllocs()
			for b.Loop() {
				cycle()
			}
			a.AssertNoLeaks(b)
		})
	}
}

// A long-lived set of pages develops holes, followed by a short batch of
// requests. Measure how much memory is still mapped after the batch expires
// while replacement pages remain live.
func BenchmarkPageTurnover(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	a := New(WithMaxEmptyExtentsPerBin(0))
	defer a.Close()
	var h [128]Handle
	alloc := func(i int) {
		var buf []byte
		var err error
		h[i], buf, err = a.AllocWithShard(0, 4096)
		if err != nil {
			b.Fatal(err)
		}
		buf[0] = byte(i)
	}
	free := func(i int) {
		if err := a.Free(h[i]); err != nil {
			b.Fatal(err)
		}
	}
	var mapped uint64
	b.ReportAllocs()
	for b.Loop() {
		for i := range h {
			alloc(i)
		}
		for i := 0; i < 16; i++ {
			free(i)
		}
		for i := 64; i < 127; i++ {
			free(i)
		}
		for i := 0; i < 16; i++ {
			alloc(i)
		}
		free(127)
		mapped += a.Stats().MappedBytes
		for i := 0; i < 64; i++ {
			free(i)
		}
	}
	b.ReportMetric(float64(mapped)/float64(b.N), "retained-B/op")
	a.AssertNoLeaks(b)
}

// Simulate a service with persistent session pages, variable response sizes
// straddling class boundaries and bursts of temporary scratch. Each worker
// owns a shard. Touch both ends of each buffer and release out of order.
func BenchmarkSessionChurn(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	a := New()
	defer a.Close()
	var worker atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		shard := int(worker.Add(1) - 1)
		var live [128]Handle
		var burst [24]Handle
		sizes := [...]int{80, 256, 1500, 4096, 4097, 16384, 16385, 65536}
		rng := uint32(shard + 1)
		next := func() uint32 { rng = rng*1664525 + 1013904223; return rng >> 8 }
		alloc := func(size int) Handle {
			h, p, err := a.AllocWithShard(shard, size)
			if err != nil {
				b.Error(err)
				return 0
			}
			p[0], p[size-1] = 1, 2
			return h
		}
		drop := func(h Handle) {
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
			for i := range burst {
				burst[i] = alloc(65536)
			}
			for i := range burst {
				drop(burst[i*7%len(burst)])
			}
		}
		for _, h := range live {
			drop(h)
		}
	})
	b.StopTimer()
	a.AssertNoLeaks(b)
	b.ReportMetric(float64(a.Stats().MappedBytes), "warm-B")
}

func BenchmarkShardRouting(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	for _, mode := range []string{"auto", "worker", "shared"} {
		b.Run(mode, func(b *testing.B) {
			a := New()
			defer a.Close()
			var seq atomic.Int64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				shard := int(seq.Add(1) - 1)
				if mode == "shared" {
					shard = 0
				}
				for pb.Next() {
					var h Handle
					var p []byte
					var err error
					if mode == "auto" {
						h, p, err = a.Alloc(4096)
					} else {
						h, p, err = a.AllocWithShard(shard, 4096)
					}
					if err != nil {
						b.Error(err)
						return
					}
					p[0] = 1
					if err := a.Free(h); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			a.AssertNoLeaks(b)
		})
	}
}

// Includes slab creation and teardown. Only the first slot is touched.
func BenchmarkSlabCycle(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		s, err := NewSlab(64, 4096, false)
		if err != nil {
			b.Fatal(err)
		}
		h, p, ok := s.Alloc()
		if !ok {
			b.Fatal("empty")
		}
		p[0] = 1
		if err := s.Free(h); err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
