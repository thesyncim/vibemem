package vibemem

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// Use the same interleaving and number of live bytes in both modes.
// Every fourth record survives. The first stream trained for two epochs.
func placementCycle(tb testing.TB, adaptive bool, hs []WorkerHandle) int {
	tb.Helper()
	n := len(hs)
	c := workerConfig(256, uint32(n))
	c.Adaptive = adaptive
	var w Worker
	if err := w.Init(c); err != nil {
		tb.Fatal(err)
	}
	defer w.Close()
	seed, _, err := w.AllocFor(1, 256)
	if err != nil {
		tb.Fatal(err)
	}
	w.AdvanceEpoch()
	w.AdvanceEpoch()
	if err := w.Free(seed); err != nil {
		tb.Fatal(err)
	}

	for i := range hs {
		stream := uint8(0)
		if i%4 == 0 {
			stream = 1
		}
		h, p, err := w.AllocFor(stream, 256)
		if err != nil {
			tb.Fatal(err)
		}
		p[0], p[255] = 0x6a, 0x53
		hs[i] = h
	}
	for i, h := range hs {
		if i%4 != 0 {
			if err := w.Free(h); err != nil {
				tb.Fatal(err)
			}
		}
	}
	advised, err := w.Trim()
	if err != nil {
		tb.Fatal(err)
	}
	for i := 0; i < n; i += 4 {
		p, ok := w.Bytes(hs[i])
		if !ok || p[0] != 0x6a || p[255] != 0x53 {
			tb.Fatal("trim damaged live page")
		}
		if err := w.Free(hs[i]); err != nil {
			tb.Fatal(err)
		}
	}
	return advised
}

func TestWorkerLifetimePlacement(t *testing.T) {
	if !OutsideHeap() {
		t.Skip("requires mmap")
	}
	hs := make([]WorkerHandle, osPageSize()/256*16)
	if n := placementCycle(t, false, hs); n != 0 {
		t.Fatal(n)
	}
	if n := placementCycle(t, true, hs); n != 12*osPageSize() {
		t.Fatalf("advised %d bytes", n)
	}
}

func BenchmarkWorkerPlacement(b *testing.B) {
	if !OutsideHeap() {
		b.Skip("requires mmap")
	}
	for _, adaptive := range []bool{false, true} {
		b.Run(fmt.Sprintf("adaptive=%t", adaptive), func(b *testing.B) {
			hs := make([]WorkerHandle, osPageSize()/256*16)
			n := 0
			for b.Loop() {
				n = placementCycle(b, adaptive, hs)
			}
			b.ReportMetric(float64(n), "advised-B")
		})
	}
}

func BenchmarkWorkerLocal(b *testing.B) {
	if PoisonEnabled {
		b.Skip("use normal build")
	}
	c := workerConfig(4096, 64)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var w Worker
		if err := w.Init(c); err != nil {
			b.Error(err)
			return
		}
		defer w.Close()
		for pb.Next() {
			h, p, err := w.Alloc(4096)
			if err != nil {
				b.Error(err)
				return
			}
			p[0] = 1
			if err := w.Free(h); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// Compare identical fixed-size jobs, including the same channel transfer.
// One owner allocates. Consumers return handles directly or publish batches.
// Up to eight jobs can be outstanding, matching the inbox capacity.
func BenchmarkWorkerHandoff(b *testing.B) {
	if PoisonEnabled {
		b.Skip("use normal build")
	}
	for _, count := range []int{1, 32} {
		for _, batched := range []bool{false, true} {
			b.Run(fmt.Sprintf("count=%d/batched=%t", count, batched), func(b *testing.B) {
				type job struct{ h [32]WorkerHandle }
				var pool [8]job
				ready := make(chan *job, len(pool))
				jobs := make(chan *job, len(pool))
				for i := range pool {
					ready <- &pool[i]
				}
				var q ReturnQueue
				var w Worker
				c := workerConfig(4096, 256)
				c.Returns = &q
				if err := w.Init(c); err != nil {
					b.Fatal(err)
				}
				a := New(WithMaxEmptyExtentsPerBin(4))
				var consumers sync.WaitGroup
				for range max(1, runtime.GOMAXPROCS(0)-1) {
					consumers.Go(func() {
						for j := range jobs {
							if batched {
								if err := q.Submit(j.h[:count]); err != nil {
									b.Error(err)
								}
							} else {
								for _, h := range j.h[:count] {
									if err := a.Free(Handle(h)); err != nil {
										b.Error(err)
									}
								}
							}
							ready <- j
						}
					})
				}
				b.ReportAllocs()
				for b.Loop() {
					j := <-ready
					if batched {
						if _, err := w.Drain(); err != nil {
							b.Fatal(err)
						}
					}
					for i := range count {
						var p []byte
						var err error
						if batched {
							j.h[i], p, err = w.Alloc(4096)
						} else {
							var h Handle
							h, p, err = a.AllocWithShard(0, 4096)
							j.h[i] = WorkerHandle(h)
						}
						if err != nil {
							b.Fatal(err)
						}
						p[0] = 1
					}
					jobs <- j
				}
				close(jobs)
				consumers.Wait()
				if _, err := w.Drain(); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
				if err := a.Close(); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*count), "ns/buffer")
			})
		}
	}
}

// Mirror BenchmarkSessionChurn with worst-case capacity per class.
func BenchmarkWorkerSessionChurn(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("normal build only")
	}
	var reserved atomic.Int64
	var worker atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		shard := int(worker.Add(1) - 1)
		var live [128]WorkerHandle
		var burst [24]WorkerHandle
		sizes := [...]int{80, 256, 1500, 4096, 4097, 16384, 16385, 65536}
		var a Worker
		var c WorkerConfig
		for _, size := range sizes {
			class, _ := SizeClassIndex(size)
			c.Slots[class] = 128
		}
		large, _ := SizeClassIndex(65536)
		c.Slots[large] += 24
		if err := a.Init(c); err != nil {
			b.Error(err)
			return
		}
		defer func() {
			stats := a.Stats()
			reserved.Add(int64(stats.PayloadBytes + stats.MetadataBytes))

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

	b.ReportMetric(float64(reserved.Load()), "reserved-B")
}
