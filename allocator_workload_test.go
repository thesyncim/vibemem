package vibemem

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

// Each worker cycles 32 live buffers. All variants keep the bytes reachable
// and consume the previous contents. Use -cpu to choose workers. This measures
// aggregate throughput, not latency. Only compare variants with the same work.
func BenchmarkBufferRing(b *testing.B) {
	if MemguardEnabled() || PoisonEnabled {
		b.Skip("use a normal build for the throughput comparison")
	}
	const live = 32
	type ring struct {
		buf [live][]byte
		h   [live]Handle
	}
	for _, size := range []int{4096, 4097, 262144} {
		for _, mode := range []string{"dirty-touch", "zero-touch", "make-touch", "dirty-copy", "make-copy", "reuse-copy"} {
			b.Run(fmt.Sprintf("%d/%s", size, mode), func(b *testing.B) {
				makeFresh := mode == "make-touch" || mode == "make-copy"
				local := mode == "reuse-copy"
				full := mode == "dirty-copy" || mode == "make-copy" || local
				zero := mode == "zero-touch"
				a := New()
				defer a.Close()
				src := make([]byte, size)
				for i := range src {
					src[i] = byte(i + 1)
				}
				workers := runtime.GOMAXPROCS(0)
				rings := make([]ring, workers)
				for w := range rings {
					for i := range live {
						if makeFresh || local {
							rings[w].buf[i] = make([]byte, size)
						} else {
							h, buf, err := a.AllocWithShard(w, size)
							if err != nil {
								b.Fatal(err)
							}
							rings[w].h[i], rings[w].buf[i] = h, buf
						}
						copy(rings[w].buf[i], src)
					}
				}
				if full {
					b.SetBytes(int64(size))
				}
				var next, result atomic.Uint64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					w := int(next.Add(1) - 1)
					r := &rings[w]
					var sum uint64
					i := 0
					for pb.Next() {
						old := r.buf[i]
						sum += uint64(old[0]) + uint64(old[len(old)-1])
						switch {
						case makeFresh:
							r.buf[i] = make([]byte, size)
						case !local:
							if err := a.Free(r.h[i]); err != nil {
								b.Error(err)
								return
							}
							h, buf, err := a.AllocWithShard(w, size)
							if err != nil {
								b.Error(err)
								return
							}
							r.h[i], r.buf[i] = h, buf
						}
						buf := r.buf[i]
						if zero {
							clear(buf)
						}
						if full {
							copy(buf, src)
						} else {
							buf[0] = byte(i + 1)
						}
						i = (i + 1) & (live - 1)
					}
					result.Add(sum)
				})
				b.StopTimer()
				runtime.KeepAlive(result.Load())
				for w := range rings {
					for _, h := range rings[w].h {
						if h != 0 {
							if err := a.Free(h); err != nil {
								b.Fatal(err)
							}
						}
					}
				}
				runtime.KeepAlive(rings)
				if b.Failed() {
					return
				}
				a.AssertNoLeaks(b)
			})
		}
	}
}

// 1 MiB slots give two slots per extent. A reverse drain empties the
// last entry of the partial list each time, maximizing a forward scan.
// A round consists of 2*n allocations and 2*n frees.
func BenchmarkReverseExtentDrain(b *testing.B) {
	if !OutsideHeap() || PoisonEnabled || MemguardEnabled() {
		b.Skip("requires lazy mmap without poisoning")
	}
	for _, n := range []int{16, 128, 512} {
		b.Run(fmt.Sprintf("extents%d", n), func(b *testing.B) {
			a := New(WithMaxEmptyExtentsPerBin(n))
			defer a.Close()
			h := make([]Handle, 2*n)
			round := func() {
				for i := range h {
					x, _, err := a.AllocWithShard(0, 1<<20)
					if err != nil {
						b.Fatal(err)
					}
					h[i] = x
				}
				for i := 0; i < len(h); i += 2 {
					if err := a.Free(h[i]); err != nil {
						b.Fatal(err)
					}
				}
				for i := len(h) - 1; i > 0; i -= 2 {
					if err := a.Free(h[i]); err != nil {
						b.Fatal(err)
					}
				}
			}
			round()
			b.ReportAllocs()
			for b.Loop() {
				round()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(2*n), "ns/pair")
			a.AssertNoLeaks(b)
		})
	}
}

func BenchmarkAllocatorStats(b *testing.B) {
	a := New()
	defer a.Close()
	h, _, err := a.AllocWithShard(0, 4096)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if s := a.Stats(); s.LiveObjects != 1 || s.LiveBytes != 4096 {
			b.Fatalf("unexpected accounting %+v", s)
		}
	}
	if err := a.Free(h); err != nil {
		b.Fatal(err)
	}
}
