package vibemem

import "testing"

// BenchmarkWorkerReturnBurst measures the cost of eight independent single
// publications before the consumer runs, without channel or scheduler noise.
func BenchmarkWorkerReturnBurst(b *testing.B) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(4096, 8)
	c.Returns = &q
	if err := w.Init(c); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		for range 8 {
			h, p, err := w.Alloc(4096)
			if err != nil {
				b.Fatal(err)
			}
			p[0] = 1
			if err := q.SubmitOne(h); err != nil {
				b.Fatal(err)
			}
		}
		if n, err := w.Drain(); err != nil || n != 8 {
			b.Fatal(n, err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*8), "ns/buffer")
}
