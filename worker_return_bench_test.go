package vibemem

import "testing"

// BenchmarkWorkerReturn isolates a single publication and drain from the
// channel handoff and consumer scheduling in BenchmarkWorkerHandoff.
// The same goroutine performs both sides. Include allocation and validation.
func BenchmarkWorkerReturn(b *testing.B) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(4096, 8)
	c.Returns = &q
	if err := w.Init(c); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	var one [1]WorkerHandle
	for b.Loop() {
		h, p, err := w.Alloc(4096)
		if err != nil {
			b.Fatal(err)
		}
		p[0] = 1
		one[0] = h
		if err := q.Submit(one[:]); err != nil {
			b.Fatal(err)
		}
		if n, err := w.Drain(); err != nil || n != 1 {
			b.Fatal(n, err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
}
