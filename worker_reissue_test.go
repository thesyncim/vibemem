package vibemem

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
)

func TestWorkerReissue(t *testing.T) {
	var w Worker
	c := workerConfig(65536, 20)
	c.Adaptive = true
	c.Slots[0] = 1
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	var hs [20]WorkerHandle
	for i := range hs {
		h, p, err := w.AllocFor(3, 65536-i)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
		p[0] = byte(i)
	}
	w.AdvanceEpoch()
	w.AdvanceEpoch()
	for i, old := range hs {
		before, ok := w.Bytes(old)
		if !ok || before[0] != byte(i) {
			t.Fatal(i)
		}
		addr := &before[0]
		h, p, err := w.Reissue(old)
		if err != nil || h == old || &p[0] != addr || len(p) != 65536-i || cap(p) != len(p) {
			t.Fatal(i, err)
		}
		if _, ok := w.Bytes(old); ok {
			t.Fatal("old view resolved")
		}
		if _, _, err := w.Reissue(old); err != ErrStaleHandle {
			t.Fatal(err)
		}
		if _, _, err := w.Reissue(h ^ 1<<24); err != ErrStaleHandle {
			t.Fatal(err)
		}
		hs[i] = h
	}
	if s := w.Stats(); s.Allocs != 40 || s.Frees != 20 || s.LiveObjects != 20 || s.LiveBytes != 20*65536-190 || w.scores[3] < 2 {
		t.Fatal(s)
	}
	if err := w.Close(); err != ErrLeakDetected {
		t.Fatal(err)
	}
	for _, h := range hs {
		if err := w.Free(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Reissue(hs[0]); err != ErrClosed {
		t.Fatal(err)
	}
}

// Same two channels, consumer count and work window as WorkerHandoff.
// The returning job is the synchronization event. No separate queue is
// necessary when the owner receives the complete job back.
func BenchmarkWorkerCompletion(b *testing.B) {
	if PoisonEnabled {
		b.Skip("normal build only")
	}
	for _, count := range []int{1, 32} {
		b.Run(fmt.Sprintf("count=%d", count), func(b *testing.B) {
			type job struct{ h [32]WorkerHandle }
			var pool [8]job
			ready := make(chan *job, len(pool))
			jobs := make(chan *job, len(pool))
			for i := range pool {
				ready <- &pool[i]
			}
			var w Worker
			if err := w.Init(workerConfig(4096, 256)); err != nil {
				b.Fatal(err)
			}
			var consumers sync.WaitGroup
			for range max(1, runtime.GOMAXPROCS(0)-1) {
				consumers.Go(func() {
					for j := range jobs {
						ready <- j
					}
				})
			}
			b.ReportAllocs()
			for b.Loop() {
				j := <-ready
				for i, h := range j.h[:count] {
					var p []byte
					var err error
					if h == 0 {
						j.h[i], p, err = w.Alloc(4096)
					} else {
						j.h[i], p, err = w.Reissue(h)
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
			for i := range pool {
				for _, h := range pool[i].h[:count] {
					if h != 0 {
						if err := w.Free(h); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*count), "ns/buffer")
		})
	}
}

func TestWorkerReissueAfterCompletion(t *testing.T) {
	type job struct {
		h WorkerHandle
		p []byte
	}
	var w Worker
	if err := w.InitFixed(workerConfig(4096, 1)); err != nil {
		t.Fatal(err)
	}
	h, p, err := w.Alloc(4095)
	if err != nil {
		t.Fatal(err)
	}
	work := make(chan job)
	completed := make(chan WorkerHandle)
	go func() {
		defer close(completed)
		for j := range work {
			j.p[len(j.p)-1] = j.p[0] ^ 0xff
			completed <- j.h
		}
	}()
	for i := range 256 {
		p[0] = byte(i)
		work <- job{h, p}
		old := <-completed
		if old != h || p[len(p)-1] != byte(i)^0xff {
			t.Fatal("completion order", i)
		}
		h, p, err = w.Reissue(old)
		if err != nil || h == old || len(p) != 4095 || cap(p) != 4095 {
			t.Fatal(i, h, err)
		}
		if w.Free(old) != ErrDoubleFree {
			t.Fatal("stale handle accepted")
		}
	}
	close(work)
	if _, ok := <-completed; ok {
		t.Fatal("extra completion")
	}
	if err := w.Free(h); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerRouteSurvivesTrimming(t *testing.T) {
	var w Worker
	c := workerConfig(MaxSizeClassBytes, 4)
	c.ID = 255
	c.Slots[0] = 1
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var handles [4]WorkerHandle
	for round := range 3 {
		for i := range handles {
			h, p, err := w.Alloc(MaxSizeClassBytes)
			if err != nil || len(p) != MaxSizeClassBytes || h.Owner() != c.ID || uint32(h)>>20&15 != NumSizeClasses-1 {
				t.Fatal(round, i, h, err)
			}
			handles[i] = h
			p[0], p[len(p)-1] = byte(i), byte(round)
		}
		for i, h := range handles {
			if p, ok := w.Bytes(h); !ok || p[0] != byte(i) || p[len(p)-1] != byte(round) {
				t.Fatal("wrong mapping", round, i)
			}
			if err := w.Free(h); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := w.Trim(); err != nil {
			t.Fatal(err)
		}
	}
}

// Exercise the same validated handles in both fixed and growing layouts.
// Switch classes and reuse a nontrivial free list in every iteration.
func TestWorkerReissueNoHeap(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		c := workerConfig(65536, 20)
		c.Slots[0] = 2
		c.ID = 255
		var w Worker
		init := w.Init
		if fixed {
			init = w.InitFixed
		}
		if err := init(c); err != nil {
			t.Fatal(err)
		}
		if n := testing.AllocsPerRun(25, func() {
			var hs [22]WorkerHandle
			for i := range hs {
				size := 65536 - i
				if i < 2 {
					size = 64 - i
				}
				h, p, err := w.AllocFor(1, size)
				if err != nil || len(p) != size || cap(p) != size {
					panic("allocation failed")
				}
				hs[i] = h
			}
			for i, h := range hs {
				next, p, err := w.Reissue(h)
				if err != nil || h == next || next.Owner() != 255 {
					panic("reissue failed")
				}
				p[0] = byte(i)
				hs[i] = next
			}
			for j := range hs {
				i := j * 7 % len(hs)
				h := hs[i]
				p, ok := w.Bytes(h)
				if !ok || p[0] != byte(i) || w.Free(h) != nil {
					panic("wrong address or generation")
				}
			}
		}); n != 0 {
			t.Fatalf("fixed=%t: %g allocations", fixed, n)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
