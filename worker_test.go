package vibemem

import (
	"bytes"
	"math/rand"
	"runtime"
	"sync"
	"testing"
)

func workerConfig(size int, n uint32) WorkerConfig {
	class, ok := SizeClassIndex(size)
	if !ok {
		panic("bad test class")
	}
	c := WorkerConfig{ID: 37}
	c.Slots[class] = n
	return c
}

func TestWorkerBoundaries(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		c := WorkerConfig{ID: 255, Adaptive: adaptive}
		for i := range c.Slots {
			c.Slots[i] = 3
		}
		var w Worker
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		if err := w.Init(c); err != ErrInvalidSize {
			t.Fatal(err)
		}
		for i, size := range sizeClassTable {
			var hs [3]WorkerHandle
			for j := range hs {
				h, p, err := w.Alloc(size - j)
				if err != nil || len(p) != size-j || cap(p) != len(p) || h.Owner() != c.ID {
					t.Fatalf("class %d: %v", i, err)
				}
				p[0], p[len(p)-1] = byte(i), byte(j)
				hs[j] = h
			}
			if _, _, err := w.Alloc(size); err != ErrWorkerFull {
				t.Fatal(err)
			}
			for j, h := range hs {
				p, ok := w.Bytes(h)
				if !ok || len(p) != size-j || p[0] != byte(i) || p[len(p)-1] != byte(j) {
					t.Fatalf("mapping adaptive=%v class=%d j=%d h=%x ok=%t len=%d slot=%x", adaptive, i, j, h, ok, len(p), w.meta[w.classes[i].meta:w.classes[i].meta+24])
				}
				if _, ok := w.Bytes(h ^ (1 << 24)); ok {
					t.Fatal("wrong owner")
				}
				if err := w.Free(h); err != nil {
					t.Fatal(err)
				}
				if err := w.Free(h); err != ErrDoubleFree {
					t.Fatal(err)
				}
				if _, ok := w.Bytes(h + 1<<32); ok {
					t.Fatal("unoccupied slot visible")
				}
			}
		}
		if _, _, err := w.Alloc(0); err != ErrInvalidSize {
			t.Fatal(err)
		}
		if _, _, err := w.Alloc(MaxSizeClassBytes + 1); err != ErrInvalidSize {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Alloc(64); err != ErrClosed {
			t.Fatal(err)
		}
		if err := w.Init(c); err == nil {
			t.Fatal("reinitialized worker")
		}
	}
}

func TestWorkerBorrowed(t *testing.T) {
	var w Worker
	if err := w.Init(WorkerConfig{}); err != ErrInvalidSize {
		t.Fatal(err)
	}
	if err := w.Init(workerConfig(64, workerSlots+1)); err != ErrInvalidSize {
		t.Fatal(err)
	}
	c := workerConfig(64, 33)
	p, m, err := c.Layout()
	if err != nil || p != 33*64 || m != 33*8 {
		t.Fatal(p, m, err)
	}
	raw := bytes.Repeat([]byte{0xff}, p+m+2)
	if err := w.InitRegion(c, raw[:p+m-1]); err != ErrInvalidSize {
		t.Fatal(err)
	}
	if err := w.InitRegion(c, raw[1:]); err != nil {
		t.Fatal(err)
	}
	h, buf, err := w.Alloc(63)
	if err != nil {
		t.Fatal(err)
	}
	if &buf[0] != &raw[1] || buf[0] != 0xff {
		t.Fatal("payload replaced")
	}
	if err := w.Close(); err != ErrLeakDetected {
		t.Fatal(err)
	}
	if n, err := w.Trim(); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := w.Free(h); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if raw[0] != 255 || raw[len(raw)-1] != 255 {
		t.Fatal("guard overwritten")
	}
	if s := w.Stats(); s.LiveObjects != 0 || s.LiveBytes != 0 || s.PayloadBytes != 0 || s.MetadataBytes != 0 || s.Allocs != s.Frees {
		t.Fatal(s)
	}
}

func TestWorkerRandom(t *testing.T) {
	for _, n := range []uint32{1, 15, 16, 17, 33, 131} {
		for _, adaptive := range []bool{false, true} {
			c := workerConfig(128, n)
			c.Adaptive = adaptive
			var w Worker
			if err := w.Init(c); err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewSource(int64(n)))
			live := map[WorkerHandle]byte{}
			total := 0
			for step := range 4000 {
				if step%5 == 0 {
					w.AdvanceEpoch()
				}
				if len(live) == 0 || len(live) < int(n) && rng.Intn(3) != 0 {
					size := 65 + rng.Intn(64)
					h, p, err := w.AllocFor(uint8(rng.Intn(4)), size)
					if err != nil {
						t.Fatal(err)
					}
					if _, exists := live[h]; exists {
						t.Fatal("duplicate")
					}
					p[0] = byte(step)
					live[h] = p[0]
					total += size
				} else {
					for h, x := range live {
						p, ok := w.Bytes(h)
						if !ok || p[0] != x {
							t.Fatalf("alias n=%d adaptive=%v h=%x step=%d ok=%v len=%d", n, adaptive, h, step, ok, len(p))
						}
						total -= len(p)
						if err := w.Free(h); err != nil {
							t.Fatal(err)
						}
						if _, ok := w.Bytes(h); ok {
							t.Fatal("stale handle")
						}
						delete(live, h)
						break
					}
				}
				if s := w.Stats(); s.LiveObjects != len(live) || s.LiveBytes != total {
					t.Fatal(s)
				}
			}
			for h := range live {
				if err := w.Free(h); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestReturnQueue(t *testing.T) {
	var q ReturnQueue
	var w, other Worker
	c := workerConfig(64, 9)
	c.Returns = &q
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	if err := other.Init(c); err == nil {
		t.Fatal("bound twice")
	}
	if err := q.Submit(nil); err != ErrInvalidSize {
		t.Fatal(err)
	}
	if err := q.Submit(make([]WorkerHandle, 33)); err != ErrInvalidSize {
		t.Fatal(err)
	}
	var hs [9]WorkerHandle
	for i := range hs {
		h, _, err := w.Alloc(64)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	if err := q.Submit([]WorkerHandle{hs[0], hs[1] ^ (1 << 24)}); err != ErrStaleHandle {
		t.Fatal(err)
	}
	for i := range 8 {
		if err := q.Submit(hs[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Submit(hs[8:]); err != ErrReturnsFull {
		t.Fatal(err)
	}
	if n, err := w.Drain(); n != 8 || err != nil {
		t.Fatal(n, err)
	}
	stale := hs[0]
	if err := q.Submit([]WorkerHandle{stale, hs[8]}); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Drain(); n != 1 || err != ErrDoubleFree {
		t.Fatal(n, err)
	}
	if err := q.Submit(hs[:1]); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != ErrReturnsPending {
		t.Fatal(err)
	}
	if n, err := w.Drain(); n != 0 || err != ErrDoubleFree {
		t.Fatal(n, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := q.Submit(hs[:1]); err != ErrClosed {
		t.Fatal(err)
	}
}

func TestConcurrentWorkerReturns(t *testing.T) {
	const workers, batches = 16, 16
	c := workerConfig(64, workers*batches*ReturnBatchSize)
	var q ReturnQueue
	c.Returns = &q
	var w Worker
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	hs := make([]WorkerHandle, workers*batches*ReturnBatchSize)
	for i := range hs {
		h, _, err := w.Alloc(64)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			for j := range batches {
				start := (i*batches + j) * ReturnBatchSize
				// Mix inline singletons with regular batches while Drain is running.
				width := ReturnBatchSize
				if j%4 == 0 {
					width = 1
				}
				for pos := start; pos < start+ReturnBatchSize; {
					err := q.Submit(hs[pos : pos+width])
					if err == nil {
						pos += width
						continue
					}
					if err != ErrReturnsFull {
						t.Error(err)
						return
					}
					runtime.Gosched()
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for {
		n, err := w.Drain()
		if err != nil {
			t.Error(err)
		}
		select {
		case <-done:
			if _, err := w.Drain(); err != nil {
				t.Fatal(err)
			}
			if s := w.Stats(); s.LiveObjects != 0 || s.Allocs != s.Frees {
				t.Fatal(s)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			return
		default:
			if n == 0 {
				runtime.Gosched()
			}
		}
	}
}

func TestWorkerHeap(t *testing.T) {
	c := workerConfig(4096, 64)
	var q ReturnQueue
	c.Returns = &q
	var w Worker
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if n := testing.AllocsPerRun(500, func() {
		var batch [32]WorkerHandle
		for i := range batch {
			h, _, err := w.Alloc(4096)
			if err != nil {
				panic(err)
			}
			batch[i] = h
		}
		if err := q.Submit(batch[:]); err != nil {
			panic(err)
		}
		if _, err := w.Drain(); err != nil {
			panic(err)
		}
	}); n != 0 {
		t.Fatal(n)
	}
	c.Returns = nil
	p, m, _ := c.Layout()
	raw := make([]byte, p+m)
	if n := testing.AllocsPerRun(100, func() {
		var local Worker
		if err := local.InitRegion(c, raw); err != nil {
			panic(err)
		}
		h, _, err := local.Alloc(4096)
		if err != nil {
			panic(err)
		}
		if err := local.Free(h); err != nil {
			panic(err)
		}
		if err := local.Close(); err != nil {
			panic(err)
		}
	}); n != 0 {
		t.Fatalf("borrowed lifecycle %g allocations", n)
	}
}
