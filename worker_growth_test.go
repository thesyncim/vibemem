package vibemem

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"testing"
)

func TestWorkerBlockLifetime(t *testing.T) {
	if !OutsideHeap() || bits.UintSize != 64 {
		t.Skip("requires 64-bit mmap")
	}
	const size = 65536
	c := workerConfig(size, 67)
	c.Slots[0] = 1
	for _, adaptive := range []bool{false, true} {
		var w Worker
		c.Adaptive = adaptive
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.PayloadBytes != 0 || s.MetadataBytes == 0 {
			t.Fatal(s)
		}
		small, p, err := w.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		p[0] = 27
		if adaptive {
			seed, _, err := w.AllocFor(1, size)
			if err != nil {
				t.Fatal(err)
			}
			w.AdvanceEpoch()
			w.AdvanceEpoch()
			if err := w.Free(seed); err != nil {
				t.Fatal(err)
			}
		}
		var hs [67]WorkerHandle
		for i := range hs {
			h, buf, err := w.AllocFor(uint8(i%2), size-i)
			if err != nil || len(buf) != size-i || cap(buf) != len(buf) {
				t.Fatalf("slot %d: %v", i, err)
			}
			hs[i] = h
			buf[0], buf[len(buf)-1] = byte(i), byte(i+1)
		}
		if _, _, err := w.Alloc(size); err != ErrWorkerFull {
			t.Fatal(err)
		}
		peak := w.Stats()
		// Keep the first view and an object in a different size class live.
		for _, h := range hs[1:] {
			if err := w.Free(h); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := w.Trim(); err != nil || n == 0 {
			t.Fatal(n, err)
		}
		if s := w.Stats(); s.PayloadBytes >= peak.PayloadBytes || s.LiveBytes != size+1 {
			t.Fatal(s)
		}
		if b, ok := w.Bytes(hs[0]); !ok || b[len(b)-1] != 1 || p[0] != 27 {
			t.Fatal("trim damaged survivor")
		}
		if err := w.Free(hs[0]); err != nil {
			t.Fatal(err)
		}
		if err := w.Free(small); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Trim(); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.PayloadBytes != 0 || s.MetadataBytes != peak.MetadataBytes {
			t.Fatal(s)
		}
		if n, err := w.Trim(); n != 0 || err != nil {
			t.Fatal(n, err)
		}
		// Regrow all blocks. Free links must survive releasing the payload.
		old := hs
		for i := range hs {
			h, buf, err := w.Alloc(size)
			if err != nil {
				t.Fatal(i, err)
			}
			buf[0] = byte(i)
			hs[i] = h
		}
		for _, h := range old {
			if _, ok := w.Bytes(h); ok || w.Free(h) != ErrDoubleFree {
				t.Fatalf("stale handle %x", h)
			}
		}
		for i, h := range hs {
			if b, ok := w.Bytes(h); !ok || b[0] != byte(i) {
				t.Fatal("aliased slot", i)
			}
			if err := w.Free(h); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.PayloadBytes != 0 || s.MetadataBytes != 0 {
			t.Fatal(s)
		}
	}
}

func TestWorkerFixedLayoutAndGeneration(t *testing.T) {
	c := workerConfig(65536, 24)
	c.Slots[0] = 1
	p, m, _ := c.Layout()
	var w Worker
	if err := w.InitFixed(c); err != nil {
		t.Fatal(err)
	}
	initial := w.Stats()
	if initial.PayloadBytes < p || initial.MetadataBytes < m {
		t.Fatal(initial)
	}
	h, _, err := w.Alloc(64)
	if err != nil {
		t.Fatal(err)
	}
	// Force the last nonzero generation, then check wrap and occupancy.
	binary.LittleEndian.PutUint32(w.meta[4:], ^uint32(0))
	if err := w.Free(h | WorkerHandle(0xffffffff)<<32); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Bytes(h); ok {
		t.Fatal("free slot visible")
	}
	if _, err := w.Trim(); err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.PayloadBytes != initial.PayloadBytes {
		t.Fatal(s)
	}
	h, _, err = w.Alloc(64)
	if err != nil || h>>32 != 1 {
		t.Fatal(h, err)
	}
	if err := w.Free(h); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerMixedReturns(t *testing.T) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(128, 128)
	c.ID = 255
	c.Returns = &q
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	if err := q.SubmitOne(0); err != ErrStaleHandle {
		t.Fatal(err)
	}
	var hs [128]WorkerHandle
	var views [128][]byte
	for i := range hs {
		var err error
		hs[i], views[i], err = w.Alloc(128)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Fill every lane with singletons, then reuse every lane for batches.
	// Each producer writes its view before publication.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 16 {
				views[i*16+j][0] = 42
			}
			if err := q.SubmitOne(hs[i*16]); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := q.SubmitOne(hs[1]); err != ErrReturnsFull {
		t.Fatal(err)
	}
	if n, err := w.Drain(); err != nil || n != 8 {
		t.Fatal(n, err)
	}
	for i := range 8 {
		if views[i*16+1][0] != 42 {
			t.Fatal("damaged neighbor")
		}
		if err := q.Submit(hs[i*16+1 : i*16+16]); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := w.Drain(); err != nil || n != 120 {
		t.Fatal(n, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := q.SubmitOne(hs[0]); err != ErrClosed {
		t.Fatal(err)
	}
}

func TestReturnQueueCloseRace(t *testing.T) {
	// Stale submissions are checked on drain. A late submission either loses
	// to Close or prevents Close from succeeding until drained.
	for range 100 {
		var w Worker
		var q ReturnQueue
		c := workerConfig(64, 8)
		c.Returns = &q
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		h := WorkerHandle(1<<32 | uint64(c.ID)<<24 | 7)
		done := make(chan error, 1)
		go func() { done <- q.SubmitOne(h) }()
		closeErr := w.Close()
		err := <-done
		if closeErr == nil {
			if err != ErrClosed {
				t.Fatal(err)
			}
			continue
		}
		if closeErr != ErrReturnsPending || err != nil {
			t.Fatal(closeErr, err)
		}
		if n, err := w.Drain(); err != ErrDoubleFree || n != 0 {
			t.Fatal(n, err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkerBlockArithmetic(t *testing.T) {
	// Check both sides of each boundary without reserving the largest layouts.
	if bits.UintSize != 64 {
		t.Skip("large address space")
	}
	for _, n := range []uint32{1, 2, 3, 7, 31, 255, 1025, 65535, workerSlots - 1, workerSlots} {
		var w Worker
		var c WorkerConfig
		for i := range c.Slots {
			c.Slots[i] = uint32(max(1, int(n)-i))
		}
		p, _, err := c.Layout()
		if err != nil {
			t.Fatal(err)
		}
		w.layout(c, workerBlockTarget(p, NumSizeClasses))
		var next uint32
		for class, b := range w.classes {
			if w.ranges[class].blockBase != next {
				t.Fatal("overlapping directory", next, b)
			}
			for first := uint32(0); first < b.limit; first += b.blockSlots {
				end := min(first+b.blockSlots, b.limit)
				for _, i := range []uint32{first, end - 1} {
					block := b.block(i)
					if block != i/b.blockSlots || w.ranges[class].blockBase+block != next || next >= workerBlocks {
						t.Fatal(i, block, b)
					}
					if int(i)*b.stride+b.blockBias(block) != b.skew(block)+int(i-first)*b.stride {
						t.Fatal("offset", i, b)
					}
				}
				next++
			}
		}
	}
}

func TestWorkerMappingFailureRetry(t *testing.T) {
	if !OutsideHeap() || bits.UintSize != 64 {
		t.Skip("requires 64-bit mmap")
	}
	c := workerConfig(65536, 17)
	c.Slots[0] = 1
	var w Worker
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	class, _ := SizeClassIndex(65536)
	b := &w.classes[class]
	stride := b.stride
	// A negative mapping length fails before entering the OS.
	b.stride = -1
	if _, _, err := w.Alloc(65536); err != ErrInvalidSize {
		t.Fatal(err)
	}
	b.stride = stride
	if s := w.Stats(); s.LiveObjects != 0 || s.Allocs != 0 || s.PayloadBytes != 0 {
		t.Fatal(s)
	}
	var handles [17]WorkerHandle
	for i := range handles {
		h, _, err := w.Alloc(65536)
		if err != nil {
			t.Fatal(err)
		}
		handles[i] = h
	}
	for _, h := range handles {
		if err := w.Free(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReturnQueueInlineAndPending(t *testing.T) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(4096, 4)
	c.Returns = &q
	c.ID = 255
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	var hs [4]WorkerHandle
	for i := range hs {
		h, _, err := w.Alloc(4096)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	// Pause a producer between reservation and publication. A second
	// producer publishes the inline lane and a third uses another batch.
	q.state.Store(1)
	if err := q.SubmitOne(hs[3]); err != nil {
		t.Fatal(err)
	}
	if err := q.Submit(hs[1:3]); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Drain(); err != nil || n != 3 || q.state.Load() != drainStep|1 {
		t.Fatal(n, err, q.state.Load())
	}
	q.ready[0].Store(uint64(hs[0]))
	if n, err := w.Drain(); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerReuseWithoutHeap(t *testing.T) {
	var w Worker
	var q ReturnQueue
	c := workerConfig(65536, 24)
	c.Slots[0] = 4
	c.Returns = &q
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	// AllocsPerRun warms up each block before sampling.
	if n := testing.AllocsPerRun(25, func() {
		var batch [24]WorkerHandle
		for i := range batch {
			h, _, err := w.Alloc(65536)
			if err != nil {
				panic(err)
			}
			batch[i] = h
		}
		if err := q.SubmitOne(batch[0]); err != nil {
			panic(err)
		}
		if err := q.Submit(batch[1:]); err != nil {
			panic(err)
		}
		if n, err := w.Drain(); err != nil || n != len(batch) {
			panic("incomplete drain")
		}
	}); n != 0 {
		t.Fatal(n)
	}
}

// Fill every reservation with single returns, then reuse the same lanes for
// batches, including the mailbox normally used for a single handle. A batch
// length must never look like a handle or survive another generation.
func TestReturnQueueLaneReuse(t *testing.T) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(64, returnLanes*ReturnBatchSize)
	c.Returns = &q
	c.ID = 255
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	for round := range 12 {
		total := 0
		for i := range returnLanes {
			var hs [ReturnBatchSize]WorkerHandle
			n := [...]int{1, ReturnBatchSize, 1 + i%2}[round%3]
			for j := range n {
				h, _, err := w.Alloc(64)
				if err != nil {
					t.Fatal(err)
				}
				hs[j] = h
			}
			if err := q.Submit(hs[:n]); err != nil {
				t.Fatal(err)
			}
			clear(hs[:])
			total += n
		}
		if n, err := w.Drain(); err != nil || n != total {
			t.Fatal(round, n, err)
		}
		if n, err := w.Drain(); err != nil || n != 0 {
			t.Fatal(round, n, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Hold the last mailbox in the middle of a batch copy. Published
// overflow lanes must still drain, even when the sequence rolls over.
func TestWorkerMailboxCopyInProgress(t *testing.T) {
	var q ReturnQueue
	var w Worker
	c := workerConfig(64, 2*returnLanes+1)
	c.Returns = &q
	if err := w.Init(c); err != nil {
		t.Fatal(err)
	}
	q.state.Store(^(drainStep - 1))
	var hs [2*returnLanes + 1]WorkerHandle
	for i := range hs {
		h, _, err := w.Alloc(64)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	for i := range frontLane {
		if err := q.Submit(hs[2*i : 2*i+2]); err != nil {
			t.Fatal(err)
		}
	}
	if !q.front.CompareAndSwap(0, frontCopying) {
		t.Fatal("mailbox already occupied")
	}
	if err := q.SubmitOne(hs[2*returnLanes]); err != ErrReturnsFull {
		t.Fatal(err)
	}
	if n, err := w.Drain(); err != nil || n != 2*frontLane || q.state.Load() != 0 {
		t.Fatal(n, err, q.state.Load())
	}
	if q.shutdown() {
		t.Fatal("closed during a batch copy")
	}
	if err := q.SubmitOne(hs[2*returnLanes]); err != nil {
		t.Fatal(err)
	}
	copy(q.slots[frontLane][:], hs[2*frontLane:2*returnLanes])
	q.front.Store(2)
	if n, err := w.Drain(); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Race a mixture of stale singletons and batches against the only owner.
// Every accepted publication must hold Close open and survive until Drain.
func TestReturnQueueCloseWithOverflow(t *testing.T) {
	for range 100 {
		var q ReturnQueue
		var w Worker
		c := workerConfig(64, 1)
		c.Returns = &q
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		h := WorkerHandle(1<<32 | uint64(c.ID)<<24)
		start := make(chan struct{})
		results := make(chan error, returnLanes)
		for i := range returnLanes {
			go func() {
				<-start
				if i%2 == 0 {
					results <- q.SubmitOne(h)
				} else {
					results <- q.Submit([]WorkerHandle{h, h})
				}
			}()
		}
		close(start)
		closed := w.Close()
		accepted := 0
		for range returnLanes {
			switch err := <-results; err {
			case nil:
				accepted++
			case ErrClosed:
				if closed != nil {
					t.Fatal("sender observed incomplete close", closed)
				}
			case ErrReturnsFull:
				// A concurrent close can temporarily seal the eighth lane.
				if closed == nil {
					t.Fatal("full during successful close")
				}
			default:
				t.Fatal(err)
			}
		}
		if closed == nil {
			if accepted != 0 {
				t.Fatal("successful close lost a return")
			}
			continue
		}
		if closed != ErrReturnsPending || accepted == 0 {
			t.Fatal(closed, accepted)
		}
		if n, err := w.Drain(); n != 0 || err != ErrDoubleFree {
			t.Fatal(n, err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A reservation can be visible while the previous publisher's word is
// still in the lane. Exercise both phase values, both high owner bits
// and changes between singletons and batches.
func TestReturnQueuePausedLaneReuse(t *testing.T) {
	for _, id := range []uint8{0, 127, 128, 255} {
		var w Worker
		var q ReturnQueue
		c := workerConfig(64, 2)
		c.ID = id
		c.Returns = &q
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		for round := range 8 {
			count := 1 + round%2
			q.state.Or(1)
			if n, err := w.Drain(); err != nil || n != 0 {
				t.Fatal(id, round, n, err)
			}
			if err := w.Close(); err != ErrReturnsPending {
				t.Fatal(err)
			}
			for i := range count {
				h, _, err := w.Alloc(64)
				if err != nil {
					t.Fatal(err)
				}
				q.slots[0][i] = h
			}
			msg := uint64(count)
			if count == 1 {
				msg = uint64(q.slots[0][0])
			}
			q.publishLane(0, msg)
			if n, err := w.Drain(); err != nil || n != count {
				t.Fatal(id, round, n, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Exercise the carry out of the live bit with the largest request,
// a nonzero route in the mixed case and a generation that must skip zero.
func TestWorkerGenerationCarry(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		c := workerConfig(MaxSizeClassBytes, 2)
		c.ID = 255
		if mixed {
			c.Slots[0] = 1
		}
		var w Worker
		if err := w.Init(c); err != nil {
			t.Fatal(err)
		}
		h, _, err := w.Alloc(MaxSizeClassBytes)
		if err != nil {
			t.Fatal(err)
		}
		for _, renew := range []bool{true, false} {
			_, slot := w.slot(h)
			binary.LittleEndian.PutUint32(slot[4:], ^uint32(0))
			old := h | WorkerHandle(workerGenMask)
			var p []byte
			if renew {
				h, p, err = w.Reissue(old)
			} else {
				if err := w.Free(old); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Trim(); err != nil {
					t.Fatal(err)
				}
				h, p, err = w.Alloc(MaxSizeClassBytes)
			}
			if err != nil || h>>32 != 1 || uint32(h) != uint32(old) || len(p) != MaxSizeClassBytes {
				t.Fatalf("mixed=%t renew=%t h=%x size=%d err=%v", mixed, renew, h, len(p), err)
			}
			if err := w.Free(old); err != ErrDoubleFree {
				t.Fatal("old generation", err)
			}
			p[0], p[len(p)-1] = 17, 73
			if b, ok := w.Bytes(h); !ok || b[0] != 17 || b[len(b)-1] != 73 {
				t.Fatal("invalid route")
			}
		}
		if err := w.Free(h); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
