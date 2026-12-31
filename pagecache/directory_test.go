package pagecache

import (
	"bytes"
	"testing"
)

func TestCompactWrappedRing(t *testing.T) {
	// All logical rotations of a full ring, with and without expired slots.
	const slots = 8
	c := &Cache{firstFrames: make([]frameControl, slots)}
	for i := range slots {
		f := &c.firstFrames[i]
		f.epoch.Store(1)
		f.state.Store(frameReady)
	}
	for head := range slots {
		for stale := range 1 << slots {
			r := s3Ring{buf: make([]uint64, slots), head: uint32(head), tail: uint32(head)}
			for i := range slots {
				r.pushRaw(1+uint32((stale>>i)&1), uint32(i))
			}
			c.s3CompactRingLocked(&r, false)
			for i := range slots {
				if stale&(1<<i) != 0 {
					continue
				}
				gen, index, ok := r.popRaw()
				if !ok || index != uint32(i) || gen != 1 {
					t.Fatalf("head=%d stale=%08b: frame %d got (%d,%d,%t)", head, stale, i, gen, index, ok)
				}
			}
			if r.count != 0 || r.head != r.tail {
				t.Fatalf("head=%d stale=%08b: remaining ring %+v", head, stale, r)
			}
		}
	}
}

func TestGhostGrowth(t *testing.T) {
	c := new(Cache)
	const slots = 1024
	for i := range initialS3GhostCap {
		c.s3GhostPushLocked(uint64(i), slots)
		if len(c.s3.ghostKeys) != initialS3GhostCap {
			t.Fatalf("capacity at entry %d is %d, want %d", i+1, len(c.s3.ghostKeys), initialS3GhostCap)
		}
	}
	c.s3GhostPushLocked(initialS3GhostCap, slots)
	if len(c.s3.ghostKeys) != 2*initialS3GhostCap {
		t.Fatalf("capacity after first wrap is %d", len(c.s3.ghostKeys))
	}
	for i := range initialS3GhostCap + 1 {
		if !c.s3GhostPopLocked(uint64(i)) {
			t.Fatalf("lost ghost %d on growth", i)
		}
	}
}

func BenchmarkFirstGhost(b *testing.B) {
	c := new(Cache)
	b.ReportAllocs()
	for b.Loop() {
		c.s3 = s3State{}
		c.s3GhostPushLocked(42, 1024)
	}
}

func BenchmarkDemandMiss(b *testing.B) {
	const pageSize = 4096
	const pages = 1024
	c, err := New(bytes.NewReader(makeTestBacking(pages, pageSize)), Options{
		PageSize: pageSize, ResidentBytes: 256 * pageSize,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	for i := range pages {
		l, err := c.Acquire(keyFor(i, pageSize))
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i = (i + 1) % pages {
		l, err := c.Acquire(keyFor(i, pageSize))
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}
