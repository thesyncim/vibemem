package pagecache

import (
	"testing"
)

func TestFindWindowSkipsBlockedAndProtectsHotPages(t *testing.T) {
	const (
		pageSize    = 4096
		maxSpan     = 8
		maxPageSize = pageSize * maxSpan
		zones       = 8
		cacheBytes  = zones * maxPageSize
	)
	c, err := New(zeroReader{}, Options{
		PageSize:      pageSize,
		MaxPageSize:   maxPageSize,
		ResidentBytes: cacheBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseDiscard() }()

	// Fill cache with span=2 pages.
	spanLen := uint32(2 * pageSize)
	totalPages := (zones * maxSpan) / 2
	keys := make([]Key, totalPages)
	for i := range totalPages {
		keys[i] = Key{
			Offset:     uint64(i) * uint64(spanLen),
			LogicalID:  uint64(i + 1),
			Generation: 1,
			Length:     spanLen,
			Kind:       1,
		}
		l, err := c.Acquire(keys[i])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}

	// Heat the first 4 pages so they have s3Freq > 0.
	hot := keys[:4]
	for range 3 {
		for _, k := range hot {
			l, err := c.Acquire(k)
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
		}
	}

	// Pin page 4 and hold a dirty page to verify blockers are skipped safely.
	pinned, err := c.Acquire(keys[4])
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Release()

	// Wrap-around test: point c.hand past the end of zone 0's middle and
	// ensure a valid window earlier in the same zone is still found.
	c.mu.Lock()
	c.hand = 6
	best, ok := c.findWindowLocked(2, blockClassForSpan(2), false)
	c.mu.Unlock()
	if !ok {
		t.Fatal("findWindowLocked failed to find a clean unpinned window")
	}
	if best == pinned.FrameIndex() {
		t.Fatalf("findWindowLocked selected pinned frame %d", best)
	}

	// Admit cold span=2 pages to force multi-window eviction; hot pages must
	// not be chosen over cold zero-hit pages in the scan window.
	for i := range 8 {
		ck := Key{
			Offset:     uint64(totalPages+i) * uint64(spanLen),
			LogicalID:  uint64(totalPages + i + 1),
			Generation: 1,
			Length:     spanLen,
			Kind:       1,
		}
		l, err := c.Acquire(ck)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range hot {
		if _, ok := c.lookupLocked(keyHash(k), k); !ok {
			t.Fatalf("hot page %+v was evicted ahead of cold scan pages", k)
		}
	}
}

func TestSeqScanMultiSpanZeroAllocAndRingBound(t *testing.T) {
	const (
		pageSize    = 4096
		maxSpan     = 16
		maxPageSize = pageSize * maxSpan
		zones       = 64
		cacheBytes  = zones * maxPageSize
	)
	c, err := New(zeroReader{}, Options{
		PageSize:      pageSize,
		MaxPageSize:   maxPageSize,
		ResidentBytes: cacheBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseDiscard() }()

	// Warm up past 2x cache capacity with span=4 extents so rings reach steady state.
	spanLen := uint32(4 * pageSize)
	total := (cacheBytes / int(spanLen)) * 4
	nextID := uint64(1)
	step := func() {
		k := Key{
			Offset:     (nextID - 1) * uint64(spanLen),
			LogicalID:  nextID,
			Generation: 1,
			Length:     spanLen,
			Kind:       1,
		}
		nextID++
		l, err := c.Acquire(k)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	for range total {
		step()
	}

	if got := len(c.s3.small.buf); got > c.frameCount {
		t.Fatalf("s3.small.buf len = %d, exceeds frameCount %d", got, c.frameCount)
	}
	if allocs := testing.AllocsPerRun(500, step); allocs != 0 {
		t.Fatalf("steady-state span=4 eviction allocated %.2f allocs/op, want 0", allocs)
	}
}
