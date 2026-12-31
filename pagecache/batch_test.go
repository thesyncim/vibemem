package pagecache

import (
	"bytes"
	"errors"
	"testing"
)

func testPageKey(page int) Key { return keyFor(page, 4096) }

func TestPrefetchBatch(t *testing.T) {
	c, err := New(nil, Options{ResidentBytes: 4 * 4096, PrefetchQueue: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Hold workers back to inspect the exact queue contents on return.
	c.initPrefetch()
	bad := []int{1, 3, 2}
	if n, err := Prefetch(c, bad, testPageKey); n != 0 || !errors.Is(err, ErrInvalidRef) || !c.prefetch.Empty() {
		t.Fatalf("out-of-order batch queued %d, err=%v", n, err)
	}
	refs := []int{1, 2, 3}
	if n, err := Prefetch(c, refs, testPageKey); n != 2 || err != nil || c.Stats().PrefetchDropped != 1 {
		t.Fatalf("limited batch queued %d, err=%v stats=%+v", n, err, c.Stats())
	}
	clear(refs)
	for _, want := range []int{1, 2} {
		if k, ok := c.tryPopPrefetch(); !ok || k != testPageKey(want) {
			t.Fatalf("want page %d, got %v, %v", want, k, ok)
		}
	}
}

func TestMarkUnreachableBatchPins(t *testing.T) {
	const pageSize = 4096
	c, err := New(nil, Options{ResidentBytes: 4 * pageSize})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	data := make([]byte, pageSize)
	refs := []int{0, 1, 2}
	for _, i := range refs {
		data[0] = byte(i)
		if err := c.AdmitBufferedDirty(testPageKey(i), data, UnfencedDirtyGeneration); err != nil {
			t.Fatal(err)
		}
	}
	pinned, err := c.Acquire(testPageKey(1))
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Release()
	MarkUnreachable(c, refs, testPageKey)
	clear(refs)
	if c.Stats().ReadyFrames != 1 || pinned.Payload()[0] != 1 {
		t.Fatal("only the pinned page should survive")
	}
	pinned.Release()
	if c.Stats().ReadyFrames != 0 {
		t.Fatal("pinned page survived last release")
	}
}

func TestBatchZeroAllocs(t *testing.T) {
	const pageSize = 4096
	c, err := New(bytes.NewReader(makeTestBacking(32, pageSize)), Options{
		ResidentBytes: 8 * pageSize, PrefetchQueue: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.initPrefetch()
	refs := make([]int, 32)
	for i := range refs {
		refs[i] = i
	}
	if got := testing.AllocsPerRun(25, func() {
		if n, err := Prefetch(c, refs, testPageKey); err != nil || n != len(refs) {
			t.Fatalf("prefetch %d, %v", n, err)
		}
		for range refs {
			k, ok := c.tryPopPrefetch()
			if !ok {
				t.Fatal("missing prefetch key")
			}
			l, err := c.Acquire(k)
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
		}
		MarkUnreachable(c, refs, testPageKey)
	}); got != 0 {
		t.Fatalf("prefetch, demand misses, eviction and retirement: %g allocs", got)
	}
}
