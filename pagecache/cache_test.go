package pagecache

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

type countingReader struct {
	data  []byte
	reads atomic.Int64
	gate  chan struct{}
}

func (r *countingReader) ReadAt(p []byte, off int64) (int, error) {
	r.reads.Add(1)
	if r.gate != nil {
		<-r.gate
	}
	if off < 0 || int(off) >= len(r.data) {
		return 0, errors.New("eof")
	}
	n := copy(p, r.data[off:])
	return n, nil
}

func makeTestBacking(pages, pageSize int) []byte {
	buf := make([]byte, pages*pageSize)
	for i := range pages {
		off := i * pageSize
		binary.LittleEndian.PutUint64(buf[off:off+8], uint64(i+1))
		buf[off+pageSize-1] = byte(i)
	}
	return buf
}

func keyFor(page, pageSize int) Key {
	return Key{
		Offset:     uint64(page * pageSize),
		LogicalID:  uint64(page + 1),
		Generation: 1,
		Length:     uint32(pageSize),
		Kind:       1,
	}
}

func hasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String, reflect.UnsafePointer:
		return true
	case reflect.Array:
		return hasPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if hasPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestFrameControlPointerFreeAndCompact(t *testing.T) {
	typ := reflect.TypeFor[frameControl]()
	if hasPointer(typ) {
		t.Fatalf("frameControl must be pointer-free, got fields in %v", typ)
	}
	if sz := unsafe.Sizeof(frameControl{}); sz > 88 {
		t.Fatalf("frameControl size = %d bytes, want <= 88", sz)
	}
}

func TestCacheAcquireHintedSidecarAndPrefetch(t *testing.T) {
	const pageSize = 4096
	backing := makeTestBacking(16, pageSize)
	r := &countingReader{data: backing}
	c, err := New(r, Options{
		PageSize:      pageSize,
		MaxPageSize:   pageSize * 2,
		ResidentBytes: 8 * pageSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	k0 := keyFor(0, pageSize)
	var hint FrameHint
	l1, err := c.AcquireHinted(k0, &hint)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint64(l1.Payload()[:8]); got != 1 {
		t.Fatalf("payload[0:8] = %d, want 1", got)
	}
	l1.SetSidecar("parsed-meta")
	if got := l1.Sidecar(); got != "parsed-meta" {
		t.Fatalf("sidecar = %v, want parsed-meta", got)
	}

	// Close must refuse while leased.
	if err := c.Close(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Close while pinned = %v, want ErrPinned", err)
	}
	l1.Release()

	// Closing already-closed lease reports ErrLeaseClosed.
	if err := l1.Close(); !errors.Is(err, ErrLeaseClosed) {
		t.Fatalf("double Close = %v, want ErrLeaseClosed", err)
	}
	// Reset closing flag by opening a fresh cache for the remaining checks.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	r2 := &countingReader{data: backing}
	c2, err := New(r2, Options{
		PageSize:        pageSize,
		MaxPageSize:     pageSize * 2,
		ResidentBytes:   8 * pageSize,
		PrefetchQueue:   16,
		ReadConcurrency: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c2.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	var hint2 FrameHint
	la, err := c2.AcquireHinted(k0, &hint2)
	if err != nil {
		t.Fatal(err)
	}
	la.SetSidecar(42)
	la.Release()

	lb, err := c2.AcquireHinted(k0, &hint2)
	if err != nil {
		t.Fatal(err)
	}
	if lb.Sidecar() != 42 {
		t.Fatalf("sidecar lost on warm hit: %v", lb.Sidecar())
	}
	lb.Release()

	if r2.reads.Load() != 1 {
		t.Fatalf("expected 1 physical read, got %d", r2.reads.Load())
	}

	dst := make([]byte, pageSize)
	if n, err := c2.ReadInto(k0, dst); err != nil || n != pageSize {
		t.Fatalf("ReadInto = (%d, %v), want (%d, nil)", n, err, pageSize)
	}

	keys := []Key{keyFor(2, pageSize), keyFor(3, pageSize), keyFor(4, pageSize)}
	if queued, err := c2.Prefetch(keys); err != nil || queued != len(keys) {
		t.Fatalf("Prefetch = (%d, %v), want (%d, nil)", queued, err, len(keys))
	}
	// Out-of-order prefetch must be rejected.
	if _, err := c2.Prefetch([]Key{keyFor(5, pageSize), keyFor(4, pageSize)}); !errors.Is(err, ErrInvalidRef) {
		t.Fatalf("unordered Prefetch err = %v, want ErrInvalidRef", err)
	}
}

func TestCacheCoalescesConcurrentMisses(t *testing.T) {
	const pageSize = 4096
	backing := makeTestBacking(4, pageSize)
	gate := make(chan struct{})
	r := &countingReader{data: backing, gate: gate}
	c, err := New(r, Options{PageSize: pageSize, ResidentBytes: 4 * pageSize})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	k := keyFor(1, pageSize)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l, err := c.Acquire(k)
			if err != nil {
				errs <- err
				return
			}
			if got := binary.LittleEndian.Uint64(l.Payload()[:8]); got != 2 {
				errs <- errors.New("bad payload")
			}
			l.Release()
		}()
	}
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := r.reads.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced read, got %d", got)
	}
}

func TestCacheDirtyZonesInPlaceCanonicalAndReclaim(t *testing.T) {
	const pageSize = 4096
	backing := makeTestBacking(16, pageSize)
	c, err := New(&countingReader{data: backing}, Options{
		PageSize:          pageSize,
		MaxPageSize:       pageSize * 4,
		ResidentBytes:     16 * pageSize,
		SingleQuantumKind: 9,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// Reserve + Seal dirty frame.
	k1 := Key{Offset: 0, LogicalID: 1, Generation: 2, Length: pageSize, Kind: 9}
	idx, buf, err := c.ReserveDirty(k1, 2)
	if err != nil {
		t.Fatal(err)
	}
	copy(buf, "hello-world")
	if err := c.SealDirty(idx, k1, 2, pageSize); err != nil {
		t.Fatal(err)
	}
	if got := c.DirtyReservedBytes(); got != pageSize {
		t.Fatalf("dirty reserved = %d, want %d", got, pageSize)
	}
	c.MarkDurable(2)
	if got := c.DirtyReservedBytes(); got != 0 {
		t.Fatalf("dirty reserved after MarkDurable = %d, want 0", got)
	}

	// Unfenced dirty stays dirty across MarkDurable.
	k2 := Key{Offset: pageSize, LogicalID: 2, Generation: 2, Length: pageSize, Kind: 9}
	img := make([]byte, pageSize)
	copy(img, "before-value")
	if err := c.AdmitDirty(k2, img, UnfencedDirtyGeneration, true); err != nil {
		t.Fatal(err)
	}
	c.MarkDurable(100)
	p := c.DirtyPlacement()
	if p.UnfencedExtents != 1 || p.UnfencedValuePages != 1 {
		t.Fatalf("unexpected dirty placement: %+v", p)
	}

	// In-place edit on exclusively leased buffered-owned frame.
	l, err := c.Acquire(k2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReplaceLeasedDirty(&l, k2, 0, []byte("before-value"), []byte("after!-value"), UnfencedDirtyGeneration); err != nil {
		l.Release()
		t.Fatal(err)
	}
	if !bytes.HasPrefix(l.Payload(), []byte("after!-value")) {
		l.Release()
		t.Fatalf("in-place edit not visible: %q", l.Payload()[:12])
	}
	l.Release()

	// MarkUnreachable dooms write-pinned unfenced page; ReleaseWritePin retires it.
	c.MarkUnreachable([]Key{k2})
	if p := c.DirtyPlacement(); p.UnfencedExtents != 1 {
		t.Fatalf("write-pinned unfenced should stay until unpinned: %+v", p)
	}
	c.ReleaseWritePin(k2)
	if p := c.DirtyPlacement(); p.UnfencedExtents != 0 {
		t.Fatalf("unfenced not retired after ReleaseWritePin: %+v", p)
	}

	// Canonical swap + restore on clean frame.
	k3 := keyFor(3, pageSize)
	l3, err := c.Acquire(k3)
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(l3.Page())
	l3.Release()
	after := bytes.Clone(before)
	after[0] ^= 0xFF
	if err := c.ReplaceCanonicalDirty(k3, before, after, 5); err != nil {
		t.Fatal(err)
	}
	if err := c.RestoreCanonicalDirty(k3, before, after, 5); err != nil {
		t.Fatal(err)
	}

	// Shrink, reclaim, grow active budget.
	if b, ok := c.ShrinkActiveBudget(8 * pageSize); !ok || b != 8*pageSize {
		t.Fatalf("ShrinkActiveBudget = (%d, %v), want (%d, true)", b, ok, 8*pageSize)
	}
	if b, ok := c.GrowActiveBudget(16 * pageSize); !ok || b != 16*pageSize {
		t.Fatalf("GrowActiveBudget = (%d, %v), want (%d, true)", b, ok, 16*pageSize)
	}
	if reclaimed := c.ReclaimClean(16 * pageSize); reclaimed <= 0 {
		t.Fatalf("expected positive reclaimed bytes, got %d", reclaimed)
	}
}

func TestCacheS3FIFOScanResistance(t *testing.T) {
	const pageSize = 4096
	const totalPages = 80
	backing := makeTestBacking(totalPages, pageSize)
	c, err := New(&countingReader{data: backing}, Options{
		PageSize:      pageSize,
		ResidentBytes: 16 * pageSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// Warm 4 hot pages and hit them repeatedly so S3-FIFO freq > 0 promotes them.
	hot := []Key{keyFor(0, pageSize), keyFor(1, pageSize), keyFor(2, pageSize), keyFor(3, pageSize)}
	for range 3 {
		for _, k := range hot {
			l, err := c.Acquire(k)
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
		}
	}
	// Run a one-time sequential scan larger than cache capacity.
	for i := 4; i < totalPages; i++ {
		l, err := c.Acquire(keyFor(i, pageSize))
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	st := c.Stats()
	if st.S3Promotions == 0 || st.S3SmallEvicts == 0 {
		t.Fatalf("expected S3-FIFO activity, got %+v", st)
	}
}

func TestCacheDiscardDirtyAndRefusalDiagnostic(t *testing.T) {
	const pageSize = 4096
	c, err := New(nil, Options{
		PageSize:      pageSize,
		MaxPageSize:   pageSize * 2,
		ResidentBytes: 4 * pageSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	k := Key{Offset: 0, LogicalID: 1, Generation: 3, Length: pageSize, Kind: 1}
	idx, _, err := c.ReserveDirty(k, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SealDirty(idx, k, 3, pageSize); err != nil {
		t.Fatal(err)
	}
	if err := c.DiscardDirty(3); err != nil {
		t.Fatal(err)
	}
	if got := c.DirtyReservedBytes(); got != 0 {
		t.Fatalf("dirty after DiscardDirty = %d, want 0", got)
	}
	msg := c.DirtyReservationRefusal(pageSize, 3).Error()
	if msg == "" {
		t.Fatal("empty refusal message")
	}
}

func BenchmarkCacheHotReadParallel(b *testing.B) {
	const pageSize = 4096
	backing := makeTestBacking(8, pageSize)
	c, err := New(&countingReader{data: backing}, Options{
		PageSize:      pageSize,
		ResidentBytes: 8 * pageSize,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	k := keyFor(0, pageSize)
	l, err := c.Acquire(k)
	if err != nil {
		b.Fatal(err)
	}
	l.Release()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var hint FrameHint
		for pb.Next() {
			lease, err := c.AcquireHinted(k, &hint)
			if err != nil {
				b.Fatal(err)
			}
			lease.Release()
		}
	})
}
