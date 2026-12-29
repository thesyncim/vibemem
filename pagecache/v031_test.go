package pagecache_test

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibemem/pagecache"
)

type fakeAsyncReader struct {
	mu          sync.Mutex
	arena       []byte
	data        []byte
	openErr     error
	submitErr   error
	pending     []pagecache.AsyncCompletion
	submissions atomic.Int32
	closed      atomic.Bool
}

func (f *fakeAsyncReader) Open(arena []byte, _ int) error {
	if f.openErr != nil {
		return f.openErr
	}
	f.mu.Lock()
	f.arena = arena
	f.mu.Unlock()
	return nil
}

func (f *fakeAsyncReader) PrepareRead(arenaOffset, length int, fileOffset int64, userData uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.submitErr != nil {
		return f.submitErr
	}
	if int(fileOffset)+length > len(f.data) {
		f.pending = append(f.pending, pagecache.AsyncCompletion{UserData: userData, Err: io.ErrUnexpectedEOF})
		return nil
	}
	n := copy(f.arena[arenaOffset:arenaOffset+length], f.data[int(fileOffset):int(fileOffset)+length])
	f.pending = append(f.pending, pagecache.AsyncCompletion{UserData: userData, Bytes: n})
	return nil
}

func (f *fakeAsyncReader) SubmitAndWait(count uint32) error {
	if f.submitErr != nil {
		return f.submitErr
	}
	f.submissions.Add(int32(count))
	return nil
}

func (f *fakeAsyncReader) PopBatch(max uint32) ([]pagecache.AsyncCompletion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(int(max), len(f.pending))
	out := append([]pagecache.AsyncCompletion(nil), f.pending[:n]...)
	f.pending = f.pending[n:]
	return out, nil
}

func (f *fakeAsyncReader) Close() error {
	f.closed.Store(true)
	return nil
}

func TestAsyncReaderNativePrefetchAndFallback(t *testing.T) {
	const pageSize = 4096
	disk := make([]byte, 4*pageSize)
	for i := range 4 {
		disk[i*pageSize] = byte(0xA0 + i)
	}

	fake := &fakeAsyncReader{data: disk}
	c, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:       pageSize,
		ResidentBytes:  8 * pageSize,
		PrefetchQueue:  8,
		ReadQueueDepth: 4,
		AsyncReader:    fake,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.ReadBackend() != pagecache.BackendNative {
		t.Fatalf("ReadBackend = %v, want BackendNative", c.ReadBackend())
	}

	keys := make([]pagecache.Key, 4)
	for i := range keys {
		keys[i] = pagecache.Key{Offset: uint64(i * pageSize), LogicalID: uint64(i + 1), Generation: 1, Length: pageSize, Kind: 1}
	}
	queued, err := c.Prefetch(keys)
	if err != nil || queued != 4 {
		t.Fatalf("Prefetch = (%d, %v), want (4, nil)", queued, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for c.Stats().AsyncReadBatches == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats := c.Stats(); stats.AsyncReadBatches == 0 || stats.LargestReadBatch == 0 {
		t.Fatalf("expected async batch stats > 0, got batches=%d largest=%d", stats.AsyncReadBatches, stats.LargestReadBatch)
	}
	for i, k := range keys {
		lease, err := c.Acquire(k)
		if err != nil {
			t.Fatalf("Acquire[%d]: %v", i, err)
		}
		if lease.Page()[0] != byte(0xA0+i) {
			t.Fatalf("page[%d] byte 0 = %#x, want %#x", i, lease.Page()[0], 0xA0+i)
		}
		lease.Release()
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !fake.closed.Load() {
		t.Fatal("AsyncReader.Close was not called")
	}

	// Open failure falls back cleanly when RequireAsyncReader is false.
	failOpen := &fakeAsyncReader{openErr: errors.New("boom")}
	c2, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 4 * pageSize,
		AsyncReader:   failOpen,
	})
	if err != nil {
		t.Fatalf("expected fallback on Open error, got %v", err)
	}
	if c2.ReadBackend() != pagecache.BackendPortable {
		t.Fatalf("fallback ReadBackend = %v, want BackendPortable", c2.ReadBackend())
	}
	_ = c2.Close()

	// Open failure rejects New when RequireAsyncReader is true.
	if _, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:           pageSize,
		ResidentBytes:      4 * pageSize,
		AsyncReader:        failOpen,
		RequireAsyncReader: true,
	}); err == nil {
		t.Fatal("expected error with RequireAsyncReader=true")
	}
}

func TestAsyncReaderRuntimeFailureFallsBackToPortable(t *testing.T) {
	const pageSize = 4096
	disk := make([]byte, 2*pageSize)
	disk[0] = 0x11
	disk[pageSize] = 0x22

	fake := &fakeAsyncReader{data: disk, submitErr: errors.New("ring broken")}
	c, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 4 * pageSize,
		AsyncReader:   fake,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	k := pagecache.Key{Offset: 0, LogicalID: 1, Generation: 1, Length: pageSize, Kind: 1}
	_, _ = c.Prefetch([]pagecache.Key{k})
	deadline := time.Now().Add(2 * time.Second)
	for c.ReadBackend() != pagecache.BackendPortable && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if c.ReadBackend() != pagecache.BackendPortable {
		t.Fatalf("expected fallback to BackendPortable, got %v", c.ReadBackend())
	}
	lease, err := c.Acquire(k)
	if err != nil {
		t.Fatalf("Acquire after fallback: %v", err)
	}
	if lease.Page()[0] != 0x11 {
		t.Fatalf("page[0] = %#x, want 0x11", lease.Page()[0])
	}
	lease.Release()
}

func TestInvalidateReservationBytesAndAdmitBufferedDirty(t *testing.T) {
	const pageSize = 4096
	disk := make([]byte, 2*pageSize)
	disk[0] = 0x55
	c, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		MaxPageSize:   2 * pageSize,
		ResidentBytes: 8 * pageSize,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	if got := c.ReservationBytes(pageSize); got != pageSize {
		t.Fatalf("ReservationBytes(pageSize) = %d, want %d", got, pageSize)
	}
	if got := c.ReservationBytes(2 * pageSize); got != 2*pageSize {
		t.Fatalf("ReservationBytes(2*pageSize) = %d, want %d", got, 2*pageSize)
	}
	if got := c.ReservationBytes(pageSize + 1); got != 0 {
		t.Fatalf("ReservationBytes(unaligned) = %d, want 0", got)
	}
	if got := c.ReservationBytes(4 * pageSize); got != 0 {
		t.Fatalf("ReservationBytes(oversized) = %d, want 0", got)
	}

	k := pagecache.Key{Offset: 0, LogicalID: 1, Generation: 1, Length: pageSize, Kind: 1}
	lease, err := c.Acquire(k)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if c.Invalidate(k) {
		t.Fatal("Invalidate must decline a pinned frame")
	}
	lease.Release()
	if !c.Invalidate(k) {
		t.Fatal("Invalidate must evict a clean unpinned frame")
	}
	if c.Invalidate(k) {
		t.Fatal("second Invalidate must return false")
	}

	// Dirty frame stays protected from Invalidate until durable.
	buf := make([]byte, pageSize)
	buf[0] = 0x77
	if err := c.AdmitBufferedDirty(k, buf, 1); err != nil {
		t.Fatalf("AdmitBufferedDirty: %v", err)
	}
	if c.Invalidate(k) {
		t.Fatal("Invalidate must decline a dirty frame")
	}
	c.MarkDurable(1)
	if !c.Invalidate(k) {
		t.Fatal("Invalidate should remove k after MarkDurable clears write pin")
	}
	// AdmitDirtyTrusted with bufferedOwned=true keeps frame dirty+write-pinned until cleared.
	k2 := pagecache.Key{Offset: pageSize, LogicalID: 2, Generation: 2, Length: pageSize, Kind: 1}
	if err := c.AdmitDirtyTrusted(k2, buf, 2, pageSize, true); err != nil {
		t.Fatalf("AdmitDirtyTrusted: %v", err)
	}
	c.ReleaseWritePin(k2)
	c.MarkDurable(2)
	if !c.Invalidate(k2) {
		t.Fatal("Invalidate should remove k2 after ReleaseWritePin + MarkDurable")
	}
}

func TestValidateFallbackAndReplaceLeasedCanonicalDirty(t *testing.T) {
	const pageSize = 4096
	const trailer = 16
	var validateCalls atomic.Int32
	disk := make([]byte, pageSize)
	copy(disk[64:], "hello")
	c, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 4 * pageSize,
		PayloadOffset: 16,
		TrailerSize:   trailer,
		Validate: func(_ pagecache.Key, page []byte) error {
			validateCalls.Add(1)
			if len(page) != pageSize {
				return errors.New("bad len")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	k := pagecache.Key{Offset: 0, LogicalID: 1, Generation: 1, Length: pageSize, Kind: 1}
	if err := c.AdmitBufferedDirty(k, disk, 1); err != nil {
		t.Fatalf("AdmitBufferedDirty: %v", err)
	}
	if validateCalls.Load() != 1 {
		t.Fatalf("Validate calls = %d, want 1", validateCalls.Load())
	}

	lease, err := c.Acquire(k)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer lease.Release()

	// Reject mismatched keys.
	other := k
	other.LogicalID = 2
	if _, err := c.ReplaceLeasedCanonicalDirty(&lease, k, other, 64, []byte("hello"), []byte("world"), 2); !errors.Is(err, pagecache.ErrInvalidRef) {
		t.Fatalf("mismatched from/to err = %v, want ErrInvalidRef", err)
	}
	// Protect trailing TrailerSize bytes.
	if _, err := c.ReplaceLeasedCanonicalDirty(&lease, k, k, uint32(pageSize-trailer-2), []byte("0000"), []byte("1111"), 2); !errors.Is(err, pagecache.ErrInvalidRef) {
		t.Fatalf("trailer-overlapping edit err = %v, want ErrInvalidRef", err)
	}
	// Valid in-place edit sets NeedsReseal.
	prev, err := c.ReplaceLeasedCanonicalDirty(&lease, k, k, 64, []byte("hello"), []byte("world"), 2)
	if err != nil || prev != 1 {
		t.Fatalf("ReplaceLeasedCanonicalDirty = (%d, %v), want (1, nil)", prev, err)
	}
	if !bytes.Equal(lease.Page()[64:69], []byte("world")) {
		t.Fatalf("page bytes = %q, want world", lease.Page()[64:69])
	}
	if !c.NeedsReseal(k) {
		t.Fatal("expected NeedsReseal=true after ReplaceLeasedCanonicalDirty")
	}
	if !c.ClearNeedsReseal(k) || c.NeedsReseal(k) {
		t.Fatal("ClearNeedsReseal did not clear flag")
	}
}

func BenchmarkCacheV031Paths(b *testing.B) {
	const pageSize = 4096
	disk := make([]byte, pageSize)
	c, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 16 * pageSize,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	k := pagecache.Key{Offset: 0, LogicalID: 1, Generation: 1, Length: pageSize, Kind: 1}
	lease, err := c.Acquire(k)
	if err != nil {
		b.Fatal(err)
	}
	lease.Release()

	b.Run("reservation_bytes", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = c.ReservationBytes(pageSize)
		}
	})
	b.Run("acquire_release_hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			l, err := c.Acquire(k)
			if err != nil {
				b.Fatal(err)
			}
			l.Release()
		}
	})
}
