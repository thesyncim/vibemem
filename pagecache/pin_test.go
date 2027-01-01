package pagecache

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"testing"
)

// Keep enough leases live to exercise distributed pin selection even
// with a single goroutine. These owners outlive the measured acquisition.
func contendedPage(tb testing.TB) (*Cache, Key) {
	tb.Helper()
	c, err := New(bytes.NewReader(makeTestBacking(2, 4096)), Options{ResidentBytes: 2 * 4096})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := c.CloseDiscard(); err != nil {
			tb.Error(err)
		}
	})
	key := keyFor(0, 4096)
	for range 8 {
		l, err := c.Acquire(key)
		if err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(l.Release)
	}
	return c, key
}

func TestContendedPinAfterGC(t *testing.T) {
	c, key := contendedPage(t)
	// Evict both generations of sync.Pool during the unmeasured call.
	// Measure the very first pin after collection, without averaging.
	warmup := true
	n := testing.AllocsPerRun(1, func() {
		if warmup {
			warmup = false
			runtime.GC()
			runtime.GC()
			return
		}
		l, err := c.Acquire(key)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	})
	if n != 0 {
		t.Fatalf("first contended pin after GC allocated %g objects", n)
	}
	if got := c.Stats().Pins; got != 8 {
		t.Fatalf("lost existing pins after GC: got %d", got)
	}
}

func BenchmarkContendedPinAfterGC(b *testing.B) {
	c, key := contendedPage(b)
	b.ReportAllocs()
	for b.Loop() {
		// Include both collections to bound the benchmark's run time.
		runtime.GC()
		runtime.GC()
		l, err := c.Acquire(key)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}

func TestPinRetirementAcrossGoroutines(t *testing.T) {
	c, err := New(bytes.NewReader(makeTestBacking(2, 4096)), Options{ResidentBytes: 2 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.CloseDiscard(); err != nil {
			t.Error(err)
		}
	}()
	key := keyFor(0, 4096)
	var leases [numPinShards + 32]Lease
	defer func() {
		for i := range leases {
			leases[i].Release()
		}
	}()
	// All leases coexist. At least one must use the frame counter.
	var wg sync.WaitGroup
	for i := range leases {
		wg.Go(func() {
			l, err := c.Acquire(key)
			if err != nil {
				t.Error(err)
				return
			}
			leases[i] = l
		})
	}
	wg.Wait()
	if got := c.Stats().Pins; got != uint64(len(leases)) {
		t.Fatalf("expected %d live pins, got %d", len(leases), got)
	}
	frame := leases[0].FrameIndex()
	wrong := key
	wrong.Generation++
	var failed Lease
	if c.tryPinFrameReady(frame, wrong, &failed, nil) {
		failed.Release()
		t.Fatal("admitted a stale key")
	}
	c.MarkUnreachable([]Key{key})
	if err := c.Close(); !errors.Is(err, ErrPinned) {
		t.Fatalf("close with active leases: %v", err)
	}
	for i := range leases[1:] {
		wg.Go(func() { leases[i+1].Release() })
	}
	wg.Wait()
	if got := c.Stats(); got.Pins != 1 || got.ReadyFrames != 1 || leases[0].Page()[0] != 1 {
		t.Fatalf("premature retirement or leaked validation pin: %+v", got)
	}
	leases[0].Release()
	if got := c.Stats(); got.Pins != 0 || got.ReadyFrames != 0 {
		t.Fatalf("last release left a doomed page: %+v", got)
	}
}

func TestFrameHintPinLifetime(t *testing.T) {
	c, err := New(bytes.NewReader(makeTestBacking(2, 4096)), Options{ResidentBytes: 2 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseDiscard()
	c.pinContended.Store(true)
	key := keyFor(0, 4096)
	var h FrameHint
	l, err := c.AcquireHinted(key, &h)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	first, err := c.AcquireHinted(key, &h)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	if h.pin.Load() != uint32(first.pinSlot) || first.pinSlot == 0 {
		t.Fatal("expected claim in preferred slot")
	}
	second, err := c.AcquireHinted(key, &h)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()
	if h.pin.Load() != sharedPinHint || first.pinSlot == second.pinSlot {
		t.Fatal("busy hint did not fall back to an independent pin")
	}
	h.Reset()
	if h.Load() != -1 || h.pin.Load() != 0 || c.Stats().Pins != 2 {
		t.Fatal("reset released a live pin or retained a preference")
	}
	first.Release()
	second.Release()
	if c.Stats().Pins != 0 {
		t.Fatal("release lost or leaked a pin")
	}
}

func BenchmarkPinSharing(b *testing.B) {
	for _, path := range []string{"shared", "unhinted"} {
		b.Run(path, func(b *testing.B) {
			c, key := contendedPage(b)
			var hint FrameHint
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				h := &hint
				if path == "unhinted" {
					h = nil
				}
				for pb.Next() {
					l, err := c.AcquireHinted(key, h)
					if err != nil {
						b.Error(err)
						return
					}
					l.Release()
				}
			})
		})
	}
}
