//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package arenapool

import (
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/thesyncim/vibemem/memlife"
)

func TestPoolReuseClearsResidentPagesAndTracksBytes(t *testing.T) {
	before := memlife.LiveBytes(memlife.TagStoreIOArena)
	p := NewPool(Options{
		MinPooledSize:       64 << 10,
		MaxPooledSingleSize: 4 << 20,
		MaxPooledBytes:      8 << 20,
		MaxPooledEntries:    2,
	})
	size := 256 << 10
	a, err := p.Allocate(size)
	if err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagStoreIOArena); got != before+uint64(size) {
		t.Fatalf("live after alloc = %d, want %d", got, before+uint64(size))
	}
	page := os.Getpagesize()
	a[0] = 0x5A
	a[page] = 0xC3
	if err := p.Release(a); err != nil {
		t.Fatal(err)
	}
	st := p.Stats()
	if st.Count != 1 || st.IdleBytes != uint64(size) || st.Misses != 1 || st.Hits != 0 {
		t.Fatalf("unexpected stats after release: %+v", st)
	}
	b, err := p.Allocate(size)
	if err != nil {
		t.Fatal(err)
	}
	if b[0] != 0 || b[page] != 0 {
		t.Fatalf("reused arena leaked bytes: [0]=%x [page]=%x", b[0], b[page])
	}
	st = p.Stats()
	if st.Count != 0 || st.Hits != 1 {
		t.Fatalf("unexpected stats after reuse: %+v", st)
	}
	if err := p.ReleaseDirectUnmap(b); err != nil {
		t.Fatal(err)
	}
	if err := p.Drain(); err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagStoreIOArena); got != before {
		t.Fatalf("live after direct unmap = %d, want %d", got, before)
	}
}

func TestPoolDoubleReleaseDetected(t *testing.T) {
	beforeDF := memlife.Snapshot().Tags[memlife.TagStoreIOArena].DoubleFrees
	p := NewPool(Options{
		MinPooledSize:       64 << 10,
		MaxPooledSingleSize: 1 << 20,
		MaxPooledBytes:      4 << 20,
		MaxPooledEntries:    2,
	})
	a, err := p.Allocate(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(a); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(a); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("double release err = %v, want EINVAL", err)
	}
	if got := memlife.Snapshot().Tags[memlife.TagStoreIOArena].DoubleFrees; got != beforeDF+1 {
		t.Fatalf("double frees = %d, want %d", got, beforeDF+1)
	}
	if err := p.Drain(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolEvictionAndDrainRetry(t *testing.T) {
	before := memlife.LiveBytes(memlife.TagStoreIOArena)
	p := NewPool(Options{
		MinPooledSize:       64 << 10,
		MaxPooledSingleSize: 1 << 20,
		MaxPooledBytes:      128 << 10,
		MaxPooledEntries:    2,
	})
	a, err := p.Allocate(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.Allocate(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	c, err := p.Allocate(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(a); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(b); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Count > 2 || st.IdleBytes > 128<<10 {
		t.Fatalf("pool exceeded caps: %+v", st)
	}

	failOnce := true
	sentinel := errors.New("inject munmap error")
	p.munmapFn = func(buf []byte) error {
		if failOnce {
			failOnce = false
			return sentinel
		}
		return syscall.Munmap(buf)
	}
	if err := p.Drain(); !errors.Is(err, sentinel) {
		t.Fatalf("drain err = %v, want %v", err, sentinel)
	}
	if st := p.Stats(); st.Count != 1 {
		t.Fatalf("expected 1 retained arena after failed drain, got %+v", st)
	}
	if err := p.Drain(); err != nil {
		t.Fatalf("retry drain failed: %v", err)
	}
	if got := memlife.LiveBytes(memlife.TagStoreIOArena); got != before {
		t.Fatalf("live after drain = %d, want %d", got, before)
	}
}

func TestPoolConcurrentAllocateRelease(t *testing.T) {
	before := memlife.LiveBytes(memlife.TagStoreIOArena)
	p := NewPool(Options{
		MinPooledSize:       64 << 10,
		MaxPooledSingleSize: 1 << 20,
		MaxPooledBytes:      4 << 20,
		MaxPooledEntries:    4,
	})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 16 {
				buf, err := p.Allocate(64 << 10)
				if err != nil {
					t.Errorf("allocate: %v", err)
					return
				}
				buf[0] = 7
				if err := p.Release(buf); err != nil {
					t.Errorf("release: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := p.Drain(); err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagStoreIOArena); got != before {
		t.Fatalf("live after concurrent drain = %d, want %d", got, before)
	}
}

func TestPoolDirectSmallAndReclaim(t *testing.T) {
	buf, err := Allocate(4096)
	if err != nil {
		t.Fatal(err)
	}
	buf[0] = 1
	Reclaim(buf)
	if err := Release(buf); err != nil {
		t.Fatal(err)
	}
	if _, err := Allocate(0); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("Allocate(0) err = %v, want EINVAL", err)
	}
}

func BenchmarkPoolAllocateRelease(b *testing.B) {
	p := NewPool(Options{
		MinPooledSize:       3 << 20,
		MaxPooledSingleSize: 16 << 20,
		MaxPooledBytes:      32 << 20,
		MaxPooledEntries:    4,
	})
	defer func() { _ = p.Drain() }()
	const size = 4 << 20
	// Warm the pool once.
	buf, err := p.Allocate(size)
	if err != nil {
		b.Fatal(err)
	}
	if err := p.Release(buf); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		a, err := p.Allocate(size)
		if err != nil {
			b.Fatal(err)
		}
		a[0] = 1
		if err := p.Release(a); err != nil {
			b.Fatal(err)
		}
	}
}
