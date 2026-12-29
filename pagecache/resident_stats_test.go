package pagecache_test

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibemem/pagecache"
)

type fixtureZeros struct{}

func (fixtureZeros) ReadAt(buf []byte, _ int64) (int, error) {
	clear(buf)
	return len(buf), nil
}

func fixtureKey(i int) pagecache.Key {
	return pagecache.Key{Offset: uint64(i) * 4096, LogicalID: uint64(i + 1), Generation: 1, Length: 4096, Kind: 1}
}

func fixtureCache(tb testing.TB, count int) *pagecache.Cache {
	tb.Helper()
	c, err := pagecache.New(fixtureZeros{}, pagecache.Options{PageSize: 4096, ResidentBytes: int64(count) * 4096})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := c.CloseDiscard(); err != nil {
			tb.Error(err)
		}
	})
	for i := range count {
		l, err := c.Acquire(fixtureKey(i))
		if err != nil {
			tb.Fatal(err)
		}
		l.Release()
	}
	return c
}

func TestStatsSharedAndOverflowPins(t *testing.T) {
	c := fixtureCache(t, 256)
	var leases [96]pagecache.Lease
	defer func() {
		for i := range leases {
			leases[i].Release()
		}
	}()
	for i := range leases {
		key := fixtureKey([3]int{255, 0, 123}[i%3])
		l, err := c.Acquire(key)
		if err != nil {
			t.Fatal(err)
		}
		leases[i] = l
	}
	check := func(total, frames uint64) {
		t.Helper()
		s := c.Stats()
		if s.Pins != total || uint64(s.PinnedFrames) != frames || s.PinnedPages != frames {
			t.Fatalf("want %d pins on %d frames, got %+v", total, frames, s)
		}
	}
	check(96, 3)
	for i := 1; i < len(leases); i += 3 {
		leases[i].Release()
	}
	check(64, 2)
	for i := range leases {
		leases[i].Release()
	}
	check(0, 0)
}

func BenchmarkResidentCacheStats(b *testing.B) {
	for _, n := range []int{64, 4096, 16384} {
		b.Run(fmt.Sprintf("frames%d", n), func(b *testing.B) {
			c := fixtureCache(b, n)
			b.ReportAllocs()
			for b.Loop() {
				if stats := c.Stats(); int(stats.ReadyFrames) != n {
					b.Fatalf("wanted %d ready frames, got %d", n, stats.ReadyFrames)
				}
			}
		})
	}
}

func BenchmarkPinnedCacheStats(b *testing.B) {
	c := fixtureCache(b, 4096)
	var leases [96]pagecache.Lease
	for i := range leases {
		l, err := c.Acquire(fixtureKey((i % 48) * 83))
		if err != nil {
			b.Fatal(err)
		}
		leases[i] = l
		defer leases[i].Release()
	}
	b.ReportAllocs()
	for b.Loop() {
		s := c.Stats()
		if s.Pins != 96 || s.PinnedFrames != 48 {
			b.Fatalf("unexpected pins: %+v", s)
		}
	}
}
