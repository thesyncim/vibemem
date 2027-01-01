package pagecache

import (
	"testing"
)

type zeroReader struct{}

func (zeroReader) ReadAt(p []byte, _ int64) (int, error) {
	return len(p), nil
}

func BenchmarkCacheSeqScanMultiSpan(b *testing.B) {
	const (
		pageSize    = 4096
		maxSpan     = 16
		maxPageSize = pageSize * maxSpan
		cacheBytes  = 64 << 20 // 64 MiB (1024 zones of 16 slots)
		workingSet  = 2 * cacheBytes
	)
	spans := [...]int{1, 2, 4, 8, 16}

	makeKeys := func(spanFilter int) []Key {
		var keys []Key
		var off uint64
		id := uint64(1)
		i := 0
		for off+uint64(maxPageSize) <= uint64(workingSet) {
			span := spanFilter
			if span == 0 {
				span = spans[i%len(spans)]
			}
			length := uint32(span * pageSize)
			keys = append(keys, Key{
				Offset:     off,
				LogicalID:  id,
				Generation: 1,
				Length:     length,
				Kind:       1,
			})
			off += uint64(length)
			id++
			i++
		}
		return keys
	}

	run := func(b *testing.B, spanFilter int, withBlocked bool) {
		c, err := New(zeroReader{}, Options{
			PageSize:      pageSize,
			MaxPageSize:   maxPageSize,
			ResidentBytes: cacheBytes,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = c.CloseDiscard() }()

		keys := makeKeys(spanFilter)
		var held []Lease
		if withBlocked {
			// Pin a spread of frames and hold a few dirty frames so eviction
			// encounters un-evictable extents inside scanned zones.
			dirtyBase := uint64(workingSet) + 1<<20
			for i := range 32 {
				dk := Key{
					Offset:     dirtyBase + uint64(i*pageSize*2),
					LogicalID:  1_000_000 + uint64(i),
					Generation: 1,
					Length:     pageSize,
					Kind:       1,
				}
				idx, _, err := c.ReserveDirty(dk, 1)
				if err != nil {
					b.Fatal(err)
				}
				if err := c.SealDirty(idx, dk, 1, pageSize); err != nil {
					b.Fatal(err)
				}
			}
			for i := range 64 {
				l, err := c.Acquire(keys[i])
				if err != nil {
					b.Fatal(err)
				}
				held = append(held, l)
			}
		}
		defer func() {
			for i := range held {
				held[i].Release()
			}
		}()

		// Warm up past cache capacity so measured iterations hit steady-state eviction.
		warm := 0
		for warmBytes := uint64(0); warmBytes < uint64(cacheBytes)*3/2; {
			k := keys[warm%len(keys)]
			l, err := c.Acquire(k)
			if err != nil {
				b.Fatal(err)
			}
			l.Release()
			warmBytes += uint64(k.Length)
			warm++
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[(warm+i)%len(keys)]
			l, err := c.Acquire(k)
			if err != nil {
				b.Fatal(err)
			}
			l.Release()
		}
	}

	b.Run("mixed_64MiB", func(b *testing.B) {
		run(b, 0, false)
	})
	b.Run("mixed_64MiB_blocked", func(b *testing.B) {
		run(b, 0, true)
	})
	b.Run("span4_64MiB", func(b *testing.B) {
		run(b, 4, false)
	})
	b.Run("span8_64MiB", func(b *testing.B) {
		run(b, 8, false)
	})
	b.Run("span16_64MiB", func(b *testing.B) {
		run(b, 16, false)
	})
}
