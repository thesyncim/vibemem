package vibemem

import "testing"

// Include New, directory growth and Close. Do not fault in the payload.
// Each 64-byte bin has 4096 slots per extent.
func BenchmarkAllocatorFootprint(b *testing.B) {
	if !OutsideHeap() || MemguardEnabled() || PoisonEnabled {
		b.Skip("requires normal mmap build")
	}
	for _, tc := range []struct {
		name      string
		n, shards int
	}{
		{"empty", 0, 1}, {"first", 1, 1}, {"allShards", 32, 32}, {"eightExtents", 8 * 4096, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			handles := make([]Handle, tc.n)
			var mapped uint64
			b.ReportAllocs()
			for b.Loop() {
				a := New()
				for i := range handles {
					h, _, err := a.AllocWithShard(i%tc.shards, 64)
					if err != nil {
						b.Fatal(err)
					}
					handles[i] = h
				}
				mapped = a.Stats().MappedBytes
				for _, h := range handles {
					if err := a.Free(h); err != nil {
						b.Fatal(err)
					}
				}
				if err := a.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(mapped), "mapped-B")
		})
	}
}
