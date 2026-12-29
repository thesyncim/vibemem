package vibemem

import "testing"

// BenchmarkWorkerFootprint replays 16 sessions in lockstep. Each sample
// sees the same live set for both allocators. Sample after each replacement
// and at the top of each burst, before releasing temporary buffers.
// Also sample resident Worker pages on Linux before and after the final
// trim. Only the reservation is a high-water mark.
func BenchmarkWorkerFootprint(b *testing.B) {
	if !OutsideHeap() || MemguardEnabled() || PoisonEnabled {
		b.Skip("normal mmap build only")
	}
	const owners = 16
	type pair struct {
		shared Handle
		local  WorkerHandle
	}
	type session struct {
		w     Worker
		live  [128]pair
		burst [24]pair
		rng   uint32
	}
	sizes := [...]int{80, 256, 1500, 4096, 4097, 16384, 16385, 65536}
	var cfg WorkerConfig
	for _, size := range sizes {
		class, _ := SizeClassIndex(size)
		cfg.Slots[class] = 128
	}
	large, _ := SizeClassIndex(65536)
	cfg.Slots[large] += 24
	pages := workerPageMap(b)
	var resident, residentAfter int
	var peak, sharedPeak, retained, afterTrim int
	for b.Loop() {
		var sessions [owners]session
		a := New()
		alloc := func(s *session, id, size int) pair {
			h, p, err := a.AllocWithShard(id, size)
			if err != nil {
				b.Fatal(err)
			}
			k, q, err := s.w.Alloc(size)
			if err != nil {
				b.Fatal(err)
			}
			p[0], p[size-1], q[0], q[size-1] = 1, 2, 1, 2
			return pair{h, k}
		}
		drop := func(s *session, p pair) {
			if err := a.Free(p.shared); err != nil {
				b.Fatal(err)
			}
			if err := s.w.Free(p.local); err != nil {
				b.Fatal(err)
			}
		}
		for id := range sessions {
			s := &sessions[id]
			s.rng = uint32(id + 1)
			cfg.ID = uint8(id)
			if err := s.w.Init(cfg); err != nil {
				b.Fatal(err)
			}
			for i := range s.live {
				s.live[i] = alloc(s, id, 4096)
			}
		}
		for range 512 {
			for id := range sessions {
				s := &sessions[id]
				next := func() uint32 { s.rng = s.rng*1664525 + 1013904223; return s.rng >> 8 }
				for range 32 {
					i := next() % 128
					drop(s, s.live[i])
					s.live[i] = alloc(s, id, sizes[next()%8])
					sharedPeak = max(sharedPeak, int(a.Stats().MappedBytes))
				}
				for i := range s.burst {
					s.burst[i] = alloc(s, id, 65536)
				}
			}
			sharedPeak = max(sharedPeak, int(a.Stats().MappedBytes))
			for id := range sessions {
				s := &sessions[id]
				for i := range s.burst {
					drop(s, s.burst[i*7%len(s.burst)])
				}
			}
		}
		peak, afterTrim = 0, 0
		resident, residentAfter = 0, 0
		for id := range sessions {
			s := &sessions[id]
			for _, p := range s.live {
				drop(s, p)
			}
			// Worker never shrinks implicitly, so this is its high-water mark.
			st := s.w.Stats()
			peak += st.PayloadBytes + st.MetadataBytes
			resident += workerResidentBytes(b, pages, &s.w)
			if _, err := s.w.Trim(); err != nil {
				b.Fatal(err)
			}
			st = s.w.Stats()
			afterTrim += st.PayloadBytes + st.MetadataBytes
			residentAfter += workerResidentBytes(b, pages, &s.w)
			if err := s.w.Close(); err != nil {
				b.Fatal(err)
			}
		}
		retained = int(a.Stats().MappedBytes)
		if err := a.Close(); err != nil {
			b.Fatal(err)
		}
	}
	if pages != nil {
		b.ReportMetric(float64(resident), "resident-B")
		b.ReportMetric(float64(residentAfter), "resident-trim-B")
	}
	b.ReportMetric(float64(peak), "worker-peak-B")
	b.ReportMetric(float64(sharedPeak), "shared-peak-B")
	b.ReportMetric(float64(retained), "shared-warm-B")
	b.ReportMetric(float64(afterTrim), "worker-trim-B")
}
