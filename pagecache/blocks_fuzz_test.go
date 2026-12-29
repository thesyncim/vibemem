package pagecache

import "testing"

func FuzzBlockAllocator(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 1, 2, 0, 1, 3, 4})
	f.Add([]byte{4, 4, 4, 4, 0, 0, 0, 0, 2, 1, 3})

	f.Fuzz(func(t *testing.T, ops []byte) {
		const slots = 32
		const maxSpan = 4
		var alloc blockAllocator
		alloc.init(slots, maxSpan)
		type held struct {
			start int
			span  int
		}
		var live []held
		var used [slots]bool

		for i, b := range ops {
			if b&1 == 0 && len(live) < slots {
				span := int((b>>1)%maxSpan) + 1
				start, ok := alloc.take(span)
				if !ok {
					continue
				}
				if start < 0 || start+span > slots {
					t.Fatalf("op %d: out of range [%d,%d)", i, start, start+span)
				}
				if start/maxSpan != (start+span-1)/maxSpan {
					t.Fatalf("op %d: span crosses zone boundary [%d,%d)", i, start, start+span)
				}
				for s := start; s < start+span; s++ {
					if used[s] {
						t.Fatalf("op %d: double-allocated slot %d", i, s)
					}
					used[s] = true
				}
				live = append(live, held{start: start, span: span})
			} else if len(live) > 0 {
				idx := int(b>>1) % len(live)
				h := live[idx]
				live[idx] = live[len(live)-1]
				live = live[:len(live)-1]
				for s := h.start; s < h.start+h.span; s++ {
					used[s] = false
				}
				alloc.put(h.start, h.span)
			}
		}
		for _, h := range live {
			alloc.put(h.start, h.span)
		}
		// Full reclamation invariant: every zone can allocate a full maxSpan run again.
		for range slots / maxSpan {
			if _, ok := alloc.take(maxSpan); !ok {
				t.Fatal("failed to re-acquire full zone span after returning all allocations")
			}
		}
	})
}
