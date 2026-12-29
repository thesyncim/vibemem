package vibemem

import (
	"math/rand"
	"testing"
)

// TestWorkerModelStress checks every resident slot at each trim and before
// use. Alternate renewal, local free and ownership return at random.
func TestWorkerModelStress(t *testing.T) {
	sizes := [...]int{1, 64, 65, 256, 1500, 4095, 4096, 4097, 16384, 16385, 65535, 65536}
	type record struct {
		h           WorkerHandle
		size        int
		first, last byte
	}
	for layout := 0; layout < 3; layout++ {
		for _, adaptive := range []bool{false, true} {
			r := rand.New(rand.NewSource(int64(281 + layout)))
			var q ReturnQueue
			cfg := WorkerConfig{ID: 255, Adaptive: adaptive, Returns: &q}
			for _, size := range sizes {
				k, _ := SizeClassIndex(size)
				cfg.Slots[k] = 64
			}
			var w Worker
			var err error
			switch layout {
			case 0:
				err = w.Init(cfg)
			case 1:
				err = w.InitFixed(cfg)
			case 2:
				p, m, _ := cfg.Layout()
				err = w.InitRegion(cfg, make([]byte, p+m+1)[1:])
			}
			if err != nil {
				t.Fatal(err)
			}
			var live [64]record
			verify := func(item record) {
				if item.h == 0 {
					return
				}
				p, ok := w.Bytes(item.h)
				if !ok || cap(p) != item.size || len(p) != item.size || p[0] != item.first || p[item.size-1] != item.last {
					t.Fatal("corrupt live view", item)
				}
			}
			for step := 0; step < 3000; step++ {
				i := r.Intn(len(live))
				old := live[i]
				verify(old)
				var h WorkerHandle
				var p []byte
				if old.h != 0 && r.Intn(3) == 0 {
					h, p, err = w.Reissue(old.h)
				} else {
					if old.h != 0 {
						if r.Intn(2) == 0 {
							if err := q.SubmitOne(old.h); err != nil {
								t.Fatal(err)
							}
							if n, err := w.Drain(); err != nil || n != 1 {
								t.Fatal(n, err)
							}
						} else if err := w.Free(old.h); err != nil {
							t.Fatal(err)
						}
					}
					size := sizes[r.Intn(len(sizes))]
					h, p, err = w.AllocFor(uint8(r.Intn(8)), size)
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := w.Bytes(old.h); ok {
					t.Fatal("stale handle")
				}
				if old.h != 0 {
					if _, _, e := w.Reissue(old.h); e != ErrStaleHandle {
						t.Fatal(e)
					}
				}
				p[0], p[len(p)-1] = byte(r.Intn(256)), byte(r.Intn(256))
				live[i] = record{h, len(p), p[0], p[len(p)-1]}
				if step%13 == 0 {
					w.AdvanceEpoch()
				}
				if step%101 == 0 {
					if _, err := w.Trim(); err != nil {
						t.Fatal(err)
					}
					count, bytes := 0, 0
					for _, item := range live {
						verify(item)
						if item.h != 0 {
							count++
							bytes += item.size
						}
					}
					if s := w.Stats(); s.LiveObjects != count || s.LiveBytes != bytes {
						t.Fatal(s)
					}
				}
			}
			for _, item := range live {
				verify(item)
				if item.h != 0 {
					if err := w.Free(item.h); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
