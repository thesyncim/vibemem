package vibemem

import (
	"math/bits"
	"reflect"
	"testing"
)

func TestWorkerHandlePrefixAndFreeLinks(t *testing.T) {
	for _, owner := range []uint8{0, 1, 254, 255} {
		for _, adaptive := range []bool{false, true} {
			var w Worker
			cfg := WorkerConfig{ID: owner, Adaptive: adaptive}
			cfg.Slots[0] = 4
			if err := w.Init(cfg); err != nil {
				t.Fatal(err)
			}
			var hs [3]WorkerHandle
			for i := range hs {
				h, p, err := w.Alloc(64)
				if err != nil {
					t.Fatal(err)
				}
				p[0] = byte(i + 1)
				hs[i] = h
			}
			// Slot 1 now contains the free link for slot 2. A fabricated
			// handle with the link's generation must still be rejected.
			for _, h := range []WorkerHandle{hs[2], hs[1]} {
				if err := w.Free(h); err != nil {
					t.Fatal(err)
				}
			}
			before := w.Stats()
			for _, h := range []WorkerHandle{
				hs[0] + 1<<24, hs[0] - 1<<24, // wrap the owner at both ends
				hs[0] | 15<<20, hs[0] | (workerSlots - 1),
				hs[0] + 4, hs[0] + 3, hs[0] & 0xffffffff,
				hs[1] + 1<<32, hs[2] + 1<<32, ^WorkerHandle(0),
			} {
				if _, ok := w.Bytes(h); ok {
					t.Fatalf("resolved invalid handle %x", h)
				}
				if _, _, err := w.Reissue(h); err != ErrStaleHandle {
					t.Fatalf("renewed %x: %v", h, err)
				}
				if err := w.Free(h); err != ErrDoubleFree {
					t.Fatalf("freed %x: %v", h, err)
				}
			}
			if p, ok := w.Bytes(hs[0]); !ok || p[0] != 1 || w.Stats() != before {
				t.Fatal("invalid handle changed a live allocation")
			}
			if err := w.Free(hs[0]); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Check the worst case per block. Comparing a single benchmark's peak
// would miss growth for sparse configurations or partially filled blocks.
func TestWorkerMemoryBudget(t *testing.T) {
	limit := uintptr(3424)
	if bits.UintSize == 32 {
		limit = 2236
	}
	if w, q := reflect.TypeFor[Worker]().Size(), reflect.TypeFor[ReturnQueue]().Size(); w > limit || q > 2176 {
		t.Fatalf("control storage exceeds v0.4.2: worker %d, queue %d", w, q)
	}
	if bits.UintSize != 64 {
		return
	}
	for _, n := range []uint32{1, 2, 7, 31, 32, 63, 64, 127, 128, 129, 257, 4096, workerSlots} {
		var cfg WorkerConfig
		for i := range cfg.Slots {
			cfg.Slots[i] = n
		}
		for _, adaptive := range []bool{false, true} {
			cfg.Adaptive = adaptive
			p, m, err := cfg.Layout()
			if err != nil {
				t.Fatal(err)
			}
			perSlot := 8
			if adaptive {
				perSlot = 16
			}
			if m != int(n)*NumSizeClasses*perSlot {
				t.Fatal("metadata budget", m)
			}
			var w Worker
			w.layout(cfg, workerBlockTarget(p, NumSizeClasses))
			for class, width := range sizeClassTable {
				b := &w.classes[class]
				for first := uint32(0); first < n; first += b.blockSlots {
					count := int(min(n-first, b.blockSlots))
					previous := count * width
					if width >= 4096 {
						previous += 128 * (count + int(first&127))
					}
					length := count*b.stride + b.skew(b.block(first))
					if b.stride < width || length > previous {
						t.Fatalf("class %d at %d: %d bytes, budget %d", class, first, length, previous)
					}
				}
			}
		}
	}
}

func TestReturnQueueOwnerRange(t *testing.T) {
	for id := 0; id < 256; id++ {
		var q ReturnQueue
		if !q.bind(uint8(id)) {
			t.Fatal(id)
		}
		for _, owner := range []uint8{uint8(id - 1), uint8(id), uint8(id + 1)} {
			for class := 0; class < 16; class++ {
				for _, i := range []int{0, workerSlots - 1} {
					h := WorkerHandle(1)<<32 | WorkerHandle(owner)<<24 | WorkerHandle(class)<<20 | WorkerHandle(i)
					want := owner == uint8(id) && class < NumSizeClasses
					if validReturn(h, q.upper.Load()) != want || validReturn(h&0xffffffff, q.upper.Load()) {
						t.Fatalf("bound ID %d, handle %x", id, h)
					}
				}
			}
		}
	}
}

func TestWorkerSingleClassCompletion(t *testing.T) {
	for class, width := range sizeClassTable {
		for _, id := range []uint8{0, 127, 128, 255} {
			var c WorkerConfig
			c.ID = id
			c.Slots[class] = 3
			p, m, err := c.Layout()
			if err != nil {
				t.Fatal(err)
			}
			storage := make([]byte, p+m+1)
			var w Worker
			if err := w.InitRegion(c, storage[1:]); err != nil {
				t.Fatal(err)
			}
			var current [3]WorkerHandle
			for i := range current {
				size := width - i
				h, b, err := w.Alloc(size)
				if err != nil {
					t.Fatal(err)
				}
				old := w.Stats()
				for _, bad := range []WorkerHandle{h + 1<<24, h ^ (1 << 20), h + 3, h + 1<<32, h & 0xffffffff} {
					if _, _, err := w.Reissue(bad); err != ErrStaleHandle || w.Stats() != old {
						t.Fatalf("class %d owner %d accepted %x", class, id, bad)
					}
				}
				next, view, err := w.Reissue(h)
				if err != nil || next != h+1<<32 || len(view) != size || cap(view) != size || &b[0] != &view[0] {
					t.Fatalf("class %d owner %d slot %d: %v", class, id, i, err)
				}
				if err := w.Free(h); err != ErrDoubleFree {
					t.Fatal(err)
				}
				current[i] = next
			}
			for _, next := range current {
				if err := w.Free(next); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestWorkerAccountingWrap(t *testing.T) {
	var w Worker
	if err := w.Init(workerConfig(64, 2)); err != nil {
		t.Fatal(err)
	}
	w.allocs = ^uint64(0) - 1
	w.frees = w.allocs
	h, _, err := w.Alloc(37)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err = w.Reissue(h)
	if err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.LiveObjects != 1 || s.LiveBytes != 37 || s.Allocs != 0 || s.Frees != ^uint64(0) {
		t.Fatal(s)
	}
	if w.Close() != ErrLeakDetected {
		t.Fatal("live slot lost at counter wrap")
	}
	if err := w.Free(h); err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.LiveObjects != 0 || s.Frees != 0 {
		t.Fatal(s)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Exercise every bit pair with neighbors at different saturation levels.
func TestWorkerStreamScores(t *testing.T) {
	var w Worker
	c := workerConfig(64, 2)
	c.Adaptive = true
	if err := w.InitFixed(c); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var want [256]uint8
	for step := range 256 * 8 {
		stream := uint8(step * 131)
		h, _, err := w.AllocFor(stream, 43)
		if err != nil {
			t.Fatal(step, err)
		}
		if (step/256+int(stream))%5 < 2 {
			w.AdvanceEpoch()
			w.AdvanceEpoch()
			want[stream] = min(3, want[stream]+2)
		} else if want[stream] > 0 {
			want[stream]--
		}
		if err := w.Free(h); err != nil {
			t.Fatal(step, err)
		}
		for id, score := range want {
			if got := w.score(uint8(id)); got != score {
				t.Fatalf("step %d stream %d changed score %d to %d, want %d", step, stream, id, got, score)
			}
		}
	}
}

// Class records and placement state are embedded in Worker. A slice or
// pointer in either record would add a GC root slot for every class.
func TestWorkerClassStorage(t *testing.T) {
	for _, typ := range []reflect.Type{reflect.TypeFor[workerClass](), reflect.TypeFor[workerRange]()} {
		if typ.Size() > 32 {
			t.Fatalf("%v uses %d bytes", typ, typ.Size())
		}
		for field := range typ.NumField() {
			f := typ.Field(field)
			switch f.Type.Kind() {
			case reflect.Int, reflect.Uint32, reflect.Uint64:
			default:
				t.Fatalf("%v.%s must stay a scalar, got %v", typ, f.Name, f.Type)
			}
		}
	}
	for _, adaptive := range []bool{false, true} {
		c := WorkerConfig{ID: 255, Adaptive: adaptive}
		c.Slots[0], c.Slots[3], c.Slots[7] = 3, 5, 7
		p, m, _ := c.Layout()
		region := make([]byte, p+m+2)
		region[0], region[len(region)-1] = 37, 41
		var w Worker
		if err := w.InitRegion(c, region[1:]); err != nil {
			t.Fatal(err)
		}
		var handles []WorkerHandle
		off := 0
		for class, n := range c.Slots {
			if n == 0 {
				continue
			}
			if int(w.classes[class].meta) != off {
				t.Fatalf("class %d starts at %d, want %d", class, w.classes[class].meta, off)
			}
			for i := range n {
				h, _, err := w.AllocFor(uint8(i), sizeClassTable[class])
				if err != nil {
					t.Fatal(err)
				}
				handles = append(handles, h)
				_, slot := w.slot(h)
				if &slot[0] != &region[p+1+off] {
					t.Fatalf("class %d slot %d", class, i)
				}
				off += 1 << w.shift
			}
		}
		if off != m {
			t.Fatalf("covered %d of %d bytes", off, m)
		}
		for _, h := range handles {
			if err := w.Free(h); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if region[0] != 37 || region[len(region)-1] != 41 {
			t.Fatal("guard byte changed")
		}
	}
}
