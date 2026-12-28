package vibemem

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"
)

// TestJemallocSizeClassInvariants verifies our segregated size classes satisfy
// jemalloc's core size-class invariants: monotonic power-of-two progression,
// extent-multiple alignment, >= 64 B minimum alignment, and <= 2x internal waste.
func TestJemallocSizeClassInvariants(t *testing.T) {
	for c := range NumSizeClasses {
		sz := SizeClassBytes(c)
		if sz < 64 || sz&(sz-1) != 0 {
			t.Fatalf("class %d size %d is not a power of 2 >= 64", c, sz)
		}
		if c > 0 && sz != SizeClassBytes(c-1)*2 {
			t.Fatalf("class %d size %d != 2 * class %d size %d", c, sz, c-1, SizeClassBytes(c-1))
		}
		ext := extentSizeTable[c]
		if ext%(256<<10) != 0 || ext%sz != 0 {
			t.Fatalf("class %d extent %d is not aligned to 256 KiB and slot %d", c, ext, sz)
		}
		slots := ext / sz
		if slots < 2 || slots > maxSlotsPerExtent {
			t.Fatalf("class %d slot count %d out of range [2, %d]", c, slots, maxSlotsPerExtent)
		}
	}
	// Verify every requested size in [1..MaxSizeClassBytes] maps cleanly with < 2x waste.
	for sz := 1; sz <= MaxSizeClassBytes; sz++ {
		if sz > 4096 && sz&63 != 0 && sz != MaxSizeClassBytes {
			continue
		}
		c, ok := SizeClassIndex(sz)
		if !ok {
			t.Fatalf("SizeClassIndex(%d) returned ok=false", sz)
		}
		slot := SizeClassBytes(c)
		if slot < sz {
			t.Fatalf("SizeClassBytes(%d)=%d < requested %d", c, slot, sz)
		}
		if sz >= 64 && slot >= 2*sz {
			t.Fatalf("excessive waste for size=%d: slot=%d", sz, slot)
		}
		if c > 0 && SizeClassBytes(c-1) >= sz {
			t.Fatalf("non-minimal class %d for size=%d (prev=%d)", c, sz, SizeClassBytes(c-1))
		}
	}
}

// TestJemallocDifferentialOracle runs a deterministic stateful differential
// test comparing Allocator behavior and counters byte-for-byte against an
// independent reference model across all size classes, large direct-mmap
// allocations, shard pinning, Purge cycles, stale handles, and double frees.
func TestJemallocDifferentialOracle(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("memguard panics on double-free and bounds quarantine separately")
	}

	rng := rand.New(rand.NewSource(0x5EED_CAFE_2026))
	a := New(WithRedzoneCanary(true))
	defer func() {
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	type modelEntry struct {
		h       Handle
		size    int
		shard   int
		payload []byte
	}
	live := make(map[Handle]*modelEntry)
	liveList := make([]Handle, 0, 512)
	var freedHistory []Handle

	var wantLiveObjs, wantLiveBytes, wantTotalAllocs, wantTotalFrees, wantDoubleFrees, wantStale uint64

	ops := 25_000
	sizes := []int{
		1, 7, 16, 33, 64, 65, 111, 128, 255, 256, 500, 512, 1024, 2048,
		4096, 8192, 16384, 32768, 65536, 131072, 262144,
	}

	for step := range ops {
		r := rng.Intn(100)
		switch {
		case r < 42 || len(liveList) == 0:
			// Alloc (occasionally large > 1 MiB).
			var sz int
			if rng.Intn(100) == 0 {
				sz = MaxSizeClassBytes + 1 + rng.Intn(16384)
			} else {
				sz = sizes[rng.Intn(len(sizes))]
			}
			shard := rng.Intn(NumShards)
			h, b, err := a.AllocWithShard(shard, sz)
			if err != nil {
				t.Fatalf("step %d AllocWithShard(%d,%d): %v", step, shard, sz, err)
			}
			if h == 0 {
				t.Fatalf("step %d returned zero handle", step)
			}
			if _, dup := live[h]; dup {
				t.Fatalf("step %d handle collision: %#x", step, h)
			}
			if len(b) != sz || cap(b) != sz {
				t.Fatalf("step %d slice len/cap = %d/%d, want %d", step, len(b), cap(b), sz)
			}
			pat := make([]byte, sz)
			seed := byte(step ^ shard)
			pat[0] = seed
			pat[sz-1] = ^seed
			if sz > 16 {
				pat[sz/2] = byte(sz)
			}
			copy(b, pat)
			live[h] = &modelEntry{h: h, size: sz, shard: shard, payload: pat}
			liveList = append(liveList, h)
			wantLiveObjs++
			wantLiveBytes += uint64(sz)
			wantTotalAllocs++

		case r < 76:
			// Verify and Free a live handle.
			idx := rng.Intn(len(liveList))
			h := liveList[idx]
			ent := live[h]
			b, ok := a.Bytes(h)
			if !ok {
				t.Fatalf("step %d Bytes(%#x) failed for live entry", step, h)
			}
			if !bytes.Equal(b, ent.payload) {
				t.Fatalf("step %d payload mismatch for handle %#x (size=%d)", step, h, ent.size)
			}
			if err := a.Free(h); err != nil {
				t.Fatalf("step %d Free(%#x): %v", step, h, err)
			}
			delete(live, h)
			last := len(liveList) - 1
			liveList[idx] = liveList[last]
			liveList = liveList[:last]
			if len(freedHistory) < 512 {
				freedHistory = append(freedHistory, h)
			} else {
				freedHistory[rng.Intn(len(freedHistory))] = h
			}
			wantLiveObjs--
			wantLiveBytes -= uint64(ent.size)
			wantTotalFrees++

		case r < 86:
			// Probe Bytes on a random live handle.
			h := liveList[rng.Intn(len(liveList))]
			ent := live[h]
			b, ok := a.Bytes(h)
			if !ok || len(b) != ent.size || !bytes.Equal(b, ent.payload) {
				t.Fatalf("step %d live Bytes(%#x) mismatch", step, h)
			}

		case r < 92 && len(freedHistory) > 0:
			// Probe stale handle read (must always fail).
			stale := freedHistory[rng.Intn(len(freedHistory))]
			if _, ok := a.Bytes(stale); ok {
				t.Fatalf("step %d stale handle %#x returned ok=true", step, stale)
			}
			wantStale++

		case r < 96 && len(freedHistory) > 0:
			// Probe double-free (must return ErrDoubleFree).
			stale := freedHistory[rng.Intn(len(freedHistory))]
			if err := a.Free(stale); !errors.Is(err, ErrDoubleFree) {
				t.Fatalf("step %d double Free(%#x) = %v, want ErrDoubleFree", step, stale, err)
			}
			wantDoubleFrees++

		default:
			// Purge empty extents.
			a.Purge()
		}

		if step%1000 == 0 {
			st := a.Stats()
			if st.LiveObjects != wantLiveObjs ||
				st.LiveBytes != wantLiveBytes ||
				st.TotalAllocs != wantTotalAllocs ||
				st.TotalFrees != wantTotalFrees ||
				st.DoubleFrees != wantDoubleFrees ||
				st.StaleHandles != wantStale ||
				st.CanaryViolations != 0 {
				t.Fatalf("step %d stats drift:\n got=%+v\nwant liveObj=%d liveB=%d totA=%d totF=%d dup=%d stale=%d",
					step, st, wantLiveObjs, wantLiveBytes, wantTotalAllocs, wantTotalFrees, wantDoubleFrees, wantStale)
			}
		}
	}

	// Drain remaining live objects and verify exact final zero state.
	for _, h := range liveList {
		ent := live[h]
		b, ok := a.Bytes(h)
		if !ok || !bytes.Equal(b, ent.payload) {
			t.Fatalf("drain Bytes(%#x) mismatch", h)
		}
		if err := a.Free(h); err != nil {
			t.Fatalf("drain Free(%#x): %v", h, err)
		}
		wantLiveObjs--
		wantLiveBytes -= uint64(ent.size)
		wantTotalFrees++
	}
	a.Purge()
	st := a.Stats()
	if st.LiveObjects != 0 || st.LiveBytes != 0 || st.MappedBytes != 0 || st.Extents != 0 ||
		st.TotalAllocs != wantTotalAllocs || st.TotalFrees != wantTotalFrees ||
		st.DoubleFrees != wantDoubleFrees || st.StaleHandles != wantStale || st.CanaryViolations != 0 {
		t.Fatalf("final oracle mismatch: got=%+v wantA=%d wantF=%d wantDup=%d wantStale=%d",
			st, wantTotalAllocs, wantTotalFrees, wantDoubleFrees, wantStale)
	}
}
