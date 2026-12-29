package vibemem

import (
	"math/rand"
	"testing"
)

func TestPartialExtentIndex(t *testing.T) {
	if MemguardEnabled() {
		t.Skip("guard allocations do not use class bins")
	}
	const size = 64 << 10
	class, _ := SizeClassIndex(size)
	width := extentSizeTable[class] / size
	a := New(WithMaxEmptyExtentsPerBin(2))
	defer a.Close()
	bin := &a.shards[0].classes[class]
	check := func() {
		t.Helper()
		// Single owner, no concurrent mutation.
		for pos, id := range bin.partialExtID {
			e := &bin.extents[id]
			if int(e.partPos) != pos || e.live == 0 || e.live >= e.capacity || e.data == nil {
				t.Fatalf("bad entry %d at %d, position=%d live=%d", id, pos, e.partPos, e.live)
			}
		}
		for id := range bin.extents {
			e := &bin.extents[id]
			if e.live > 0 && e.live < e.capacity {
				if int(e.partPos) >= len(bin.partialExtID) || int(bin.partialExtID[e.partPos]) != id {
					t.Fatalf("missing partial extent %d", id)
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(42))
	live := make([]Handle, 0, width*8)
	add := func() {
		h, _, err := a.AllocWithShard(0, size)
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, h)
		check()
	}
	drop := func(i int) {
		if err := a.Free(live[i]); err != nil {
			t.Fatal(err)
		}
		live[i] = live[len(live)-1]
		live = live[:len(live)-1]
		check()
	}
	for round := range 12 {
		for len(live) < cap(live) {
			add()
		}
		for range 100 {
			drop(rng.Intn(len(live)))
			drop(rng.Intn(len(live)))
			add()
			add()
		}
		for len(live) > 0 {
			drop(rng.Intn(len(live)))
		}
		if round%2 == 0 {
			a.Purge()
			check()
		}
	}
	a.AssertNoLeaks(t)
}
