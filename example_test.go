package vibemem_test

import (
	"fmt"

	"github.com/thesyncim/vibemem"
)

func ExampleAllocator_lease() {
	alloc := vibemem.New(vibemem.WithRedzoneCanary(true))
	defer func() {
		if err := alloc.Close(); err != nil {
			panic(err)
		}
	}()

	lease, err := alloc.Acquire(64)
	if err != nil {
		panic(err)
	}
	buf := lease.Bytes()
	copy(buf, "hello off-heap")
	fmt.Println(string(buf[:14]), lease.Valid())

	// Release is idempotent on the same Lease value.
	lease.Release()
	lease.Release()
	fmt.Println(lease.Valid(), len(lease.Bytes()))
	// Output:
	// hello off-heap true
	// false 0
}

func ExampleAllocator_stats() {
	alloc := vibemem.New()
	defer func() {
		if err := alloc.Close(); err != nil {
			panic(err)
		}
	}()

	h, buf, err := alloc.AllocWithShard(0, 100)
	if err != nil {
		panic(err)
	}
	buf[0] = 42

	live := alloc.Stats()
	fmt.Printf("live=%d bytes=%d allocs=%d\n", live.LiveObjects, live.LiveBytes, live.TotalAllocs)

	if err := alloc.Free(h); err != nil {
		panic(err)
	}
	alloc.Purge()
	after := alloc.Stats()
	fmt.Printf("live=%d bytes=%d frees=%d\n", after.LiveObjects, after.LiveBytes, after.TotalFrees)
	// Output:
	// live=1 bytes=100 allocs=1
	// live=0 bytes=0 frees=1
}

func ExampleSlab() {
	slab, err := vibemem.NewSlab(64, 4, false)
	if err != nil {
		panic(err)
	}
	defer slab.Close()

	h, slot, ok := slab.Alloc()
	if !ok {
		panic("slab exhausted")
	}
	copy(slot, "slot-0")
	fmt.Println(string(slot[:6]), slab.LiveSlots())

	if err := slab.Free(h); err != nil {
		panic(err)
	}
	fmt.Println(slab.LiveSlots())
	// Output:
	// slot-0 1
	// 0
}

func ExampleTieredSlab() {
	ts, err := vibemem.NewTieredSlab([]vibemem.SlabTier{
		{Size: 256, Capacity: 2},
		{Size: 64, Capacity: 2},
	}, false)
	if err != nil {
		panic(err)
	}
	defer ts.Close()

	lease := ts.Acquire(48)
	buf := lease.Bytes()
	copy(buf, "tiered")
	fmt.Println(string(buf[:6]), len(buf), lease.IsOffHeap())

	lease.Release()
	fmt.Println(len(lease.Bytes()))
	// Output:
	// tiered 48 true
	// 0
}

func ExampleByteVec() {
	alloc := vibemem.New()
	defer func() {
		if err := alloc.Close(); err != nil {
			panic(err)
		}
	}()

	vec := vibemem.NewByteVec(alloc)
	defer vec.Release()

	vec.AppendString("alpha")
	vec.Append([]byte("beta"))
	fmt.Printf("len=%d at0=%s at1=%s\n", vec.Len(), vec.At(0), vec.At(1))
	// Output:
	// len=2 at0=alpha at1=beta
}
