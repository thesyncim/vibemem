package memlife_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/memlife"
)

func ExampleVibeMemBackend() {
	tag := memlife.TagQueryScratch
	before := memlife.TagSnapshot(tag)

	backend := memlife.NewVibeMemBackend()
	defer backend.Close()

	reg, err := backend.Alloc(128, tag)
	if err != nil {
		panic(err)
	}
	if err := reg.Pin(); err != nil {
		panic(err)
	}
	buf, err := reg.Bytes()
	if err != nil {
		panic(err)
	}
	copy(buf, "hello memlife")
	fmt.Printf("name=%s msg=%s liveDelta=%d\n",
		backend.Name(), string(buf[:13]), memlife.LiveAllocs(tag)-before.LiveAllocs)

	if err := reg.Unpin(); err != nil {
		panic(err)
	}
	if err := reg.Release(); err != nil {
		panic(err)
	}
	fmt.Printf("liveDelta=%d\n", memlife.LiveAllocs(tag)-before.LiveAllocs)
	// Output:
	// name=vibemem msg=hello memlife liveDelta=1
	// liveDelta=0
}

func ExampleHeapBackend_arena() {
	backend := memlife.NewHeapBackend()
	defer backend.Close()

	arena, err := backend.NewArena(memlife.TagStoreIOArena, 256)
	if err != nil {
		panic(err)
	}
	defer arena.Close()

	r1, err := arena.Alloc(12)
	if err != nil {
		panic(err)
	}
	b1, err := r1.Bytes()
	if err != nil {
		panic(err)
	}
	copy(b1, "arena-item-1")
	fmt.Printf("used=%d msg=%s\n", arena.Used(), string(b1))

	if err := r1.Close(); err != nil {
		panic(err)
	}
	if err := arena.Reset(); err != nil {
		panic(err)
	}
	fmt.Printf("used=%d\n", arena.Used())
	// Output:
	// used=16 msg=arena-item-1
	// used=0
}

func ExampleBytePool() {
	pool := memlife.NewBytePool(64, 256)
	bp := pool.Get(32)
	*bp = append(*bp, "pooled"...)
	fmt.Printf("len=%d cap=%d val=%s\n", len(*bp), cap(*bp), string(*bp))
	pool.Put(bp)

	bp2 := pool.Get(16)
	fmt.Printf("reusedLen=%d cap=%d\n", len(*bp2), cap(*bp2))
	pool.Put(bp2)
	// Output:
	// len=6 cap=64 val=pooled
	// reusedLen=0 cap=64
}

func ExampleByteVec() {
	backend := memlife.NewVibeMemBackend()
	defer backend.Close()

	vec := memlife.NewByteVec(memlife.TagByteMap, backend)
	defer vec.Release()

	vec.AppendString("alpha")
	vec.Append([]byte("beta"))
	fmt.Printf("len=%d bytes=%d at0=%s at1=%s\n", vec.Len(), vec.ByteLen(), vec.At(0), vec.At(1))
	// Output:
	// len=2 bytes=9 at0=alpha at1=beta
}

func ExampleTieredSlab() {
	ts, err := memlife.NewTieredSlab(memlife.TagStorageSlab, []memlife.SlabTier{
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
	fmt.Printf("val=%s len=%d offheap=%t\n", string(buf[:6]), len(buf), lease.IsOffHeap())

	lease.Release()
	fmt.Printf("after=%d\n", len(lease.Bytes()))
	// Output:
	// val=tiered len=48 offheap=true
	// after=0
}

func ExampleTypedLease() {
	ts, err := memlife.NewTieredSlab(memlife.TagQueryScratch, []memlife.SlabTier{
		{Size: 256, Capacity: 2},
	}, false)
	if err != nil {
		panic(err)
	}
	defer ts.Close()

	lease, vals := memlife.AcquireTyped[int64](ts, 4)
	for i := range vals {
		vals[i] = int64(i+1) * 10
	}
	fmt.Printf("len=%d sum=%d offheap=%t\n", lease.Len(), vals[0]+vals[1]+vals[2]+vals[3], lease.IsOffHeap())

	lease.Release()
	fmt.Printf("valid=%t len=%d\n", lease.Valid(), lease.Len())
	// Output:
	// len=4 sum=100 offheap=true
	// valid=false len=0
}

func ExampleLeaseGroup() {
	ts, err := memlife.NewTieredSlab(memlife.TagQueryScratch, []memlife.SlabTier{
		{Size: 256, Capacity: 4},
	}, false)
	if err != nil {
		panic(err)
	}
	defer ts.Close()

	var group memlife.LeaseGroup
	_, raw := group.AcquireBytes(ts, 16)
	copy(raw, "ok")
	nums := memlife.GroupAcquireTyped[int64](&group, ts, 3)
	nums[0], nums[1], nums[2] = 1, 2, 3
	fmt.Printf("count=%d msg=%s sum=%d\n", group.Len(), string(raw[:2]), nums[0]+nums[1]+nums[2])

	group.ReleaseAll()
	fmt.Printf("after=%d\n", group.Len())
	// Output:
	// count=2 msg=ok sum=6
	// after=0
}
