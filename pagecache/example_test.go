package pagecache_test

import (
	"bytes"
	"fmt"
	"log"

	"github.com/thesyncim/vibemem/pagecache"
)

func ExampleCache() {
	const pageSize = 4096
	data := make([]byte, 2*pageSize)
	copy(data[pageSize:], "hello pagecache")

	cache, err := pagecache.New(bytes.NewReader(data), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 4 * pageSize,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := cache.Close(); err != nil {
			log.Fatal(err)
		}
	}()

	key := pagecache.Key{Offset: pageSize, LogicalID: 2, Generation: 1, Length: pageSize, Kind: 1}
	lease, err := cache.Acquire(key)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(lease.Payload()[:15]))
	lease.Release()
	// Output:
	// hello pagecache
}

func ExampleCache_Invalidate() {
	const pageSize = 4096
	disk := make([]byte, pageSize)
	cache, err := pagecache.New(bytes.NewReader(disk), pagecache.Options{
		PageSize:      pageSize,
		ResidentBytes: 4 * pageSize,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := cache.Close(); err != nil {
			log.Fatal(err)
		}
	}()

	key := pagecache.Key{Offset: 0, LogicalID: 1, Generation: 1, Length: pageSize, Kind: 1}
	lease, err := cache.Acquire(key)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(cache.ReservationBytes(pageSize), cache.Invalidate(key))
	lease.Release()
	fmt.Println(cache.Invalidate(key))
	// Output:
	// 4096 false
	// true
}

func ExampleMarkUnreachable() {
	const size = 4096
	c, err := pagecache.New(bytes.NewReader(make([]byte, size)), pagecache.Options{ResidentBytes: size})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	key := func(page int) pagecache.Key {
		return pagecache.Key{Offset: uint64(page) * size, Generation: 1, LogicalID: uint64(page + 1), Length: size}
	}
	lease, err := c.Acquire(key(0))
	if err != nil {
		log.Fatal(err)
	}
	pagecache.MarkUnreachable(c, []int{0}, key)
	fmt.Println(c.Stats().ReadyFrames)
	lease.Release()
	fmt.Println(c.Stats().ReadyFrames)
	// Output:
	// 1
	// 0
}
