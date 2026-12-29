package arenapool_test

import (
	"fmt"
	"log"

	"github.com/thesyncim/vibemem/arenapool"
)

func ExamplePool() {
	pool := arenapool.NewPool(arenapool.Options{
		MinPooledSize:       64 << 10,
		MaxPooledSingleSize: 1 << 20,
		MaxPooledBytes:      4 << 20,
		MaxPooledEntries:    4,
	})
	defer func() {
		if err := pool.Drain(); err != nil {
			log.Fatal(err)
		}
	}()

	buf, err := pool.Allocate(64 << 10)
	if err != nil {
		log.Fatal(err)
	}
	buf[0] = 0xAB
	if err := pool.Release(buf); err != nil {
		log.Fatal(err)
	}

	reused, err := pool.Allocate(64 << 10)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(reused), reused[0])
	if err := pool.ReleaseDirectUnmap(reused); err != nil {
		log.Fatal(err)
	}
	// Output:
	// 65536 0
}
