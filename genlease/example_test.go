package genlease_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/genlease"
)

func Example() {
	leases, err := genlease.New(genlease.Options{MaxLeases: 16})
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := leases.Close(); err != nil {
			panic(err)
		}
	}()

	l1, _ := leases.Acquire(10)
	l2, _ := leases.Acquire(12)
	fmt.Println(leases.Minimum(15), leases.Pins(10))

	l1.Release()
	l2.Release()
	fmt.Println(leases.Minimum(15), leases.AnyActive())
	// Output:
	// 10 true
	// 16 false
}
