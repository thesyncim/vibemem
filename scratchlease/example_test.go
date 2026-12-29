package scratchlease_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/scratchlease"
)

func ExamplePool() {
	var p scratchlease.Pool[[32]byte]
	buf := new([32]byte)
	buf[0] = 7
	fmt.Println("put:", p.Put(buf))

	got := p.Get()
	fmt.Println("reused:", got == buf, "byte0:", got[0])
	// Output:
	// put: true
	// reused: true byte0: 7
}

func ExampleElastic() {
	var p scratchlease.Elastic[int]
	x := 42
	fmt.Println("put:", p.Put(&x))
	fmt.Println("get:", *p.Get())
	fmt.Println("empty:", p.Get())
	// Output:
	// put: true
	// get: 42
	// empty: <nil>
}

func ExampleWithFirst() {
	var wf scratchlease.WithFirst[[16]byte]
	b := wf.Acquire()
	b[0] = 9
	wf.Release(b)

	// Reacquiring returns a zeroed buffer.
	b2 := wf.Acquire()
	fmt.Println("zeroed:", b2[0])
	wf.Release(b2)
	// Output:
	// zeroed: 0
}
