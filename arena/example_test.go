package arena_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/arena"
)

func ExampleByteSlabArena() {
	var a arena.ByteSlabArena
	defer a.Release()

	b := a.AppendBytes([]byte("hello"))
	s := a.AppendString(" world")
	fmt.Printf("%s%s (%d bytes)\n", b, s, a.Len())
	// Output:
	// hello world (11 bytes)
}

func ExampleGenPool() {
	var p arena.GenPool[byte]
	chunk := p.Take(16, 0, 64, 1024)
	chunk = append(chunk, "abc"...)
	p.Retire(chunk)
	p.Recycle(64)

	reused := p.Take(16, 0, 64, 1024)
	fmt.Printf("len=%d cap=%d free=%d\n", len(reused), cap(reused), p.FreeCount())
	// Output:
	// len=0 cap=64 free=0
}
