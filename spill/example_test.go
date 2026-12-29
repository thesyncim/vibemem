//go:build unix

package spill_test

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibemem/spill"
)

func ExampleLog() {
	f, err := spill.Create("")
	if err != nil {
		panic(err)
	}
	defer f.Close()

	log := spill.NewLog(f)
	r1, err := log.Append([]byte("first"))
	if err != nil {
		panic(err)
	}
	r2, err := log.Append([]byte("second"))
	if err != nil {
		panic(err)
	}
	if err := log.Flush(); err != nil {
		panic(err)
	}
	fmt.Printf("bytes=%d r1=%s r2=%s\n", log.Bytes(), log.Get(r1), log.Get(r2))
	// Output:
	// bytes=11 r1=first r2=second
}

func ExampleArray() {
	f, err := spill.Create("")
	if err != nil {
		panic(err)
	}
	defer f.Close()

	arr := spill.NewArray(f, 8)
	var rec [8]byte
	for i := range uint64(3) {
		binary.LittleEndian.PutUint64(rec[:], i*10)
		if _, err := arr.Append(rec[:]); err != nil {
			panic(err)
		}
	}
	binary.LittleEndian.PutUint64(rec[:], 99)
	if err := arr.Set(1, rec[:]); err != nil {
		panic(err)
	}
	arr.Truncate(2)
	fmt.Printf("len=%d v0=%d v1=%d\n",
		arr.Len(),
		binary.LittleEndian.Uint64(arr.Get(0)),
		binary.LittleEndian.Uint64(arr.Get(1)))
	// Output:
	// len=2 v0=0 v1=99
}

func ExampleIndex() {
	f, err := spill.Create("")
	if err != nil {
		panic(err)
	}
	defer f.Close()

	idx := spill.NewIndex(f)
	if err := idx.Insert(0x1234, 7); err != nil {
		panic(err)
	}
	if err := idx.Insert(0x1234, 42); err != nil {
		panic(err)
	}
	ord, ok := idx.Find(0x1234, func(ord uint64) bool { return ord == 42 })
	fmt.Printf("len=%d found=%t ord=%d\n", idx.Len(), ok, ord)

	if err := idx.Delete(0x1234, 42); err != nil {
		panic(err)
	}
	_, ok = idx.Find(0x1234, func(ord uint64) bool { return ord == 42 })
	fmt.Printf("len=%d foundAfterDelete=%t\n", idx.Len(), ok)
	// Output:
	// len=2 found=true ord=42
	// len=1 foundAfterDelete=false
}
