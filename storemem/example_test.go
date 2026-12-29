package storemem_test

import (
	"fmt"
	"log"

	"github.com/thesyncim/vibemem/storemem"
)

func ExampleAllocate() {
	b, err := storemem.Allocate(4096)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			log.Fatal(err)
		}
	}()

	buf := b.Bytes()
	buf[0] = 42
	fmt.Println("len:", b.Len(), "byte0:", buf[0])
	// Output:
	// len: 4096 byte0: 42
}
