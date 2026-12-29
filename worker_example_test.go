package vibemem_test

import (
	"fmt"
	"github.com/thesyncim/vibemem"
)

func ExampleWorker() {
	var w vibemem.Worker
	var returns vibemem.ReturnQueue
	cfg := vibemem.WorkerConfig{ID: 1, Returns: &returns}
	class, _ := vibemem.SizeClassIndex(4096)
	cfg.Slots[class] = 64
	if err := w.Init(cfg); err != nil {
		panic(err)
	}
	h, buf, err := w.Alloc(4096)
	if err != nil {
		panic(err)
	}
	buf[0] = 42

	// A consumer can do this after finishing all access to buf.
	if err := returns.Submit([]vibemem.WorkerHandle{h}); err != nil {
		panic(err)
	}
	// Only the owner drains and closes.
	n, err := w.Drain()
	if err != nil {
		panic(err)
	}
	fmt.Println(n, w.Stats().LiveObjects)
	if err := w.Close(); err != nil {
		panic(err)
	}
	// Output: 1 0
}
