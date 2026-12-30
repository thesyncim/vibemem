package vibemem

import "testing"

// A failed queue bind leaves the Worker available for another Init. The
// previous configuration must not leave space in a now-disabled class.
func TestWorkerRetryDifferentClasses(t *testing.T) {
	var q ReturnQueue
	var owner Worker
	first := workerConfig(64, 2)
	first.Adaptive, first.Returns = true, &q
	if err := owner.Init(first); err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	for _, adaptive := range []bool{false, true} {
		var w Worker
		var region [1024]byte
		if err := w.InitRegion(first, region[:]); err != ErrInvalidSize {
			t.Fatal("duplicate queue", err)
		}
		next := workerConfig(128, 2)
		next.Adaptive = adaptive
		if err := w.InitRegion(next, region[:]); err != nil {
			t.Fatal(err)
		}
		before := w.Stats()
		if _, _, err := w.AllocFor(255, 64); err != ErrWorkerFull || w.Stats() != before {
			t.Fatalf("disabled class after retry, adaptive=%v err=%v before=%+v after=%+v", adaptive, err, before, w.Stats())
		}
		h, p, err := w.Alloc(128)
		if err != nil || len(p) != 128 || cap(p) != 128 {
			t.Fatal(h, len(p), err)
		}
		if err := w.Free(h); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
