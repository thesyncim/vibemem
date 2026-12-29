package genlease

import (
	"errors"
	"math"
	"sync"
	"testing"
	"unsafe"
)

// Ensure leaseSlot stays padded to a full 128-byte cache line (x86-64 64 B +
// Apple Silicon 128 B). Kept in tests so production code imports no unsafe.
var _ [128]byte = [unsafe.Sizeof(leaseSlot{})]byte{}

func TestLeasesNilSafety(t *testing.T) {
	var l *Leases
	if _, err := l.Acquire(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Acquire err = %v, want ErrClosed", err)
	}
	if got := l.Minimum(10); got != 11 {
		t.Fatalf("nil Minimum(10) = %d, want 11", got)
	}
	if got := l.Minimum(math.MaxUint64); got != math.MaxUint64 {
		t.Fatalf("nil Minimum(max) = %d, want max", got)
	}
	if l.Pins(1) || l.AnyActive() || l.AnyAtOrAfter(1) {
		t.Fatal("nil Leases reported active state")
	}
	if !l.Closing() {
		t.Fatal("nil Leases Closing() = false, want true")
	}
	l.BeginClose()
	if err := l.Close(); err != nil {
		t.Fatalf("nil Close err = %v", err)
	}
	if st := l.Stats(5); st.Capacity != 0 || st.Active != 0 || st.MinimumGeneration != 6 {
		t.Fatalf("nil Stats = %+v", st)
	}
	var lease *Lease
	lease.Release()
}

func TestLeasesValidationAndLifecycle(t *testing.T) {
	if _, err := New(Options{MaxLeases: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative MaxLeases err = %v, want ErrInvalidArgument", err)
	}
	if _, err := New(Options{MaxLeases: (1 << 20) + 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("oversized MaxLeases err = %v, want ErrInvalidArgument", err)
	}
	l, err := New(Options{MaxLeases: 4})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var held [4]Lease
	for i := range held {
		held[i], err = l.Acquire(uint64(10 + i))
		if err != nil {
			t.Fatalf("Acquire(%d): %v", i, err)
		}
	}
	if _, err := l.Acquire(99); !errors.Is(err, ErrLeaseCapacity) {
		t.Fatalf("full Acquire err = %v, want ErrLeaseCapacity", err)
	}
	if got := l.Minimum(20); got != 10 {
		t.Fatalf("Minimum = %d, want 10", got)
	}
	if !l.Pins(12) || l.Pins(99) {
		t.Fatal("Pins mismatch")
	}
	if !l.AnyActive() || !l.AnyAtOrAfter(13) || l.AnyAtOrAfter(14) {
		t.Fatal("AnyActive / AnyAtOrAfter mismatch")
	}
	st := l.Stats(20)
	if st.Capacity != 4 || st.Active != 4 || st.MinimumGeneration != 10 {
		t.Fatalf("Stats = %+v", st)
	}

	// BeginClose blocks new acquisitions while retaining existing leases.
	l.BeginClose()
	if !l.Closing() {
		t.Fatal("Closing() = false after BeginClose")
	}
	if _, err := l.Acquire(100); !errors.Is(err, ErrClosed) {
		t.Fatalf("closing Acquire err = %v, want ErrClosed", err)
	}
	if err := l.Close(); !errors.Is(err, ErrLeasesActive) {
		t.Fatalf("active Close err = %v, want ErrLeasesActive", err)
	}

	// Double release is idempotent.
	held[0].Release()
	held[0].Release()
	for i := 1; i < len(held); i++ {
		held[i].Release()
	}
	if err := l.Close(); err != nil {
		t.Fatalf("quiescent Close: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("idempotent Close: %v", err)
	}
}

func TestLeasesLazyBlockGrowth(t *testing.T) {
	l, err := New(Options{MaxLeases: 96})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := l.allocBlocks.Load(); got != 1 {
		t.Fatalf("initial allocBlocks = %d, want 1", got)
	}
	held := make([]Lease, 0, 70)
	for i := 0; i < 70; i++ {
		lease, err := l.Acquire(uint64(i + 1))
		if err != nil {
			t.Fatalf("Acquire(%d): %v", i, err)
		}
		held = append(held, lease)
	}
	if got := l.allocBlocks.Load(); got < 3 {
		t.Fatalf("allocBlocks after 70 leases = %d, want >= 3", got)
	}
	if st := l.Stats(100); st.Active != 70 || st.MinimumGeneration != 1 {
		t.Fatalf("Stats = %+v", st)
	}
	for i := range held {
		held[i].Release()
	}
	if st := l.Stats(100); st.Active != 0 || st.MinimumGeneration != 101 {
		t.Fatalf("after release Stats = %+v", st)
	}
}

func TestLeasesReservedSlotFloorZero(t *testing.T) {
	l, err := New(Options{MaxLeases: 8})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	slot := l.slotAt(0)
	l.includeSlot(0)
	slot.token.Store(leaseReserved)
	if got := l.Minimum(50); got != 0 {
		t.Fatalf("Minimum with reserved slot = %d, want 0", got)
	}
	if !l.Pins(50) || !l.AnyAtOrAfter(50) || !l.AnyActive() {
		t.Fatal("reserved slot must conservatively pin reclamation")
	}
	slot.token.Store(0)
}

func TestLeasesConcurrentRace(t *testing.T) {
	l, err := New(Options{MaxLeases: 64})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				gen := uint64(id*1000 + i + 1)
				lease, err := l.Acquire(gen)
				if err != nil {
					t.Errorf("Acquire(%d): %v", gen, err)
					return
				}
				if l.Minimum(gen) > gen {
					t.Errorf("Minimum > active gen %d", gen)
					lease.Release()
					return
				}
				lease.Release()
			}
		}(g)
	}
	wg.Add(1)
	done := make(chan struct{})
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				_ = l.Stats(10000)
				_ = l.Pins(500)
				_ = l.AnyAtOrAfter(100)
			}
		}
	}()
	// Wait for readers then stop scanner.
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for i := 0; i < 200; i++ {
			lease, err := l.Acquire(42)
			if err == nil {
				lease.Release()
			}
		}
	}()
	readers.Wait()
	close(done)
	wg.Wait()
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestDirtySetMarkObserveDrainAndBackpressure(t *testing.T) {
	if _, err := NewDirtySet(0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("cap 0 err = %v", err)
	}
	if _, err := NewDirtySet(3); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("non-pow2 err = %v", err)
	}
	ds, err := NewDirtySet(4)
	if err != nil {
		t.Fatalf("NewDirtySet: %v", err)
	}
	if err := ds.Mark(math.MaxUint64, 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("max uint64 id err = %v", err)
	}
	if err := ds.Mark(10, 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("gen 0 err = %v", err)
	}
	for _, id := range []uint64{0, 1, 2, 3, 2, 0} {
		if err := ds.Mark(id, 5); err != nil {
			t.Fatalf("Mark(%d): %v", id, err)
		}
	}
	if err := ds.Mark(4, 6); !errors.Is(err, ErrDirtySetFull) {
		t.Fatalf("full Mark err = %v, want ErrDirtySetFull", err)
	}
	ids, gen, topo := ds.Drain(make([]uint64, 0, ds.Capacity()))
	if len(ids) != 4 || gen != 5 || topo {
		t.Fatalf("Drain = (len=%d, gen=%d, topo=%v)", len(ids), gen, topo)
	}

	// Zero-mutation Observe marks topology conservatively.
	if err := ds.Observe(7, func([]byte) (uint64, bool) { return 0, true }, func(func([]byte) error) error { return nil }); err != nil {
		t.Fatalf("empty Observe: %v", err)
	}
	ids, gen, topo = ds.Drain(nil)
	if len(ids) != 0 || gen != 7 || !topo {
		t.Fatalf("empty Observe Drain = (len=%d, gen=%d, topo=%v)", len(ids), gen, topo)
	}

	// Unroutable key returns ErrInvalidArgument.
	err = ds.Observe(8,
		func([]byte) (uint64, bool) { return 0, false },
		func(onKey func([]byte) error) error { return onKey([]byte("missing")) },
	)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("unroutable Observe err = %v, want ErrInvalidArgument", err)
	}
}

func TestDirtySetReconcileAndStarvation(t *testing.T) {
	ds, err := NewDirtySet(8)
	if err != nil {
		t.Fatalf("NewDirtySet: %v", err)
	}
	if err := ds.Mark(1, 3); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if err := ds.MarkTopology(4); err != nil {
		t.Fatalf("MarkTopology: %v", err)
	}
	var seen []uint64
	revalidated := 0
	stats, err := ds.Reconcile(4, make([]uint64, 0, ds.Capacity()),
		func(id uint64) error {
			seen = append(seen, id)
			if id == 1 {
				return ds.Mark(2, 5)
			}
			return nil
		},
		func() error {
			revalidated++
			return nil
		},
	)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.Rounds != 2 || stats.Recopied != 2 || stats.TopologyRevalidations != 1 || stats.ObservedGeneration != 5 {
		t.Fatalf("Reconcile stats = %+v, seen = %v", stats, seen)
	}

	// Starvation preserves remaining dirty IDs and topology flag.
	if err := ds.Mark(7, 10); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if err := ds.MarkTopology(10); err != nil {
		t.Fatalf("MarkTopology: %v", err)
	}
	_, err = ds.Reconcile(1, make([]uint64, 0, ds.Capacity()),
		func(id uint64) error { return ds.Mark(id+1, 11) },
		func() error { return ds.MarkTopology(11) },
	)
	if !errors.Is(err, ErrReconcileStarved) {
		t.Fatalf("starved Reconcile err = %v, want ErrReconcileStarved", err)
	}
	ids, gen, topo := ds.Drain(nil)
	if len(ids) != 1 || ids[0] != 8 || gen != 11 || !topo {
		t.Fatalf("preserved work = (ids=%v, gen=%d, topo=%v)", ids, gen, topo)
	}
}
