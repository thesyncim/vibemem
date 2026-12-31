package genmigrate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
)

func TestChainedSinkStreamsAndCoalescesUnreachable(t *testing.T) {
	cfg := testConfig()
	file := mustTempFile(t, "chained-sink-*")
	nextOff := uint64(64 << 10)
	nextID := uint64(10)
	grows := 0
	grow := func(minBytes, minIDs uint64) (Reservation, Manifest, error) {
		grows++
		r := Reservation{Offset: nextOff, Length: minBytes, FirstLogicalID: nextID, LogicalIDCount: minIDs}
		nextOff += minBytes
		nextID += minIDs
		return r, Manifest{TargetFileEnd: nextOff}, nil
	}
	sink, err := NewChainedSink(file, testStoreID, 4, testPageSize, 16<<10, 4, make([]byte, 16<<10), grow, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Allocate two ExactRun pages (tracked unreachable) and one PrimaryCatalog page.
	for i := 0; i < 3; i++ {
		kind := testKindExRun
		if i == 2 {
			kind = testKindPrimCat
		}
		p, err := sink.AllocatePage(kind, testPageSize, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cfg.initPage(p.Bytes(), PageHeader{
			StoreID: testStoreID, Generation: 4, LogicalID: p.Ref().LogicalID,
			PageSize: testPageSize, PayloadLength: 16, Kind: kind,
		}); err != nil {
			t.Fatal(err)
		}
		if err := cfg.sealInitialized(p.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := p.Stage(); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Sync(); err != nil {
		t.Fatal(err)
	}
	if grows != 1 {
		t.Fatalf("grows = %d, want 1", grows)
	}
	// First 2 pages were ExactRun (coalesced into 8 KiB); 4th page was Padding (4 KiB).
	unreach := sink.UnreachableExtents()
	if len(unreach) != 2 || unreach[0].Length != 8192 || unreach[1].Length != 4096 {
		t.Fatalf("unreachable = %+v", unreach)
	}
	// Trigger a second extent by requesting a page larger than remaining bytes (0).
	p, err := sink.AllocatePage(testKindExRun, testPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.initPage(p.Bytes(), PageHeader{
		StoreID: testStoreID, Generation: 4, LogicalID: p.Ref().LogicalID,
		PageSize: testPageSize, PayloadLength: 0, Kind: testKindExRun,
	}); err != nil {
		t.Fatal(err)
	}
	if err := cfg.sealInitialized(p.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := p.Stage(); err != nil {
		t.Fatal(err)
	}
	if grows != 2 {
		t.Fatalf("grows after second extent = %d, want 2", grows)
	}
}

func TestChainedSinkNilAllocatePage(t *testing.T) {
	var s *ChainedSink
	if _, err := s.AllocatePage(testKindExRun, testPageSize, 0); !errors.Is(err, ErrBatchState) {
		t.Fatalf("nil AllocatePage = %v, want ErrBatchState", err)
	}
}

func TestStageCatalogContiguousAndRejectedNonContiguous(t *testing.T) {
	cfg := testConfig()
	payload := bytes.Repeat([]byte("cat"), 50)
	digest := [32]byte{1, 2, 3}
	spec := CatalogSpec{
		CanonicalSize: len(payload),
		Digest:        digest,
		SegmentCount:  func(pageSize uint32) (int, bool) { return 3, true },
		EncodeSegment: func(dst []byte, hdr CatalogSegmentHeader, bounds CatalogBounds) (int, error) {
			p, err := cfg.initPage(dst, PageHeader{
				StoreID: hdr.StoreID, Generation: hdr.Generation, LogicalID: hdr.LogicalID,
				PageSize: bounds.PageSize, PayloadLength: 32, Kind: cfg.Kinds.CatalogSegment,
			})
			if err != nil {
				return 0, err
			}
			binary.LittleEndian.PutUint16(p[0:2], hdr.Ordinal)
			return len(dst), cfg.sealInitialized(dst)
		},
	}
	sink := newMemBuildSink(testStoreID, 7, 64<<10, 100, int(testPageSize))
	staged, err := StageCatalog(sink, spec, cfg, testPageSize)
	if err != nil {
		t.Fatal(err)
	}
	if staged.Pages != 3 || staged.Bytes != uint32(len(payload)) || staged.Digest != digest {
		t.Fatalf("staged = %+v", staged)
	}
	// Empty catalog returns zero StagedPageCatalog.
	empty, err := StageCatalog(sink, CatalogSpec{CanonicalSize: 0}, cfg, testPageSize)
	if err != nil || empty != (StagedPageCatalog{}) {
		t.Fatalf("empty = %+v err=%v", empty, err)
	}
	// Non-contiguous sink must fail closed.
	badSink := newMemBuildSink(testStoreID, 7, 64<<10, 100, int(testPageSize))
	badSink.nonContig = true
	if _, err := StageCatalog(badSink, spec, cfg, testPageSize); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("non-contiguous sink: got %v, want ErrInvalidWrite", err)
	}
}

func TestDirtySetCoalesceObserveReconcileAndRace(t *testing.T) {
	ds, err := NewDirtySet(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.Mark(7, 10); err != nil {
		t.Fatal(err)
	}
	if err := ds.Mark(7, 11); err != nil {
		t.Fatal(err)
	}
	if err := ds.Mark(9, 12); err != nil {
		t.Fatal(err)
	}
	if err := ds.Mark(11, 13); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("full mark = %v, want ErrQueueFull", err)
	}
	scratch := make([]uint64, 0, ds.Capacity())
	ids, gen, topo := ds.Drain(scratch)
	if len(ids) != 2 || gen != 12 || topo {
		t.Fatalf("drain = (%v, %d, %v)", ids, gen, topo)
	}
	// Zero-alloc Mark + Drain.
	allocs := testing.AllocsPerRun(100, func() {
		if err := ds.Mark(42, 14); err != nil {
			t.Fatal(err)
		}
		scratch, _, _ = ds.Drain(scratch[:0])
	})
	if allocs != 0 {
		t.Fatalf("Mark+Drain allocs = %v, want 0", allocs)
	}
	// ObservePublication with multi-key and empty descriptors.
	obs := ds.ObservePublication(
		func(desc []byte, onKey func([]byte) error) (int, error) {
			if len(desc) == 0 {
				return 0, nil
			}
			n := 0
			for _, part := range bytes.Split(desc, []byte(",")) {
				if err := onKey(part); err != nil {
					return n, err
				}
				n++
			}
			return n, nil
		},
		func(key []byte) (uint64, bool) {
			if len(key) == 0 {
				return 0, false
			}
			return uint64(key[0]), true
		},
	)
	if err := obs(20, []byte("alpha,apricot,banana")); err != nil {
		t.Fatal(err)
	}
	ids, gen, topo = ds.Drain(scratch[:0])
	if len(ids) != 2 || gen != 20 || topo {
		t.Fatalf("observed = (%v, %d, %v)", ids, gen, topo)
	}
	if err := obs(21, nil); err != nil {
		t.Fatal(err)
	}
	_, gen, topo = ds.Drain(scratch[:0])
	if gen != 21 || !topo {
		t.Fatalf("empty descriptor should mark topology: gen=%d topo=%v", gen, topo)
	}
	// Reconcile starvation keeps pending work intact.
	ds2, err := NewDirtySet(8)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds2.Mark(1, 5); err != nil {
		t.Fatal(err)
	}
	_, err = ds2.Reconcile(1, make([]uint64, 0, 8), func(uint64) error {
		return ds2.Mark(2, 6)
	}, func() error { return nil })
	if !errors.Is(err, ErrStarved) {
		t.Fatalf("reconcile err = %v, want ErrStarved", err)
	}
	rem, _, _ := ds2.Drain(make([]uint64, 0, 8))
	if len(rem) != 1 || rem[0] != 2 {
		t.Fatalf("remaining after starvation = %v, want [2]", rem)
	}
	// Concurrent observers + reconciler under -race.
	dsRace, err := NewDirtySet(64)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = dsRace.Mark(id+uint64(i%8), uint64(i+1))
			}
		}(uint64(g*10 + 1))
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]uint64, 0, 64)
		for i := 0; i < 200; i++ {
			buf, _, _ = dsRace.Drain(buf[:0])
		}
	}()
	wg.Wait()
}

func TestPublishStagedStateConditional(t *testing.T) {
	current := InstallState{
		StoreID:                 testStoreID,
		Generation:              10,
		NextLogicalID:           100,
		PrimaryRoot:             testPrimaryRoot(10),
		MigrationManifestOffset: 4096,
	}
	target := current
	target.Generation = 11
	target.NextLogicalID = 150
	target.PrimaryRoot = testPrimaryRoot(11)
	target.MigrationInstalledGeneration = 11

	var setCalled bool
	var publishedGen uint64
	emptyDesc := func(desc []byte, _ func([]byte) error) (int, error) {
		if string(desc) == "mut" {
			return 1, nil
		}
		return 0, nil
	}
	req := InstallRequest{
		Active:             true,
		TxStoreID:          testStoreID,
		TxGeneration:       11,
		TxNextLogicalID:    150,
		Current:            current,
		Target:             target,
		LogicalFieldsEqual: true,
		Descriptor:         []byte("topo"),
		ValidateDescriptor: emptyDesc,
		SetDescriptor:      func([]byte) error { setCalled = true; return nil },
		PublishConditional: func(g uint64) error { publishedGen = g; return nil },
	}
	if err := PublishStagedStateConditional(req); err != nil {
		t.Fatalf("valid install failed: %v", err)
	}
	if !setCalled || publishedGen != 10 {
		t.Fatalf("setCalled=%v publishedGen=%d", setCalled, publishedGen)
	}
	// Non-topology descriptor rejected.
	badDesc := req
	badDesc.Descriptor = []byte("mut")
	if err := PublishStagedStateConditional(badDesc); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("non-topo descriptor: got %v, want ErrInvalidWrite", err)
	}
	// Logical field drift rejected.
	badLogical := req
	badLogical.LogicalFieldsEqual = false
	if err := PublishStagedStateConditional(badLogical); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("logical drift: got %v, want ErrInvalidWrite", err)
	}
}
