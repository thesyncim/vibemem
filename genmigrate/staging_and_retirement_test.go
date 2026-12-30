package genmigrate

import (
	"errors"
	"testing"
)

func TestStagingChainRoundTripAndZeroAlloc(t *testing.T) {
	cfg := testConfig()
	extents := []StagingExtent{
		{Offset: 64 << 10, Length: 64 << 10, FirstLogicalID: 100, LogicalIDCount: 16, DataBytes: 12 << 10},
		{Offset: 128 << 10, Length: 32 << 10, FirstLogicalID: 116, LogicalIDCount: 8, DataBytes: 8 << 10},
	}
	dst := make([]byte, testPageSize)
	page, err := EncodeStagingChainPage(
		dst, testStoreID, testMigrationID, 4, 100, 1, PageRef{}, 2, 96<<10, 28<<10, extents, cfg,
	)
	if err != nil {
		t.Fatal(err)
	}
	expected := PageRef{Offset: 64 << 10, LogicalID: 100, Generation: 4, Length: testPageSize, Kind: testKindChain}
	view, err := OpenStagingChainPage(page, expected, testStoreID, testMigrationID, 4, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if view.Sequence() != 1 || view.CumulativeExtentCount() != 2 ||
		view.CumulativeAllocatedBytes() != 96<<10 || view.CumulativeUsedBytes() != 28<<10 {
		t.Fatalf("unexpected view metadata: seq=%d ext=%d alloc=%d used=%d",
			view.Sequence(), view.CumulativeExtentCount(), view.CumulativeAllocatedBytes(), view.CumulativeUsedBytes())
	}
	it := view.Iterator()
	for i, want := range extents {
		got, ok := it.Next()
		if !ok || got != want {
			t.Fatalf("extent %d: got=%+v ok=%v want=%+v", i, got, ok, want)
		}
	}
	if _, ok := it.Next(); ok {
		t.Fatal("expected iterator exhaustion")
	}
	// Wrong migration ID fails closed.
	badMig := testMigrationID
	badMig[0] ^= 1
	if _, err := OpenStagingChainPage(page, expected, testStoreID, badMig, 4, cfg); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("wrong migrationID: got %v, want ErrManifestCorrupt", err)
	}
	// Zero-alloc encode and open.
	encAllocs := testing.AllocsPerRun(100, func() {
		if _, err := EncodeStagingChainPage(dst, testStoreID, testMigrationID, 4, 100, 1, PageRef{}, 2, 96<<10, 28<<10, extents, cfg); err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeStagingChainPage allocs = %v, want 0", encAllocs)
	}
	openAllocs := testing.AllocsPerRun(100, func() {
		v, err := OpenStagingChainPage(dst, expected, testStoreID, testMigrationID, 4, cfg)
		if err != nil {
			t.Fatal(err)
		}
		it := v.Iterator()
		for {
			if _, ok := it.Next(); !ok {
				break
			}
		}
	})
	if openAllocs != 0 {
		t.Fatalf("OpenStagingChainPage allocs = %v, want 0", openAllocs)
	}
}

func TestStagingAllocatorAppendAndResolve(t *testing.T) {
	cfg := testConfig()
	file := mustTempFile(t, "staging-alloc-*")
	store, err := OpenManifestStore(file, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Create(testBaseManifest()); err != nil {
		t.Fatal(err)
	}
	fileEnd := uint64(1 << 20)
	nextID := uint64(50)
	dataRes, linked, err := AppendStagingExtent(
		file, store, fileEnd, nextID, testPageSize, 16<<10, 4,
		func(bytes, logicalIDs uint64) (Reservation, uint64, error) {
			r := Reservation{Offset: fileEnd, Length: bytes, FirstLogicalID: nextID, LogicalIDCount: logicalIDs}
			return r, fileEnd + bytes, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if dataRes.Offset != fileEnd+uint64(testPageSize) || dataRes.Length != 16<<10 ||
		linked.StagingExtentCount != 1 || linked.PendingExtentBytes != 0 {
		t.Fatalf("dataRes=%+v linked=%+v", dataRes, linked)
	}
	// Simulate crash after intent write when allocator root DID publish.
	pending := linked
	pending.PendingExtentOffset = linked.TargetFileEnd
	pending.PendingExtentBytes = 12 << 10
	pending.PendingFirstLogicalID = nextID + 5
	pending.PendingLogicalIDCount = 3
	if err := store.Advance(pending); err != nil {
		t.Fatal(err)
	}
	if _, state, err := InspectPendingExtent(pending, pending.PendingExtentOffset, pending.PendingFirstLogicalID, cfg); err != nil || state != PendingIntent {
		t.Fatalf("inspect intent: state=%v err=%v", state, err)
	}
	if _, _, err := InspectPendingExtent(pending, pending.PendingExtentOffset+4096, pending.PendingFirstLogicalID, cfg); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("inspect ambiguous: got %v, want ErrManifestCorrupt", err)
	}
	if err := ResolvePendingExtent(
		file, store, testPageSize,
		pending.PendingExtentOffset+pending.PendingExtentBytes,
		pending.PendingFirstLogicalID+pending.PendingLogicalIDCount,
	); err != nil {
		t.Fatal(err)
	}
	resolved, err := store.Load()
	if err != nil || resolved.PendingExtentBytes != 0 || resolved.StagingExtentCount != 2 {
		t.Fatalf("resolved published: %+v err=%v", resolved, err)
	}
	// Verify AppendStagingRetirements and AppendChainLinks read both extents.
	scratch := make([]byte, testPageSize)
	retired, err := AppendStagingRetirements(nil, file, resolved, scratch, 9, cfg)
	if err != nil || len(retired) != 2 || retired[0].RetiredGeneration != 9 {
		t.Fatalf("retired=%+v err=%v", retired, err)
	}
	links, err := AppendChainLinks(nil, file, resolved, scratch, cfg)
	if err != nil || len(links) != 2 {
		t.Fatalf("links=%+v err=%v", links, err)
	}
	// Simulate crash after intent write when allocator root did NOT publish -> Abandoned.
	pending2 := resolved
	pending2.PendingExtentOffset = resolved.TargetFileEnd
	pending2.PendingExtentBytes = 8 << 10
	pending2.PendingFirstLogicalID = nextID + 8
	pending2.PendingLogicalIDCount = 2
	if err := store.Advance(pending2); err != nil {
		t.Fatal(err)
	}
	if err := ResolvePendingExtent(file, store, testPageSize, pending2.PendingExtentOffset, pending2.PendingFirstLogicalID); err != nil {
		t.Fatal(err)
	}
	abandoned, err := store.Load()
	if err != nil || abandoned.Phase != PhaseAbandoned || abandoned.PendingExtentBytes != 0 {
		t.Fatalf("resolved intent: phase=%v pending=%d err=%v", abandoned.Phase, abandoned.PendingExtentBytes, err)
	}
}

func TestNormalizeAndWriteRetirementListMultiPage(t *testing.T) {
	cfg := testConfig()
	// Overlap fails closed.
	if _, err := NormalizeRetirements([]FreeExtent{
		{Offset: 8192, Length: 8192},
		{Offset: 12288, Length: 4096},
	}, testPageSize); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("overlap: got %v, want ErrManifestCorrupt", err)
	}
	// Adjacent merge & sort.
	norm, err := NormalizeRetirements([]FreeExtent{
		{Offset: 12288, Length: 4096},
		{Offset: 4096, Length: 4096},
		{Offset: 8192, Length: 4096},
		{Offset: 24576, Length: 4096},
	}, testPageSize)
	if err != nil || len(norm) != 2 || norm[0].Length != 12288 || norm[1].Offset != 24576 {
		t.Fatalf("normalized = %+v err=%v", norm, err)
	}
	// Build > 1 page of entries to verify backward chain linking.
	capPerPage := RetirementListCapacity(testPageSize, cfg)
	if capPerPage <= 0 {
		t.Fatalf("unexpected capacity %d", capPerPage)
	}
	totalEntries := capPerPage + 5
	many := make([]FreeExtent, totalEntries)
	for i := range many {
		many[i] = FreeExtent{Offset: uint64(i+1) * 8192, Length: 4096}
	}
	sink := newMemBuildSink(testStoreID, 4, 4<<20, 500, int(testPageSize))
	head, err := WriteRetirementList(sink, testMigrationID, testPageSize, 4<<20, many, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if head.Pages != 2 || head.Entries != uint64(totalEntries) {
		t.Fatalf("head = %+v", head)
	}
	file := mustTempFile(t, "retire-list-*")
	for off, page := range sink.pages {
		if _, err := file.WriteAt(page, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
	m := testBaseManifest()
	m.Phase = PhaseReady
	m.TargetPrimaryRoot = testPrimaryRoot(4)
	m.RetirementList = head
	m.RetirementCursor = RetirementCursor{Page: head.Tail}

	scratch := make([]byte, testPageSize)
	var visited []FreeExtent
	if err := VisitRetirementList(file, m, m.RetirementCursor, scratch, cfg, func(e FreeExtent) error {
		visited = append(visited, e)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(visited) != totalEntries {
		t.Fatalf("visited %d entries, want %d", len(visited), totalEntries)
	}
	// Batch reading drains every entry across the page boundary.
	cursor := m.RetirementCursor
	var batched []FreeExtent
	for cursor.Page != (PageRef{}) {
		batched, cursor, err = AppendRetirementBatch(batched, file, m, cursor, 7, scratch, cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(batched) != totalEntries {
		t.Fatalf("batched %d entries, want %d", len(batched), totalEntries)
	}
}

func TestSourceCatalogExtent(t *testing.T) {
	segCount := func(total, pageSize uint32) uint16 {
		if total == 0 || pageSize == 0 {
			return 0
		}
		return uint16((uint64(total) + uint64(pageSize) - 1) / uint64(pageSize))
	}
	m := testBaseManifest()
	ext, ok, err := SourceCatalogExtent(m, 4096, segCount)
	if err != nil || !ok || ext.Offset != m.SourceCatalogHead.Offset || ext.Length != 4096 {
		t.Fatalf("ext=%+v ok=%v err=%v", ext, ok, err)
	}
	m.SourceCatalogHead, m.SourceCatalogBytes = PageRef{}, 0
	if _, ok, err := SourceCatalogExtent(m, 4096, segCount); err != nil || ok {
		t.Fatalf("absent catalog: ok=%v err=%v", ok, err)
	}
	m.SourceCatalogBytes = 10
	if _, _, err := SourceCatalogExtent(m, 4096, segCount); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("mismatched catalog shape: got %v, want ErrInvalidWrite", err)
	}
}
