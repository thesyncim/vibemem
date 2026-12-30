package genmigrate

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func TestManifestCanonicalAndCrashRejecting(t *testing.T) {
	cfg := testConfig()
	m := testBaseManifest()
	m.Phase = PhaseCatchingUp
	m.CapturedSequence = 99
	m.AppliedSequence = 87
	m.TargetFileEnd = 512 << 10
	m.Cursor = []byte("row-0000042")

	first, err := EncodeManifest(make([]byte, ManifestBytes), m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenManifest(first, cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := EncodeManifest(make([]byte, ManifestBytes), opened, cfg)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatalf("canonical re-encode: err=%v equal=%v", err, bytes.Equal(first, second))
	}
	for _, cut := range []int{0, 1, ManifestHeaderBytes, len(first) - 1} {
		if _, err := OpenManifest(first[:cut], cfg); !errors.Is(err, ErrManifestCorrupt) {
			t.Fatalf("cut %d: got %v, want ErrManifestCorrupt", cut, err)
		}
	}
	corrupt := bytes.Clone(first)
	corrupt[ManifestHeaderBytes] ^= 1
	if _, err := OpenManifest(corrupt, cfg); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("flipped cursor byte: got %v, want ErrManifestCorrupt", err)
	}
	// Reserved bytes must be zero even with a valid checksum.
	reserved := bytes.Clone(first)
	reserved[96] = 1
	cfg.sealTrailer(reserved, ManifestTrailerAt)
	if _, err := OpenManifest(reserved, cfg); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("non-zero reserved bytes: got %v, want ErrManifestCorrupt", err)
	}
	// Wrong format version must fail closed.
	wrongVer := cfg
	wrongVer.FormatVersion = 99
	if _, err := OpenManifest(first, wrongVer); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("wrong version: got %v, want ErrManifestCorrupt", err)
	}
}

func TestManifestPrimaryLeafRootValidation(t *testing.T) {
	cfg := testConfig()
	m := testBaseManifest()
	m.SourcePrimaryRoot = PageRef{
		Offset:     64 << 10,
		LogicalID:  cfg.PrimaryLeafLogicalIDBase,
		Generation: 3,
		Length:     cfg.PrimaryLeafMaxBytes,
		Kind:       cfg.Kinds.PrimaryLeaf,
	}
	buf := make([]byte, ManifestBytes)
	encoded, err := EncodeManifest(buf, m, cfg)
	if err != nil {
		t.Fatalf("leaf primary root rejected: %v", err)
	}
	if _, err := OpenManifest(encoded, cfg); err != nil {
		t.Fatalf("open leaf primary root: %v", err)
	}
	m.SourcePrimaryRoot.LogicalID++
	if _, err := EncodeManifest(buf, m, cfg); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("bad leaf logical id: got %v, want ErrInvalidWrite", err)
	}
}

func TestManifestEncodeOpenZeroAlloc(t *testing.T) {
	cfg := testConfig()
	m := testBaseManifest()
	m.Cursor = []byte("bench-key-0001")
	dst := make([]byte, ManifestBytes)

	encAllocs := testing.AllocsPerRun(100, func() {
		if _, err := EncodeManifest(dst, m, cfg); err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeManifest allocs = %v, want 0", encAllocs)
	}

	openAllocs := testing.AllocsPerRun(100, func() {
		if _, err := OpenManifest(dst, cfg); err != nil {
			t.Fatal(err)
		}
	})
	if openAllocs != 0 {
		t.Fatalf("OpenManifest allocs = %v, want 0", openAllocs)
	}
}

func TestPageRefRoundTrip(t *testing.T) {
	want := PageRef{
		Offset:     0x1234567890abcdef,
		LogicalID:  42,
		Generation: 77,
		Length:     8192,
		Kind:       testKindChain,
	}
	var buf [PageRefEncodedBytes]byte
	buf[29], buf[30], buf[31] = 0xff, 0xaa, 0x55
	EncodePageRef(buf[:], want)
	if !allZero(buf[29:32]) {
		t.Fatalf("reserved bytes not cleared: %v", buf[29:32])
	}
	if got := DecodePageRef(buf[:]); got != want {
		t.Fatalf("DecodePageRef = %+v, want %+v", got, want)
	}
}

func TestValidateAdvanceMonotonicAndAbandon(t *testing.T) {
	cfg := testConfig()
	prev := testBaseManifest()
	prev.ManifestSequence = 1

	next := prev
	next.ManifestSequence = 2
	next.Cursor = []byte("b")
	if err := ValidateAdvance(prev, next, cfg); err != nil {
		t.Fatalf("valid advance failed: %v", err)
	}
	// Cursor rollback during Copying.
	badCursor := next
	badCursor.Cursor = []byte("0")
	if err := ValidateAdvance(prev, badCursor, cfg); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("cursor rollback: got %v, want ErrInvalidWrite", err)
	}
	// StoreID substitution.
	badStore := next
	badStore.StoreID[0] ^= 1
	if err := ValidateAdvance(prev, badStore, cfg); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("store substitution: got %v, want ErrInvalidWrite", err)
	}
	// Ready requires target root and caught-up sequence.
	badReady := next
	badReady.Phase = PhaseReady
	if err := ValidateAdvance(prev, badReady, cfg); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("ready without target: got %v, want ErrInvalidWrite", err)
	}
	// Abandon may drop pending extent without increasing staging extent count.
	withPending := prev
	withPending.PendingExtentOffset = 2 << 20
	withPending.PendingExtentBytes = 8192
	withPending.PendingFirstLogicalID = 100
	withPending.PendingLogicalIDCount = 2
	abandoned := withPending
	abandoned.ManifestSequence = 2
	abandoned.Phase = PhaseAbandoned
	abandoned.clearPendingExtent()
	if err := ValidateAdvance(withPending, abandoned, cfg); err != nil {
		t.Fatalf("abandon pending extent failed: %v", err)
	}
}

func TestManifestStoreFallbackDivergenceAndGap(t *testing.T) {
	cfg := testConfig()
	file := mustTempFile(t, "manifest-store-*")
	store, err := OpenManifestStore(file, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenManifestStore(file, 1, cfg); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("unaligned offset: got %v, want ErrInvalidWrite", err)
	}
	m := testBaseManifest()
	if err := store.Create(m); err != nil {
		t.Fatal(err)
	}
	first, err := store.Load()
	if err != nil || first.ManifestSequence != 1 {
		t.Fatalf("first = %+v err=%v", first, err)
	}
	next := first
	next.Cursor = []byte("b")
	next.TargetFileEnd = 4096
	if err := store.Advance(next); err != nil {
		t.Fatal(err)
	}
	latest, err := store.Load()
	if err != nil || latest.ManifestSequence != 2 || string(latest.Cursor) != "b" {
		t.Fatalf("latest = %+v err=%v", latest, err)
	}
	// Tear slot 0 (sequence 2) and ensure fallback to slot 1 (sequence 1).
	if _, err := file.WriteAt([]byte{0xff}, 0); err != nil {
		t.Fatal(err)
	}
	fallback, err := store.Load()
	if err != nil || fallback.ManifestSequence != 1 || string(fallback.Cursor) != "a" {
		t.Fatalf("fallback = %+v err=%v", fallback, err)
	}
	// Write divergent sequence 1 into slot 0.
	divergent := fallback
	divergent.Cursor = []byte("divergent")
	img, err := EncodeManifest(make([]byte, ManifestBytes), divergent, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(img, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("divergent equal seq: got %v, want ErrManifestCorrupt", err)
	}
	// Write sequence gap (seq 5 alongside seq 1).
	gap := fallback
	gap.ManifestSequence = 5
	img, err = EncodeManifest(make([]byte, ManifestBytes), gap, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(img, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("sequence gap: got %v, want ErrManifestCorrupt", err)
	}
	// Empty file returns ErrManifestNotFound.
	if err := file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); !errors.Is(err, ErrManifestNotFound) {
		t.Fatalf("empty load: got %v, want ErrManifestNotFound", err)
	}
}

func TestManifestFaultModes(t *testing.T) {
	cfg := testConfig()
	for _, tc := range []struct {
		name         string
		mode         ManifestFaultMode
		wantLoadSeq  uint64
		wantLoadErr  error
		wantSlotHalf bool
	}{
		{name: "lost", mode: ManifestFaultLost, wantLoadSeq: 1},
		{name: "torn", mode: ManifestFaultTorn, wantLoadSeq: 1, wantSlotHalf: true},
		{name: "landed", mode: ManifestFaultLanded, wantLoadSeq: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := mustTempFile(t, "manifest-fault-*")
			t.Cleanup(func() { ProgramManifestFault(ManifestFaultPlan{}) })
			store, err := OpenManifestStore(file, 0, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Create(testBaseManifest()); err != nil {
				t.Fatal(err)
			}
			first, err := store.Load()
			if err != nil {
				t.Fatal(err)
			}
			ProgramManifestFault(ManifestFaultPlan{File: file, Write: 0, Mode: tc.mode})
			next := first
			next.Cursor = []byte("z")
			if err := store.Advance(next); !errors.Is(err, ErrFaultInjected) {
				t.Fatalf("advance err = %v, want ErrFaultInjected", err)
			}
			writes, fired := ManifestFaultState()
			if writes != 1 || !fired {
				t.Fatalf("fault state = (%d, %v), want (1, true)", writes, fired)
			}
			loaded, err := store.Load()
			if tc.wantLoadErr != nil {
				if !errors.Is(err, tc.wantLoadErr) {
					t.Fatalf("load err = %v, want %v", err, tc.wantLoadErr)
				}
				return
			}
			if err != nil || loaded.ManifestSequence != tc.wantLoadSeq {
				t.Fatalf("loaded seq=%d err=%v, want seq=%d", loaded.ManifestSequence, err, tc.wantLoadSeq)
			}
			if tc.wantSlotHalf {
				buf := make([]byte, ManifestBytes)
				if _, err := file.ReadAt(buf, 0); err != nil && !errors.Is(err, os.ErrClosed) {
					t.Fatal(err)
				}
				if allZero(buf[:ManifestBytes/2]) {
					t.Fatal("expected torn first half to be non-zero")
				}
			}
		})
	}
}

func TestManifestStoreRetirementIntentLifecycle(t *testing.T) {
	cfg := testConfig()
	file := mustTempFile(t, "manifest-intent-*")
	sink := newMemBuildSink(testStoreID, 4, 2<<20, 200, int(testPageSize))
	extents := []FreeExtent{
		{Offset: 4096, Length: 4096},
		{Offset: 16384, Length: 8192},
	}
	head, err := WriteRetirementList(sink, testMigrationID, testPageSize, 2<<20, extents, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for off, page := range sink.pages {
		if _, err := file.WriteAt(page, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
	store, err := OpenManifestStore(file, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	m := testBaseManifest()
	m.Phase = PhasePublished
	m.TargetPrimaryRoot = testPrimaryRoot(4)
	m.RetirementList = head
	m.RetirementCursor = RetirementCursor{Page: head.Tail}
	if err := store.Create(m); err != nil {
		t.Fatal(err)
	}
	// Resolve with no intent is a no-op.
	scratch := make([]byte, testPageSize)
	if err := store.ResolveRetirementIntent(4, scratch, func(FreeExtent) bool { return false }); err != nil {
		t.Fatal(err)
	}
	// Record intent covering both entries, then adopt directly.
	if err := store.RecordRetirementIntent(5, RetirementCursor{}, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.AdoptRetirementIntent(); err != nil {
		t.Fatal(err)
	}
	done, err := store.Load()
	if err != nil || !done.RetirementDone() || done.RetirementOrdinal != 2 {
		t.Fatalf("after adopt: done=%v ordinal=%d err=%v", done.RetirementDone(), done.RetirementOrdinal, err)
	}
	// Test ResolveRetirementIntent: landed vs unlanded vs inconsistent.
	file2 := mustTempFile(t, "manifest-resolve-*")
	for off, page := range sink.pages {
		if _, err := file2.WriteAt(page, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
	store2, err := OpenManifestStore(file2, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store2.Create(m); err != nil {
		t.Fatal(err)
	}
	if err := store2.RecordRetirementIntent(6, RetirementCursor{}, 2); err != nil {
		t.Fatal(err)
	}
	// Inconsistent: older root holding one extent.
	if err := store2.ResolveRetirementIntent(5, scratch, func(e FreeExtent) bool { return e.Offset == 4096 }); !errors.Is(err, ErrManifestCorrupt) {
		t.Fatalf("inconsistent resolve: got %v, want ErrManifestCorrupt", err)
	}
	// Unlanded: older root holding none -> discards intent, ordinal stays 0.
	if err := store2.ResolveRetirementIntent(5, scratch, func(FreeExtent) bool { return false }); err != nil {
		t.Fatal(err)
	}
	afterDiscard, err := store2.Load()
	if err != nil || afterDiscard.RetirementIntentGeneration != 0 || afterDiscard.RetirementOrdinal != 0 {
		t.Fatalf("after discard: %+v err=%v", afterDiscard, err)
	}
	// Landed: newer root holding all -> adopts intent.
	if err := store2.RecordRetirementIntent(7, RetirementCursor{}, 2); err != nil {
		t.Fatal(err)
	}
	if err := store2.ResolveRetirementIntent(7, scratch, func(FreeExtent) bool { return true }); err != nil {
		t.Fatal(err)
	}
	afterAdopt, err := store2.Load()
	if err != nil || !afterAdopt.RetirementDone() || afterAdopt.RetirementIntentGeneration != 0 {
		t.Fatalf("after resolve adopt: %+v err=%v", afterAdopt, err)
	}
}
