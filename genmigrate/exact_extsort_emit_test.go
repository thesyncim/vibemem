package genmigrate

import (
	"errors"
	"fmt"
	"testing"
)

func TestExactExtsortBuildMergeAndStream(t *testing.T) {
	cfg := testExactRunConfig()
	sink := newMemBuildSink(testStoreID, 4, 64<<10, 100, int(testPageSize))

	var streamed []ExactRunRegion
	builder, err := NewStreamingExactRunBuilder(cfg, sink, testPageSize, 4, 1024, func(r ExactRunRegion) error {
		streamed = append(streamed, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	inputs := []ExactRunRecord{
		{IndexID: 2, Key: []byte("k2"), TileID: 0, Mask: 0x3},
		{IndexID: 1, Key: []byte("b"), TileID: 2, Mask: 0x5},
		{IndexID: 1, Key: []byte("a"), TileID: 1, Mask: 0x1},
		{IndexID: 1, Key: []byte("a"), TileID: 0, Mask: 0x2},
		{IndexID: 1, Key: []byte("c"), TileID: 0, Mask: 0x1},
		{IndexID: 1, Key: []byte("a"), TileID: 5, Mask: 0x4},
		{IndexID: 2, Key: []byte("k1"), TileID: 0, Mask: 0x1},
	}
	for _, r := range inputs {
		if err := builder.Add(r.IndexID, r.Key, r.TileID, r.Mask); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := builder.Finish(); err != nil {
		t.Fatal(err)
	}
	if len(streamed) < 2 {
		t.Fatalf("expected >=2 streamed runs, got %d", len(streamed))
	}
	runSet, err := NewExactRunSet(cfg, sink, sink.read, testPageSize)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range streamed {
		if err := runSet.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	merged, err := runSet.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if merged.Runs != 1 {
		t.Fatalf("merged.Runs = %d, want 1", merged.Runs)
	}
	var got []string
	if err := StreamExactRun(cfg, sink.read, merged, testStoreID, 4, func(r ExactRunRecord) error {
		got = append(got, fmt.Sprintf("%d:%s:%d", r.IndexID, r.Key, r.TileID))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := []string{"1:a:0", "1:a:1", "1:a:5", "1:b:2", "1:c:0", "2:k1:0", "2:k2:0"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d: got %s, want %s", i, got[i], want[i])
		}
	}
}

func TestStreamExactLeavesNormalAndGiant(t *testing.T) {
	cfg := testExactRunConfig()
	sink := newMemBuildSink(testStoreID, 4, 64<<10, 100, int(testPageSize))

	builder, err := NewExactRunBuilder(cfg, sink, testPageSize, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	// Term "giant" spans two stripes (stripe 0: tiles 0..1, stripe 1: tiles 4..6).
	for _, tile := range []uint32{0, 1, 4, 5, 6} {
		if err := builder.Add(1, []byte("giant"), tile, 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.Add(1, []byte("normal"), 0, 0x3); err != nil {
		t.Fatal(err)
	}
	if err := builder.Add(2, []byte("other"), 0, 0x1); err != nil {
		t.Fatal(err)
	}
	region, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}

	var pieces int
	var leaves int
	var seenKeys []string
	spec := ExactLeafSpec{
		HeaderBytes:     16,
		DescriptorBytes: 8,
		StripeTiles:     4,
		Budget:          128,
		ValidateKey:     cfg.ValidateKey,
		IsRunCut:        func([]byte) bool { return false },
		EstimateTermBytes: func(keyLen, postings int) int {
			return keyLen + postings*20
		},
		EstimateLeafBytes: func(termCount, termBytes int) int {
			return 16 + termCount*8 + termBytes
		},
		IsGiant:  func(termBytes, budget int) bool { return termBytes > 40 },
		StripeOf: func(tileID uint32) uint32 { return tileID / 4 },
		CutGiant: func(indexID uint32, term ExactLeafTerm, _ int, emit ExactLeafEmitter) error {
			return emit(indexID, []ExactLeafTerm{term}, true)
		},
		Live: func(uint32) (uint64, bool) { return 0xff, true },
		Emit: func(indexID uint32, leaf []ExactLeafTerm, piece bool) error {
			if piece {
				pieces++
			} else {
				leaves++
			}
			for _, term := range leaf {
				seenKeys = append(seenKeys, fmt.Sprintf("%d:%s:%d:%v", indexID, term.Key, len(term.Postings), piece))
			}
			return nil
		},
	}
	if err := StreamExactLeaves(cfg, sink.read, region, testStoreID, 4, spec); err != nil {
		t.Fatal(err)
	}
	if pieces != 2 || leaves != 2 {
		t.Fatalf("pieces=%d leaves=%d seen=%v", pieces, leaves, seenKeys)
	}
	// Dead bit in mask fails closed with ErrExactIndexCorrupt.
	spec.Live = func(uint32) (uint64, bool) { return 0x1, true }
	if err := StreamExactLeaves(cfg, sink.read, region, testStoreID, 4, spec); !errors.Is(err, ErrExactIndexCorrupt) {
		t.Fatalf("dead mask bit: got %v, want ErrExactIndexCorrupt", err)
	}
}

func TestStreamExactLeavesGiantMultiStripeTransitionClipsCap(t *testing.T) {
	cfg := testExactRunConfig()
	sink := newMemBuildSink(testStoreID, 4, 64<<10, 100, int(testPageSize))

	builder, err := NewExactRunBuilder(cfg, sink, testPageSize, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	// Three stripes: 0 (tiles 0,1), 1 (tiles 4,5), 2 (tile 8).
	// IsGiant triggers only on the 5th posting (stripe 2).
	for _, tile := range []uint32{0, 1, 4, 5, 8} {
		if err := builder.Add(1, []byte("g"), tile, 1); err != nil {
			t.Fatal(err)
		}
	}
	region, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}

	var gotStripes [][]uint32
	spec := ExactLeafSpec{
		HeaderBytes:       16,
		DescriptorBytes:   8,
		StripeTiles:       4,
		Budget:            256,
		ValidateKey:       cfg.ValidateKey,
		IsRunCut:          func([]byte) bool { return false },
		EstimateTermBytes: func(keyLen, postings int) int { return keyLen + postings*20 },
		EstimateLeafBytes: func(termCount, termBytes int) int { return 16 + termCount*8 + termBytes },
		IsGiant:           func(termBytes, _ int) bool { return termBytes >= 1+5*20 },
		StripeOf:          func(tileID uint32) uint32 { return tileID / 4 },
		CutGiant: func(indexID uint32, term ExactLeafTerm, _ int, emit ExactLeafEmitter) error {
			if cap(term.Postings) != len(term.Postings) {
				t.Fatalf("stripe postings cap=%d len=%d, want clipped cap==len", cap(term.Postings), len(term.Postings))
			}
			var tiles []uint32
			stripe := term.Postings[0].TileID / 4
			for _, p := range term.Postings {
				if p.TileID/4 != stripe {
					t.Fatalf("mixed stripes in CutGiant call: got tile %d in stripe %d", p.TileID, stripe)
				}
				tiles = append(tiles, p.TileID)
			}
			gotStripes = append(gotStripes, tiles)
			// Appending into the clipped slice must not clobber subsequent stripes or prefix.
			_ = append(term.Postings, ExactLeafPosting{TileID: 999})
			return emit(indexID, []ExactLeafTerm{term}, true)
		},
		Live: func(uint32) (uint64, bool) { return 0xff, true },
		Emit: func(uint32, []ExactLeafTerm, bool) error { return nil },
	}
	if err := StreamExactLeaves(cfg, sink.read, region, testStoreID, 4, spec); err != nil {
		t.Fatal(err)
	}
	want := [][]uint32{{0, 1}, {4, 5}, {8}}
	if fmt.Sprint(gotStripes) != fmt.Sprint(want) {
		t.Fatalf("stripes = %v, want %v", gotStripes, want)
	}
}
