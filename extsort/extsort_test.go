package extsort

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
)

type memPage struct {
	ref   PageRef
	data  []byte
	store *memSink
}

func (p *memPage) Ref() PageRef  { return p.ref }
func (p *memPage) Bytes() []byte { return p.data }
func (p *memPage) Stage() error  { return nil }

type memSink struct {
	storeID [16]byte
	gen     uint64
	maxPage int
	pages   map[uint64][]byte
	nextOff uint64
	nextID  uint64
}

func newMemSink(storeID [16]byte, gen uint64, maxPage int) *memSink {
	return &memSink{
		storeID: storeID,
		gen:     gen,
		maxPage: maxPage,
		pages:   make(map[uint64][]byte),
		nextID:  1,
	}
}

func (s *memSink) StoreIdentity() [16]byte { return s.storeID }
func (s *memSink) BuildGeneration() uint64 { return s.gen }
func (s *memSink) MaxBuildPageBytes() int  { return s.maxPage }

func (s *memSink) AllocatePage(kind uint16, length uint32, _ uint32) (Page, error) {
	if int(length) > s.maxPage {
		return nil, ErrInvalidWrite
	}
	buf := make([]byte, int(length))
	ref := PageRef{
		Offset:     s.nextOff,
		LogicalID:  s.nextID,
		Generation: s.gen,
		Length:     length,
		Kind:       kind,
	}
	s.nextOff += uint64(length)
	s.nextID++
	s.pages[ref.Offset] = buf
	return &memPage{ref: ref, data: buf, store: s}, nil
}

func (s *memSink) read(ref PageRef, dst []byte) error {
	buf, ok := s.pages[ref.Offset]
	if !ok || len(buf) != int(ref.Length) || len(dst) != len(buf) {
		return ErrCorruptRun
	}
	copy(dst, buf)
	return nil
}

func TestRunBuilderAndMergeRunsCoalesceAndOrder(t *testing.T) {
	codec := DefaultCodec()
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	sink := newMemSink(storeID, 7, 4096)

	builder, err := NewRunBuilder(codec, sink, 512, 4, 512)
	if err != nil {
		t.Fatal(err)
	}
	type item struct {
		idx  uint32
		key  string
		tile uint32
		mask uint64
	}
	inputs := []item{
		{2, "zebra", 3, 0b0001},
		{1, "apple", 1, 0b0010},
		{1, "banana", 2, 0b0100},
		{1, "apple", 1, 0b1000}, // duplicate across flush boundary
		{1, "cherry", 0, 0b0001},
		{2, "zebra", 3, 0b10000},
		{1, "apple", 0, 0b0100},
		{1, "banana", 2, 0b0010},
		{0, "aardvark", 9, 0b1111},
		{1, "date", 5, 0b0011},
		{1, "apple", 1, 0b0001},
		{1, "fig", 1, 0b1010},
		{1, "grape", 2, 0b0101},
		{1, "honeydew", 3, 0b1100},
	}
	want := make(map[string]uint64)
	for _, it := range inputs {
		if err := builder.Add(it.idx, []byte(it.key), it.tile, it.mask); err != nil {
			t.Fatal(err)
		}
		k := fmt.Sprintf("%08x:%s:%08x", it.idx, it.key, it.tile)
		want[k] |= it.mask
	}
	region, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if region.Runs < 2 {
		t.Fatalf("expected multiple runs, got %+v", region)
	}

	merged, err := MergeRuns(codec, sink, sink.read, region, 512, 2)
	if err != nil {
		t.Fatal(err)
	}
	if merged.Runs != 1 {
		t.Fatalf("expected 1 merged run, got %+v", merged)
	}

	got := make(map[string]uint64)
	var prev Record
	var havePrev bool
	if err := ForEachMerged(codec, sink.read, merged, storeID, 7, func(r Record) error {
		if havePrev && CompareRecord(prev, r) >= 0 {
			return fmt.Errorf("out of order: %v >= %v", prev, r)
		}
		prev = Record{IndexID: r.IndexID, Key: slices.Clone(r.Key), TileID: r.TileID, Mask: r.Mask}
		havePrev = true
		k := fmt.Sprintf("%08x:%s:%08x", r.IndexID, r.Key, r.TileID)
		got[k] = r.Mask
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for k, wm := range want {
		if got[k] != wm {
			t.Fatalf("key %s mask = %b, want %b", k, got[k], wm)
		}
	}
}

func TestStreamingRunSetBinaryLadder(t *testing.T) {
	codec := DefaultCodec()
	storeID := [16]byte{0xAA, 0xBB}
	sink := newMemSink(storeID, 3, 4096)

	runSet, err := NewRunSet(codec, sink, sink.read, 512)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := NewStreamingRunBuilder(codec, sink, 512, 3, 512, runSet.Add)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]uint64)
	for i := range 60 {
		key := fmt.Sprintf("k%03d", (i*17)%25)
		mask := uint64(1) << (uint(i) % 60)
		if err := builder.Add(uint32(i%3), []byte(key), uint32(i%5), mask); err != nil {
			t.Fatal(err)
		}
		k := fmt.Sprintf("%08x:%s:%08x", i%3, key, i%5)
		want[k] |= mask
	}
	if r, err := builder.Finish(); err != nil || r != (Region{}) {
		t.Fatalf("streaming finish = (%+v, %v), want zero nil", r, err)
	}
	final, err := runSet.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if final.Runs != 1 {
		t.Fatalf("final runs = %d, want 1", final.Runs)
	}
	count := 0
	if err := ForEachMerged(codec, sink.read, final, storeID, 3, func(r Record) error {
		k := fmt.Sprintf("%08x:%s:%08x", r.IndexID, r.Key, r.TileID)
		if want[k] != r.Mask {
			return fmt.Errorf("mismatch for %s: got %x want %x", k, r.Mask, want[k])
		}
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != len(want) {
		t.Fatalf("count = %d, want %d", count, len(want))
	}
}

func TestOpenRunPageRejectsCorruptionAndStoreMismatch(t *testing.T) {
	codec := DefaultCodec()
	storeID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	dst := make([]byte, 512)
	recs := []Record{
		{IndexID: 1, Key: []byte("alpha"), TileID: 0, Mask: 1},
		{IndexID: 1, Key: []byte("beta"), TileID: 2, Mask: 4},
	}
	if _, err := EncodeRunPage(codec, dst, storeID, 5, 10, 1, 0, true, recs); err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 0, LogicalID: 10, Generation: 5, Length: 512, Kind: codec.PageKind}
	view, err := OpenRunPage(codec, dst, ref, storeID, 5)
	if err != nil {
		t.Fatal(err)
	}
	if view.RunID() != 1 || view.Len() != 2 || !view.Last() || view.PageOrdinal() != 0 {
		t.Fatalf("unexpected view metadata: %+v", view)
	}

	wrongStore := storeID
	wrongStore[15] ^= 0xFF
	if _, err := OpenRunPage(codec, dst, ref, wrongStore, 5); !errors.Is(err, ErrCorruptRun) {
		t.Fatalf("expected ErrCorruptRun on trailing StoreID mismatch, got %v", err)
	}

	corrupt := bytes.Clone(dst)
	corrupt[45] ^= 0x01
	if _, err := OpenRunPage(codec, corrupt, ref, storeID, 5); !errors.Is(err, ErrCorruptRun) {
		t.Fatalf("expected ErrCorruptRun on checksum mismatch, got %v", err)
	}
}

func TestRejectOversizedMaxKeyAndKey(t *testing.T) {
	storeID := [16]byte{1}
	tooBigCodec := DefaultCodec()
	tooBigCodec.MaxKeyBytes = math.MaxUint16 + 1
	sink := newMemSink(storeID, 1, 128<<10)
	if _, err := NewRunBuilder(tooBigCodec, sink, 512, 2, tooBigCodec.MaxKeyBytes); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("NewRunBuilder MaxKeyBytes>MaxUint16: got %v, want ErrInvalidWrite", err)
	}
	if _, err := EncodeRunPage(tooBigCodec, make([]byte, 512), storeID, 1, 1, 1, 0, true, []Record{{IndexID: 1, Key: []byte("a"), Mask: 1}}); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("EncodeRunPage MaxKeyBytes>MaxUint16: got %v, want ErrInvalidWrite", err)
	}
	ref := PageRef{Offset: 0, LogicalID: 1, Generation: 1, Length: 512, Kind: tooBigCodec.PageKind}
	if _, err := OpenRunPage(tooBigCodec, make([]byte, 512), ref, storeID, 1); !errors.Is(err, ErrCorruptRun) {
		t.Fatalf("OpenRunPage MaxKeyBytes>MaxUint16: got %v, want ErrCorruptRun", err)
	}

	maxCodec := DefaultCodec()
	maxCodec.MaxKeyBytes = math.MaxUint16
	maxCodec.ValidateKey = func([]byte) bool { return true }
	oversizedKey := bytes.Repeat([]byte{'k'}, math.MaxUint16+1)
	if _, err := EncodeRunPage(maxCodec, make([]byte, 128<<10), storeID, 1, 1, 1, 0, true, []Record{{IndexID: 1, Key: oversizedKey, Mask: 1}}); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("EncodeRunPage len(Key)>MaxUint16: got %v, want ErrInvalidWrite", err)
	}
	rb, err := NewRunBuilder(maxCodec, sink, 128<<10, 2, 128<<10)
	if err != nil {
		t.Fatal(err)
	}
	if err := rb.Add(1, oversizedKey, 0, 1); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("RunBuilder.Add len(Key)>MaxUint16: got %v, want ErrInvalidWrite", err)
	}
}

func BenchmarkRunBuilderAndMerge(b *testing.B) {
	codec := DefaultCodec()
	storeID := [16]byte{1}
	keys := make([][]byte, 256)
	for i := range keys {
		buf := make([]byte, 16)
		binary.BigEndian.PutUint64(buf[:8], uint64(i*7919))
		keys[i] = buf
	}
	b.ReportAllocs()
	for b.Loop() {
		sink := newMemSink(storeID, 1, 4096)
		rs, err := NewRunSet(codec, sink, sink.read, 4096)
		if err != nil {
			b.Fatal(err)
		}
		rb, err := NewStreamingRunBuilder(codec, sink, 4096, 64, 4096, rs.Add)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 512 {
			if err := rb.Add(uint32(i%2), keys[(i*37)%len(keys)], uint32(i%8), 1<<uint(i%64)); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := rb.Finish(); err != nil {
			b.Fatal(err)
		}
		if _, err := rs.Finish(); err != nil {
			b.Fatal(err)
		}
	}
}
