package extsort_test

import (
	"fmt"
	"log"

	"github.com/thesyncim/vibemem/extsort"
)

type exPage struct {
	ref  extsort.PageRef
	data []byte
}

func (p *exPage) Ref() extsort.PageRef { return p.ref }
func (p *exPage) Bytes() []byte        { return p.data }
func (p *exPage) Stage() error         { return nil }

type exSink struct {
	pages map[uint64][]byte
	off   uint64
	id    uint64
}

func (s *exSink) StoreIdentity() [16]byte { return [16]byte{1} }
func (s *exSink) BuildGeneration() uint64 { return 1 }
func (s *exSink) MaxBuildPageBytes() int  { return 4096 }
func (s *exSink) AllocatePage(kind uint16, length uint32, _ uint32) (extsort.Page, error) {
	ref := extsort.PageRef{Offset: s.off, LogicalID: s.id, Generation: 1, Length: length, Kind: kind}
	buf := make([]byte, length)
	s.off += uint64(length)
	s.id++
	s.pages[ref.Offset] = buf
	return &exPage{ref: ref, data: buf}, nil
}

func ExampleRunSet() {
	codec := extsort.DefaultCodec()
	sink := &exSink{pages: make(map[uint64][]byte), id: 1}
	read := func(ref extsort.PageRef, dst []byte) error {
		copy(dst, sink.pages[ref.Offset])
		return nil
	}
	rs, err := extsort.NewRunSet(codec, sink, read, 512)
	if err != nil {
		log.Fatal(err)
	}
	rb, err := extsort.NewStreamingRunBuilder(codec, sink, 512, 2, 512, rs.Add)
	if err != nil {
		log.Fatal(err)
	}
	for _, rec := range []struct {
		key  string
		mask uint64
	}{
		{"pear", 0b01},
		{"apple", 0b01},
		{"apple", 0b10},
		{"mango", 0b100},
	} {
		if err := rb.Add(1, []byte(rec.key), 0, rec.mask); err != nil {
			log.Fatal(err)
		}
	}
	if _, err := rb.Finish(); err != nil {
		log.Fatal(err)
	}
	merged, err := rs.Finish()
	if err != nil {
		log.Fatal(err)
	}
	err = extsort.ForEachMerged(codec, read, merged, [16]byte{1}, 1, func(r extsort.Record) error {
		fmt.Printf("%s=%#b\n", r.Key, r.Mask)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	// Output:
	// apple=0b11
	// mango=0b100
	// pear=0b1
}
