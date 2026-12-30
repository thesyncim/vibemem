package genmigrate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibekit/pagechecksum"
)

const (
	testPageSize     = uint32(4096)
	testHeaderSize   = 64
	testTrailerSize  = 8
	testMagic        = "TGPAGE00"
	testFormatVer    = uint32(0)
	testStoreIDByte  = 0x42
	testKindCatSeg   = PageKind(6)
	testKindPrimCat  = PageKind(7)
	testKindPrimLeaf = PageKind(11)
	testKindPrimEx   = PageKind(12)
	testKindExRun    = PageKind(17)
	testKindChain    = PageKind(18)
	testKindPadding  = PageKind(19)
	testKindRetire   = PageKind(20)
)

var (
	testStoreID     = [16]byte{testStoreIDByte, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	testMigrationID = [16]byte{0x99, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	errTestPage     = errors.New("test page corrupt")
)

func testConfig() Config {
	return Config{
		FormatVersion:            testFormatVer,
		PhysicalPageQuantum:      DefaultPhysicalPageQuantum,
		MaxPhysicalPageSize:      DefaultMaxPhysicalPageSize,
		PageHeaderSize:           testHeaderSize,
		PageTrailerSize:          testTrailerSize,
		PrimaryLeafLogicalIDBase: 1,
		PrimaryLeafMinBytes:      4096,
		PrimaryLeafMaxBytes:      64 << 10,
		Kinds: PageKinds{
			PrimaryCatalog: testKindPrimCat,
			PrimaryLeaf:    testKindPrimLeaf,
			PrimaryExact:   testKindPrimEx,
			CatalogSegment: testKindCatSeg,
			StagingChain:   testKindChain,
			RetirementList: testKindRetire,
			ExactRun:       testKindExRun,
			Padding:        testKindPadding,
		},
		InitPage:            testInitPage,
		SealPage:            testSealPage,
		SealInitializedPage: testSealInitializedPage,
		OpenPage:            testOpenPage,
		Checksum:            pagechecksum.Checksum,
	}
}

func testExactRunConfig() ExactRunConfig {
	return ExactRunConfig{
		Config:      testConfig(),
		MaxKeyBytes: 128,
		ValidateKey: func(k []byte) bool {
			return len(k) > 0 && len(k) <= 128
		},
	}
}

func testInitPage(dst []byte, h PageHeader) ([]byte, error) {
	if h.StoreID == ([16]byte{}) || h.Generation == 0 || h.LogicalID == 0 ||
		h.PageSize < testPageSize || len(dst) < int(h.PageSize) ||
		int(h.PayloadLength) > int(h.PageSize)-testHeaderSize-testTrailerSize {
		return nil, fmt.Errorf("%w: init page", ErrInvalidWrite)
	}
	page := dst[:h.PageSize]
	clear(page)
	copy(page[0:8], testMagic)
	binary.LittleEndian.PutUint16(page[8:10], uint16(testFormatVer))
	binary.LittleEndian.PutUint16(page[10:12], testHeaderSize)
	page[12] = byte(h.Kind)
	binary.LittleEndian.PutUint32(page[16:20], h.PageSize)
	binary.LittleEndian.PutUint32(page[20:24], h.PayloadLength)
	binary.LittleEndian.PutUint64(page[24:32], h.Generation)
	binary.LittleEndian.PutUint64(page[32:40], h.LogicalID)
	copy(page[40:56], h.StoreID[:])
	end := testHeaderSize + int(h.PayloadLength)
	return page[testHeaderSize:end:end], nil
}

func testSealPage(page []byte) error {
	return testSealInternal(page, true)
}

func testSealInitializedPage(page []byte) error {
	return testSealInternal(page, false)
}

func testSealInternal(page []byte, checkPad bool) error {
	if len(page) < testHeaderSize+testTrailerSize || !bytes.Equal(page[0:8], []byte(testMagic)) {
		return fmt.Errorf("%w: seal header", ErrInvalidWrite)
	}
	ps := int(binary.LittleEndian.Uint32(page[16:20]))
	pl := int(binary.LittleEndian.Uint32(page[20:24]))
	if ps > len(page) || testHeaderSize+pl > ps-testTrailerSize {
		return fmt.Errorf("%w: seal bounds", ErrInvalidWrite)
	}
	page = page[:ps]
	trailer := ps - testTrailerSize
	if checkPad && !allZero(page[testHeaderSize+pl:trailer]) {
		return fmt.Errorf("%w: non-zero padding", ErrInvalidWrite)
	}
	sum := pagechecksum.Checksum(page[:trailer])
	binary.LittleEndian.PutUint32(page[trailer:trailer+4], sum)
	binary.LittleEndian.PutUint32(page[trailer+4:trailer+8], ^sum)
	return nil
}

func testOpenPage(src []byte) (PageHeader, []byte, error) {
	if len(src) < testHeaderSize+testTrailerSize || !bytes.Equal(src[0:8], []byte(testMagic)) {
		return PageHeader{}, nil, errTestPage
	}
	ps := int(binary.LittleEndian.Uint32(src[16:20]))
	pl := int(binary.LittleEndian.Uint32(src[20:24]))
	if ps > len(src) || ps < testHeaderSize+testTrailerSize || testHeaderSize+pl > ps-testTrailerSize {
		return PageHeader{}, nil, errTestPage
	}
	if binary.LittleEndian.Uint16(src[8:10]) != uint16(testFormatVer) ||
		binary.LittleEndian.Uint16(src[10:12]) != testHeaderSize {
		return PageHeader{}, nil, errTestPage
	}
	if !allZero(src[13:16]) || !allZero(src[56:64]) {
		return PageHeader{}, nil, errTestPage
	}
	page := src[:ps]
	trailer := ps - testTrailerSize
	sum := binary.LittleEndian.Uint32(page[trailer : trailer+4])
	if binary.LittleEndian.Uint32(page[trailer+4:trailer+8]) != ^sum ||
		pagechecksum.Checksum(page[:trailer]) != sum {
		return PageHeader{}, nil, errTestPage
	}
	var hdr PageHeader
	hdr.Kind = PageKind(page[12])
	hdr.PageSize = uint32(ps)
	hdr.PayloadLength = uint32(pl)
	hdr.Generation = binary.LittleEndian.Uint64(page[24:32])
	hdr.LogicalID = binary.LittleEndian.Uint64(page[32:40])
	copy(hdr.StoreID[:], page[40:56])
	end := testHeaderSize + pl
	return hdr, page[testHeaderSize:end:end], nil
}

func testPrimaryRoot(gen uint64) PageRef {
	return PageRef{
		Offset:     64 << 10,
		LogicalID:  2,
		Generation: gen,
		Length:     4096,
		Kind:       testKindPrimCat,
	}
}

func testBaseManifest() Manifest {
	return Manifest{
		StoreID:              testStoreID,
		MigrationID:          testMigrationID,
		Phase:                PhaseCopying,
		SourceGeneration:     3,
		TargetGeneration:     4,
		SourceFileEnd:        1 << 20,
		SourceNextLogicalID:  50,
		SourcePrimaryRoot:    testPrimaryRoot(3),
		SourceExactIndexRoot: PageRef{Offset: 192 << 10, LogicalID: 9, Generation: 3, Length: 4096, Kind: testKindPrimEx},
		SourceCatalogHead:    PageRef{Offset: 128 << 10, LogicalID: 8, Generation: 3, Length: 4096, Kind: testKindCatSeg},
		SourceCatalogBytes:   128,
		SourceIndexCount:     2,
		Cursor:               []byte("a"),
	}
}

type memBuildSink struct {
	storeID    [16]byte
	generation uint64
	nextOffset uint64
	nextID     uint64
	maxPage    int
	pages      map[uint64][]byte
	refs       []PageRef
	nonContig  bool
}

func newMemBuildSink(storeID [16]byte, gen, startOffset, startID uint64, maxPage int) *memBuildSink {
	return &memBuildSink{
		storeID:    storeID,
		generation: gen,
		nextOffset: startOffset,
		nextID:     startID,
		maxPage:    maxPage,
		pages:      make(map[uint64][]byte),
	}
}

func (s *memBuildSink) StoreIdentity() [16]byte { return s.storeID }
func (s *memBuildSink) BuildGeneration() uint64 { return s.generation }
func (s *memBuildSink) BuildFileEnd() uint64    { return s.nextOffset }
func (s *memBuildSink) BuildNextLogicalID() uint64 {
	return s.nextID
}
func (s *memBuildSink) MaxBuildPageBytes() int { return s.maxPage }

func (s *memBuildSink) AllocatePage(kind PageKind, length uint32, logicalID uint64) (BuildPage, error) {
	if logicalID == 0 {
		logicalID = s.nextID
		s.nextID++
	}
	off := s.nextOffset
	if s.nonContig && len(s.refs) > 0 {
		off += uint64(length)
	}
	ref := PageRef{
		Offset:     off,
		LogicalID:  logicalID,
		Generation: s.generation,
		Length:     length,
		Kind:       kind,
	}
	s.nextOffset = off + uint64(length)
	return &memBuildPage{owner: s, ref: ref, buf: make([]byte, length)}, nil
}

func (s *memBuildSink) read(ref PageRef, dst []byte) error {
	b, ok := s.pages[ref.Offset]
	if !ok {
		return fmt.Errorf("missing page at offset %d", ref.Offset)
	}
	copy(dst, b)
	return nil
}

type memBuildPage struct {
	owner *memBuildSink
	ref   PageRef
	buf   []byte
}

func (p *memBuildPage) Bytes() []byte { return p.buf }
func (p *memBuildPage) Ref() PageRef  { return p.ref }
func (p *memBuildPage) Stage() error {
	cp := bytes.Clone(p.buf)
	p.owner.pages[p.ref.Offset] = cp
	p.owner.refs = append(p.owner.refs, p.ref)
	return nil
}

func mustTempFile(t *testing.T, pattern string) *osFileHelper {
	t.Helper()
	f, err := createTempFile(t, pattern)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

type osFileHelper = testFile
