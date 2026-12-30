package genmigrate

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibemem/extsort"
)

// ExactMergeMaxFanIn bounds multi-way run merge fan-in.
const ExactMergeMaxFanIn = extsort.MaxFanIn

// ExactRunRecord aliases extsort.Record so callers share the exact external-sort tuple layout.
type ExactRunRecord = extsort.Record

// ExactRunReader reads one fixed-size physical run page.
type ExactRunReader func(PageRef, []byte) error

// ExactRunConfig extends Config with exact-index key validation parameters.
type ExactRunConfig struct {
	Config
	MaxKeyBytes int
	ValidateKey func(key []byte) bool
}

// ExactRunRegion is a contiguous sequence of authenticated exact-index run pages.
type ExactRunRegion struct {
	First PageRef
	Pages uint64
	Runs  uint64
}

func (r ExactRunRegion) toExt() extsort.Region {
	return extsort.Region{First: toExtPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

func fromExtRegion(r extsort.Region) ExactRunRegion {
	return ExactRunRegion{First: fromExtPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

// RefAt returns the PageRef of the page-th page inside this contiguous region.
func (r ExactRunRegion) RefAt(page uint64, exactRunKind PageKind) (PageRef, bool) {
	if r.First.Kind != exactRunKind {
		return PageRef{}, false
	}
	ref, ok := r.toExt().RefAt(page)
	if !ok {
		return PageRef{}, false
	}
	return fromExtPageRef(ref), true
}

func toExtPageRef(r PageRef) extsort.PageRef {
	return extsort.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       uint16(r.Kind),
	}
}

func fromExtPageRef(r extsort.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func (c ExactRunConfig) codec() extsort.PageCodec {
	return extsort.PageCodec{
		HeaderSize:    c.PageHeaderSize,
		TrailerSize:   c.PageTrailerSize,
		FormatVersion: c.FormatVersion,
		PageKind:      uint16(c.Kinds.ExactRun),
		MaxKeyBytes:   c.MaxKeyBytes,
		ValidPageSize: c.validPhysicalPageSize,
		ValidateKey:   c.ValidateKey,
		InitPage: func(dst []byte, hdr extsort.PageHeader) ([]byte, error) {
			return c.initPage(dst, PageHeader{
				StoreID:       hdr.StoreID,
				Generation:    hdr.Generation,
				LogicalID:     hdr.LogicalID,
				PageSize:      hdr.PageSize,
				PayloadLength: hdr.PayloadLength,
				Kind:          PageKind(hdr.Kind),
			})
		},
		SealPage: func(dst []byte) error {
			return c.sealInitialized(dst)
		},
		OpenPage: func(src []byte) (extsort.PageHeader, []byte, error) {
			hdr, payload, err := c.openPage(src)
			if err != nil {
				return extsort.PageHeader{}, nil, err
			}
			return extsort.PageHeader{
				StoreID:       hdr.StoreID,
				Generation:    hdr.Generation,
				LogicalID:     hdr.LogicalID,
				PageSize:      hdr.PageSize,
				PayloadLength: hdr.PayloadLength,
				Kind:          uint16(hdr.Kind),
			}, payload, nil
		},
	}
}

func mapExtsortErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, extsort.ErrCorruptRun) {
		return ErrManifestCorrupt
	}
	if errors.Is(err, extsort.ErrInvalidWrite) {
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return err
}

func toExtReader(read ExactRunReader) extsort.RunReader {
	if read == nil {
		return nil
	}
	return func(ref extsort.PageRef, dst []byte) error {
		return read(fromExtPageRef(ref), dst)
	}
}

type extBuildPage struct{ page BuildPage }

func (p extBuildPage) Ref() extsort.PageRef { return toExtPageRef(p.page.Ref()) }
func (p extBuildPage) Bytes() []byte        { return p.page.Bytes() }
func (p extBuildPage) Stage() error         { return p.page.Stage() }

type extBuildSink struct{ sink BuildSink }

func (s extBuildSink) StoreIdentity() [16]byte { return s.sink.StoreIdentity() }
func (s extBuildSink) BuildGeneration() uint64 { return s.sink.BuildGeneration() }
func (s extBuildSink) MaxBuildPageBytes() int  { return s.sink.MaxBuildPageBytes() }
func (s extBuildSink) AllocatePage(kind uint16, length uint32, _ uint32) (extsort.Page, error) {
	page, err := s.sink.AllocatePage(PageKind(kind), length, 0)
	if err != nil {
		return nil, err
	}
	return extBuildPage{page: page}, nil
}

type extContiguousBuildSink struct {
	extBuildSink
	ensure func(uint64) error
}

func (s extContiguousBuildSink) EnsureContiguousBuildBytes(n uint64) error { return s.ensure(n) }
func (s extContiguousBuildSink) EnsureContiguousBytes(n uint64) error      { return s.ensure(n) }

func wrapExtsortSink(sink BuildSink) extsort.Sink {
	if sink == nil {
		return nil
	}
	base := extBuildSink{sink: sink}
	if c, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		return extContiguousBuildSink{extBuildSink: base, ensure: c.EnsureContiguousBuildBytes}
	}
	return base
}

// EncodeExactRunPage encodes one sorted exact-index run page.
func EncodeExactRunPage(
	cfg ExactRunConfig,
	dst []byte,
	storeID [16]byte,
	generation, logicalID, runID uint64,
	pageOrdinal uint32,
	last bool,
	records []ExactRunRecord,
) ([]byte, error) {
	out, err := extsort.EncodeRunPage(cfg.codec(), dst, storeID, generation, logicalID, runID, pageOrdinal, last, records)
	return out, mapExtsortErr(err)
}

// ExactRunPageView is an authenticated view over one exact-index run page.
type ExactRunPageView struct{ view extsort.RunPageView }

// OpenExactRunPage validates and opens one exact-index run page.
func OpenExactRunPage(
	cfg ExactRunConfig, src []byte, expected PageRef, storeID [16]byte, generation uint64,
) (ExactRunPageView, error) {
	v, err := extsort.OpenRunPage(cfg.codec(), src, toExtPageRef(expected), storeID, generation)
	if err != nil {
		return ExactRunPageView{}, mapExtsortErr(err)
	}
	return ExactRunPageView{view: v}, nil
}

// RunID returns the run identifier carried by this page.
func (v ExactRunPageView) RunID() uint64 { return v.view.RunID() }

// PageOrdinal returns the 0-based page ordinal within the run.
func (v ExactRunPageView) PageOrdinal() uint32 { return v.view.PageOrdinal() }

// Len returns the number of records stored on this page.
func (v ExactRunPageView) Len() int { return v.view.Len() }

// Last reports whether this is the final page of its run.
func (v ExactRunPageView) Last() bool { return v.view.Last() }

// Iterator returns a zero-allocation iterator over the page's sorted records.
func (v ExactRunPageView) Iterator() ExactRunIterator {
	return ExactRunIterator{it: v.view.Iterator()}
}

// ExactRunIterator iterates records inside an ExactRunPageView.
type ExactRunIterator struct{ it extsort.RunIterator }

// Next decodes the next record from the run page.
func (it *ExactRunIterator) Next() (ExactRunRecord, bool) {
	if it == nil {
		return ExactRunRecord{}, false
	}
	return it.it.Next()
}

// ExactRunBuilder buffers, sorts, and emits sorted exact-index runs.
type ExactRunBuilder struct{ inner *extsort.RunBuilder }

// NewStreamingExactRunBuilder constructs a run builder that streams completed
// runs to runSink as its in-memory window fills.
func NewStreamingExactRunBuilder(
	cfg ExactRunConfig,
	sink BuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
	runSink func(ExactRunRegion) error,
) (*ExactRunBuilder, error) {
	if runSink == nil {
		return nil, fmt.Errorf("%w: exact run sink", ErrInvalidWrite)
	}
	inner, err := extsort.NewStreamingRunBuilder(cfg.codec(), wrapExtsortSink(sink), pageBytes, recordWindow, keyWindowBytes, func(r extsort.Region) error {
		return runSink(fromExtRegion(r))
	})
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &ExactRunBuilder{inner: inner}, nil
}

// NewExactRunBuilder constructs a run builder writing all runs into a single region.
func NewExactRunBuilder(
	cfg ExactRunConfig,
	sink BuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
) (*ExactRunBuilder, error) {
	inner, err := extsort.NewRunBuilder(cfg.codec(), wrapExtsortSink(sink), pageBytes, recordWindow, keyWindowBytes)
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &ExactRunBuilder{inner: inner}, nil
}

// Add inserts one posting tuple into the builder.
func (b *ExactRunBuilder) Add(indexID uint32, key []byte, tileID uint32, mask uint64) error {
	if b == nil {
		return ErrInvalidWrite
	}
	return mapExtsortErr(b.inner.Add(indexID, key, tileID, mask))
}

// Finish flushes remaining records and returns the resulting run region.
func (b *ExactRunBuilder) Finish() (ExactRunRegion, error) {
	if b == nil {
		return ExactRunRegion{}, ErrInvalidWrite
	}
	r, err := b.inner.Finish()
	return fromExtRegion(r), mapExtsortErr(err)
}

// ExactRunSet incrementally merges streamed exact-index runs into one sorted run.
type ExactRunSet struct{ inner *extsort.RunSet }

// NewExactRunSet constructs a bounded-memory ladder merger over streamed runs.
func NewExactRunSet(
	cfg ExactRunConfig, sink BuildSink, read ExactRunReader, pageBytes uint32,
) (*ExactRunSet, error) {
	inner, err := extsort.NewRunSet(cfg.codec(), wrapExtsortSink(sink), toExtReader(read), pageBytes)
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &ExactRunSet{inner: inner}, nil
}

// Add registers one sorted run with the run set.
func (s *ExactRunSet) Add(run ExactRunRegion) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapExtsortErr(s.inner.Add(run.toExt()))
}

// Finish collapses all remaining runs into a single sorted run.
func (s *ExactRunSet) Finish() (ExactRunRegion, error) {
	if s == nil {
		return ExactRunRegion{}, ErrInvalidWrite
	}
	r, err := s.inner.Finish()
	return fromExtRegion(r), mapExtsortErr(err)
}

// MergeExactRunPair merges two sorted runs into a single sorted run.
func MergeExactRunPair(
	cfg ExactRunConfig,
	sink BuildSink,
	read ExactRunReader,
	left, right ExactRunRegion,
	pageBytes uint32,
) (ExactRunRegion, error) {
	r, err := extsort.MergePair(cfg.codec(), wrapExtsortSink(sink), toExtReader(read), left.toExt(), right.toExt(), pageBytes)
	return fromExtRegion(r), mapExtsortErr(err)
}

// MergeExactRuns multi-way merges all runs inside input into one sorted run.
func MergeExactRuns(
	cfg ExactRunConfig,
	sink BuildSink,
	read ExactRunReader,
	input ExactRunRegion,
	pageBytes uint32,
	fanIn int,
) (ExactRunRegion, error) {
	r, err := extsort.MergeRuns(cfg.codec(), wrapExtsortSink(sink), toExtReader(read), input.toExt(), pageBytes, fanIn)
	return fromExtRegion(r), mapExtsortErr(err)
}

// CompareExactRunRecord defines the canonical strict ordering of run records.
func CompareExactRunRecord(a, b ExactRunRecord) int {
	return extsort.CompareRecord(a, b)
}
