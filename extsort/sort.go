package extsort

import (
	"fmt"
	"math"
	"slices"
)

// Page represents one allocated staging page returned by a Sink.
type Page interface {
	Ref() PageRef
	Bytes() []byte
	Stage() error
}

// Sink allocates and stages fixed-size run pages for sorting and merging.
// Implementations that also satisfy EnsureContiguousBuildBytes(uint64) error are
// notified before pair merges so they can reserve contiguous staging space.
type Sink interface {
	StoreIdentity() [16]byte
	BuildGeneration() uint64
	MaxBuildPageBytes() int
	AllocatePage(kind uint16, length uint32, flags uint32) (Page, error)
}

// Region is a contiguous sequence of fixed-size authenticated run pages.
// Contiguity lets merge passes rediscover every run boundary by scanning
// headers, without retaining one descriptor per run.
type Region struct {
	First PageRef
	Pages uint64
	Runs  uint64
}

// RefAt returns the PageRef of the zero-based page within r.
func (r Region) RefAt(page uint64) (PageRef, bool) {
	if r.First == (PageRef{}) || r.First.Length == 0 ||
		page >= r.Pages || page > (^uint64(0)-r.First.Offset)/uint64(r.First.Length) ||
		page > ^uint64(0)-r.First.LogicalID {
		return PageRef{}, false
	}
	ref := r.First
	ref.Offset += page * uint64(ref.Length)
	ref.LogicalID += page
	return ref, true
}

func (r *Region) appendContiguous(ref PageRef, label string) error {
	if r.Pages == 0 {
		r.First = ref
	} else {
		want := r.First
		if r.Pages > (^uint64(0)-want.Offset)/uint64(want.Length) ||
			r.Pages > ^uint64(0)-want.LogicalID {
			return fmt.Errorf("%w: %s overflow", ErrInvalidWrite, label)
		}
		want.Offset += r.Pages * uint64(want.Length)
		want.LogicalID += r.Pages
		if ref != want {
			return fmt.Errorf("%w: non-contiguous %s", ErrInvalidWrite, label)
		}
	}
	r.Pages++
	return nil
}

func runPageEnd(records []Record, first, limit int) (int, error) {
	payloadBytes := runHeaderBytes
	last := first
	for last < len(records) {
		next := runRecordBytes + len(records[last].Key)
		if payloadBytes+next > limit {
			break
		}
		payloadBytes += next
		last++
	}
	if last == first {
		return 0, fmt.Errorf("%w: run page progress", ErrInvalidWrite)
	}
	return last, nil
}

// RunBuilder bounds the unsorted ingestion window by both record count and
// key bytes. When full, the window is sorted and coalesced into one contiguous
// run before its memory is reused.
type RunBuilder struct {
	codec     PageCodec
	sink      Sink
	pageBytes uint32
	records   []Record
	keyArena  []byte
	region    Region
	nextRunID uint64
	runSink   func(Region) error
}

// NewStreamingRunBuilder constructs a RunBuilder that emits each completed
// single-run Region directly to runSink (for example, a RunSet).
func NewStreamingRunBuilder(
	codec PageCodec,
	sink Sink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
	runSink func(Region) error,
) (*RunBuilder, error) {
	if runSink == nil {
		return nil, fmt.Errorf("%w: run sink", ErrInvalidWrite)
	}
	b, err := NewRunBuilder(codec, sink, pageBytes, recordWindow, keyWindowBytes)
	if err != nil {
		return nil, err
	}
	b.runSink = runSink
	return b, nil
}

// NewRunBuilder constructs a RunBuilder that appends every flushed run into a
// single contiguous Region returned by Finish.
func NewRunBuilder(
	codec PageCodec,
	sink Sink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
) (*RunBuilder, error) {
	codec, err := codec.normalized()
	if err != nil {
		return nil, err
	}
	if sink == nil || !codec.ValidPageSize(pageBytes) ||
		pageBytes > uint32(sink.MaxBuildPageBytes()) ||
		recordWindow < 2 || keyWindowBytes < codec.MaxKeyBytes {
		return nil, fmt.Errorf("%w: run builder", ErrInvalidWrite)
	}
	return &RunBuilder{
		codec:     codec,
		sink:      sink,
		pageBytes: pageBytes,
		records:   make([]Record, 0, recordWindow),
		keyArena:  make([]byte, 0, keyWindowBytes),
		nextRunID: 1,
	}, nil
}

// Add appends one record to the current ingestion window, flushing the window
// first if the record count or key-arena budget is full.
func (b *RunBuilder) Add(indexID uint32, key []byte, tileID uint32, mask uint64) error {
	if b == nil || mask == 0 || len(key) == 0 || len(key) > b.codec.MaxKeyBytes || len(key) > math.MaxUint16 ||
		!b.codec.ValidateKey(key) ||
		runHeaderBytes+runRecordBytes+len(key) > int(b.pageBytes)-b.codec.HeaderSize-b.codec.TrailerSize {
		return fmt.Errorf("%w: run record", ErrInvalidWrite)
	}
	if len(b.records) == cap(b.records) || len(key) > cap(b.keyArena)-len(b.keyArena) {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if len(b.records) == cap(b.records) || len(key) > cap(b.keyArena)-len(b.keyArena) {
		return fmt.Errorf("%w: run window", ErrInvalidWrite)
	}
	start := len(b.keyArena)
	b.keyArena = append(b.keyArena, key...)
	b.records = append(b.records, Record{
		IndexID: indexID,
		Key:     b.keyArena[start:len(b.keyArena):len(b.keyArena)],
		TileID:  tileID,
		Mask:    mask,
	})
	return nil
}

// Finish flushes any buffered records and returns the accumulated Region (or a
// zero Region in streaming mode, where all runs have already been delivered to
// runSink).
func (b *RunBuilder) Finish() (Region, error) {
	if b == nil {
		return Region{}, ErrInvalidWrite
	}
	if err := b.flush(); err != nil {
		return Region{}, err
	}
	if b.runSink != nil {
		return Region{}, nil
	}
	if b.region.Pages == 0 {
		return Region{}, nil
	}
	return b.region, nil
}

func (b *RunBuilder) flush() error {
	if len(b.records) == 0 {
		return nil
	}
	if b.nextRunID == 0 {
		return fmt.Errorf("%w: run id overflow", ErrInvalidWrite)
	}
	slices.SortFunc(b.records, CompareRecord)
	coalesced := b.records[:1]
	for i := 1; i < len(b.records); i++ {
		rec := b.records[i]
		last := &coalesced[len(coalesced)-1]
		if CompareRecord(*last, rec) == 0 {
			last.Mask |= rec.Mask
			continue
		}
		coalesced = append(coalesced, rec)
	}
	limit := int(b.pageBytes) - b.codec.HeaderSize - b.codec.TrailerSize
	runID := b.nextRunID
	var streamed Region
	if b.runSink != nil {
		runID = 1
	}
	var ordinal uint32
	for first := 0; first < len(coalesced); {
		last, err := runPageEnd(coalesced, first, limit)
		if err != nil {
			return err
		}
		page, err := b.sink.AllocatePage(b.codec.PageKind, b.pageBytes, 0)
		if err != nil {
			return err
		}
		ref := page.Ref()
		if b.runSink != nil {
			if err := streamed.appendContiguous(ref, "run page"); err != nil {
				return err
			}
		} else {
			if err := b.region.appendContiguous(ref, "run page"); err != nil {
				return err
			}
		}
		if _, err := EncodeRunPage(
			b.codec, page.Bytes(), b.sink.StoreIdentity(), b.sink.BuildGeneration(),
			ref.LogicalID, runID, ordinal, last == len(coalesced), coalesced[first:last],
		); err != nil {
			return err
		}
		if err := page.Stage(); err != nil {
			return err
		}
		ordinal++
		first = last
	}
	if b.runSink != nil {
		streamed.Runs = 1
		if err := b.runSink(streamed); err != nil {
			// Keep the coalesced window for retry after a rejected run.
			b.records = coalesced
			return err
		}
	} else {
		b.region.Runs++
		b.nextRunID++
	}
	b.records = b.records[:0]
	b.keyArena = b.keyArena[:0]
	return nil
}
