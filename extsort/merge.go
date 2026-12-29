package extsort

import (
	"fmt"
	"math"
)

// MaxFanIn is the maximum number of sorted runs merged in one pass.
const MaxFanIn = 64

// RunReader reads one physical run page into dst.
type RunReader func(PageRef, []byte) error

type runSpan struct {
	first PageRef
	pages uint64
	runID uint64
}

// MergeRuns performs fixed-fan-in multi-pass k-way merges over input until a
// single sorted, coalesced run remains. Run boundaries are rediscovered by
// scanning page headers without retaining one descriptor per run.
func MergeRuns(
	codec PageCodec,
	sink Sink,
	read RunReader,
	input Region,
	pageBytes uint32,
	fanIn int,
) (Region, error) {
	codec, err := codec.normalized()
	if err != nil {
		return Region{}, err
	}
	if sink == nil || read == nil || input.Pages == 0 || input.Runs == 0 ||
		pageBytes == 0 || !codec.ValidPageSize(pageBytes) || input.First.Kind != codec.PageKind ||
		input.First.Length != pageBytes || fanIn < 2 || fanIn > MaxFanIn {
		return Region{}, fmt.Errorf("%w: merge runs", ErrInvalidWrite)
	}
	if input.Runs == 1 {
		return input, nil
	}
	if uint64(pageBytes) > uint64(math.MaxInt)/uint64(fanIn) || sink.MaxBuildPageBytes() < int(pageBytes) {
		return Region{}, ErrInvalidWrite
	}
	// Header discovery completes before any cursor begins reading.
	scratch := make([]byte, int(pageBytes)*fanIn)
	pendingKey := make([]byte, min(codec.MaxKeyBytes, int(pageBytes)))
	spans := make([]runSpan, 0, fanIn)
	cursors := make([]runCursor, fanIn)
	records := make([]Record, 0, int(pageBytes)/runRecordBytes)
	keyArena := make([]byte, 0, int(pageBytes))
	storeID, generation := sink.StoreIdentity(), sink.BuildGeneration()
	current := input
	for current.Runs > 1 {
		var next Region
		var outRunID uint64 = 1
		var at uint64
		for at < current.Pages {
			spans = spans[:0]
			for len(spans) < fanIn && at < current.Pages {
				span, after, err := scanRunSpan(codec, read, current, at, scratch[:pageBytes:pageBytes], storeID, generation)
				if err != nil {
					return Region{}, err
				}
				spans = append(spans, span)
				at = after
			}
			writer := orderedRunWriter{
				codec:      codec,
				sink:       sink,
				pageBytes:  pageBytes,
				runID:      outRunID,
				region:     next,
				records:    records[:0],
				keyArena:   keyArena[:0],
				usedBytes:  runHeaderBytes,
				pendingKey: pendingKey,
			}
			if err := mergeRunSpans(codec, read, spans, cursors[:len(spans)], scratch, pageBytes, &writer); err != nil {
				return Region{}, err
			}
			next = writer.region
			records, keyArena = writer.records, writer.keyArena
			outRunID++
		}
		if next.Runs >= current.Runs {
			return Region{}, ErrCorruptRun
		}
		current = next
	}
	return current, nil
}

func mergeRunSpans(
	codec PageCodec,
	read RunReader,
	spans []runSpan,
	cursors []runCursor,
	buffers []byte,
	pageBytes uint32,
	writer *orderedRunWriter,
) error {
	storeID, generation := writer.sink.StoreIdentity(), writer.sink.BuildGeneration()
	for i, span := range spans {
		start := i * int(pageBytes)
		cursors[i] = runCursor{
			codec: codec,
			read:  read,
			span:  span,
			page:  buffers[start : start+int(pageBytes) : start+int(pageBytes)],
		}
		if err := cursors[i].start(storeID, generation); err != nil {
			return err
		}
	}
	for {
		best := -1
		for i := range cursors {
			if !cursors[i].valid {
				continue
			}
			if best < 0 || CompareRecord(cursors[i].current, cursors[best].current) < 0 {
				best = i
			}
		}
		if best < 0 {
			return writer.finish()
		}
		if err := writer.add(cursors[best].current); err != nil {
			return err
		}
		if err := cursors[best].advance(storeID, generation); err != nil {
			return err
		}
	}
}

func scanRunSpan(
	codec PageCodec,
	read RunReader,
	region Region,
	at uint64,
	page []byte,
	storeID [16]byte,
	generation uint64,
) (runSpan, uint64, error) {
	first, ok := region.RefAt(at)
	if !ok {
		return runSpan{}, at, ErrCorruptRun
	}
	var runID uint64
	var ordinal uint32
	for {
		ref, ok := region.RefAt(at)
		if !ok {
			return runSpan{}, at, ErrCorruptRun
		}
		if err := read(ref, page); err != nil {
			return runSpan{}, at, err
		}
		view, err := OpenRunPage(codec, page, ref, storeID, generation)
		if err != nil || view.PageOrdinal() != ordinal {
			if err != nil {
				return runSpan{}, at, err
			}
			return runSpan{}, at, ErrCorruptRun
		}
		if ordinal == 0 {
			runID = view.RunID()
		} else if view.RunID() != runID {
			return runSpan{}, at, ErrCorruptRun
		}
		at++
		ordinal++
		if view.Last() {
			return runSpan{first: first, pages: uint64(ordinal), runID: runID}, at, nil
		}
		if ordinal == math.MaxUint32 {
			return runSpan{}, at, ErrCorruptRun
		}
	}
}

type runCursor struct {
	codec    PageCodec
	read     RunReader
	span     runSpan
	page     []byte
	pageAt   uint64
	view     RunPageView
	iterator RunIterator
	current  Record
	valid    bool
}

func (c *runCursor) start(storeID [16]byte, generation uint64) error {
	c.pageAt = 0
	if err := c.load(storeID, generation); err != nil {
		return err
	}
	return c.advance(storeID, generation)
}

func (c *runCursor) load(storeID [16]byte, generation uint64) error {
	if c.pageAt >= c.span.pages {
		return ErrCorruptRun
	}
	ref := c.span.first
	if c.pageAt > (^uint64(0)-ref.Offset)/uint64(ref.Length) || c.pageAt > ^uint64(0)-ref.LogicalID {
		return ErrCorruptRun
	}
	ref.Offset += c.pageAt * uint64(ref.Length)
	ref.LogicalID += c.pageAt
	if err := c.read(ref, c.page); err != nil {
		return err
	}
	view, err := OpenRunPage(c.codec, c.page, ref, storeID, generation)
	if err != nil || view.RunID() != c.span.runID || view.PageOrdinal() != uint32(c.pageAt) || view.Last() != (c.pageAt+1 == c.span.pages) {
		if err != nil {
			return err
		}
		return ErrCorruptRun
	}
	c.view = view
	c.iterator = view.Iterator()
	return nil
}

func (c *runCursor) advance(storeID [16]byte, generation uint64) error {
	if rec, ok := c.iterator.Next(); ok {
		c.current, c.valid = rec, true
		return nil
	}
	if c.pageAt+1 == c.span.pages {
		c.valid = false
		return nil
	}
	c.pageAt++
	if err := c.load(storeID, generation); err != nil {
		return err
	}
	rec, ok := c.iterator.Next()
	if !ok {
		return ErrCorruptRun
	}
	c.current, c.valid = rec, true
	return nil
}

type orderedRunWriter struct {
	codec      PageCodec
	sink       Sink
	pageBytes  uint32
	runID      uint64
	region     Region
	records    []Record
	keyArena   []byte
	usedBytes  int
	pending    Record
	pendingKey []byte
	hasPending bool
	ordinal    uint32
}

func (w *orderedRunWriter) add(rec Record) error {
	if !w.hasPending {
		return w.setPending(rec)
	}
	cmp := CompareRecord(w.pending, rec)
	if cmp > 0 {
		return ErrCorruptRun
	}
	if cmp == 0 {
		w.pending.Mask |= rec.Mask
		return nil
	}
	if err := w.appendPending(); err != nil {
		return err
	}
	return w.setPending(rec)
}

func (w *orderedRunWriter) setPending(rec Record) error {
	if len(rec.Key) == 0 || len(rec.Key) > len(w.pendingKey) {
		return ErrCorruptRun
	}
	copy(w.pendingKey, rec.Key)
	rec.Key = w.pendingKey[:len(rec.Key):len(rec.Key)]
	w.pending, w.hasPending = rec, true
	return nil
}

func (w *orderedRunWriter) appendPending() error {
	recBytes := runRecordBytes + len(w.pending.Key)
	limit := int(w.pageBytes) - w.codec.HeaderSize - w.codec.TrailerSize
	if len(w.records) != 0 && w.usedBytes+recBytes > limit {
		if err := w.flush(false); err != nil {
			return err
		}
	}
	start := len(w.keyArena)
	w.keyArena = append(w.keyArena, w.pending.Key...)
	w.pending.Key = w.keyArena[start:len(w.keyArena):len(w.keyArena)]
	w.records = append(w.records, w.pending)
	w.usedBytes += recBytes
	w.hasPending = false
	return nil
}

func (w *orderedRunWriter) finish() error {
	if w.hasPending {
		if err := w.appendPending(); err != nil {
			return err
		}
	}
	if len(w.records) == 0 {
		return ErrCorruptRun
	}
	if err := w.flush(true); err != nil {
		return err
	}
	w.region.Runs++
	return nil
}

func (w *orderedRunWriter) flush(last bool) error {
	page, err := w.sink.AllocatePage(w.codec.PageKind, w.pageBytes, 0)
	if err != nil {
		return err
	}
	ref := page.Ref()
	if err := w.region.appendContiguous(ref, "merge output"); err != nil {
		return err
	}
	if _, err := EncodeRunPage(
		w.codec, page.Bytes(), w.sink.StoreIdentity(), w.sink.BuildGeneration(),
		ref.LogicalID, w.runID, w.ordinal, last, w.records,
	); err != nil {
		return err
	}
	if err := page.Stage(); err != nil {
		return err
	}
	w.ordinal++
	w.records = w.records[:0]
	w.keyArena = w.keyArena[:0]
	w.usedBytes = runHeaderBytes
	return nil
}
