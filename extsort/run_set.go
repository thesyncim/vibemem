package extsort

import "fmt"

// RunSet is a fixed 64-level binary merge ladder. Discontinuous staging
// extents never require a resident span vector: each completed single-run
// Region is merged at its level immediately, bounding descriptors and rewrite
// work to O(log runs).
type RunSet struct {
	codec     PageCodec
	sink      Sink
	read      RunReader
	pageBytes uint32
	levels    [64]Region
	work      pairWorkspace
}

// NewRunSet constructs a RunSet over codec, sink, and read.
func NewRunSet(codec PageCodec, sink Sink, read RunReader, pageBytes uint32) (*RunSet, error) {
	codec, err := codec.normalized()
	if err != nil {
		return nil, err
	}
	if sink == nil || read == nil || !codec.ValidPageSize(pageBytes) ||
		pageBytes > uint32(sink.MaxBuildPageBytes()) {
		return nil, fmt.Errorf("%w: run set", ErrInvalidWrite)
	}
	return &RunSet{
		codec:     codec,
		sink:      sink,
		read:      read,
		pageBytes: pageBytes,
	}, nil
}

// Add inserts one completed single-run Region into the ladder, merging equal-level
// runs immediately until an empty slot is reached. On error the ladder
// is unchanged. Pages already staged in the sink are not rolled back.
func (s *RunSet) Add(run Region) error {
	if s == nil || run.Runs != 1 || run.Pages == 0 ||
		run.First.Kind != s.codec.PageKind || run.First.Length != s.pageBytes {
		return fmt.Errorf("%w: run set add", ErrInvalidWrite)
	}
	for level := range s.levels {
		if s.levels[level].Pages == 0 {
			clear(s.levels[:level])
			s.levels[level] = run
			return nil
		}
		merged, err := s.work.merge(s.codec, s.sink, s.read, s.levels[level], run, s.pageBytes)
		if err != nil {
			return err
		}
		run = merged
	}
	return fmt.Errorf("%w: run set levels exhausted", ErrInvalidWrite)
}

// Finish merges occupied levels and releases scratch on success.
// On failure the ladder remains intact, including the lowest occupied level.
func (s *RunSet) Finish() (Region, error) {
	result, err := s.FinishReuse()
	if err == nil {
		s.work = pairWorkspace{}
	}
	return result, err
}

// FinishReuse is like Finish but retains one pair-merge workspace for the
// next batch. Use with a single-owner streaming builder and a reusable sink.
// Finish on an empty ladder releases the retained workspace.
func (s *RunSet) FinishReuse() (Region, error) {
	if s == nil {
		return Region{}, ErrInvalidWrite
	}
	var result Region
	for level := range s.levels {
		if s.levels[level].Pages == 0 {
			continue
		}
		if result.Pages == 0 {
			result = s.levels[level]
			continue
		}
		merged, err := s.work.merge(s.codec, s.sink, s.read, s.levels[level], result, s.pageBytes)
		if err != nil {
			return Region{}, err
		}
		result = merged
	}
	clear(s.levels[:])

	return result, nil
}

// MergePair merges two single-run Regions into one newly allocated contiguous
// sorted, coalesced Region. If sink implements EnsureContiguousBuildBytes(uint64) error,
// it is called with the upper-bound output byte size before merging.
func MergePair(
	codec PageCodec,
	sink Sink,
	read RunReader,
	left, right Region,
	pageBytes uint32,
) (Region, error) {
	var work pairWorkspace
	return work.merge(codec, sink, read, left, right, pageBytes)
}

// Lazily allocated on the first carry and shared across levels. Each merge
// constructs a fresh writer so a failed attempt cannot leak pending records.
type pairWorkspace struct {
	scratch, keys, pending []byte
	records                []Record
}

func (w *pairWorkspace) merge(codec PageCodec, sink Sink, read RunReader, left, right Region, pageBytes uint32) (Region, error) {
	codec, err := codec.normalized()
	if err != nil {
		return Region{}, err
	}
	if sink == nil || read == nil || pageBytes == 0 || !codec.ValidPageSize(pageBytes) ||
		uint64(pageBytes) > uint64(^uint(0)>>1)/2 || sink.MaxBuildPageBytes() < int(pageBytes) ||
		left.First.Kind != codec.PageKind || right.First.Kind != codec.PageKind || left.Runs != 1 || right.Runs != 1 ||
		left.Pages == 0 || right.Pages == 0 || left.First.Length != pageBytes ||
		right.First.Length != pageBytes {
		return Region{}, fmt.Errorf("%w: run pair", ErrInvalidWrite)
	}
	if contiguous, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		if left.Pages > (^uint64(0)-right.Pages) ||
			left.Pages+right.Pages > ^uint64(0)/uint64(pageBytes) {
			return Region{}, ErrInvalidWrite
		}
		if err := contiguous.EnsureContiguousBuildBytes((left.Pages + right.Pages) * uint64(pageBytes)); err != nil {
			return Region{}, err
		}
	}
	if w.scratch == nil {
		w.scratch = make([]byte, int(pageBytes)*2)
		w.keys = make([]byte, 0, int(pageBytes))
		w.pending = make([]byte, min(codec.MaxKeyBytes, int(pageBytes)))
		w.records = make([]Record, 0, int(pageBytes)/runRecordBytes)
	}
	scratch := w.scratch
	storeID, generation := sink.StoreIdentity(), sink.BuildGeneration()
	inputs := [2]Region{left, right}
	var spans [2]runSpan
	for i, region := range inputs {
		span, next, err := scanRunSpan(codec, read, region, 0, scratch[:pageBytes:pageBytes], storeID, generation)
		if err != nil {
			return Region{}, err
		}
		if next != region.Pages {
			return Region{}, ErrCorruptRun
		}
		spans[i] = span
	}
	var cursors [2]runCursor

	writer := orderedRunWriter{
		codec:     codec,
		sink:      sink,
		pageBytes: pageBytes,
		runID:     1,

		records:    w.records,
		keyArena:   w.keys,
		usedBytes:  runHeaderBytes,
		pendingKey: w.pending,
	}
	if err := mergeRunSpans(codec, read, spans[:], cursors[:], scratch, pageBytes, &writer); err != nil {
		return Region{}, err
	}
	return writer.region, nil
}
