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
// runs immediately until an empty slot is reached.
func (s *RunSet) Add(run Region) error {
	if s == nil || run.Runs != 1 || run.Pages == 0 ||
		run.First.Kind != s.codec.PageKind || run.First.Length != s.pageBytes {
		return fmt.Errorf("%w: run set add", ErrInvalidWrite)
	}
	for level := range s.levels {
		if s.levels[level].Pages == 0 {
			s.levels[level] = run
			return nil
		}
		merged, err := MergePair(s.codec, s.sink, s.read, s.levels[level], run, s.pageBytes)
		if err != nil {
			return err
		}
		s.levels[level] = Region{}
		run = merged
	}
	return fmt.Errorf("%w: run set levels exhausted", ErrInvalidWrite)
}

// Finish merges all occupied ladder levels into a single sorted, coalesced Region.
func (s *RunSet) Finish() (Region, error) {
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
			s.levels[level] = Region{}
			continue
		}
		merged, err := MergePair(s.codec, s.sink, s.read, s.levels[level], result, s.pageBytes)
		if err != nil {
			return Region{}, err
		}
		s.levels[level] = Region{}
		result = merged
	}
	if result.Pages == 0 {
		return Region{}, nil
	}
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
	codec, err := codec.normalized()
	if err != nil {
		return Region{}, err
	}
	if sink == nil || read == nil || left.Runs != 1 || right.Runs != 1 ||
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
	scratch := make([]byte, int(pageBytes)*3)
	storeID, generation := sink.StoreIdentity(), sink.BuildGeneration()
	inputs := [2]Region{left, right}
	var spans [2]runSpan
	for i, region := range inputs {
		span, next, err := scanRunSpan(codec, read, region, 0, scratch[:pageBytes], storeID, generation)
		if err != nil {
			return Region{}, err
		}
		if next != region.Pages {
			return Region{}, ErrCorruptRun
		}
		spans[i] = span
	}
	var cursors [2]runCursor
	var output Region
	writer := orderedRunWriter{
		codec:      codec,
		sink:       sink,
		pageBytes:  pageBytes,
		runID:      1,
		region:     &output,
		records:    make([]Record, 0, int(pageBytes)/runRecordBytes),
		keyArena:   make([]byte, 0, int(pageBytes)),
		usedBytes:  runHeaderBytes,
		pendingKey: make([]byte, codec.MaxKeyBytes),
	}
	if err := mergeRunSpans(codec, read, spans[:], cursors[:], scratch[pageBytes:], pageBytes, &writer); err != nil {
		return Region{}, err
	}
	return output, nil
}
