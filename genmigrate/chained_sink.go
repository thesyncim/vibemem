package genmigrate

import (
	"fmt"
	"os"
)

// StagingGrowFunc reserves a new staging extent large enough for
// minimumDataBytes and minimumLogicalIDs and returns the updated manifest.
type StagingGrowFunc func(
	minimumDataBytes, minimumLogicalIDs uint64,
) (Reservation, Manifest, error)

// ChainedSink streams graph, index, and catalog pages across independently
// admitted staging extents. It retains only one caller-supplied scratch window
// and one bounded current extent, never sizing an arena from source FileEnd.
type ChainedSink struct {
	file                        *os.File
	storeID                     [16]byte
	generation                  uint64
	pageSize, maxChunkBytes     uint32
	nextChunkBytes              uint64
	logicalIDsPerChunk          uint64
	grow                        StagingGrowFunc
	scratch                     []byte
	cfg                         Config
	writer                      *UnrootedWriter
	nextLogicalID, finalFileEnd uint64
	allocatedBytes              uint64
	scratchUsed                 int
	unreachable                 []FreeExtent
}

// NewChainedSink constructs a ChainedSink backed by file and grow.
func NewChainedSink(
	file *os.File,
	storeID [16]byte,
	generation uint64,
	pageSize, chunkBytes uint32,
	logicalIDsPerChunk uint64,
	scratch []byte,
	grow StagingGrowFunc,
	cfg Config,
) (*ChainedSink, error) {
	if file == nil || storeID == ([16]byte{}) || generation == 0 ||
		!cfg.validPhysicalPageSize(pageSize) || chunkBytes < pageSize ||
		uint64(chunkBytes)%uint64(pageSize) != 0 || logicalIDsPerChunk == 0 ||
		len(scratch) < int(pageSize) || grow == nil {
		return nil, fmt.Errorf("%w: migration chained sink", ErrInvalidWrite)
	}
	return &ChainedSink{
		file:               file,
		storeID:            storeID,
		generation:         generation,
		pageSize:           pageSize,
		maxChunkBytes:      chunkBytes,
		nextChunkBytes:     min(uint64(chunkBytes), max(uint64(pageSize), uint64(64<<10))),
		logicalIDsPerChunk: logicalIDsPerChunk,
		scratch:            scratch,
		grow:               grow,
		cfg:                cfg,
	}, nil
}

// UnreachableExtents returns external-sort run and extent-padding pages written
// so far, in write order with adjacent extents merged.
func (s *ChainedSink) UnreachableExtents() []FreeExtent {
	return s.unreachable
}

func (s *ChainedSink) recordUnreachable(offset, length uint64) {
	if n := len(s.unreachable); n != 0 && s.unreachable[n-1].Offset+s.unreachable[n-1].Length == offset {
		s.unreachable[n-1].Length += length
		return
	}
	s.unreachable = append(s.unreachable, FreeExtent{Offset: offset, Length: length})
}

type chainedPage struct {
	owner *ChainedSink
	ref   PageRef
	image []byte
}

func (p *chainedPage) Bytes() []byte { return p.image }
func (p *chainedPage) Ref() PageRef  { return p.ref }
func (p *chainedPage) Stage() error {
	if p == nil || p.owner == nil || p.owner.writer == nil ||
		p.ref.Offset != p.owner.writer.reservation.Offset+p.owner.writer.written {
		return ErrBatchState
	}
	if err := p.owner.writer.Append(p.ref, p.image); err != nil {
		return err
	}
	if p.owner.writer.written == p.owner.allocatedBytes {
		p.owner.scratchUsed = 0
	}
	return nil
}

// AllocatePage reserves the next sequential page in the current staging extent,
// growing to a new extent when necessary.
func (s *ChainedSink) AllocatePage(kind PageKind, length uint32, logicalID uint64) (BuildPage, error) {
	if s == nil {
		return nil, ErrBatchState
	}
	q := s.cfg.quantum()
	if length == 0 || int(length) > len(s.scratch)-s.scratchUsed || length%q != 0 {
		return nil, ErrBatchState
	}
	if err := s.EnsureContiguousBuildBytes(uint64(length)); err != nil {
		return nil, err
	}
	if logicalID == 0 {
		logicalID = s.nextLogicalID
		s.nextLogicalID++
	} else if logicalID >= s.nextLogicalID {
		return nil, fmt.Errorf("%w: migration replacement logical id", ErrInvalidWrite)
	}
	ref := PageRef{
		Offset:     s.writer.reservation.Offset + s.allocatedBytes,
		LogicalID:  logicalID,
		Generation: s.generation,
		Length:     length,
		Kind:       kind,
	}
	image := s.scratch[s.scratchUsed : s.scratchUsed+int(length) : s.scratchUsed+int(length)]
	clear(image)
	if kind == s.cfg.Kinds.ExactRun {
		s.recordUnreachable(ref.Offset, uint64(length))
	}
	s.scratchUsed += int(length)
	s.allocatedBytes += uint64(length)
	return &chainedPage{owner: s, ref: ref, image: image}, nil
}

// EnsureContiguousBuildBytes guarantees at least minimum contiguous bytes remain
// in the current extent, sealing it with padding pages and growing if needed.
func (s *ChainedSink) EnsureContiguousBuildBytes(minimum uint64) error {
	if s == nil || minimum == 0 || minimum%uint64(s.pageSize) != 0 {
		return ErrBatchState
	}
	if s.writer != nil && minimum <= s.writer.reservation.Length-s.allocatedBytes {
		return nil
	}
	if s.writer != nil && s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	if s.writer != nil {
		if err := s.sealCurrentExtent(); err != nil {
			return err
		}
	}
	request := max(minimum, s.nextChunkBytes)
	request = min(request, uint64(s.maxChunkBytes))
	request = max(request, minimum)
	logicalIDs := max(s.logicalIDsPerChunk, request/uint64(s.pageSize))
	reservation, manifest, err := s.grow(request, logicalIDs)
	if err != nil {
		return err
	}
	if reservation.Length < request || reservation.Offset == 0 ||
		reservation.FirstLogicalID == 0 || reservation.LogicalIDCount < logicalIDs {
		return fmt.Errorf("%w: migration chained growth witness", ErrInvalidWrite)
	}
	writer, err := NewUnrootedWriter(s.file, reservation, s.storeID, s.generation, 0, s.cfg)
	if err != nil {
		return err
	}
	s.writer = writer
	s.allocatedBytes = 0
	s.scratchUsed = 0
	s.nextLogicalID = reservation.FirstLogicalID
	s.finalFileEnd = manifest.TargetFileEnd
	if s.nextChunkBytes < uint64(s.maxChunkBytes) {
		s.nextChunkBytes = min(uint64(s.maxChunkBytes), s.nextChunkBytes<<1)
	}
	return nil
}

func (s *ChainedSink) sealCurrentExtent() error {
	if s == nil || s.writer == nil || s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	page := s.scratch[:s.pageSize]
	for s.writer.written < s.writer.reservation.Length {
		clear(page)
		ref := PageRef{
			Offset:     s.writer.reservation.Offset + s.writer.written,
			LogicalID:  s.nextLogicalID,
			Generation: s.generation,
			Length:     s.pageSize,
			Kind:       s.cfg.Kinds.Padding,
		}
		if _, err := s.cfg.initPage(page, PageHeader{
			StoreID:    s.storeID,
			Generation: s.generation,
			LogicalID:  ref.LogicalID,
			PageSize:   s.pageSize,
			Kind:       s.cfg.Kinds.Padding,
		}); err != nil {
			return err
		}
		if err := s.cfg.seal(page); err != nil {
			return err
		}
		if err := s.writer.Append(ref, page); err != nil {
			return err
		}
		s.recordUnreachable(ref.Offset, uint64(s.pageSize))
		s.nextLogicalID++
	}
	s.allocatedBytes = s.writer.written
	s.scratchUsed = 0
	return nil
}

// StoreIdentity returns the store UUID bound to this sink.
func (s *ChainedSink) StoreIdentity() [16]byte { return s.storeID }

// BuildGeneration returns the target generation being built.
func (s *ChainedSink) BuildGeneration() uint64 { return s.generation }

// BuildFileEnd returns the highest published target file end seen from grow.
func (s *ChainedSink) BuildFileEnd() uint64 { return s.finalFileEnd }

// BuildNextLogicalID returns the next unallocated logical page ID in the current extent.
func (s *ChainedSink) BuildNextLogicalID() uint64 { return s.nextLogicalID }

// MaxBuildPageBytes returns the capacity of the scratch window.
func (s *ChainedSink) MaxBuildPageBytes() int { return len(s.scratch) }

// Sync seals any trailing space in the current extent with padding pages and
// flushes the backing file to durable storage.
func (s *ChainedSink) Sync() error {
	if s == nil || s.writer != nil && s.allocatedBytes != s.writer.written {
		return ErrBatchState
	}
	if s.writer == nil {
		return nil
	}
	if err := s.sealCurrentExtent(); err != nil {
		return err
	}
	return s.writer.Sync()
}
