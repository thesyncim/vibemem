package genmigrate

import (
	"errors"
	"fmt"
	"sync"

	"github.com/thesyncim/vibemem/genlease"
)

// ReconcileStats summarizes work performed by DirtySet.Reconcile.
type ReconcileStats = genlease.ReconcileStats

// DecodePublicationFunc decodes a canonical publication descriptor and invokes
// onKey for each mutation key in order. Returning a non-nil error from onKey
// aborts decoding immediately. It returns the number of mutations visited.
type DecodePublicationFunc func(descriptor []byte, onKey func(key []byte) error) (mutations int, err error)

// DirtySet wraps genlease.DirtySet with atomic multi-key publication
// observation and genmigrate error mapping. mu serializes ObservePublication
// against Drain without allocating iterator closures per mutation.
type DirtySet struct {
	mu    sync.Mutex
	inner *genlease.DirtySet
}

func mapDirtyErr(err error) error {
	if errors.Is(err, genlease.ErrDirtySetFull) {
		return ErrQueueFull
	}
	if errors.Is(err, genlease.ErrInvalidArgument) {
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return err
}

// NewDirtySet allocates a bounded coalescing dirty set. capacity must be a
// positive power of two.
func NewDirtySet(capacity int) (*DirtySet, error) {
	ds, err := genlease.NewDirtySet(capacity)
	if err != nil {
		return nil, mapDirtyErr(err)
	}
	return &DirtySet{inner: ds}, nil
}

// Mark coalesces one source identity without allocating.
func (s *DirtySet) Mark(id uint64, generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration dirty mark", ErrInvalidWrite)
	}
	s.mu.Lock()
	err := s.inner.Mark(id, generation)
	s.mu.Unlock()
	return mapDirtyErr(err)
}

// MarkTopology conservatively requests a complete rooted revalidation.
func (s *DirtySet) MarkTopology(generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration topology mark", ErrInvalidWrite)
	}
	s.mu.Lock()
	err := s.inner.MarkTopology(generation)
	s.mu.Unlock()
	return mapDirtyErr(err)
}

// ObservePublication returns a committer observer that decodes each canonical
// publication descriptor via decode and routes every key to its immutable
// source identity via route. Empty descriptors request topology revalidation.
func (s *DirtySet) ObservePublication(
	decode DecodePublicationFunc,
	route func(key []byte) (uint64, bool),
) func(uint64, []byte) error {
	return func(generation uint64, descriptor []byte) error {
		if s == nil || decode == nil || route == nil || generation == 0 {
			return fmt.Errorf("%w: migration publication observer", ErrInvalidWrite)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		mutations, err := decode(descriptor, func(key []byte) error {
			id, ok := route(key)
			if !ok {
				return fmt.Errorf("%w: migration publication route", ErrInvalidWrite)
			}
			return mapDirtyErr(s.inner.Mark(id, generation))
		})
		if err != nil {
			return err
		}
		if mutations == 0 {
			return mapDirtyErr(s.inner.MarkTopology(generation))
		}
		return nil
	}
}

// Drain appends the current coalesced identities into caller-owned dst.
func (s *DirtySet) Drain(dst []uint64) ([]uint64, uint64, bool) {
	if s == nil {
		return dst, 0, false
	}
	s.mu.Lock()
	ids, generation, topology := s.inner.Drain(dst)
	s.mu.Unlock()
	return ids, generation, topology
}

// Capacity returns the fixed entry capacity of the dirty set.
func (s *DirtySet) Capacity() int {
	if s == nil {
		return 0
	}
	return s.inner.Capacity()
}

// Reconcile drains bounded dirty rounds outside the final writer fence.
func (s *DirtySet) Reconcile(
	maxRounds int,
	scratch []uint64,
	recopy func(id uint64) error,
	revalidateTopology func() error,
) (ReconcileStats, error) {
	var stats ReconcileStats
	if s == nil || maxRounds < 1 || cap(scratch) < s.Capacity() ||
		recopy == nil || revalidateTopology == nil {
		return stats, fmt.Errorf("%w: migration reconcile", ErrInvalidWrite)
	}
	for round := 0; round < maxRounds; round++ {
		ids, generation, topology := s.Drain(scratch[:0])
		if generation > stats.ObservedGeneration {
			stats.ObservedGeneration = generation
		}
		if len(ids) == 0 && !topology {
			return stats, nil
		}
		stats.Rounds++
		if topology {
			if err := revalidateTopology(); err != nil {
				return stats, err
			}
			stats.TopologyRevalidations++
		}
		for _, id := range ids {
			if err := recopy(id); err != nil {
				return stats, err
			}
			stats.Recopied++
		}
	}
	ids, _, topology := s.Drain(scratch[:0])
	if len(ids) != 0 || topology {
		gen := max(stats.ObservedGeneration, 1)
		for _, id := range ids {
			if err := s.Mark(id, gen); err != nil {
				return stats, errors.Join(ErrStarved, err)
			}
		}
		if topology {
			if err := s.MarkTopology(gen); err != nil {
				return stats, errors.Join(ErrStarved, err)
			}
		}
		return stats, ErrStarved
	}
	return stats, nil
}
