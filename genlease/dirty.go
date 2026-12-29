package genlease

import (
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrDirtySetFull reports that the bounded dirty set reached capacity
	// before draining, providing explicit foreground backpressure.
	ErrDirtySetFull = errors.New("vibemem/genlease: dirty set is full")
	// ErrReconcileStarved reports that bounded reconciliation exhausted its
	// configured round budget while dirty work remained.
	ErrReconcileStarved = errors.New("vibemem/genlease: reconciliation starved")
)

// DirtySet is a fixed-memory coalescing set of immutable identities dirtied
// while a replacement generation is copied. A full set rejects updates before
// visibility, providing explicit foreground backpressure rather than losing
// reconciliation work.
//
// Safe for concurrent use by multiple observers and a single reconciler.
type DirtySet struct {
	mu         sync.Mutex
	entries    []uint64
	used       int
	generation uint64
	topology   bool
}

// NewDirtySet allocates a bounded coalescing dirty set. capacity must be a
// positive power of two.
func NewDirtySet(capacity int) (*DirtySet, error) {
	if capacity < 1 || capacity&(capacity-1) != 0 {
		return nil, fmt.Errorf("%w: dirty-set capacity %d", ErrInvalidArgument, capacity)
	}
	return &DirtySet{entries: make([]uint64, capacity)}, nil
}

func mixHash(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func (s *DirtySet) markLocked(id uint64) error {
	// Stored values are biased so zero remains the empty marker.
	if id == ^uint64(0) {
		return fmt.Errorf("%w: dirty identity", ErrInvalidArgument)
	}
	value := id + 1
	mask := uint64(len(s.entries) - 1)
	for probe := uint64(0); probe < uint64(len(s.entries)); probe++ {
		at := (mixHash(id) + probe) & mask
		if s.entries[at] == value {
			return nil
		}
		if s.entries[at] == 0 {
			s.entries[at] = value
			s.used++
			return nil
		}
	}
	return ErrDirtySetFull
}

// Mark coalesces one identity without allocating.
func (s *DirtySet) Mark(id uint64, generation uint64) error {
	if s == nil || generation == 0 {
		return fmt.Errorf("%w: dirty mark", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.markLocked(id); err != nil {
		return err
	}
	if generation > s.generation {
		s.generation = generation
	}
	return nil
}

// MarkTopology conservatively requests a complete rooted revalidation when a
// publication has no key-local descriptor or changes routing itself.
func (s *DirtySet) MarkTopology(generation uint64) error {
	if s == nil || generation == 0 {
		return fmt.Errorf("%w: topology mark", ErrInvalidArgument)
	}
	s.mu.Lock()
	s.topology = true
	if generation > s.generation {
		s.generation = generation
	}
	s.mu.Unlock()
	return nil
}

// Observe records all mutation keys emitted by visit atomically under the dirty
// set lock. route maps each canonical mutation key to its immutable identity.
// If visit emits zero keys, a topology revalidation is conservatively marked.
func (s *DirtySet) Observe(
	generation uint64,
	route func(key []byte) (uint64, bool),
	visit func(onKey func(key []byte) error) error,
) error {
	if s == nil || route == nil || visit == nil || generation == 0 {
		return fmt.Errorf("%w: publication observer", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	mutations := 0
	err := visit(func(key []byte) error {
		mutations++
		id, ok := route(key)
		if !ok {
			return fmt.Errorf("%w: publication route", ErrInvalidArgument)
		}
		return s.markLocked(id)
	})
	if err != nil {
		return err
	}
	if mutations == 0 {
		s.topology = true
	}
	if generation > s.generation {
		s.generation = generation
	}
	return nil
}

// Drain appends the current coalesced identities into caller-owned dst and
// atomically begins the next reconciliation round. topology means the caller
// must also revalidate the complete root/router vector. No steady allocation
// occurs when dst has capacity s.Capacity().
func (s *DirtySet) Drain(dst []uint64) (ids []uint64, generation uint64, topology bool) {
	if s == nil {
		return dst, 0, false
	}
	s.mu.Lock()
	for at, value := range s.entries {
		if value != 0 {
			dst = append(dst, value-1)
			s.entries[at] = 0
		}
	}
	generation, topology = s.generation, s.topology
	s.used, s.topology = 0, false
	s.mu.Unlock()
	return dst, generation, topology
}

// Capacity returns the fixed entry capacity of the dirty set.
func (s *DirtySet) Capacity() int {
	if s == nil {
		return 0
	}
	return len(s.entries)
}

// ReconcileStats summarizes work performed by DirtySet.Reconcile.
type ReconcileStats struct {
	Rounds                int
	Recopied              int
	TopologyRevalidations int
	ObservedGeneration    uint64
}

// Reconcile drains bounded dirty rounds outside the final writer fence. New
// publications observed during callbacks enter the next round. Exhausting
// maxRounds returns ErrReconcileStarved and preserves remaining work for a
// subsequent retry.
func (s *DirtySet) Reconcile(
	maxRounds int,
	scratch []uint64,
	recopy func(id uint64) error,
	revalidateTopology func() error,
) (ReconcileStats, error) {
	var stats ReconcileStats
	if s == nil || maxRounds < 1 || cap(scratch) < s.Capacity() ||
		recopy == nil || revalidateTopology == nil {
		return stats, fmt.Errorf("%w: reconcile", ErrInvalidArgument)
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
		// Preserve the terminal work for a later backed-off retry. Re-marking can
		// only fail if callbacks concurrently refilled the entire bounded set;
		// that is already explicit queue backpressure and the caller aborts.
		for _, id := range ids {
			if err := s.Mark(id, max(stats.ObservedGeneration, 1)); err != nil {
				return stats, errors.Join(ErrReconcileStarved, err)
			}
		}
		if topology {
			s.mu.Lock()
			s.topology = true
			s.mu.Unlock()
		}
		return stats, ErrReconcileStarved
	}
	return stats, nil
}
