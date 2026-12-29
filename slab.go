package vibemem

import (
	"sync"
)

// SlabHandle identifies a live slot within a Slab.
// The lower 32 bits store the slot index and the upper 32 bits store a
// monotonic non-zero generation counter. Zero is always invalid.
type SlabHandle uint64

func makeSlabHandle(idx, gen uint32) SlabHandle {
	return SlabHandle(gen)<<32 | SlabHandle(idx)
}

func splitSlabHandle(h SlabHandle) (idx, gen uint32) {
	return uint32(h), uint32(h >> 32)
}

// Slab is a fixed-slot allocator backed by a single anonymous mmap byte block
// (with Go heap fallback on non-Unix platforms).
//
// When threadSafe is false, the slab operates without mutex overhead for
// single-owner per-core reactor loops. When threadSafe is true, all slot
// operations and Close are serialized by an internal mutex.
type Slab struct {
	mu         sync.Mutex
	threadSafe bool
	local      LocalSlab
}

// NewSlab allocates a fixed-slot slab. Slot size is rounded up to eight bytes.
func NewSlab(slotSize, capacity int, threadSafe bool) (*Slab, error) {
	s := &Slab{threadSafe: threadSafe}
	if err := s.local.Init(slotSize, capacity); err != nil {
		return nil, err
	}
	return s, nil
}

// Alloc reserves a free slot and returns its handle and bounded mutable view.
// Warm calls perform zero heap allocations.
func (s *Slab) Alloc() (SlabHandle, []byte, bool) {
	if s == nil {
		return 0, nil, false
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.Alloc()
}

// Bytes returns the slot slice for h if the slab is open and h matches the
// slot's current generation.
func (s *Slab) Bytes(h SlabHandle) ([]byte, bool) {
	if s == nil {
		return nil, false
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.Bytes(h)
}

// Free returns the slot identified by h to the slab, poisoning its bytes when
// PoisonEnabled is true and advancing its generation (skipping 0 on wrap).
func (s *Slab) Free(h SlabHandle) error {
	if s == nil {
		return ErrClosed
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.Free(h)
}

// LiveSlots returns the number of currently allocated slots.
func (s *Slab) LiveSlots() int {
	if s == nil {
		return 0
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.live
}

// DoubleFrees returns the number of rejected double-free or invalid-handle frees.
func (s *Slab) DoubleFrees() uint64 {
	if s == nil {
		return 0
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.doubleFrees
}

// CapBytes returns the backing mapping capacity in bytes, or 0 if closed.
func (s *Slab) CapBytes() int {
	if s == nil {
		return 0
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.CapBytes()
}

// SlotSize returns the aligned byte size of each slot.
func (s *Slab) SlotSize() int {
	if s == nil {
		return 0
	}
	return s.local.slotSize
}

// Capacity returns the total slot count configured for the slab.
func (s *Slab) Capacity() int {
	if s == nil {
		return 0
	}
	return s.local.capacity
}

// Close releases the backing block. It is idempotent.
func (s *Slab) Close() error {
	if s == nil {
		return nil
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	return s.local.Close()
}
