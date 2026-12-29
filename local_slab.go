package vibemem

import (
	"encoding/binary"
	"math"
)

// LocalSlab is a fixed-capacity, single-owner slab. Initialize a zero value
// with Init. Never copy it after initialization or use it concurrently.
// Handles are local to one slab. Release all views before Free or Close.
// On Unix the slots and their metadata occupy one anonymous mapping.
// Alloc, Bytes and Free take no locks and perform no system calls.
type LocalSlab struct {
	data                     []byte
	slotSize, capacity, live int
	high, head               uint32
	doubleFrees              uint64
}

const endSlot = math.MaxUint32

// Init reserves capacity slots of slotSize rounded up to eight bytes, plus
// eight metadata bytes per slot. A slab may only be initialized once.
func (s *LocalSlab) Init(slotSize, capacity int) error {
	if s == nil || s.capacity != 0 || slotSize <= 0 || slotSize > math.MaxInt-15 || capacity <= 0 || uint64(capacity) > math.MaxUint32 {
		return ErrInvalidSize
	}
	aligned := (slotSize + 7) &^ 7
	if capacity > math.MaxInt/(aligned+8) {
		return ErrInvalidSize
	}
	data, err := mmapAlloc(capacity * (aligned + 8))
	if err != nil {
		return err
	}
	*s = LocalSlab{data: data, slotSize: aligned, capacity: capacity, head: endSlot}
	return nil
}

// Each slot's metadata holds generation and next free index. A self-link
// marks a live slot. Untouched slots at or above high need no initialization.
func (s *LocalSlab) meta(i uint32) []byte {
	off := s.capacity*s.slotSize + int(i)*8
	return s.data[off : off+8 : off+8]
}
func (s *LocalSlab) view(i uint32) []byte {
	start := int(i) * s.slotSize
	end := start + s.slotSize
	return s.data[start:end:end]
}

// Alloc returns a clipped slot or false if unavailable.
func (s *LocalSlab) Alloc() (SlabHandle, []byte, bool) {
	if s == nil || s.data == nil || s.live == s.capacity {
		return 0, nil, false
	}
	i := s.head
	gen := uint32(1)
	if i == endSlot {
		i = s.high
		s.high++
	} else {
		m := s.meta(i)
		gen = binary.LittleEndian.Uint32(m)
		s.head = binary.LittleEndian.Uint32(m[4:])
	}
	binary.LittleEndian.PutUint64(s.meta(i), uint64(i)<<32|uint64(gen))
	s.live++
	return makeSlabHandle(i, gen), s.view(i), true
}

func (s *LocalSlab) valid(i, g uint32) bool {
	return g != 0 && i < s.high && binary.LittleEndian.Uint64(s.meta(i)) == uint64(i)<<32|uint64(g)
}

// Bytes resolves a currently occupied slot.
func (s *LocalSlab) Bytes(h SlabHandle) ([]byte, bool) {
	i, g := splitSlabHandle(h)
	if s == nil || s.data == nil || !s.valid(i, g) {
		return nil, false
	}
	return s.view(i), true
}

// Free invalidates h and returns its slot to the local free list.
func (s *LocalSlab) Free(h SlabHandle) error {
	if s == nil || s.data == nil {
		return ErrClosed
	}
	i, g := splitSlabHandle(h)
	if !s.valid(i, g) {
		s.doubleFrees++
		return ErrDoubleFree
	}
	poisonFill(s.view(i))
	g++
	if g == 0 {
		g = 1
	}
	binary.LittleEndian.PutUint64(s.meta(i), uint64(s.head)<<32|uint64(g))
	s.head = i
	s.live--
	return nil
}

// LiveSlots returns the number of outstanding slots.
func (s *LocalSlab) LiveSlots() int {
	if s == nil {
		return 0
	}
	return s.live
}

// CapBytes includes metadata and OS page rounding.
func (s *LocalSlab) CapBytes() int {
	if s == nil {
		return 0
	}
	return cap(s.data)
}

// Close releases the mapping and invalidates every outstanding handle.
func (s *LocalSlab) Close() error {
	if s == nil || s.data == nil {
		return nil
	}
	if err := mmapRelease(s.data); err != nil {
		return err
	}
	s.data = nil
	s.live = 0
	return nil
}

// Reissue starts a fresh lifetime at the same address once the owner has
// recovered exclusive access. It invalidates h and all previous views.
// Like Free followed by Alloc, it does not promise zero-filled storage.
func (s *LocalSlab) Reissue(h SlabHandle) (SlabHandle, []byte, bool) {
	i, g := splitSlabHandle(h)
	if s == nil || s.data == nil || !s.valid(i, g) {
		return 0, nil, false
	}
	p := s.view(i)
	poisonFill(p)
	g = max(1, g+1)
	binary.LittleEndian.PutUint32(s.meta(i), g)
	return makeSlabHandle(i, g), p, true
}
