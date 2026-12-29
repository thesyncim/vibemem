package vibemem

import (
	"errors"
	"math"
	"math/bits"
)

// ErrBatchBusy indicates that a prior batch still has outstanding buffers.
var ErrBatchBusy = errors.New("vibemem: previous batch still live")

// BatchID identifies one lifetime of a BatchSlab. It is local to that
// slab. A buffer is identified by the pair (BatchID, index).
type BatchID uint64

// BatchSlab is a single-owner pool for recurring groups of up to 64
// equal-size buffers. A group starts together but buffers may finish in
// any order. Its only lifetime metadata is a generation and one bitmap.
// Use the zero value and never copy the slab after initialization.
type BatchSlab struct {
	data          []byte
	width, stride int
	mask, live    uint64
	id            BatchID
}

// Init reserves a single mapping on Unix or a heap slice on other targets.
// Count must be in [1,64]. The slab retains storage between batches.
func (s *BatchSlab) Init(size, count int) error {
	if s == nil || s.width != 0 || size <= 0 || size > math.MaxInt-128 || count < 1 || count > 64 {
		return ErrInvalidSize
	}
	stride := (size + 7) &^ 7
	// Stagger page-sized buffers so their headers occupy different cache sets.
	if stride%4096 == 0 {
		stride += 128
	}
	if count > 1 && stride > (math.MaxInt-size)/(count-1) {
		return ErrInvalidSize
	}
	data, err := mmapAlloc((count-1)*stride + size)
	if err != nil {
		return err
	}
	s.data, s.width, s.stride = data, size, stride
	s.mask = uint64(1)<<count - 1
	return nil
}

// Begin makes every buffer live with a new generation in constant time.
// All buffers must be released before starting the next batch.
func (s *BatchSlab) Begin() (BatchID, error) {
	if s == nil || s.data == nil {
		return 0, ErrClosed
	}
	if s.live != 0 {
		return 0, ErrBatchBusy
	}
	s.id++
	if s.id == 0 {
		s.id = 1
	}
	s.live = s.mask
	return s.id, nil
}

// Bytes returns a capacity-clipped view until Release. It may contain old
// data. Only the owner calls slab methods, including Bytes.
func (s *BatchSlab) Bytes(id BatchID, index int) ([]byte, bool) {
	if s == nil || s.id != id || s.live&(uint64(1)<<uint(index)) == 0 {
		return nil, false
	}
	start := index * s.stride
	end := start + s.width
	return s.data[start:end:end], true
}

// Release ends one buffer's lifetime. A stale completion cannot release
// the same index in the next batch.
func (s *BatchSlab) Release(id BatchID, index int) error {
	if s == nil || s.data == nil {
		return ErrClosed
	}
	bit := uint64(1) << uint(index)
	if id != s.id {
		return ErrStaleHandle
	}
	if s.live&bit == 0 {
		return ErrDoubleFree
	}
	if PoisonEnabled {
		start := index * s.stride
		end := start + s.width
		poisonFill(s.data[start:end:end])
	}
	s.live &^= bit
	return nil
}

// LiveSlots returns the number of unreleased buffers.
func (s *BatchSlab) LiveSlots() int { return bits.OnesCount64(s.live) }

// CapBytes includes padding and OS page rounding.
func (s *BatchSlab) CapBytes() int { return cap(s.data) }

// Close releases storage after the final batch has drained.
func (s *BatchSlab) Close() error {
	if s == nil || s.data == nil {
		return nil
	}
	if s.live != 0 {
		return ErrLeakDetected
	}
	if err := mmapRelease(s.data); err != nil {
		return err
	}
	s.data = nil
	return nil
}
