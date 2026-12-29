package vibemem

import (
	"encoding/binary"
	"errors"
	"math"
)

var (
	// ErrWorkerFull reports exhaustion of a worker's configured size class.
	ErrWorkerFull = errors.New("vibemem: worker size class exhausted")
	// ErrReturnsFull means a remote batch was not transferred.
	ErrReturnsFull = errors.New("vibemem: return queue full")
	// ErrReturnsPending requires the owner to drain the queue before closing.
	ErrReturnsPending = errors.New("vibemem: pending worker returns")
)

// WorkerHandle is local to one Worker lifetime. Bits 63..32 are the generation,
// 31..24 the owner ID, 23..20 the size class and 19..0 the slot index.
type WorkerHandle uint64

// Owner returns the worker ID for routing remote returns.
func (h WorkerHandle) Owner() uint8 { return uint8(h >> 24) }

const (
	workerSlots = 1 << 20
	magazineLen = 16
)

// WorkerConfig sets hard capacity limits. Slots is indexed by SizeClassIndex.
// Use distinct IDs among workers that exchange handles. A queue can be bound
// to only one worker over its lifetime. Adaptive enables per-stream placement.
type WorkerConfig struct {
	ID       uint8
	Slots    [NumSizeClasses]uint32
	Adaptive bool
	Returns  *ReturnQueue
}

// Layout returns payload and metadata byte requirements before page rounding.
// Each nonempty class reserves a contiguous range in both address spaces.
func (c WorkerConfig) Layout() (payload, metadata int, err error) {
	var p, m uint64
	for class, n := range c.Slots {
		if n > workerSlots {
			return 0, 0, ErrInvalidSize
		}
		p += uint64(n) * uint64(sizeClassTable[class])
		m += uint64(n) * 8
	}
	if c.Adaptive {
		m *= 2
	}
	if p == 0 || p+m > math.MaxInt {
		return 0, 0, ErrInvalidSize
	}
	return int(p), int(m), nil
}

type magazine struct {
	stack    [magazineLen]uint32
	count    uint32
	overflow uint32 // index + 1, linked through the free slots' metadata
}
type workerClass struct {
	base, meta       int
	limit, low, high uint32
	lanes            [2]magazine
}

// Worker is a bounded, single-owner allocator. Use one zero
// value per event loop or goroutine. Never copy it after initialization.
// Only ReturnQueue.Submit is safe for other goroutines. As with LocalSlab,
// no guard pages or redzones are installed. Free honors mempoison.
type Worker struct {
	payload, meta           []byte
	queue                   *ReturnQueue
	id                      uint8
	adaptive, owned, closed bool
	shift                   uint
	epoch                   uint32
	live, liveBytes         int
	allocs, frees           uint64
	scores                  [256]uint8
	classes                 [NumSizeClasses]workerClass
}

// Init reserves separate anonymous payload and metadata mappings on Unix.
// Physical pages are touched on demand. Other targets use heap slices.
func (w *Worker) Init(c WorkerConfig) error {
	if w == nil || w.closed || w.payload != nil {
		return ErrInvalidSize
	}
	p, m, err := c.Layout()
	if err != nil {
		return err
	}
	buf, err := mmapAlloc(p)
	if err != nil {
		return err
	}
	meta, err := mmapAlloc(m)
	if err != nil {
		_ = mmapRelease(buf)
		return err
	}
	if err = w.bind(c, buf[:p], meta[:m], true); err != nil {
		_ = mmapRelease(meta)
		_ = mmapRelease(buf)
	}
	return err
}

// InitRegion partitions caller storage into disjoint payload and metadata
// ranges. Pass at least the sum returned by Layout. The worker exclusively
// borrows the region until Close. Only metadata is cleared.
func (w *Worker) InitRegion(c WorkerConfig, region []byte) error {
	if w == nil || w.closed || w.payload != nil {
		return ErrInvalidSize
	}
	p, m, err := c.Layout()
	if err != nil || len(region) < p+m {
		return ErrInvalidSize
	}
	return w.bind(c, region[:p:p], region[p:p+m:p+m], false)
}
func (w *Worker) bind(c WorkerConfig, buf, meta []byte, owned bool) error {
	if c.Returns != nil && !c.Returns.bind(c.ID) {
		return ErrInvalidSize
	}
	if !owned {
		clear(meta)
	}
	w.payload, w.meta, w.queue, w.id = buf, meta, c.Returns, c.ID
	w.owned, w.adaptive, w.shift = owned, c.Adaptive, 3
	if c.Adaptive {
		w.shift = 4
	}
	var p, m int
	for i, n := range c.Slots {
		b := &w.classes[i]
		b.base, b.meta, b.limit, b.high = p, m, n, n
		p += int(n) * sizeClassTable[i]
		m += int(n) << w.shift
	}
	return nil
}

// Alloc requests a clipped buffer on the default stream. There is no implicit
// fallback, remote polling, lock acquisition or heap growth on exhaustion.
func (w *Worker) Alloc(size int) (WorkerHandle, []byte, error) { return w.AllocFor(0, size) }

// AllocFor supplies a stable application stream (for example parser scratch
// or session state). Adaptive workers learn which streams survive two epochs.
// Opposite ends of each class serve the two lifetimes without a fixed split.
func (w *Worker) AllocFor(stream uint8, size int) (WorkerHandle, []byte, error) {
	if w == nil || w.closed || w.payload == nil {
		return 0, nil, ErrClosed
	}
	class, ok := SizeClassIndex(size)
	if !ok {
		return 0, nil, ErrInvalidSize
	}
	b := &w.classes[class]
	lane := uint8(0)
	if w.adaptive && w.scores[stream] >= 2 {
		lane = 1
	}
	mag := &b.lanes[lane]
	if mag.count == 0 {
		if !w.refill(b, lane) {
			lane ^= 1
			mag = &b.lanes[lane]
			if mag.count == 0 && !w.refill(b, lane) {
				return 0, nil, ErrWorkerFull
			}
		}
	}
	mag.count--
	i := mag.stack[mag.count]
	off := b.meta + (int(i) << w.shift)
	gen := binary.LittleEndian.Uint32(w.meta[off:])
	if gen == 0 {
		gen = 1
	}
	binary.LittleEndian.PutUint64(w.meta[off:], uint64(gen)|uint64(size)<<32)
	if w.adaptive {
		binary.LittleEndian.PutUint32(w.meta[off+8:], w.epoch)
		w.meta[off+12], w.meta[off+13] = stream, lane
	}
	start := b.base + int(i)*sizeClassTable[class]
	end := start + size
	w.live++
	w.liveBytes += size
	w.allocs++
	h := WorkerHandle(uint64(gen)<<32 | uint64(w.id)<<24 | uint64(class)<<20 | uint64(i))
	return h, w.payload[start:end:end], nil
}

func (w *Worker) refill(b *workerClass, lane uint8) bool {
	m := &b.lanes[lane]
	for m.overflow != 0 && m.count < magazineLen {
		i := m.overflow - 1
		m.overflow = binary.LittleEndian.Uint32(w.meta[b.meta+(int(i)<<w.shift)+4:]) &^ freeLink
		m.stack[m.count] = i
		m.count++
	}
	if m.count > 0 {
		return true
	}
	n := min(uint32(magazineLen), b.high-b.low)
	if n == 0 {
		return false
	}
	// Reserve a consecutive batch, consumed in address order.
	if lane == 0 {
		for j := range n {
			m.stack[n-j-1] = b.low + j
		}
		b.low += n
	} else {
		b.high -= n
		for j := range n {
			m.stack[j] = b.high + j
		}
	}
	m.count = n
	return true
}

func (w *Worker) resolve(h WorkerHandle) (b *workerClass, i uint32, off, size int) {
	class := uint32(h) >> 20 & 15
	i = uint32(h) & (workerSlots - 1)
	if h.Owner() != w.id || class >= NumSizeClasses {
		return nil, 0, 0, 0
	}
	b = &w.classes[class]
	if i >= b.limit {
		return nil, 0, 0, 0
	}
	off = b.meta + (int(i) << w.shift)
	word := binary.LittleEndian.Uint64(w.meta[off:])
	n := uint32(word >> 32)
	if uint32(word) != uint32(h>>32) || n == 0 || n&freeLink != 0 {
		return nil, 0, 0, 0
	}
	return b, i, off, int(n)
}

// Bytes resolves a live handle. The view expires at Free or transfer.
func (w *Worker) Bytes(h WorkerHandle) ([]byte, bool) {
	if w == nil || w.closed || w.payload == nil {
		return nil, false
	}
	b, i, _, n := w.resolve(h)
	if b == nil {
		return nil, false
	}
	start := b.base + int(i)*sizeClassTable[uint32(h)>>20&15]
	return w.payload[start : start+n : start+n], true
}

// Free releases an owner-local allocation and invalidates its generation.
func (w *Worker) Free(h WorkerHandle) error {
	if w == nil || w.closed || w.payload == nil {
		return ErrClosed
	}
	b, i, off, n := w.resolve(h)
	if b == nil {
		return ErrDoubleFree
	}
	lane := uint8(0)
	if w.adaptive {
		stream := w.meta[off+12]
		lane = w.meta[off+13]
		age := w.epoch - binary.LittleEndian.Uint32(w.meta[off+8:])
		if age >= 2 {
			w.scores[stream] = min(3, w.scores[stream]+2)
		} else if w.scores[stream] != 0 {
			w.scores[stream]--
		}
	}
	if PoisonEnabled {
		width := sizeClassTable[uint32(h)>>20&15]
		start := b.base + int(i)*width
		poisonFill(w.payload[start : start+width : start+width])
	}
	gen := uint32(h>>32) + 1
	if gen == 0 {
		gen = 1
	}
	m := &b.lanes[lane]
	link := freeLink
	if m.count < magazineLen {
		m.stack[m.count] = i
		m.count++
	} else {
		link |= m.overflow
		m.overflow = i + 1
	}
	binary.LittleEndian.PutUint64(w.meta[off:], uint64(gen)|uint64(link)<<32)
	w.live--
	w.liveBytes -= n
	w.frees++
	return nil
}

// AdvanceEpoch marks an application lifetime boundary, such as a completed
// query. Observations are taken when the owner frees or drains a slot.
func (w *Worker) AdvanceEpoch() { w.epoch++ }

// WorkerStats reports owner-local counters. Reserved bytes include page
// rounding for owned mappings. LiveBytes counts requested bytes.
type WorkerStats struct {
	LiveObjects, LiveBytes, PayloadBytes, MetadataBytes int
	Allocs, Frees                                       uint64
}

func (w *Worker) Stats() WorkerStats {
	if w == nil {
		return WorkerStats{}
	}
	return WorkerStats{w.live, w.liveBytes, cap(w.payload), cap(w.meta), w.allocs, w.frees}
}

// Close refuses to unmap outstanding views. Drain remote returns first.
// Caller-owned storage is detached and never unmapped.
func (w *Worker) Close() error {
	if w == nil || w.payload == nil && w.meta == nil {
		return nil
	}
	if !w.closed {
		if w.live != 0 {
			return ErrLeakDetected
		}
		if w.queue != nil && !w.queue.shutdown(w.id) {
			return ErrReturnsPending
		}
		w.closed = true
	}
	if w.owned {
		if err := mmapRelease(w.payload); err != nil {
			return err
		}
		w.payload = nil
		if err := mmapRelease(w.meta); err != nil {
			return err
		}
	}
	w.payload, w.meta = nil, nil
	return nil
}
