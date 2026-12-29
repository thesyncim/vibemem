package vibemem

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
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

const workerSlots = 1 << 20

// WorkerConfig sets hard capacity limits. Slots is indexed by SizeClassIndex.
// Use distinct IDs among workers that exchange handles. A queue can be bound
// to only one worker over its lifetime. Adaptive enables per-stream placement.
type WorkerConfig struct {
	ID       uint8
	Slots    [NumSizeClasses]uint32
	Adaptive bool
	Returns  *ReturnQueue
}

// Layout returns exact byte requirements for InitRegion. InitFixed also
// rounds each mapping up to a page. For Init, use Stats to track actual
// mappings including block padding and page rounding.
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

const workerBlocks = 64

type workerClass struct {
	blockBase, blockSlots uint32
	inverse               uint64
	base, meta, stride    int
	colorMask             uint32
	limit, low, high      uint32
	lanes                 [2]uint64 // free heads hold generation and slot, zero means empty
}

// Worker is a bounded, single-owner allocator. Use one zero
// value per event loop or goroutine. Never copy it after initialization.
// Only ReturnQueue.Submit and SubmitOne may run concurrently. Like LocalSlab,
// Worker has no guard pages or redzones. Free honors mempoison.
type Worker struct {
	payload, meta           []byte
	queue                   *ReturnQueue
	id                      uint8
	adaptive, owned, closed bool
	shift                   uint
	epoch                   uint32
	liveBytes               int
	allocs, frees           uint64
	scores                  [256]uint8
	classes                 [NumSizeClasses]workerClass
	blocks                  [workerBlocks][]byte
}

// Init creates a worker with separate payload and metadata mappings on Unix.
// On 64-bit Unix, mixed-size configurations above 1 MiB map payload blocks
// on first use. All other configurations reserve their payload up front.
// Use InitFixed to finish all mapping before serving requests.
func (w *Worker) Init(c WorkerConfig) error {
	return w.initMapped(c, true)
}

// InitFixed reserves the entire payload up front. Alloc and Free never map
// memory. Like Init, this uses heap slices on targets without mmap.
func (w *Worker) InitFixed(c WorkerConfig) error { return w.initMapped(c, false) }

func (w *Worker) initMapped(c WorkerConfig, grow bool) error {
	if w == nil || w.closed || w.meta != nil {
		return ErrInvalidSize
	}
	p, m, err := c.Layout()
	if err != nil {
		return err
	}
	classes := 0
	for _, n := range c.Slots {
		if n > 0 {
			classes++
		}
	}
	// On 32-bit systems keep the fixed layout so address arithmetic,
	// including alignment and cache padding, stays within int.
	grow = grow && outsideHeap && bits.UintSize == 64 && classes > 1 && p > 1<<20
	target := 0
	if grow {
		target = workerBlockTarget(p, classes)
	}
	w.layout(c, target)
	if grow {
		p = 0 // nil payload distinguishes independent blocks from a fixed region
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

// Allow one partial block per class. Every other block covers at least
// target bytes, so all entries fit in the inline directory.
func workerBlockTarget(payload, classes int) int {
	available := workerBlocks - classes
	return max(64<<10, (payload+available-1)/available)
}

// Each class receives consecutive directory entries. A fixed layout
// uses just one per class, pointing into the shared payload mapping.
func (w *Worker) layout(c WorkerConfig, target int) {
	w.shift = 3
	if c.Adaptive {
		w.shift = 4
	}
	var p, m int
	var base uint32
	for class, n := range c.Slots {
		b := &w.classes[class]
		b.limit = n
		if n == 0 {
			continue
		}
		width := sizeClassTable[class]
		size := n
		if target != 0 {
			size = uint32(min(int(n), (target+width-1)/width))
		}
		b.blockBase, b.blockSlots = base, size
		base += (n + size - 1) / size
		b.inverse = ((1 << 40) + uint64(size) - 1) / uint64(size)
		b.base, b.meta, b.high = p, m, n
		b.stride = width
		b.colorMask = 0
		if target != 0 && width >= 4096 {
			b.stride += 128
			b.colorMask = 127
		}
		p += int(n) * width
		m += int(n) << w.shift
	}
}

// Compute floor(i/blockSlots) without dividing on the hot path. The
// rounded-up reciprocal adds less than i/2^40 < 1/2^20 to the quotient,
// smaller than the minimum step 1/blockSlots. Both inputs are 20-bit
// bounded and the product fits in uint64.
func (b *workerClass) block(i uint32) uint32 { return uint32(uint64(i) * b.inverse >> 40) }

// Keep cache-line spacing across consecutive mappings as well as within a
// block. The extra space is bounded even for very large classes.
func (b *workerClass) skew(block uint32) int {
	return int((block*b.blockSlots)&b.colorMask) * 128
}

func (b *workerClass) start(i, block uint32) int {
	return int(i-block*b.blockSlots)*b.stride + b.skew(block)
}

// InitRegion partitions caller storage into disjoint payload and metadata
// ranges. Pass at least the sum returned by Layout. The worker exclusively
// borrows the region until Close. Only metadata is cleared.
func (w *Worker) InitRegion(c WorkerConfig, region []byte) error {
	if w == nil || w.closed || w.meta != nil {
		return ErrInvalidSize
	}
	p, m, err := c.Layout()
	if err != nil || len(region) < p+m {
		return ErrInvalidSize
	}
	w.layout(c, 0)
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
	w.owned, w.adaptive = owned, c.Adaptive
	if buf == nil {
		return nil
	}
	for _, b := range w.classes {
		if b.limit == 0 {
			continue
		}
		end := b.base + int(b.limit)*b.stride
		w.blocks[b.blockBase] = buf[b.base:end:end]
	}
	return nil
}

// refill installs a virgin slot at the head of an empty lane. Virgin
// metadata is zero, already the end of the chain. If mapping fails, the
// head remains available for retry without consuming a live slot.
func (b *workerClass) refill(lane uint8) (uint8, uint64) {
	if b.low == b.high {
		lane ^= 1
		return lane, b.lanes[lane]
	}
	i := b.low
	if lane == 0 {
		b.low++
	} else {
		b.high--
		i = b.high
	}
	head := uint64(1)<<32 | uint64(i)
	b.lanes[lane] = head
	return lane, head
}

func (w *Worker) mapBlock(class int, block uint32) ([]byte, error) {
	b := &w.classes[class]
	n := min(b.blockSlots, b.limit-block*b.blockSlots)
	data, err := mmapAlloc(int(n)*b.stride + b.skew(block))
	if err == nil {
		w.blocks[b.blockBase+block] = data
	}
	return data, err
}

// Alloc requests a clipped buffer on the default stream. Class exhaustion
// returns ErrWorkerFull. With Init a cold block can return a mapping error
// before the class reaches its limit. There is no implicit queue polling.
func (w *Worker) Alloc(size int) (WorkerHandle, []byte, error) { return w.AllocFor(0, size) }

// AllocFor supplies a stable application stream (for example parser scratch
// or session state). Adaptive workers learn which streams survive two epochs.
// Opposite ends of each class serve the two lifetimes without a fixed split.
func (w *Worker) AllocFor(stream uint8, size int) (WorkerHandle, []byte, error) {
	if w == nil || w.closed || w.meta == nil {
		return 0, nil, ErrClosed
	}
	if uint(size-1) >= MaxSizeClassBytes {
		return 0, nil, ErrInvalidSize
	}
	class := max(0, bits.Len(uint(size-1))-6)
	b := &w.classes[class]
	lane := uint8(0)
	if w.adaptive && w.scores[stream] >= 2 {
		lane = 1
	}
	head := b.lanes[lane]
	if head == 0 {
		lane, head = b.refill(lane)
		if head == 0 {
			return 0, nil, ErrWorkerFull
		}
	}
	i := uint32(head)
	block := b.block(i)
	data := w.blocks[b.blockBase+block]
	if data == nil {
		var err error
		data, err = w.mapBlock(class, block)
		if err != nil {
			return 0, nil, err
		}
	}
	slot := w.meta[b.meta+(int(i)<<w.shift):]
	b.lanes[lane] = binary.LittleEndian.Uint64(slot) &^ uint64(freeLink)
	binary.LittleEndian.PutUint64(slot, head&0xffffffff00000000|uint64(size))
	if w.adaptive {
		binary.LittleEndian.PutUint32(slot[8:], w.epoch)
		slot[12], slot[13] = stream, lane
	}
	start := b.start(i, block)
	end := start + size

	w.liveBytes += size
	w.allocs++
	h := WorkerHandle(head | uint64(w.id)<<24 | uint64(class)<<20)
	return h, data[start:end:end], nil
}

func (w *Worker) slot(h WorkerHandle) (*workerClass, []byte) {
	class := uint32(h) >> 20 & 15
	i := uint32(h) & (workerSlots - 1)
	if h.Owner() != w.id || class >= NumSizeClasses {
		return nil, nil
	}
	b := &w.classes[class]
	if i >= b.limit {
		return nil, nil
	}
	return b, w.meta[b.meta+(int(i)<<w.shift):]
}

// A zero size marks a virgin slot. A free-list link sets the high bit.
func liveSize(slot []byte, h WorkerHandle) int {
	if slot == nil {
		return 0
	}
	word := binary.LittleEndian.Uint64(slot)
	if uint32(word>>32) != uint32(h>>32) || int32(word) <= 0 {
		return 0
	}
	return int(uint32(word))
}

// Bytes resolves a live handle. The view expires at Free or transfer.
func (w *Worker) Bytes(h WorkerHandle) ([]byte, bool) {
	if w == nil || w.closed || w.meta == nil {
		return nil, false
	}
	b, slot := w.slot(h)
	i := uint32(h) & (workerSlots - 1)
	n := liveSize(slot, h)
	if n == 0 {
		return nil, false
	}
	block := b.block(i)
	start := b.start(i, block)
	return w.blocks[b.blockBase+block][start : start+n : start+n], true
}

// Free releases an owner-local allocation and invalidates its generation.
func (w *Worker) Free(h WorkerHandle) error {
	if w == nil || w.closed || w.meta == nil {
		return ErrClosed
	}
	b, slot := w.slot(h)
	i := uint32(h) & (workerSlots - 1)
	n := liveSize(slot, h)
	if n == 0 {
		return ErrDoubleFree
	}
	lane := uint8(0)
	if w.adaptive {
		stream := slot[12]
		lane = slot[13]
		age := w.epoch - binary.LittleEndian.Uint32(slot[8:])
		if age >= 2 {
			w.scores[stream] = min(3, w.scores[stream]+2)
		} else if w.scores[stream] != 0 {
			w.scores[stream]--
		}
	}
	if PoisonEnabled {
		width := sizeClassTable[uint32(h)>>20&15]
		block := b.block(i)
		start := b.start(i, block)
		poisonFill(w.blocks[b.blockBase+block][start : start+width : start+width])
	}
	gen := uint32(h>>32) + 1
	if gen == 0 {
		gen = 1
	}
	// Each idle word stores the next free head, including its generation.
	// Keep this chain in metadata so unmapping payload cannot break it.
	binary.LittleEndian.PutUint64(slot, uint64(freeLink)|b.lanes[lane])
	b.lanes[lane] = uint64(gen)<<32 | uint64(i)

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
	p := cap(w.payload)
	if w.payload == nil {
		for _, block := range w.blocks {
			p += cap(block)
		}
	}
	return WorkerStats{int(w.allocs - w.frees), w.liveBytes, p, cap(w.meta), w.allocs, w.frees}
}

// Close refuses to unmap outstanding views. Drain remote returns first.
// Caller-owned storage is detached and never unmapped.
func (w *Worker) Close() error {
	if w == nil || w.meta == nil {
		return nil
	}
	if !w.closed {
		if w.allocs != w.frees {
			return ErrLeakDetected
		}
		if w.queue != nil && !w.queue.shutdown() {
			return ErrReturnsPending
		}
		w.closed = true
	}
	for i, data := range w.blocks {
		if data == nil {
			continue
		}
		if w.payload == nil {
			if err := mmapRelease(data); err != nil {
				return err
			}
		}
		w.blocks[i] = nil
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
