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

const (
	workerBlocks    = 64
	workerSizeBits  = 21 // 1 MiB needs bit 20, inclusive.
	workerSizeMask  = 1<<workerSizeBits - 1
	workerRouteMask = (workerBlocks - 1) << workerSizeBits
)

// The same directory index travels with the slot in its free head and
// live word. Bias folds the block's first slot and cache skew into one
// signed displacement so reuse needs only a multiply-add.
type workerBlock struct {
	data []byte
	bias int
}

// A live slot has bit 31 set. Both a never-used word and the end
// of a free chain are zero. All other words are complete free heads.
const (
	workerLive    = 1 << 31
	workerGenMask = uint64(0xffffffff) << 32
)

// Keep the reusable head, stride and validation fields in one compact
// record (32 bytes on 64-bit targets). Metadata offsets are in bytes.
type workerClass struct {
	head                            uint64
	stride                          int
	meta, prefix, limit, blockSlots uint32
}

// Only adaptive placement, first use and Trim need the second head or
// the untouched range [low, high). Neither record contains Go pointers.
type workerRange struct {
	second               uint64
	low, high, blockBase uint32
}

func (b *workerClass) lane(r *workerRange, n uint8) *uint64 {
	if n == 0 {
		return &b.head
	}
	return &r.second
}

// Worker is a bounded, single-owner allocator. Use one zero
// value per event loop or goroutine. Never copy it after initialization.
// Only ReturnQueue.Submit and SubmitOne may run concurrently. Like LocalSlab,
// Worker has no guard pages or redzones. Free honors mempoison.
type Worker struct {
	payload, meta []byte
	queue         *ReturnQueue
	id            uint8
	owned, closed bool
	shift         uint8 // log2 metadata stride, zero until bound or once closed
	epoch         uint32
	// Zero limit disables the dedicated path on unbound, closed, adaptive
	// and mixed workers. A single unsigned subtraction checks both the
	// owner/class prefix and the slot limit before accessing storage.
	singlePrefix, singleLimit uint32

	liveBytes               int
	allocs, frees, reissues uint64
	scores                  [64]uint8
	ranges                  [16]workerRange // final entry holds the directory size
	classes                 [16]workerClass // class 15 is a zero-capacity sentinel
	blocks                  [workerBlocks]workerBlock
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
	var base uint32
	for class, n := range c.Slots {
		b := &w.classes[class]
		// A retry after a failed map or queue bind may disable a former
		// class. Reset its virgin range even when no slots are requested.
		w.ranges[class] = workerRange{high: n}
		b.limit = n
		if n == 0 {
			continue
		}
		width := sizeClassTable[class]
		size := n
		if target != 0 {
			size = uint32(min(int(n), (target+width-1)/width))
		}
		w.ranges[class].blockBase, b.blockSlots = base, size
		base += (n + size - 1) / size
		b.prefix = uint32(c.ID)<<24 | uint32(class)<<20
		b.stride = width

		if target != 0 && width >= 4096 {
			// On a 4 KiB page use an odd number of 64-byte lines.
			// A 128-byte step reaches only half the page's line offsets.
			if osPageSize() == 4096 {
				b.stride += 64
			} else {
				b.stride += 128
			}
		}
	}
	w.ranges[NumSizeClasses].blockBase = base
}

// Division is confined to first use. Reuse carries the directory index.
func (b *workerClass) block(i uint32) uint32 { return i / b.blockSlots }

// Keep cache-line spacing across consecutive mappings as well as within a
// block. The extra space is bounded even for very large classes.
func (b *workerClass) skew(block uint32) int {
	// Padded classes have power-of-two widths of at least 4 KiB.
	if b.stride < 4096 {
		return 0
	}
	switch b.stride & 4095 {
	case 64:
		return int((block*b.blockSlots)&63) * 64
	case 128:
		return int((block*b.blockSlots)&127) * 128
	}
	return 0
}

func (b *workerClass) blockBias(block uint32) int {
	return b.skew(block) - int(block*b.blockSlots)*b.stride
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
	w.owned = owned
	w.shift = 3
	if c.Adaptive {
		w.shift = 4
	}
	var p, m int
	for i := range w.classes {
		b := &w.classes[i]
		if b.limit == 0 {
			continue
		}
		// Even all 15 classes at capacity need less than 256 MiB.
		b.meta = uint32(m)
		m += int(b.limit) << w.shift
		if buf == nil {
			continue
		}
		if !c.Adaptive && w.ranges[NumSizeClasses].blockBase == 1 {
			w.singlePrefix = b.prefix
			w.singleLimit = b.limit
		}
		end := p + int(b.limit)*b.stride
		w.blocks[w.ranges[i].blockBase].data = buf[p:end:end]
		p = end
	}
	return nil
}

// refill installs a virgin slot at the head of an empty lane. Virgin
// metadata is zero, already the end of the chain. If mapping fails, the
// head remains available for retry without consuming a live slot.
func (b *workerClass) refill(r *workerRange, lane uint8) (uint8, uint64) {
	if r.low == r.high {
		lane ^= 1
		return lane, *b.lane(r, lane)
	}
	i := r.low
	if lane == 0 {
		r.low++
	} else {
		r.high--
		i = r.high
	}
	route := r.blockBase + b.block(i)
	head := uint64(1)<<32 | uint64(route)<<workerSizeBits | uint64(i)
	*b.lane(r, lane) = head
	return lane, head
}

func (w *Worker) mapBlock(class int, block uint32) ([]byte, error) {
	b := &w.classes[class]
	n := min(b.blockSlots, b.limit-block*b.blockSlots)
	data, err := mmapAlloc(int(n)*b.stride + b.skew(block))
	if err == nil {
		w.blocks[w.ranges[class].blockBase+block] = workerBlock{data: data, bias: b.blockBias(block)}
	}
	return data, err
}

// For validated requests, round up to a power of two and map 1..64 to
// class zero. The low nibble always indexes the 16-entry class directory.
func workerClassIndex(size int) int { return bits.Len32(uint32(size-1)>>6) & 15 }

// Alloc requests a clipped buffer on the default stream. Class exhaustion
// returns ErrWorkerFull. With Init a cold block can return a mapping error
// before the class reaches its limit. There is no implicit queue polling.
func (w *Worker) Alloc(size int) (WorkerHandle, []byte, error) { return w.AllocFor(0, size) }

// AllocFor supplies a stable application stream (for example parser scratch
// or session state). Adaptive workers learn which streams survive two epochs.
// Opposite ends of each class serve the two lifetimes without a fixed split.
func (w *Worker) AllocFor(stream uint8, size int) (WorkerHandle, []byte, error) {
	if w == nil || w.shift != 3 {
		return w.allocSlow(stream, size)
	}
	if uint(size-1) >= MaxSizeClassBytes {
		return 0, nil, ErrInvalidSize
	}
	class := workerClassIndex(size)
	b := &w.classes[class]
	head := b.head
	if head == 0 {
		return w.allocSlow(stream, size)
	}
	i := int(head & (workerSlots - 1))
	entry := &w.blocks[head>>workerSizeBits&(workerBlocks-1)]
	start := i*b.stride + entry.bias
	end := start + size
	// A trimmed block has zero capacity. A valid request always ends
	// above zero and fits a mapped block, including its cache padding.
	if uint(end) > uint(cap(entry.data)) {
		return w.allocSlow(stream, size)
	}
	off := int(b.meta) + i*8
	slot := w.meta[off : off+8]
	b.head = binary.LittleEndian.Uint64(slot)
	binary.LittleEndian.PutUint64(slot, head&^workerSizeMask|workerLive|uint64(size))

	w.allocs++
	w.liveBytes += size
	return WorkerHandle(head&^workerRouteMask | uint64(b.prefix)), entry.data[start:end:end], nil
}

// A new slot, a trimmed block and the adaptive path all need the
// placement state. A failed mapping leaves the head intact for retry.
func (w *Worker) allocSlow(stream uint8, size int) (WorkerHandle, []byte, error) {
	if w == nil || w.shift == 0 {
		return 0, nil, ErrClosed
	}
	if uint(size-1) >= MaxSizeClassBytes {
		return 0, nil, ErrInvalidSize
	}
	class := workerClassIndex(size)
	b := &w.classes[class]
	lane := uint8(0)
	if w.shift == 4 && w.score(stream) >= 2 {
		lane = 1
	}
	r := &w.ranges[class]
	head := *b.lane(r, lane)
	if head == 0 {
		lane, head = b.refill(r, lane)
		if head == 0 {
			return 0, nil, ErrWorkerFull
		}
	}
	i := int(head & (workerSlots - 1))
	route := uint32(head) >> workerSizeBits
	entry := &w.blocks[route]
	if entry.data == nil {
		if _, err := w.mapBlock(class, route-r.blockBase); err != nil {
			return 0, nil, err
		}
	}
	off := int(b.meta) + (i << w.shift)
	slot := w.meta[off:]
	*b.lane(r, lane) = binary.LittleEndian.Uint64(slot)
	binary.LittleEndian.PutUint64(slot, head&^workerSizeMask|workerLive|uint64(size))
	if w.shift == 4 {
		binary.LittleEndian.PutUint32(slot[8:], w.epoch)
		slot[12], slot[13] = stream, lane
	}
	start := i*b.stride + entry.bias
	end := start + size
	w.allocs++
	w.liveBytes += size
	return WorkerHandle(head&^workerRouteMask | uint64(b.prefix)), entry.data[start:end:end], nil
}

// Subtract the class's owner-and-class prefix. Every other prefix is
// at least 2^20 away, even across uint32 wraparound. That is also the
// maximum class capacity. Class 15 always has a zero limit.
func (w *Worker) slot(h WorkerHandle) (*workerClass, []byte) {
	b := &w.classes[uint64(h)>>20&15]
	i := uint32(h) - b.prefix
	if i >= b.limit {
		return nil, nil
	}
	off := int(b.meta) + (int(i) << w.shift)
	return b, w.meta[off:]
}

// Compare all 32 generation bits together with the live bit. Free links
// carry a valid generation for another slot, but never have the live bit.
func workerMatches(word uint64, h WorkerHandle) bool {
	return (word^(uint64(h)&workerGenMask))>>31 == 1
}

func liveSlot(slot []byte, h WorkerHandle) uint32 {
	if slot == nil {
		return 0
	}
	word := binary.LittleEndian.Uint64(slot)
	if !workerMatches(word, h) {
		return 0
	}
	return uint32(word) &^ workerLive
}

// Bytes resolves a live handle. The view expires at Free or transfer.
func (w *Worker) Bytes(h WorkerHandle) ([]byte, bool) {
	if w == nil || w.shift == 0 {
		return nil, false
	}
	b, slot := w.slot(h)
	i := uint32(h) & (workerSlots - 1)
	info := liveSlot(slot, h)
	n := int(info & workerSizeMask)
	if info == 0 {
		return nil, false
	}
	entry := &w.blocks[info>>workerSizeBits]
	start := int(i)*b.stride + entry.bias
	return entry.data[start : start+n : start+n], true
}

// Free releases an owner-local allocation and invalidates its generation.
func (w *Worker) Free(h WorkerHandle) error {
	if w == nil || w.shift != 3 {
		return w.freeAdaptive(h)
	}
	b := &w.classes[uint64(h)>>20&15]
	i := uint32(h) & (workerSlots - 1)
	if uint32(h)-b.prefix >= b.limit {
		return ErrDoubleFree
	}
	off := int(b.meta) + int(i)*8
	slot := w.meta[off : off+8]
	word := binary.LittleEndian.Uint64(slot)
	if !workerMatches(word, h) {
		return ErrDoubleFree
	}
	if PoisonEnabled {
		w.poison(h, b, uint32(word)&^workerLive)
	}
	binary.LittleEndian.PutUint64(slot, b.head)
	b.head = nextWorkerGeneration(h) | word&workerRouteMask | uint64(i)
	w.liveBytes -= int(word & workerSizeMask)
	w.frees++
	return nil
}

// Drain already checked the worker lifetime. A dedicated worker can
// address records directly. Keep that branch off ordinary local frees.
func (w *Worker) freeReturned(h WorkerHandle) error {
	if uint32(h)-w.singlePrefix < w.singleLimit {
		i := uint32(h) & (workerSlots - 1)
		b := &w.classes[uint64(h)>>20&15]
		off := int(i) * 8
		slot := w.meta[off : off+8]
		word := binary.LittleEndian.Uint64(slot)
		if !workerMatches(word, h) {
			return ErrDoubleFree
		}
		if PoisonEnabled {
			w.poison(h, b, uint32(word)&^workerLive)
		}
		binary.LittleEndian.PutUint64(slot, b.head)
		// A sole fixed class always uses block zero.
		b.head = nextWorkerGeneration(h) | uint64(i)
		w.liveBytes -= int(word & workerSizeMask)
		w.frees++
		return nil
	}
	return w.Free(h)
}

func (w *Worker) freeAdaptive(h WorkerHandle) error {
	if w == nil || w.shift == 0 {
		return ErrClosed
	}
	b := &w.classes[uint64(h)>>20&15]
	i := uint32(h) & (workerSlots - 1)
	if uint32(h)-b.prefix >= b.limit {
		return ErrDoubleFree
	}
	off := int(b.meta) + int(i)*16
	slot := w.meta[off : off+16]
	word := binary.LittleEndian.Uint64(slot)
	if !workerMatches(word, h) {
		return ErrDoubleFree
	}
	if PoisonEnabled {
		w.poison(h, b, uint32(word)&^workerLive)
	}
	lane := w.observe(slot)
	next := b.lane(&w.ranges[uint64(h)>>20&15], lane)
	binary.LittleEndian.PutUint64(slot, *next)
	*next = nextWorkerGeneration(h) | word&workerRouteMask | uint64(i)
	w.liveBytes -= int(word & workerSizeMask)
	w.frees++
	return nil
}

// Four independent two-bit saturating counters fit in a byte.
func (w *Worker) score(stream uint8) uint8 {
	return w.scores[stream>>2] >> ((stream & 3) * 2) & 3
}

func (w *Worker) observe(slot []byte) uint8 {
	stream := slot[12]
	age := w.epoch - binary.LittleEndian.Uint32(slot[8:])
	score := w.score(stream)
	if age >= 2 {
		score = min(3, score+2)
	} else if score != 0 {
		score--
	}
	shift := (stream & 3) * 2
	w.scores[stream>>2] = w.scores[stream>>2]&^(3<<shift) | score<<shift
	return slot[13]
}

func (w *Worker) poison(h WorkerHandle, b *workerClass, info uint32) {
	width := sizeClassTable[uint32(h)>>20&15]
	entry := &w.blocks[info>>workerSizeBits]
	start := int(uint32(h)&(workerSlots-1))*b.stride + entry.bias
	poisonFill(entry.data[start : start+width : start+width])
}

// Keep the generation in its final position and skip zero on wrap.
func nextWorkerGeneration(h WorkerHandle) uint64 {
	gen := (uint64(h) & workerGenMask) + 1<<32
	if gen == 0 {
		return 1 << 32
	}
	return gen
}

// Reissue ends the current lifetime and starts another of the same size
// and stream in the same slot. Only the owner may call it, after receiving
// exclusive ownership back, for example via a job completion channel. Never
// also submit the handle to ReturnQueue. The old handle and views expire
// on success. As with Alloc, the buffer may contain data from its last use.
func (w *Worker) Reissue(h WorkerHandle) (WorkerHandle, []byte, error) {
	if w != nil && uint32(h)-w.singlePrefix < w.singleLimit {
		i := uint32(h) & (workerSlots - 1)
		off := int(i) * 8
		slot := w.meta[off : off+8]
		word := binary.LittleEndian.Uint64(slot)
		if !workerMatches(word, h) {
			return 0, nil, ErrStaleHandle
		}
		if PoisonEnabled {
			w.poison(h, &w.classes[uint64(h)>>20&15], uint32(word)&^workerLive)
		}
		// Both the slot and the handle take the same new generation.
		// Preserve the live bit and size with a full-width store.
		gen := nextWorkerGeneration(h)
		binary.LittleEndian.PutUint64(slot, gen|uint64(uint32(word)))
		w.reissues++
		start := int(i) << (6 + (uint32(h) >> 20 & 15))
		end := start + int(word&workerSizeMask)
		return WorkerHandle(gen | uint64(uint32(h))), w.payload[start:end:end], nil
	}
	if w == nil || w.shift == 0 {
		return 0, nil, ErrClosed
	}
	return w.reissueGeneral(h)
}

func (w *Worker) reissueGeneral(h WorkerHandle) (WorkerHandle, []byte, error) {
	b := &w.classes[uint64(h)>>20&15]
	i := uint32(h) - b.prefix
	if i >= b.limit {
		return 0, nil, ErrStaleHandle
	}
	off := int(b.meta) + (int(i) << w.shift)
	slot := w.meta[off:]
	word := binary.LittleEndian.Uint64(slot)
	if !workerMatches(word, h) {
		return 0, nil, ErrStaleHandle
	}
	info := uint32(word) &^ workerLive
	if w.shift == 4 {
		w.observe(slot)
		binary.LittleEndian.PutUint32(slot[8:], w.epoch)
	}
	if PoisonEnabled {
		w.poison(h, b, info)
	}
	gen := nextWorkerGeneration(h)
	// Match the width of future validation loads. A partial write to
	// the high four bytes can stall a subsequent eight-byte read.
	binary.LittleEndian.PutUint64(slot, gen|uint64(uint32(word)))
	w.reissues++
	entry := &w.blocks[info>>workerSizeBits]
	start := int(i)*b.stride + entry.bias
	end := start + int(info&workerSizeMask)
	return WorkerHandle(gen | uint64(uint32(h))), entry.data[start:end:end], nil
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
			p += cap(block.data)
		}
	}
	// Reissue contributes equally to both totals, even across a
	// uint64 wrap. It never changes the live count or requested bytes.
	return WorkerStats{
		LiveObjects: int(w.allocs - w.frees), LiveBytes: w.liveBytes,
		PayloadBytes: p, MetadataBytes: cap(w.meta),
		Allocs: w.allocs + w.reissues, Frees: w.frees + w.reissues,
	}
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
		w.singleLimit = 0
		w.shift = 0
	}
	for i := range w.blocks {
		data := w.blocks[i].data
		if data == nil {
			continue
		}
		if w.payload == nil {
			if err := mmapRelease(data); err != nil {
				return err
			}
		}
		w.blocks[i] = workerBlock{}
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
