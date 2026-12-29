package vibemem

import (
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

// Allocator geometry constants (jemalloc-style segregated classes + sharded magazines).
const (
	// NumSizeClasses is the number of segregated size classes (64 B .. 1 MiB).
	NumSizeClasses = 15
	// MaxSizeClassBytes is the largest allocation served from extent bins;
	// larger requests use direct anonymous mmap mappings.
	MaxSizeClassBytes = 1 << 20 // 1 MiB
	// NumShards is the number of cache-line-padded allocator shards.
	NumShards = 32

	redzoneBytes          = 16
	defaultMaxEmptyExtBin = 1
	maxStackFrames        = 24
)

// Handle bit layout (64 bits total, 32-bit safe, zero is always invalid):
//
// Normal sharded extent handle (class 0..14):
//
//	bits  0..15 (16 bits): slot   (0..65535)
//	bits 16..29 (14 bits): extent (0..16383)
//	bits 30..34 ( 5 bits): shard  (0..31)
//	bits 35..38 ( 4 bits): class  (0..14)
//	bits 39..63 (25 bits): gen    (1..33,554,431; never 0)
//
// Large direct-mmap / memguard handle (class == 15):
//
//	bits  0..34 (35 bits): id     (monotonic allocation ID)
//	bits 35..38 ( 4 bits): class  (15)
//	bits 39..63 (25 bits): gen    (1..33,554,431; never 0)
const (
	handleSlotMask    = (uint64(1) << 16) - 1
	handleExtentShift = 16
	handleExtentMask  = (uint64(1) << 14) - 1
	handleShardShift  = 30
	handleShardMask   = (uint64(1) << 5) - 1
	handleClassShift  = 35
	handleClassMask   = (uint64(1) << 4) - 1
	handleGenShift    = 39
	handleGenMask     = (uint64(1) << 25) - 1

	specialClassLarge = 15
	handleLargeIDMask = (uint64(1) << 35) - 1
	maxExtentsPerBin  = int(handleExtentMask) + 1
	maxSlotsPerExtent = int(handleSlotMask) + 1
)

var sizeClassTable = [NumSizeClasses]int{
	64,      // 0: 64 B
	128,     // 1: 128 B
	256,     // 2: 256 B
	512,     // 3: 512 B
	1024,    // 4: 1 KiB
	2048,    // 5: 2 KiB
	4096,    // 6: 4 KiB
	8192,    // 7: 8 KiB
	16384,   // 8: 16 KiB
	32768,   // 9: 32 KiB
	65536,   // 10: 64 KiB
	131072,  // 11: 128 KiB
	262144,  // 12: 256 KiB
	524288,  // 13: 512 KiB
	1048576, // 14: 1 MiB
}

// extentSizeTable maps each size class to its dynamic mmap extent size (256 KiB .. 2 MiB).
// Every value is a multiple of 256 KiB (aligned to both 4 KiB and 16 KiB OS pages).
var extentSizeTable = [NumSizeClasses]int{
	256 << 10, // 64 B   -> 4096 slots
	256 << 10, // 128 B  -> 2048 slots
	256 << 10, // 256 B  -> 1024 slots
	256 << 10, // 512 B  -> 512 slots
	256 << 10, // 1 KiB  -> 256 slots
	256 << 10, // 2 KiB  -> 128 slots
	256 << 10, // 4 KiB  -> 64 slots
	256 << 10, // 8 KiB  -> 32 slots
	512 << 10, // 16 KiB -> 32 slots
	512 << 10, // 32 KiB -> 16 slots
	1 << 20,   // 64 KiB -> 16 slots
	1 << 20,   // 128 KiB -> 8 slots
	1 << 20,   // 256 KiB -> 4 slots
	2 << 20,   // 512 KiB -> 4 slots
	2 << 20,   // 1 MiB  -> 2 slots
}

// SizeClassIndex returns the segregated size class index for size bytes.
// Returns (0, false) if size <= 0 or size > MaxSizeClassBytes.
func SizeClassIndex(size int) (int, bool) {
	if size <= 0 || size > MaxSizeClassBytes {
		return 0, false
	}
	l := bits.Len(uint(size - 1))
	if l <= 6 {
		return 0, true
	}
	return l - 6, true
}

// SizeClassBytes returns the slot size in bytes for class index c, or 0 if out of range.
func SizeClassBytes(c int) int {
	if c < 0 || c >= NumSizeClasses {
		return 0
	}
	return sizeClassTable[c]
}

// OutsideHeap reports whether allocations on this platform are backed by
// anonymous OS mmap mappings outside the Go garbage-collected heap.
func OutsideHeap() bool {
	return outsideHeap
}

// MemguardEnabled reports whether hardware MMU guard-page sanitization
// (-tags memguard on Unix) is active in this binary.
func MemguardEnabled() bool {
	return memguardEnabled
}

// Handle is a generation-tagged identifier for an allocation owned by an
// Allocator. Zero is always invalid.
type Handle uint64

func makeHandle(shard, class, extent, slot, gen uint32) Handle {
	return Handle(
		(uint64(slot) & handleSlotMask) |
			((uint64(extent) & handleExtentMask) << handleExtentShift) |
			((uint64(shard) & handleShardMask) << handleShardShift) |
			((uint64(class) & handleClassMask) << handleClassShift) |
			((uint64(gen) & handleGenMask) << handleGenShift),
	)
}

func makeLargeHandle(id uint64, gen uint32) Handle {
	return Handle(
		(id & handleLargeIDMask) |
			(uint64(specialClassLarge) << handleClassShift) |
			((uint64(gen) & handleGenMask) << handleGenShift),
	)
}

func splitHandle(h Handle) (shard, class, extent, slot, gen uint32) {
	v := uint64(h)
	slot = uint32(v & handleSlotMask)
	extent = uint32((v >> handleExtentShift) & handleExtentMask)
	shard = uint32((v >> handleShardShift) & handleShardMask)
	class = uint32((v >> handleClassShift) & handleClassMask)
	gen = uint32((v >> handleGenShift) & handleGenMask)
	return
}

func handleIsLarge(h Handle) bool {
	return (uint64(h)>>handleClassShift)&handleClassMask == specialClassLarge
}

func nextGen(cur uint32) uint32 {
	n := (cur + 1) & uint32(handleGenMask)
	if n == 0 {
		n = 1
	}
	return n
}

// Lease owns a single borrowed allocation from an Allocator.
// It is a value type so warm Acquire/Release performs zero heap allocations.
// Release is idempotent on the same Lease variable.
type Lease struct {
	alloc  *Allocator
	handle Handle
	buf    []byte
}

// Bytes returns the bounded mutable byte slice for this lease, or nil after Release.
func (l Lease) Bytes() []byte {
	return l.buf
}

// Handle returns the underlying generation-tagged handle, or 0 if released/empty.
func (l Lease) Handle() Handle {
	return l.handle
}

// Valid reports whether this lease currently owns a live allocation.
func (l Lease) Valid() bool {
	return l.alloc != nil && l.handle != 0
}

// Release frees the underlying allocation idempotently.
func (l *Lease) Release() {
	if l.alloc == nil || l.handle == 0 {
		return
	}
	_ = l.alloc.Free(l.handle)
	*l = Lease{}
}

// Option configures an Allocator.
type Option func(*allocatorConfig)

type allocatorConfig struct {
	canaryEnabled    bool
	strictMode       bool
	underflowGuard   bool
	maxEmptyExtBin   int
	quarantineMax    int
	quarantineMaxB   int64
	quarantineMaxSet bool
}

// WithRedzoneCanary enables trailing redzone canary checks on Free even without
// the memguard build tag. When enabled, allocations reserve trailing guard bytes
// initialized with a deterministic handle-bound pattern and verified on Free.
func WithRedzoneCanary(enabled bool) Option {
	return func(c *allocatorConfig) {
		c.canaryEnabled = enabled
	}
}

// WithStrictMode causes double-free, redzone canary corruption, and Close leak
// violations to panic immediately with a diagnostic message instead of only
// returning an error.
func WithStrictMode(enabled bool) Option {
	return func(c *allocatorConfig) {
		c.strictMode = enabled
	}
}

// WithUnderflowGuard switches memguard allocations to left-aligned placement so
// a 1-byte underrun immediately touches the leading PROT_NONE guard page.
// Has no effect when built without -tags memguard.
func WithUnderflowGuard(enabled bool) Option {
	return func(c *allocatorConfig) {
		c.underflowGuard = enabled
	}
}

// WithQuarantineLimit caps the bounded PROT_NONE quarantine ring used by
// -tags memguard builds. Values <= 0 retain the default limit.
func WithQuarantineLimit(maxEntries int, maxBytes int64) Option {
	return func(c *allocatorConfig) {
		c.quarantineMax = maxEntries
		c.quarantineMaxB = maxBytes
		c.quarantineMaxSet = true
	}
}

// WithMaxEmptyExtentsPerBin configures how many completely empty extents each
// (shard, class) bin retains warm before immediately reclaiming excess extents
// via madvise + munmap. Negative values are clamped to 0.
func WithMaxEmptyExtentsPerBin(n int) Option {
	return func(c *allocatorConfig) {
		if n < 0 {
			n = 0
		}
		c.maxEmptyExtBin = n
	}
}

// Stats is a point-in-time snapshot of an Allocator's lifecycle counters.
type Stats struct {
	LiveObjects      uint64
	LiveBytes        uint64
	MappedBytes      uint64
	ReclaimedBytes   uint64
	ReclaimedExtents uint64
	Extents          uint64
	LargeAllocs      uint64
	TotalAllocs      uint64
	TotalFrees       uint64
	DoubleFrees      uint64
	StaleHandles     uint64
	CanaryViolations uint64
	QuarantinedCount uint64
	QuarantinedBytes uint64
}

type shardToken struct {
	idx uint32
}

type extent struct {
	data     []byte
	free     []uint16
	gens     []uint32
	reqSizes []uint32 // zero for free slots, exact positive request for live slots
	live     int
	slotSize int
	capacity int
	prevGen  uint32
	partPos  uint16 // valid only while listed in classBin.partialExtID
}

// classBin holds dynamic mmap extents for one (shard, size class) pair.
// Padded to 128 bytes to avoid false sharing across adjacent bins/shards.
type classBin struct {
	mu           sync.Mutex
	extents      []extent
	partialExtID []uint16 // indices of extents with free slots and data != nil
	emptyExtIDs  []uint16 // indices of live mapped extents with live == 0
	freeExtIDs   []uint16 // indices of unmapped extent descriptors available for reuse
	closed       bool
	_            [56]byte
}

type allocShard struct {
	classes     [NumSizeClasses]classBin
	liveObjects atomic.Int64
	liveBytes   atomic.Int64
	totalAllocs atomic.Uint64
	totalFrees  atomic.Uint64
	doubleFrees atomic.Uint64
	_           [88]byte
}

type largeAllocEntry struct {
	data     []byte
	reqSize  int
	hasCanry bool
}

type largeTable struct {
	mu      sync.Mutex
	nextID  uint64
	nextGen uint32
	live    map[Handle]largeAllocEntry
	closed  bool
}

// Allocator is a pure-Go, zero-unsafe, zero-CGO, jemalloc-style sharded
// off-heap allocator backed by dynamic anonymous mmap extents (with Go heap
// fallback on non-Unix platforms).
//
// When compiled with -tags memguard on Unix, every allocation is instead wrapped
// in leading and trailing PROT_NONE guard pages with quarantine and full
// allocation/free call-stack tracking.
type Allocator struct {
	canaryEnabled  bool
	strictMode     bool
	maxEmptyExtBin int
	closed         atomic.Bool

	guard *memguardState

	// Sharded magazines (32 shards, cache-line padded).
	shards    [NumShards]allocShard
	tokens    [NumShards]shardToken
	shardPool sync.Pool
	rr        atomic.Uint64

	large largeTable

	// Atomic observability counters isolated from hot shard lines.
	_                [64]byte
	liveObjects      atomic.Int64
	liveBytes        atomic.Int64
	mappedBytes      atomic.Int64
	extents          atomic.Int64
	largeAllocs      atomic.Int64
	reclaimedExtents atomic.Uint64
	reclaimedBytes   atomic.Uint64
	totalAllocs      atomic.Uint64
	totalFrees       atomic.Uint64
	doubleFrees      atomic.Uint64
	staleHandles     atomic.Uint64
	canaryViolations atomic.Uint64
	_                [64]byte
}

// New creates a new sharded off-heap Allocator.
func New(opts ...Option) *Allocator {
	cfg := allocatorConfig{
		maxEmptyExtBin: defaultMaxEmptyExtBin,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	a := &Allocator{
		canaryEnabled:  cfg.canaryEnabled,
		strictMode:     cfg.strictMode,
		maxEmptyExtBin: cfg.maxEmptyExtBin,
	}
	for i := range NumShards {
		a.tokens[i] = shardToken{idx: uint32(i)}
	}
	a.large.nextGen = 1
	a.large.live = make(map[Handle]largeAllocEntry)
	if memguardEnabled {
		a.guard = newMemguardState(cfg)
	}
	return a
}

func (a *Allocator) pickShard() uint32 {
	if tok := a.shardPool.Get(); tok != nil {
		idx := tok.(*shardToken).idx
		a.shardPool.Put(tok)
		return idx
	}
	idx := uint32(a.rr.Add(1)-1) & uint32(NumShards-1)
	a.shardPool.Put(&a.tokens[idx])
	return idx
}

func writeRedzoneCanary(buf []byte, h Handle, start, end int) {
	fillCanaryImpl(buf[start:end], makeCanaryBlock(h))
}

func checkRedzoneCanary(buf []byte, h Handle, start, end int) (badOff int, want, got byte, ok bool) {
	return verifyCanaryImpl(buf[start:end], makeCanaryBlock(h))
}

// Alloc allocates size bytes and returns its generation-tagged handle and bounded
// mutable slice. Warm calls perform zero heap allocations.
func (a *Allocator) Alloc(size int) (Handle, []byte, error) {
	if a == nil || a.closed.Load() {
		return 0, nil, ErrClosed
	}
	if size <= 0 {
		return 0, nil, ErrInvalidSize
	}
	if a.guard != nil {
		return a.guard.alloc(size, 3)
	}
	return a.allocOnShard(a.pickShard(), size)
}

// AllocWithShard allocates size bytes from shard (wrapped modulo NumShards),
// suited for pinned per-core or per-worker event loops.
func (a *Allocator) AllocWithShard(shard, size int) (Handle, []byte, error) {
	if a == nil || a.closed.Load() {
		return 0, nil, ErrClosed
	}
	if size <= 0 {
		return 0, nil, ErrInvalidSize
	}
	if a.guard != nil {
		return a.guard.alloc(size, 3)
	}
	return a.allocOnShard(uint32(shard)&uint32(NumShards-1), size)
}

// Acquire returns a value-type Lease owning size bytes.
// For size == 0, Acquire returns an empty no-op Lease and nil error.
func (a *Allocator) Acquire(size int) (Lease, error) {
	if size == 0 {
		return Lease{}, nil
	}
	h, b, err := a.Alloc(size)
	if err != nil {
		return Lease{}, err
	}
	return Lease{alloc: a, handle: h, buf: b}, nil
}

// AcquireWithShard returns a value-type Lease pinned to shard.
// For size == 0, AcquireWithShard returns an empty no-op Lease and nil error.
func (a *Allocator) AcquireWithShard(shard, size int) (Lease, error) {
	if size == 0 {
		return Lease{}, nil
	}
	h, b, err := a.AllocWithShard(shard, size)
	if err != nil {
		return Lease{}, err
	}
	return Lease{alloc: a, handle: h, buf: b}, nil
}

func (a *Allocator) allocOnShard(shard uint32, size int) (Handle, []byte, error) {
	needSize := size
	if a.canaryEnabled {
		if size > math.MaxInt-redzoneBytes {
			return 0, nil, ErrInvalidSize
		}
		needSize = size + redzoneBytes
	}
	class, ok := SizeClassIndex(needSize)
	if !ok {
		return a.allocLarge(size, needSize)
	}

	bin := &a.shards[shard].classes[class]
	bin.mu.Lock()
	if bin.closed {
		bin.mu.Unlock()
		return 0, nil, ErrClosed
	}

	var extIdx uint16
	if n := len(bin.partialExtID); n > 0 {
		extIdx = bin.partialExtID[n-1]
		// Fill a denser extent first so a sparse, short-lived batch can
		// drain. Sampling the two ends keeps selection constant-time.
		if n > 1 {
			first := bin.partialExtID[0]
			if bin.extents[first].live > bin.extents[extIdx].live {
				extIdx = first
			}
		}
	} else if n := len(bin.emptyExtIDs); n > 0 {
		extIdx = bin.emptyExtIDs[n-1]
		bin.emptyExtIDs = bin.emptyExtIDs[:n-1]
		bin.addPartial(extIdx)
	} else {
		newIdx, err := a.growBinLocked(bin, class)
		if err != nil {
			bin.mu.Unlock()
			return 0, nil, err
		}
		extIdx = newIdx
		bin.addPartial(extIdx)
	}

	ext := &bin.extents[extIdx]
	nFree := len(ext.free)
	slot := ext.free[nFree-1]
	ext.free = ext.free[:nFree-1]
	if nFree == 1 {
		bin.removePartial(extIdx)
	}
	gen := ext.gens[slot]
	ext.live++

	start := int(slot) * ext.slotSize
	end := start + size
	h := makeHandle(shard, uint32(class), uint32(extIdx), uint32(slot), gen)
	ext.reqSizes[slot] = uint32(size)
	if a.canaryEnabled {
		writeRedzoneCanary(ext.data, h, end, end+redzoneBytes)
	}
	buf := ext.data[start:end:end]
	bin.mu.Unlock()

	sh := &a.shards[shard]
	sh.liveObjects.Add(1)
	sh.liveBytes.Add(int64(size))
	sh.totalAllocs.Add(1)
	return h, buf, nil
}

func (a *Allocator) growBinLocked(bin *classBin, class int) (uint16, error) {
	slotSize := sizeClassTable[class]
	extBytes := extentSizeTable[class]
	capacity := extBytes / slotSize
	if capacity <= 0 || capacity > maxSlotsPerExtent {
		return 0, ErrInvalidSize
	}

	var extIdx uint16
	reused := false
	if n := len(bin.freeExtIDs); n > 0 {
		extIdx = bin.freeExtIDs[n-1]
		bin.freeExtIDs = bin.freeExtIDs[:n-1]
		reused = true
	} else {
		if len(bin.extents) >= maxExtentsPerBin {
			return 0, ErrInvalidSize
		}
		extIdx = uint16(len(bin.extents))
	}

	data, err := mmapAlloc(extBytes)
	if err != nil {
		if reused {
			bin.freeExtIDs = append(bin.freeExtIDs, extIdx)
		}
		return 0, err
	}

	if !reused {
		bin.extents = append(bin.extents, extent{})
	}
	ext := &bin.extents[extIdx]
	// A cached free stack is complete. Free already advanced each used
	// slot's generation and allocation overwrites reqSizes before publication.
	if ext.free == nil {
		ext.free = make([]uint16, capacity)
		// Share one pointer-free allocation without rounding tiny tables up.
		words := make([]uint32, 2*capacity)
		ext.gens = words[:capacity:capacity]
		ext.reqSizes = words[capacity : 2*capacity : 2*capacity]
		ext.prevGen = nextGen(ext.prevGen)
		for i := range capacity {
			ext.free[i] = uint16(capacity - 1 - i)
			ext.gens[i] = ext.prevGen
		}
	}
	ext.data, ext.slotSize, ext.capacity = data, slotSize, capacity

	a.mappedBytes.Add(int64(cap(data)))
	a.extents.Add(1)
	return extIdx, nil
}

func (a *Allocator) releaseExtentLocked(bin *classBin, extIdx uint16) error {
	ext := &bin.extents[extIdx]
	if ext.data == nil {
		return nil
	}
	mapped := cap(ext.data)
	_ = madviseDontNeed(ext.data[:mapped])
	if err := mmapRelease(ext.data); err != nil {
		return err
	}
	// Retain metadata only for the next few remaps. Large slot arrays
	// get one spare, small arrays get up to eight (about 10 KiB at 128 slots).
	limit := 1
	if ext.capacity <= 128 {
		limit = 8
	}
	if n := len(bin.freeExtIDs); n >= limit {
		old := &bin.extents[bin.freeExtIDs[n-limit]]
		*old = extent{prevGen: old.prevGen}
	}
	ext.data = nil
	if bin.closed {
		*ext = extent{prevGen: ext.prevGen}
	}
	bin.freeExtIDs = append(bin.freeExtIDs, extIdx)

	a.mappedBytes.Add(-int64(mapped))
	a.extents.Add(-1)
	a.reclaimedExtents.Add(1)
	a.reclaimedBytes.Add(uint64(mapped))
	return nil
}

func (a *Allocator) allocLarge(reqSize, needSize int) (Handle, []byte, error) {
	data, err := mmapAlloc(needSize)
	if err != nil {
		return 0, nil, err
	}

	a.large.mu.Lock()
	if a.large.closed {
		a.large.mu.Unlock()
		_ = mmapRelease(data)
		return 0, nil, ErrClosed
	}
	a.large.nextID++
	id := a.large.nextID & handleLargeIDMask
	if id == 0 {
		a.large.nextID++
		id = a.large.nextID & handleLargeIDMask
	}
	gen := a.large.nextGen
	a.large.nextGen = nextGen(gen)
	h := makeLargeHandle(id, gen)
	if a.canaryEnabled {
		writeRedzoneCanary(data, h, reqSize, reqSize+redzoneBytes)
	}
	a.large.live[h] = largeAllocEntry{
		data:     data,
		reqSize:  reqSize,
		hasCanry: a.canaryEnabled,
	}
	a.large.mu.Unlock()

	a.liveObjects.Add(1)
	a.liveBytes.Add(int64(reqSize))
	a.mappedBytes.Add(int64(cap(data)))
	a.largeAllocs.Add(1)
	a.totalAllocs.Add(1)
	return h, data[:reqSize:reqSize], nil
}

// Bytes returns the live mutable slice for h, or (nil, false) if h is zero,
// invalid, stale, freed, or the allocator is closed.
func (a *Allocator) Bytes(h Handle) ([]byte, bool) {
	if a == nil || h == 0 || a.closed.Load() {
		if a != nil {
			a.staleHandles.Add(1)
		}
		return nil, false
	}
	if a.guard != nil {
		b, ok := a.guard.bytes(h)
		if !ok {
			a.staleHandles.Add(1)
		}
		return b, ok
	}
	if handleIsLarge(h) {
		a.large.mu.Lock()
		e, ok := a.large.live[h]
		if !ok || a.large.closed {
			a.large.mu.Unlock()
			a.staleHandles.Add(1)
			return nil, false
		}
		buf := e.data[:e.reqSize:e.reqSize]
		a.large.mu.Unlock()
		return buf, true
	}

	shard, class, extIdx, slot, gen := splitHandle(h)
	if gen == 0 || class >= NumSizeClasses {
		a.staleHandles.Add(1)
		return nil, false
	}
	bin := &a.shards[shard].classes[class]
	bin.mu.Lock()
	if bin.closed || int(extIdx) >= len(bin.extents) {
		bin.mu.Unlock()
		a.staleHandles.Add(1)
		return nil, false
	}
	ext := &bin.extents[extIdx]
	if ext.data == nil || int(slot) >= ext.capacity || ext.gens[slot] != gen || ext.reqSizes[slot] == 0 {
		bin.mu.Unlock()
		a.staleHandles.Add(1)
		return nil, false
	}
	start := int(slot) * ext.slotSize
	end := start + int(ext.reqSizes[slot])
	buf := ext.data[start:end:end]
	bin.mu.Unlock()
	return buf, true
}

// Free releases the allocation identified by h.
//
// In default mode, freeing a zero, stale, or already-freed handle increments
// DoubleFrees and returns ErrDoubleFree (or panics when WithStrictMode(true)).
// Under -tags memguard on Unix, double-free always panics with both the
// allocation stack trace and the first-free stack trace.
func (a *Allocator) Free(h Handle) error {
	if a == nil {
		return ErrClosed
	}
	if a.guard != nil {
		return a.guard.free(h, 3)
	}
	if a.closed.Load() {
		return ErrClosed
	}
	if h == 0 {
		a.doubleFrees.Add(1)
		if a.strictMode {
			panic("vibemem: double free (zero handle)")
		}
		return ErrDoubleFree
	}
	if handleIsLarge(h) {
		return a.freeLarge(h)
	}
	return a.freeSharded(h)
}

func (a *Allocator) freeSharded(h Handle) error {
	shard, class, extIdx, slot, gen := splitHandle(h)
	if gen == 0 || class >= NumSizeClasses {
		a.doubleFrees.Add(1)
		if a.strictMode {
			panic(fmt.Sprintf("vibemem: double free or invalid handle %#x", h))
		}
		return ErrDoubleFree
	}

	bin := &a.shards[shard].classes[class]
	bin.mu.Lock()
	if bin.closed {
		bin.mu.Unlock()
		return ErrClosed
	}
	if int(extIdx) >= len(bin.extents) {
		bin.mu.Unlock()
		a.doubleFrees.Add(1)
		if a.strictMode {
			panic(fmt.Sprintf("vibemem: double free (extent %d out of range) handle=%#x", extIdx, h))
		}
		return ErrDoubleFree
	}
	ext := &bin.extents[extIdx]
	if ext.data == nil || int(slot) >= ext.capacity || ext.gens[slot] != gen || ext.reqSizes[slot] == 0 {
		bin.mu.Unlock()
		a.doubleFrees.Add(1)
		if a.strictMode {
			panic(fmt.Sprintf("vibemem: double free detected handle=%#x shard=%d class=%d extent=%d slot=%d gen=%d",
				h, shard, class, extIdx, slot, gen))
		}
		return ErrDoubleFree
	}

	start := int(slot) * ext.slotSize
	slotEnd := start + ext.slotSize
	reqSize := int(ext.reqSizes[slot])
	var canaryErr error
	if a.canaryEnabled {
		if badOff, want, got, ok := checkRedzoneCanary(ext.data, h, start+reqSize, start+reqSize+redzoneBytes); !ok {
			a.canaryViolations.Add(1)
			canaryErr = fmt.Errorf("%w: handle=%#x shard=%d class=%d extent=%d slot=%d reqSize=%d redzoneOff=%d want=0x%02x got=0x%02x",
				ErrCanaryCorrupt, h, shard, class, extIdx, slot, reqSize, badOff, want, got)
		}
	}

	poisonFill(ext.data[start:slotEnd:slotEnd])
	ng := nextGen(gen)
	ext.gens[slot] = ng
	if ng > ext.prevGen || (ext.prevGen == uint32(handleGenMask) && ng == 1) {
		ext.prevGen = ng
	}
	ext.reqSizes[slot] = 0
	wasFull := len(ext.free) == 0
	ext.free = append(ext.free, uint16(slot))
	ext.live--

	if ext.live == 0 {
		if !wasFull {
			bin.removePartial(uint16(extIdx))
		}
		if len(bin.emptyExtIDs) >= a.maxEmptyExtBin {
			if err := a.releaseExtentLocked(bin, uint16(extIdx)); err != nil {
				// Keep failed unmaps reachable for reuse or a later Purge.
				bin.emptyExtIDs = append(bin.emptyExtIDs, uint16(extIdx))
			}
		} else {
			bin.emptyExtIDs = append(bin.emptyExtIDs, uint16(extIdx))
		}
	} else if wasFull {
		bin.addPartial(uint16(extIdx))
	}
	bin.mu.Unlock()

	sh := &a.shards[shard]
	sh.liveObjects.Add(-1)
	sh.liveBytes.Add(-int64(reqSize))
	sh.totalFrees.Add(1)

	if canaryErr != nil && a.strictMode {
		panic(canaryErr.Error())
	}
	return canaryErr
}

func (a *Allocator) freeLarge(h Handle) error {
	a.large.mu.Lock()
	if a.large.closed {
		a.large.mu.Unlock()
		return ErrClosed
	}
	e, ok := a.large.live[h]
	if !ok {
		a.large.mu.Unlock()
		a.doubleFrees.Add(1)
		if a.strictMode {
			panic(fmt.Sprintf("vibemem: double free on large handle %#x", h))
		}
		return ErrDoubleFree
	}
	delete(a.large.live, h)
	a.large.mu.Unlock()

	var canaryErr error
	if e.hasCanry {
		if badOff, want, got, ok := checkRedzoneCanary(e.data, h, e.reqSize, e.reqSize+redzoneBytes); !ok {
			a.canaryViolations.Add(1)
			canaryErr = fmt.Errorf("%w: large handle=%#x reqSize=%d redzoneOff=%d want=0x%02x got=0x%02x",
				ErrCanaryCorrupt, h, e.reqSize, badOff, want, got)
		}
	}
	poisonFill(e.data[:cap(e.data)])
	mapped := cap(e.data)
	_ = madviseDontNeed(e.data[:mapped])
	_ = mmapRelease(e.data)

	a.liveObjects.Add(-1)
	a.liveBytes.Add(-int64(e.reqSize))
	a.mappedBytes.Add(-int64(mapped))
	a.largeAllocs.Add(-1)
	a.reclaimedBytes.Add(uint64(mapped))
	a.totalFrees.Add(1)

	if canaryErr != nil && a.strictMode {
		panic(canaryErr.Error())
	}
	return canaryErr
}

// Cached descriptors form a suffix of the LIFO free list. Leave generation
// history intact when dropping their slot arrays.
func (bin *classBin) discardSpares() {
	for i := len(bin.freeExtIDs) - 1; i >= 0; i-- {
		e := &bin.extents[bin.freeExtIDs[i]]
		if e.free == nil {
			break
		}
		*e = extent{prevGen: e.prevGen}
	}
}

// The caller holds bin.mu. At most maxExtentsPerBin entries exist, so
// a uint16 is sufficient. Removal repairs the moved entry.
func (bin *classBin) addPartial(id uint16) {
	bin.extents[id].partPos = uint16(len(bin.partialExtID))
	bin.partialExtID = append(bin.partialExtID, id)
}

func (bin *classBin) removePartial(id uint16) {
	i := int(bin.extents[id].partPos)
	last := len(bin.partialExtID) - 1
	if i != last {
		moved := bin.partialExtID[last]
		bin.partialExtID[i] = moved
		bin.extents[moved].partPos = uint16(i)
	}
	bin.partialExtID = bin.partialExtID[:last]
}

// Purge reclaims all completely empty mmap extents via madvise(MADV_DONTNEED)
// followed by munmap. In memguard mode, Purge releases quarantined PROT_NONE
// mappings while retaining stack tombstones for double-free diagnostics.
// Returns the number of extents or quarantined mappings reclaimed.
func (a *Allocator) Purge() int {
	if a == nil || a.closed.Load() {
		return 0
	}
	if a.guard != nil {
		return a.guard.purge()
	}
	reclaimed := 0
	for s := range NumShards {
		for c := range NumSizeClasses {
			bin := &a.shards[s].classes[c]
			bin.mu.Lock()
			if bin.closed || len(bin.emptyExtIDs) == 0 {
				bin.discardSpares()
				bin.mu.Unlock()
				continue
			}
			remaining := bin.emptyExtIDs[:0]
			for _, extIdx := range bin.emptyExtIDs {
				if err := a.releaseExtentLocked(bin, extIdx); err == nil {
					reclaimed++
				} else {
					remaining = append(remaining, extIdx)
				}
			}
			bin.discardSpares()
			bin.emptyExtIDs = remaining
			bin.mu.Unlock()
		}
	}
	return reclaimed
}

// Stats returns a point-in-time snapshot of allocator counters.
func (a *Allocator) Stats() Stats {
	if a == nil {
		return Stats{}
	}
	if a.guard != nil {
		return a.guard.stats()
	}
	liveObj := a.liveObjects.Load()
	liveB := a.liveBytes.Load()
	totA := a.totalAllocs.Load()
	totF := a.totalFrees.Load()
	dblF := a.doubleFrees.Load()
	for i := range NumShards {
		sh := &a.shards[i]
		liveObj += sh.liveObjects.Load()
		liveB += sh.liveBytes.Load()
		totA += sh.totalAllocs.Load()
		totF += sh.totalFrees.Load()
		dblF += sh.doubleFrees.Load()
	}
	return Stats{
		LiveObjects:      uint64(max(liveObj, 0)),
		LiveBytes:        uint64(max(liveB, 0)),
		MappedBytes:      uint64(max(a.mappedBytes.Load(), 0)),
		ReclaimedBytes:   a.reclaimedBytes.Load(),
		ReclaimedExtents: a.reclaimedExtents.Load(),
		Extents:          uint64(max(a.extents.Load(), 0)),
		LargeAllocs:      uint64(max(a.largeAllocs.Load(), 0)),
		TotalAllocs:      totA,
		TotalFrees:       totF,
		DoubleFrees:      dblF,
		StaleHandles:     a.staleHandles.Load(),
		CanaryViolations: a.canaryViolations.Load(),
	}
}

type testingTB interface {
	Helper()
	Fatalf(format string, args ...any)
}

// AssertNoLeaks fails t if any allocations remain live or if double-free or
// redzone canary violations were recorded.
func (a *Allocator) AssertNoLeaks(t testingTB) {
	t.Helper()
	s := a.Stats()
	if s.LiveObjects != 0 || s.DoubleFrees != 0 || s.CanaryViolations != 0 {
		t.Fatalf("vibemem: lifecycle violations detected: liveObjects=%d liveBytes=%d doubleFrees=%d canaryViolations=%d",
			s.LiveObjects, s.LiveBytes, s.DoubleFrees, s.CanaryViolations)
	}
}

// Close releases all backing OS mappings and checks for leaked allocations.
// It is idempotent. If allocations remain live at Close, Close still unmaps all
// OS memory and returns an error wrapping ErrLeakDetected (or panics under
// WithStrictMode(true) or -tags memguard with full creation stack traces).
func (a *Allocator) Close() error {
	if a == nil {
		return nil
	}
	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}
	if a.guard != nil {
		return a.guard.close()
	}

	var leakedObjs int64
	var leakedBytes int64
	var firstErr error

	for s := range NumShards {
		for c := range NumSizeClasses {
			bin := &a.shards[s].classes[c]
			bin.mu.Lock()
			bin.closed = true
			bin.discardSpares()
			for i := range bin.extents {
				ext := &bin.extents[i]
				if ext.data == nil {
					continue
				}
				if ext.live > 0 {
					leakedObjs += int64(ext.live)
					leakedBytes += int64(ext.live) * int64(ext.slotSize)
				}
				if err := a.releaseExtentLocked(bin, uint16(i)); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			bin.partialExtID = nil
			bin.emptyExtIDs = nil
			bin.freeExtIDs = nil
			bin.mu.Unlock()
		}
	}

	a.large.mu.Lock()
	a.large.closed = true
	for h, e := range a.large.live {
		leakedObjs++
		leakedBytes += int64(e.reqSize)
		mapped := cap(e.data)
		if err := mmapRelease(e.data); err != nil && firstErr == nil {
			firstErr = err
		}
		a.mappedBytes.Add(-int64(mapped))
		a.largeAllocs.Add(-1)
		a.reclaimedBytes.Add(uint64(mapped))
		delete(a.large.live, h)
	}
	a.large.mu.Unlock()

	if leakedObjs > 0 {
		leakErr := fmt.Errorf("%w: liveObjects=%d liveBytes=%d", ErrLeakDetected, leakedObjs, leakedBytes)
		if a.strictMode {
			panic(leakErr.Error())
		}
		return leakErr
	}
	return firstErr
}

func formatStack(pcs []uintptr) string {
	if len(pcs) == 0 {
		return "\n    <no stack>"
	}
	var b strings.Builder
	frames := runtime.CallersFrames(pcs)
	for {
		fr, more := frames.Next()
		fmt.Fprintf(&b, "\n    %s (%s:%d)", fr.Function, fr.File, fr.Line)
		if !more {
			break
		}
	}
	return b.String()
}
