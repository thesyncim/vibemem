// Package pagecache implements a pure-Go, zero-CGO, zero-unsafe fixed-budget
// buffer pool backed by arenapool anonymous mmap arenas (with Go-heap fallback
// on non-Unix platforms).
//
// Features preserved from vibedb's Store page cache:
//   - Pointer-free frame directory with lazy 256-slot blocks (<= 88 B/frame)
//   - Lock-free Add-first seqlock pinning with 64 cache-line-isolated pin shards
//   - Exact-span lazy-block zone allocator with small/large segregation
//   - S3-FIFO (small + main rings + open-addressed ghost table) + CLOCK eviction
//   - Per-zone dirty accounting and single-quantum open-zone placement
//   - Durability fencing (MarkDurable, MarkUnreachable, DiscardDirty)
//   - Coalesced demand misses and bounded portable prefetch workers (io.ReaderAt)
//   - In-place dirty edits and atomic canonical before/after swaps
package pagecache

import (
	"errors"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibemem/arenapool"
)

const (
	defaultPageSize        = 4096
	defaultPrefetchQueue   = 64
	defaultReadConcurrency = 4
	maxQueueDepth          = 1 << 16
	evictionScanZones      = 64
)

var (
	// ErrClosed reports use after Close has started.
	ErrClosed = errors.New("pagecache: cache is closed")
	// ErrPinned reports that no clean, unpinned contiguous slot span can admit
	// the requested extent, or that Close found active leases.
	ErrPinned = errors.New("pagecache: no clean unpinned extent is available")
	// ErrInvalidRef reports a malformed or unordered page reference.
	ErrInvalidRef = errors.New("pagecache: invalid page reference")
	// ErrLeaseClosed reports a Close against an already closed lease.
	ErrLeaseClosed = errors.New("pagecache: lease already closed")
	// ErrCanonicalBusy reports that a canonical swap target is absent, loading,
	// dirty, or pinned.
	ErrCanonicalBusy = errors.New("pagecache: page is not exclusively writable")
	// ErrCanonicalChanged reports that the resident page no longer matches the
	// expected before-image.
	ErrCanonicalChanged = errors.New("pagecache: page changed during swap")
)

// Key uniquely identifies an immutable fixed-size page extent.
type Key struct {
	Offset     uint64
	LogicalID  uint64
	Generation uint64
	Length     uint32
	Kind       uint16
}

func identityKey(key Key) Key { return key }

// FrameHint caches the frame index for a hot key. Give each reader its
// own hint for locality. Sharing and resetting a hint are also safe. A
// hint owns no pins. AcquireHinted validates the epoch, state and full key
// under a new pin before returning a lease.
type FrameHint struct {
	slot atomic.Uint32 // 0 = unset, frameIndex+1 = hint
	pin  atomic.Uint32 // 0 = unset, one-based preferred slot or sharedPinHint
}

// Store records frame index in h.
func (h *FrameHint) Store(frame int) {
	if h == nil || frame < 0 || uint64(frame) >= uint64(^uint32(0)) {
		return
	}
	h.slot.Store(uint32(frame) + 1)
}

// Load returns the hinted frame index, or -1 if unset.
func (h *FrameHint) Load() int {
	if h == nil {
		return -1
	}
	v := h.slot.Load()
	if v == 0 {
		return -1
	}
	return int(v - 1)
}

// Reset clears h.
func (h *FrameHint) Reset() {
	if h != nil {
		h.slot.Store(0)
		h.pin.Store(0)
	}
}

// ReadBackend identifies the active speculative-read engine.
type ReadBackend uint32

const (
	// BackendPortable uses standard positional io.ReaderAt prefetch workers.
	BackendPortable ReadBackend = iota
	// BackendNative uses the caller-supplied AsyncReader prefetch worker.
	BackendNative
)

// AsyncCompletion reports the outcome of one submitted asynchronous read.
type AsyncCompletion struct {
	UserData uint64
	Bytes    int
	Err      error
}

// AsyncReader is an optional caller-supplied asynchronous batch reader (for
// example backed by io_uring) that reads directly into the cache's arena.
// Open is called once on a dedicated OS-locked prefetch worker goroutine with
// the backing arena and queueDepth. Close is always called before the worker
// exits or falls back to portable io.ReaderAt reads, so any in-flight kernel
// references to the arena are drained before frames are reset.
type AsyncReader interface {
	Open(arena []byte, queueDepth int) error
	PrepareRead(arenaOffset, length int, fileOffset int64, userData uint64) error
	SubmitAndWait(count uint32) error
	PopBatch(max uint32) ([]AsyncCompletion, error)
	Close() error
}

// Options configures a Cache's residency budget, framing validation, and
// prefetch bounds.
type Options struct {
	// PageSize is the allocation quantum in bytes (power of two >= 512). Zero
	// selects 4096.
	PageSize int
	// MaxPageSize is the largest single extent and zone size (multiple of
	// PageSize, power of two). Zero selects PageSize.
	MaxPageSize int
	// ResidentBytes is rounded down to whole PageSize slots.
	ResidentBytes int64
	// DataStart optionally rejects keys whose Offset is below DataStart.
	DataStart uint64
	// PrefetchQueue bounds queued speculative reads. Zero selects 64.
	PrefetchQueue int
	// ReadConcurrency is the fixed number of portable prefetch workers. Zero
	// selects 4.
	ReadConcurrency int
	// ReadQueueDepth bounds one native asynchronous submission batch. Zero
	// selects PrefetchQueue.
	ReadQueueDepth int
	// AsyncReader optionally supplies a native batch prefetch backend (for
	// example io_uring) without coupling pagecache to a platform ring package.
	AsyncReader AsyncReader
	// RequireAsyncReader fails New when AsyncReader.Open fails instead of
	// falling back to portable io.ReaderAt prefetch workers.
	RequireAsyncReader bool
	// SingleQuantumKind optionally names a Kind counted separately in
	// DirtyPlacement.UnfencedValuePages when placed in a single-quantum slot.
	SingleQuantumKind uint16
	// ValidateKey optionally rejects invalid keys before any I/O or lookup.
	// When nil, any power-of-two/aligned extent in [PageSize, MaxPageSize] is accepted.
	ValidateKey func(Key) bool
	// ValidateLoaded optionally validates a loaded or staged page buffer (for
	// example verifying a checksummed header once without rehashing) and
	// returns its logical payload length starting at PayloadOffset.
	ValidateLoaded func(key Key, page []byte) (payloadLen int, err error)
	// Validate optionally validates a raw page buffer when ValidateLoaded is
	// nil. When both are nil, the entire page (minus PayloadOffset) is exposed
	// as the payload.
	Validate func(key Key, page []byte) error
	// PayloadOffset optionally sets the payload start offset inside a leased
	// page for Lease.Payload. Zero starts at byte 0.
	PayloadOffset int
	// TrailerSize reserves trailing bytes protected from in-place edits in
	// ReplaceLeasedCanonicalDirty (for example a page checksum trailer).
	TrailerSize int
	// ArenaPool overrides arenapool.Default when non-nil.
	ArenaPool *arenapool.Pool
}

func (o Options) normalized() (Options, int, error) {
	if o.PageSize == 0 {
		o.PageSize = defaultPageSize
	}
	if !validPowerOfTwoSize(o.PageSize) || uint64(o.PageSize) > uint64(^uint32(0)) {
		return Options{}, 0, fmt.Errorf("%w: page size %d", ErrInvalidRef, o.PageSize)
	}
	if o.MaxPageSize == 0 {
		o.MaxPageSize = o.PageSize
	}
	if !validPowerOfTwoSize(o.MaxPageSize) || o.MaxPageSize < o.PageSize ||
		o.MaxPageSize%o.PageSize != 0 || o.MaxPageSize/o.PageSize > 255 {
		return Options{}, 0, fmt.Errorf("%w: max page size %d", ErrInvalidRef, o.MaxPageSize)
	}
	if o.ResidentBytes < int64(o.MaxPageSize) {
		return Options{}, 0, fmt.Errorf("%w: resident budget %d is smaller than one %d-byte page",
			ErrInvalidRef, o.ResidentBytes, o.MaxPageSize)
	}
	slots64 := o.ResidentBytes / int64(o.PageSize)
	const maxInt = int64(^uint(0) >> 1)
	if slots64 <= 0 || slots64 > maxInt/int64(o.PageSize) || slots64 > maxInt/2 ||
		slots64 >= int64(cacheTableTombstone-1) {
		return Options{}, 0, fmt.Errorf("%w: resident budget overflows address space", ErrInvalidRef)
	}
	if o.PrefetchQueue == 0 {
		o.PrefetchQueue = defaultPrefetchQueue
	}
	if o.ReadConcurrency == 0 {
		o.ReadConcurrency = defaultReadConcurrency
	}
	if o.ReadQueueDepth == 0 {
		o.ReadQueueDepth = o.PrefetchQueue
	}
	if o.PrefetchQueue < 1 || o.PrefetchQueue > maxQueueDepth ||
		o.ReadConcurrency < 1 || o.ReadConcurrency > maxQueueDepth ||
		o.ReadQueueDepth < 1 || o.ReadQueueDepth > maxQueueDepth {
		return Options{}, 0, fmt.Errorf("%w: prefetch queue, read concurrency, or read queue depth out of bounds", ErrInvalidRef)
	}
	if o.PayloadOffset < 0 || o.TrailerSize < 0 || o.PayloadOffset+o.TrailerSize > o.PageSize {
		return Options{}, 0, fmt.Errorf("%w: payload/trailer offset out of bounds", ErrInvalidRef)
	}
	o.ResidentBytes = slots64 * int64(o.PageSize)
	return o, int(slots64), nil
}

func validPowerOfTwoSize(n int) bool {
	return n >= 512 && n&(n-1) == 0
}

const (
	frameEmpty = iota
	frameLoading
	frameReady
	frameTail
	frameExclusive

	cacheTableEmpty     = uint32(0)
	cacheTableTombstone = ^uint32(0)
)

const (
	frameFlagPrefetched = 1 << iota
	frameFlagDoomed
	frameFlagWritePinned
	frameFlagNeedsReseal
	frameFlagBufferedOwned
	frameFlagChecked
	frameFlagInMain
	frameFlagS3FreqShift = 7
	frameFlagS3FreqMask  = uint32(3) << frameFlagS3FreqShift
)

type s3Ring struct {
	initial [initialS3RingCap]uint64
	buf     []uint64 // packed (uint32(epoch)<<32) | uint32(frameIndex)
	head    uint32
	tail    uint32
	count   uint32
}

// The first two queues and ghost directory belong to the cache. Larger
// working sets grow only when the corresponding structure fills.
type s3State struct {
	initialKeys  [initialS3GhostCap]uint64
	initialLive  [initialS3GhostCap]uint8
	initialTable [2 * initialS3GhostCap]uint32
	small        s3Ring
	main         s3Ring
	ghostKeys    []uint64
	ghostLive    []uint8
	ghostTable   []uint32
	ghostMask    uint64
	ghostHead    int
	ghostCount   int
	ghostTombs   int
	ghostCap     int
	promotions   uint64
	ghostHits    uint64
	smallEvicts  uint64
	mainEvicts   uint64
}

// frameControl holds pointer-free metadata for one allocation quantum slot.
// The pin fast path (tryPinFrameReadyActive) reads only the leading atomic
// fields without acquiring lock. Kept strictly <= 88 bytes with zero Go pointers.
type frameControl struct {
	epoch                                     atomic.Uint64
	state                                     atomic.Uint32
	payloadLength                             uint32
	offset, logicalID, generation, lengthKind atomic.Uint64
	flags                                     atomic.Uint32
	referenced                                atomic.Bool

	pins            atomic.Uint32
	hits            atomic.Uint32
	dirty           uint64
	dirtyPosition   uint32
	lock            sync.Mutex
	reservationSpan uint8
}

// Stats is a point-in-time accounting snapshot for a Cache.
type Stats struct {
	CapacityBytes    uint64
	ResidentBytes    uint64
	ReservedBytes    uint64
	FrameSize        uint32
	Frames           uint32
	ReadyFrames      uint32
	LoadingFrames    uint32
	PinnedFrames     uint32
	Pins             uint64
	Hits             uint64
	Misses           uint64
	Coalesced        uint64
	ReadErrors       uint64
	Prefetches       uint64
	PinnedPages      uint64
	DirtyBytes       uint64
	PageReads        uint64
	ReadBytes        uint64
	PrefetchHits     uint64
	Evictions        uint64
	PrefetchQueued   uint64
	PrefetchDropped  uint64
	CrossClassTakes  uint64
	QueueDepth       uint64
	AsyncReadBatches uint64
	LargestReadBatch uint32
	S3Promotions     uint64
	S3GhostHits      uint64
	S3SmallEvicts    uint64
	S3MainEvicts     uint64
}

// Cache is a fixed-budget, concurrent buffer pool backed by anonymous mmap on
// Unix (via arenapool) and pointer-free Go-heap memory elsewhere.
type Cache struct {
	reader        io.ReaderAt
	options       Options
	pool          *arenapool.Pool
	dataStart     uint64
	pageSizeMask  uint64
	pageSizeShift uint8
	zoneShift     uint8
	arena         []byte
	firstFrames   []frameControl
	frameCount    int
	frameBlocks   []atomic.Pointer[frameBlock]
	sidecarBlocks []atomic.Pointer[sidecarBlock]
	spareLock     sync.Mutex
	spareSidecars []*sidecarEntry
	frameHigh     int
	table         []atomic.Uint32
	tableView     atomic.Pointer[lookupTable]
	fullTableSize int
	tableLive     int
	blocks        blockAllocator
	tombs         int
	hand          int
	s3            s3State
	// evictionScratch holds head-frame indices for one exact-span victim window.
	evictionScratch    []uint32
	dirtyBytes         uint64
	dirtyReservedBytes uint64
	dirtyZoneSlots     []uint16
	dirtyOpenZones     []uint64
	dirtyFreeZones     int
	fullZones          int
	unfencedExtents    int
	unfencedValuePages int
	dirtyFrames        []uint32
	reservedSlots      int
	maxActiveSlots     int
	budgetGrower       func(minBytes, maxBytes int64, force bool) int64
	activeLoads        int
	mu                 sync.Mutex
	cond               sync.Cond
	closing            atomic.Bool
	closed             bool
	cacheHitsBase      atomic.Uint64
	cacheMisses        uint64
	coalesced          uint64
	readErrors         uint64
	pageReads          uint64
	readBytes          uint64
	prefetchHits       atomic.Uint64
	evictions          uint64
	prefetchQueued     uint64
	prefetchDropped    uint64
	asyncReadBatches   uint64
	largestReadBatch   uint32
	readBackend        atomic.Uint32
	prefetch           *keyRing
	prefetchWake       chan struct{}
	prefetchStop       chan struct{}
	prefetchClosed     atomic.Bool
	prefetchCloseOnce  sync.Once
	workers            sync.WaitGroup
	pinSequence        atomic.Uint32
	pinContended       atomic.Bool
	pinCollisions      atomic.Uint32
	pinSlots           [numPinShards]pinSlot
}

// New constructs a Cache over reader (which may be nil for pure in-memory/dirty
// caches that never suffer demand misses).
func New(reader io.ReaderAt, opts Options) (*Cache, error) {
	normalized, slotCount, err := opts.normalized()
	if err != nil {
		return nil, err
	}
	pool := normalized.ArenaPool
	if pool == nil {
		pool = arenapool.Default
	}
	arena, err := pool.Allocate(slotCount * normalized.PageSize)
	if err != nil {
		return nil, fmt.Errorf("pagecache: allocate arena: %w", err)
	}
	zoneSlots := normalized.MaxPageSize / normalized.PageSize
	fullZones := slotCount / zoneSlots
	c := &Cache{
		reader:         reader,
		options:        normalized,
		pool:           pool,
		dataStart:      normalized.DataStart,
		pageSizeMask:   uint64(normalized.PageSize - 1),
		pageSizeShift:  uint8(bits.TrailingZeros32(uint32(normalized.PageSize))),
		zoneShift:      uint8(bits.TrailingZeros32(uint32(zoneSlots))),
		arena:          arena,
		dirtyFreeZones: fullZones,
		fullZones:      fullZones,
		maxActiveSlots: slotCount,
	}
	c.initDirectory(slotCount, zoneSlots)
	c.resetOpenZonesLocked()
	c.cond.L = &c.mu
	if err := c.initReadBackend(); err != nil {
		_ = pool.Release(arena)
		return nil, err
	}
	return c, nil
}

// Lease pins one validated resident frame. Single-owner: do not copy after
// first use. Views returned by Page and Payload remain valid until Release.
type Lease struct {
	cache         *Cache
	frame         int
	key           Key
	payloadOffset uint32
	payloadLength uint32
	page          []byte
	epoch         uint64
	pinSlot       uint8
}

// Key returns the immutable identity of the leased page.
func (l *Lease) Key() Key {
	if l == nil {
		return Key{}
	}
	return l.key
}

// FrameIndex returns the resident slot index holding this lease, or -1.
func (l *Lease) FrameIndex() int {
	if l == nil || l.cache == nil {
		return -1
	}
	return l.frame
}

// Epoch returns the frame incarnation epoch captured when the lease was acquired.
func (l *Lease) Epoch() uint64 {
	if l == nil || l.cache == nil {
		return 0
	}
	return l.epoch
}

// Payload returns a capacity-clipped view of the validated page payload.
func (l *Lease) Payload() []byte {
	if l == nil || l.page == nil {
		return nil
	}
	start := int(l.payloadOffset)
	end := start + int(l.payloadLength)
	if start < 0 || end < start || end > len(l.page) {
		return nil
	}
	return l.page[start:end:end]
}

// Page returns the complete capacity-clipped page buffer.
func (l *Lease) Page() []byte {
	if l == nil {
		return nil
	}
	return l.page
}

// Sidecar returns the optional parsed metadata attached to this frame for its
// current epoch, or nil if absent or stale.
func (l *Lease) Sidecar() any {
	if l == nil || l.cache == nil {
		return nil
	}
	e := l.cache.sidecarAt(l.frame)
	if e == nil || e.epoch != l.epoch {
		return nil
	}
	return e.value
}

// SetSidecar attaches parsed metadata to this frame for its current epoch.
func (l *Lease) SetSidecar(v any) {
	if l == nil || l.cache == nil || v == nil {
		return
	}
	e := l.cache.takeSidecar()
	e.epoch = l.epoch
	e.value = v
	l.cache.keepSidecar(l.frame, e)
}

// Release unpins the frame. Idempotent for one Lease value.
func (l *Lease) Release() {
	if l == nil || l.cache == nil {
		return
	}
	cache := l.cache
	slot := l.pinSlot
	l.pinSlot = 0
	cache.releaseWithSlot(l.frame, l.key, l.epoch, slot)
	l.cache = nil
	l.page = nil
	l.payloadOffset = 0
	l.payloadLength = 0
}

// Close releases the lease and returns ErrLeaseClosed if already released.
func (l *Lease) Close() error {
	if l == nil || l.cache == nil {
		return ErrLeaseClosed
	}
	l.Release()
	return nil
}

// Acquire returns a pinned Lease over key. Concurrent misses coalesce onto one
// physical read. Returns ErrPinned when no clean unpinned contiguous span is available.
func (c *Cache) Acquire(key Key) (Lease, error) {
	return c.load(key, true, false)
}

// AcquireHinted attempts to pin key using hint directly before falling back to
// table lookup or loading, updating hint on success.
func (c *Cache) AcquireHinted(key Key, hint *FrameHint) (Lease, error) {
	if hint == nil {
		return c.Acquire(key)
	}
	if err := c.validateKey(key); err != nil {
		return Lease{}, err
	}
	var lease Lease
	if idx := hint.Load(); idx >= 0 && c.tryPinFrameReady(idx, key, &lease, hint) {
		return lease, nil
	}
	lease, err := c.Acquire(key)
	if err == nil {
		hint.Store(lease.frame)
	}
	return lease, err
}

// ReadInto copies one validated page payload into dst using the cache's
// sharded pin fast path.
func (c *Cache) ReadInto(key Key, dst []byte) (int, error) {
	lease, err := c.Acquire(key)
	if err != nil {
		return 0, err
	}
	payload := lease.Payload()
	if len(payload) > len(dst) {
		lease.Release()
		return 0, ErrInvalidRef
	}
	n := copy(dst, payload)
	lease.Release()
	return n, nil
}

func (c *Cache) validateKey(key Key) error {
	if c == nil {
		return ErrClosed
	}
	if c.closing.Load() {
		return ErrClosed
	}
	if key.Length == 0 || key.Generation == 0 ||
		uint64(key.Length) > uint64(c.options.MaxPageSize) ||
		uint64(key.Length)&c.pageSizeMask != 0 ||
		key.Offset&c.pageSizeMask != 0 ||
		key.Offset < c.dataStart {
		return ErrInvalidRef
	}
	if ^uint64(0)-key.Offset < uint64(key.Length) {
		return ErrInvalidRef
	}
	if c.options.ValidateKey != nil && !c.options.ValidateKey(key) {
		return ErrInvalidRef
	}
	return nil
}

// ReservationBytes returns the cache bytes required to admit an extent of
// length bytes without acquiring any lock or allocating. It returns zero when
// length is not a quantum-aligned extent within [PageSize, MaxPageSize].
func (c *Cache) ReservationBytes(length uint32) uint64 {
	if c == nil {
		return 0
	}
	quantum := uint64(c.options.PageSize)
	logical := uint64(length)
	if logical < quantum || logical > uint64(c.options.MaxPageSize) || logical%quantum != 0 {
		return 0
	}
	return logical
}

// Invalidate removes one clean, unpinned admitted frame for key. Loading,
// dirty, reader-pinned, or write-pinned frames remain in place and return false.
func (c *Cache) Invalidate(key Key) bool {
	if c == nil {
		return false
	}
	if err := c.validateKey(key); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	index, ok := c.lookupLocked(keyHash(key), key)
	if !ok {
		return false
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	c.drainFramePins(index, frame)
	if frame.state.Load() == frameLoading || frame.dirty != 0 ||
		c.framePinned(index, frame) || frame.flags.Load()&frameFlagWritePinned != 0 {
		return false
	}
	return c.resetExtentLocked(index)
}

// ReadBackend reports the active speculative-read backend without locking or
// performing I/O.
func (c *Cache) ReadBackend() ReadBackend {
	if c == nil {
		return BackendPortable
	}
	return ReadBackend(c.readBackend.Load())
}

// Stats returns a snapshot of cache counters. Concurrent fast-path hits
// and pins are sampled independently and may change during the scan.
func (c *Cache) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	c.mu.Lock()
	var hits uint64 = c.cacheHitsBase.Load()
	// Snapshot each slot once for reporting. Never use this snapshot to
	// make eviction or reclamation decisions. Fast pins can change while
	// c.mu is held, just as they can during the frame walk.
	var pinned [numPinShards]uint32
	n := 0
	for i := range c.pinSlots {
		hits += c.pinSlots[i].hits.Load()
		if id := c.pinSlots[i].frame.Load(); id != 0 {
			pinned[n] = id
			n++
		}
	}
	slots := pinned[:n]
	slices.Sort(slots)
	var queueDepth uint64
	if c.prefetch != nil {
		queueDepth = uint64(c.prefetch.Len())
	}
	stats := Stats{
		CapacityBytes:    uint64(c.frameCount) * uint64(c.options.PageSize),
		FrameSize:        uint32(c.options.PageSize),
		Frames:           uint32(c.frameCount),
		Misses:           c.cacheMisses,
		Coalesced:        c.coalesced,
		ReadErrors:       c.readErrors,
		PageReads:        c.pageReads,
		ReadBytes:        c.readBytes,
		PrefetchHits:     c.prefetchHits.Load(),
		Evictions:        c.evictions,
		PrefetchQueued:   c.prefetchQueued,
		PrefetchDropped:  c.prefetchDropped,
		CrossClassTakes:  c.blocks.crossClassTakes,
		QueueDepth:       queueDepth,
		AsyncReadBatches: c.asyncReadBatches,
		LargestReadBatch: c.largestReadBatch,
		S3Promotions:     c.s3.promotions,
		S3GhostHits:      c.s3.ghostHits,
		S3SmallEvicts:    c.s3.smallEvicts,
		S3MainEvicts:     c.s3.mainEvicts,
	}
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if state == frameTail {
			continue
		}
		frame.lock.Lock()
		state = frame.state.Load()
		if state == frameTail {
			frame.lock.Unlock()
			continue
		}
		switch state {
		case frameLoading:
			stats.LoadingFrames++
		case frameReady:
			stats.ReadyFrames++
		}
		if state != frameEmpty {
			stats.ResidentBytes += uint64(frame.length())
			stats.ReservedBytes += uint64(frame.reservationSpan) * uint64(c.options.PageSize)
		}
		pins := uint64(frame.pins.Load())
		// Slots contain frame index + 1. Some sampled indices may be
		// skipped by the directory walk. Count duplicates individually.
		for len(slots) != 0 && slots[0] <= uint32(i+1) {
			if slots[0] == uint32(i+1) {
				pins++
			}
			slots = slots[1:]
		}
		if pins != 0 {
			stats.PinnedPages++
			stats.PinnedFrames++
			stats.Pins += pins
		}
		hits += uint64(frame.hits.Load())
		frame.lock.Unlock()
	}
	stats.DirtyBytes = c.dirtyBytes
	stats.Hits = hits
	c.mu.Unlock()
	return stats
}

// DirtyCapacityAvailable returns unused dirty arena bytes.
func (c *Cache) DirtyCapacityAvailable() uint64 {
	dirty, capacity := c.DirtyWindow()
	if dirty >= capacity {
		return 0
	}
	return capacity - dirty
}

// DirtyReservedBytes returns arena bytes currently held by dirty extents.
func (c *Cache) DirtyReservedBytes() uint64 {
	dirty, _ := c.DirtyWindow()
	return dirty
}

// DirtyWindow returns dirty reserved bytes and total arena capacity together.
func (c *Cache) DirtyWindow() (dirty, capacity uint64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirtyReservedBytes, uint64(c.frameCount) * uint64(c.options.PageSize)
}

// Close stops admission and prefetch, then releases the arena back to the pool.
// If any lease is still held, Close returns ErrPinned without releasing the arena.
func (c *Cache) Close() error { return c.closeWithPolicy(false) }

// CloseDiscard stops admission and prefetch, then directly unmaps the arena
// without scrubbing or returning it to the pool.
func (c *Cache) CloseDiscard() error { return c.closeWithPolicy(true) }

func (c *Cache) closeWithPolicy(discard bool) error {
	if c == nil {
		return nil
	}
	c.closing.Store(true)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if c.prefetch != nil {
		c.prefetchClosed.Store(true)
		c.prefetchCloseOnce.Do(func() {
			if c.prefetchStop != nil {
				close(c.prefetchStop)
			}
		})
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	c.workers.Wait()

	c.mu.Lock()
	for c.activeLoads != 0 {
		c.cond.Wait()
	}
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil {
			continue
		}
		if state := frame.state.Load(); state == frameTail || state == frameEmpty {
			continue
		}
		frame.lock.Lock()
		c.drainFramePins(i, frame)
		pinned := c.framePinned(i, frame)
		frame.lock.Unlock()
		if pinned {
			c.mu.Unlock()
			return ErrPinned
		}
	}
	arena := c.arena
	c.arena = nil
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil || frame.state.Load() == frameEmpty {
			continue
		}
		frame.lock.Lock()
		c.cacheHitsBase.Add(uint64(frame.hits.Load()))
		frame.storeKey(Key{})
		frame.dirty = 0
		frame.hits.Store(0)
		frame.payloadLength = 0
		frame.reservationSpan = 0
		frame.pins.Store(0)
		frame.state.Store(frameEmpty)
		frame.dirtyPosition = 0
		frame.referenced.Store(false)
		frame.flags.Store(0)
		frame.lock.Unlock()
	}
	for i := range c.table {
		c.table[i].Store(cacheTableEmpty)
	}
	clear(c.sidecarBlocks)
	c.spareSidecars = nil
	c.tombs = 0
	c.tableLive = 0
	c.s3 = s3State{}
	c.reservedSlots = 0
	c.dirtyBytes = 0
	c.dirtyReservedBytes = 0
	clear(c.dirtyZoneSlots)
	c.dirtyFreeZones = c.fullZones
	c.resetOpenZonesLocked()
	c.unfencedExtents = 0
	c.unfencedValuePages = 0
	clear(c.dirtyFrames)
	c.dirtyFrames = c.dirtyFrames[:0]
	c.closed = true
	c.mu.Unlock()

	var err error
	if discard {
		err = c.pool.ReleaseDirectUnmap(arena)
	} else {
		err = c.pool.Release(arena)
	}
	if err != nil {
		return fmt.Errorf("pagecache: release arena: %w", err)
	}
	return nil
}
