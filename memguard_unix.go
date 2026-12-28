//go:build unix && memguard

package vibemem

import (
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	memguardEnabled           = true
	defaultQuarantineMax      = 1024
	defaultQuarantineMaxBytes = int64(64 << 20) // 64 MiB
	maxTombstones             = 4096
)

type memguardEntry struct {
	handle    Handle
	mapping   []byte // full [leadingGuard][dataPages][trailingGuard] mapping
	dataPages []byte // slice alias to mapping[page : page+dataPagesLen]
	page      int
	dataStart int // offset of user slice inside dataPages
	dataEnd   int // end offset of user slice inside dataPages
	reqSize   int
	underflow bool
	freed     bool
	unmapped  bool
	allocNPC  int
	allocPCs  [maxStackFrames]uintptr
	freeNPC   int
	freePCs   [maxStackFrames]uintptr
}

type memguardTombstone struct {
	handle   Handle
	reqSize  int
	allocNPC int
	allocPCs [maxStackFrames]uintptr
	freeNPC  int
	freePCs  [maxStackFrames]uintptr
}

type memguardState struct {
	mu             sync.Mutex
	page           int
	underflow      bool
	quarantineMax  int
	quarantineMaxB int64
	closed         bool

	nextID  uint64
	nextGen uint32

	live            map[Handle]*memguardEntry
	quarantine      []*memguardEntry // FIFO ring of PROT_NONE mappings
	quarantineBytes int64
	tombstones      map[Handle]*memguardTombstone
	tombstoneOrder  []Handle

	mappedBytes      int64
	liveBytes        int64
	reclaimedBytes   uint64
	reclaimedCount   uint64
	totalAllocs      uint64
	totalFrees       uint64
	doubleFrees      uint64
	staleHandles     uint64
	canaryViolations uint64
}

func newMemguardState(cfg allocatorConfig) *memguardState {
	qMax := defaultQuarantineMax
	qMaxB := defaultQuarantineMaxBytes
	if cfg.quarantineMaxSet {
		if cfg.quarantineMax > 0 {
			qMax = cfg.quarantineMax
		}
		if cfg.quarantineMaxB > 0 {
			qMaxB = cfg.quarantineMaxB
		}
	}
	return &memguardState{
		page:           osPageSize(),
		underflow:      cfg.underflowGuard,
		quarantineMax:  qMax,
		quarantineMaxB: qMaxB,
		nextGen:        1,
		live:           make(map[Handle]*memguardEntry),
		tombstones:     make(map[Handle]*memguardTombstone),
	}
}

func fillGapCanary(dataPages []byte, h Handle, start, end int) {
	for i := start; i < end; i++ {
		dataPages[i] = canaryByte(h, i-start)
	}
}

func verifyGapCanary(dataPages []byte, h Handle, start, end int) (badOff int, want, got byte, ok bool) {
	for i := start; i < end; i++ {
		w := canaryByte(h, i-start)
		if dataPages[i] != w {
			return i - start, w, dataPages[i], false
		}
	}
	return 0, 0, 0, true
}

func (g *memguardState) alloc(size, skip int) (Handle, []byte, error) {
	if size <= 0 {
		return 0, nil, ErrInvalidSize
	}
	dataPagesLen, err := roundUpPageSize(size)
	if err != nil {
		return 0, nil, err
	}
	if dataPagesLen > math.MaxInt-2*g.page {
		return 0, nil, ErrInvalidSize
	}
	totalMap := g.page + dataPagesLen + g.page

	// Map entire region PROT_NONE first so guard pages are never accessible.
	mapping, err := unix.Mmap(-1, 0, totalMap, unix.PROT_NONE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return 0, nil, err
	}
	dataPages := mapping[g.page : g.page+dataPagesLen]
	if err := unix.Mprotect(dataPages, unix.PROT_READ|unix.PROT_WRITE); err != nil {
		_ = unix.Munmap(mapping)
		return 0, nil, err
	}

	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		_ = unix.Munmap(mapping)
		return 0, nil, ErrClosed
	}
	g.nextID++
	id := g.nextID & handleLargeIDMask
	if id == 0 {
		g.nextID++
		id = g.nextID & handleLargeIDMask
	}
	gen := g.nextGen
	g.nextGen = nextGen(gen)
	h := makeLargeHandle(id, gen)

	var dataStart, dataEnd int
	if g.underflow {
		// Left-aligned: byte 0 touches the leading PROT_NONE guard page.
		dataStart = 0
		dataEnd = size
		fillGapCanary(dataPages, h, dataEnd, dataPagesLen)
	} else {
		// Right-aligned (default): last byte touches the trailing PROT_NONE guard page.
		dataStart = dataPagesLen - size
		dataEnd = dataPagesLen
		fillGapCanary(dataPages, h, 0, dataStart)
	}

	entry := &memguardEntry{
		handle:    h,
		mapping:   mapping,
		dataPages: dataPages,
		page:      g.page,
		dataStart: dataStart,
		dataEnd:   dataEnd,
		reqSize:   size,
		underflow: g.underflow,
	}
	entry.allocNPC = runtime.Callers(skip, entry.allocPCs[:])

	g.live[h] = entry
	g.mappedBytes += int64(len(mapping))
	g.liveBytes += int64(size)
	g.totalAllocs++
	g.mu.Unlock()

	return h, dataPages[dataStart:dataEnd:dataEnd], nil
}

func (g *memguardState) bytes(h Handle) ([]byte, bool) {
	if h == 0 {
		return nil, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, false
	}
	e, ok := g.live[h]
	if !ok || e.freed {
		g.staleHandles++
		return nil, false
	}
	return e.dataPages[e.dataStart:e.dataEnd:e.dataEnd], true
}

func (g *memguardState) free(h Handle, skip int) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return ErrClosed
	}
	if h == 0 {
		g.doubleFrees++
		g.mu.Unlock()
		panic("memguard: double free or invalid zero handle")
	}

	e, ok := g.live[h]
	if !ok {
		g.doubleFrees++
		if ts, found := g.tombstones[h]; found {
			allocStack := formatStack(ts.allocPCs[:ts.allocNPC])
			freeStack := formatStack(ts.freePCs[:ts.freeNPC])
			g.mu.Unlock()
			panic(fmt.Sprintf("memguard: double free detected! handle=%#x size=%d\n  allocated at:%s\n  first freed at:%s",
				h, ts.reqSize, allocStack, freeStack))
		}
		g.mu.Unlock()
		panic(fmt.Sprintf("memguard: double free or unknown handle=%#x", h))
	}

	var gapStart, gapEnd int
	gapName := "leading-gap"
	if e.underflow {
		gapStart = e.dataEnd
		gapEnd = len(e.dataPages)
		gapName = "trailing-gap"
	} else {
		gapStart = 0
		gapEnd = e.dataStart
	}
	if badOff, want, got, ok := verifyGapCanary(e.dataPages, h, gapStart, gapEnd); !ok {
		g.canaryViolations++
		allocStack := formatStack(e.allocPCs[:e.allocNPC])
		g.mu.Unlock()
		panic(fmt.Sprintf("memguard: buffer overflow/underflow canary corruption! handle=%#x size=%d region=%s offset=%d want=0x%02x got=0x%02x\n  allocated at:%s",
			h, e.reqSize, gapName, badOff, want, got, allocStack))
	}

	// Poison user payload before revoking page permissions.
	user := e.dataPages[e.dataStart:e.dataEnd]
	for i := range user {
		user[i] = PoisonPattern
	}

	// Immediately revoke all access so any dangling []byte read or write SIGSEGVs.
	if err := unix.Mprotect(e.dataPages, unix.PROT_NONE); err != nil {
		g.mu.Unlock()
		panic(fmt.Sprintf("memguard: mprotect(PROT_NONE) failed: %v", err))
	}

	e.freed = true
	e.freeNPC = runtime.Callers(skip, e.freePCs[:])
	delete(g.live, h)
	g.liveBytes -= int64(e.reqSize)
	g.totalFrees++

	g.recordTombstoneLocked(&memguardTombstone{
		handle:   h,
		reqSize:  e.reqSize,
		allocNPC: e.allocNPC,
		allocPCs: e.allocPCs,
		freeNPC:  e.freeNPC,
		freePCs:  e.freePCs,
	})

	g.quarantine = append(g.quarantine, e)
	g.quarantineBytes += int64(len(e.mapping))
	g.evictQuarantineLocked()
	g.mu.Unlock()
	return nil
}

func (g *memguardState) recordTombstoneLocked(ts *memguardTombstone) {
	if len(g.tombstoneOrder) >= maxTombstones {
		old := g.tombstoneOrder[0]
		g.tombstoneOrder = g.tombstoneOrder[1:]
		delete(g.tombstones, old)
	}
	g.tombstones[ts.handle] = ts
	g.tombstoneOrder = append(g.tombstoneOrder, ts.handle)
}

func (g *memguardState) evictQuarantineLocked() {
	for len(g.quarantine) > 0 && (len(g.quarantine) > g.quarantineMax || g.quarantineBytes > g.quarantineMaxB) {
		old := g.quarantine[0]
		g.quarantine = g.quarantine[1:]
		g.unmapEntryLocked(old)
	}
}

func (g *memguardState) unmapEntryLocked(e *memguardEntry) {
	if e.unmapped || len(e.mapping) == 0 {
		return
	}
	n := len(e.mapping)
	_ = unix.Munmap(e.mapping)
	e.unmapped = true
	e.mapping = nil
	e.dataPages = nil
	if e.freed {
		g.quarantineBytes = max(g.quarantineBytes-int64(n), 0)
	}
	g.mappedBytes = max(g.mappedBytes-int64(n), 0)
	g.reclaimedBytes += uint64(n)
	g.reclaimedCount++
}

func (g *memguardState) purge() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return 0
	}
	count := len(g.quarantine)
	for _, e := range g.quarantine {
		g.unmapEntryLocked(e)
	}
	g.quarantine = g.quarantine[:0]
	return count
}

func (g *memguardState) stats() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return Stats{
		LiveObjects:      uint64(len(g.live)),
		LiveBytes:        uint64(max(g.liveBytes, 0)),
		MappedBytes:      uint64(max(g.mappedBytes, 0)),
		ReclaimedBytes:   g.reclaimedBytes,
		ReclaimedExtents: g.reclaimedCount,
		LargeAllocs:      uint64(len(g.live)),
		TotalAllocs:      g.totalAllocs,
		TotalFrees:       g.totalFrees,
		DoubleFrees:      g.doubleFrees,
		StaleHandles:     g.staleHandles,
		CanaryViolations: g.canaryViolations,
		QuarantinedCount: uint64(len(g.quarantine)),
		QuarantinedBytes: uint64(max(g.quarantineBytes, 0)),
	}
}

func (g *memguardState) close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true

	var leaks []*memguardEntry
	for _, e := range g.live {
		leaks = append(leaks, e)
	}
	slices.SortFunc(leaks, func(a, b *memguardEntry) int {
		if a.handle < b.handle {
			return -1
		}
		if a.handle > b.handle {
			return 1
		}
		return 0
	})

	var report string
	if len(leaks) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "memguard: detected %d leaked allocation(s) on Close:", len(leaks))
		for _, e := range leaks {
			fmt.Fprintf(&b, "\n  leak handle=%#x size=%d%s", e.handle, e.reqSize, formatStack(e.allocPCs[:e.allocNPC]))
		}
		report = b.String()
	}

	for _, e := range g.quarantine {
		g.unmapEntryLocked(e)
	}
	g.quarantine = nil
	for h, e := range g.live {
		g.unmapEntryLocked(e)
		delete(g.live, h)
	}
	g.liveBytes = 0
	g.mu.Unlock()

	if report != "" {
		panic(report)
	}
	return nil
}
