package pagecache

import (
	"math/bits"
	"sync/atomic"
)

const (
	initialTableSize  = 512
	initialS3RingCap  = 64
	initialS3GhostCap = 128
	frameBlockSize    = 256
)

type lookupTable struct {
	slots []atomic.Uint32
	mask  uint64
}

type sidecarEntry struct {
	epoch uint64
	value any
}

type frameBlock [frameBlockSize]frameControl
type sidecarBlock [frameBlockSize]atomic.Pointer[sidecarEntry]

func (c *Cache) initDirectory(slots, span int) {
	c.frameCount = slots
	if slots > frameBlockSize {
		c.frameBlocks = make([]atomic.Pointer[frameBlock], (slots-1)/frameBlockSize)
	}
	c.sidecarBlocks = make([]atomic.Pointer[sidecarBlock], (slots+frameBlockSize-1)/frameBlockSize)
	zones := (slots + span - 1) / span
	fullTableSize := 2
	for fullTableSize < slots*2 {
		fullTableSize <<= 1
	}
	c.fullTableSize = fullTableSize
	initTableSize := min(fullTableSize, initialTableSize)
	tbl := &lookupTable{
		slots: make([]atomic.Uint32, initTableSize),
		mask:  uint64(initTableSize - 1),
	}
	c.firstFrames = make([]frameControl, min(slots, frameBlockSize))
	c.table = tbl.slots
	c.tableView.Store(tbl)
	c.dirtyFrames = make([]uint32, 0, min(slots, frameBlockSize))
	c.dirtyZoneSlots = make([]uint16, zones)
	c.dirtyOpenZones = make([]uint64, (zones+63)/64)
	c.evictionScratch = make([]uint32, span)
	c.blocks.init(slots, span)
	// Reserve allocator metadata for the same block as firstFrames.
	c.blocks.ensureBlock(0)
}

func (c *Cache) growTableLocked() {
	nextSize := min(len(c.table)*2, c.fullTableSize)
	if nextSize <= len(c.table) {
		return
	}
	next := &lookupTable{
		slots: make([]atomic.Uint32, nextSize),
		mask:  uint64(nextSize - 1),
	}
	c.table = next.slots
	c.repopulateTableLocked()
	c.tableView.Store(next)
}

func (c *Cache) repopulateTableLocked() {
	c.tombs = 0
	c.tableLive = 0
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if state == frameLoading || state == frameReady {
			c.insertTableSlotLocked(keyHash(frame.loadKey()), index)
			c.tableLive++
		}
	}
}

func (c *Cache) residentFrame(i int) *frameControl {
	if i < len(c.firstFrames) {
		return &c.firstFrames[i]
	}
	u := uint(i)
	block := c.frameBlocks[(u>>8)-1].Load()
	if block == nil {
		return nil
	}
	return &block[u&255]
}

func (c *Cache) frameAt(i int) *frameControl {
	if frame := c.residentFrame(i); frame != nil {
		return frame
	}
	u := uint(i)
	block := installFrameBlock(&c.frameBlocks[(u>>8)-1])
	return &block[u&255]
}

func installFrameBlock(slot *atomic.Pointer[frameBlock]) *frameBlock {
	b := new(frameBlock)
	if !slot.CompareAndSwap(nil, b) {
		return slot.Load()
	}
	return b
}

func (c *Cache) sidecarAt(i int) *sidecarEntry {
	u := uint(i)
	if block := c.sidecarBlocks[u>>8].Load(); block != nil {
		return block[u&255].Load()
	}
	return nil
}

func (c *Cache) takeSidecar() *sidecarEntry {
	if c.spareLock.TryLock() {
		defer c.spareLock.Unlock()
		if n := len(c.spareSidecars); n != 0 {
			e := c.spareSidecars[n-1]
			c.spareSidecars = c.spareSidecars[:n-1]
			return e
		}
	}
	return new(sidecarEntry)
}

func (c *Cache) returnSidecar(e *sidecarEntry) {
	e.value = nil
	c.spareLock.Lock()
	c.spareSidecars = append(c.spareSidecars, e)
	c.spareLock.Unlock()
}

func (c *Cache) keepSidecar(i int, e *sidecarEntry) {
	u := uint(i)
	slot := &c.sidecarBlocks[u>>8]
	block := slot.Load()
	if block == nil {
		block = new(sidecarBlock)
		if !slot.CompareAndSwap(nil, block) {
			block = slot.Load()
		}
	}
	entry := &block[u&255]
	old := entry.Load()
	if old != nil && old.epoch == e.epoch || !entry.CompareAndSwap(old, e) {
		c.returnSidecar(e)
	}
}

func (c *Cache) dropSidecar(i int) {
	if c.sidecarAt(i) == nil {
		return
	}
	u := uint(i)
	block := c.sidecarBlocks[u>>8].Load()
	if e := block[u&255].Swap(nil); e != nil {
		c.returnSidecar(e)
	}
}

// --- S3-FIFO scan-resistant eviction ---

const (
	s3TableEmpty uint32 = 0
	s3TableTomb  uint32 = ^uint32(0)
)

func s3MixHash(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func s3TableSize(n int) int {
	need := max(8, n*2)
	return 1 << bits.Len(uint(need-1))
}

func ghostKey(key Key) uint64 {
	h := s3MixHash(key.Offset ^ (key.LogicalID * 0x9e3779b97f4a7c15))
	h ^= s3MixHash(key.Generation ^ (uint64(key.Length) << 16) ^ uint64(key.Kind))
	return s3MixHash(h)
}

func (f *frameControl) s3Freq() uint32 {
	return (f.flags.Load() & frameFlagS3FreqMask) >> frameFlagS3FreqShift
}

func (f *frameControl) recordS3Hit() {
	flags := f.flags.Load()
	cur := (flags & frameFlagS3FreqMask) >> frameFlagS3FreqShift
	if cur == 3 {
		return
	}
	for cur < 3 {
		next := (flags &^ frameFlagS3FreqMask) | ((cur + 1) << frameFlagS3FreqShift)
		if f.flags.CompareAndSwap(flags, next) {
			return
		}
		flags = f.flags.Load()
		cur = (flags & frameFlagS3FreqMask) >> frameFlagS3FreqShift
	}
}

func (f *frameControl) decS3Freq() bool {
	flags := f.flags.Load()
	for {
		cur := (flags & frameFlagS3FreqMask) >> frameFlagS3FreqShift
		if cur == 0 {
			return false
		}
		next := (flags &^ frameFlagS3FreqMask) | ((cur - 1) << frameFlagS3FreqShift)
		if f.flags.CompareAndSwap(flags, next) {
			return true
		}
		flags = f.flags.Load()
	}
}

func (r *s3Ring) pushRaw(gen, idx uint32) {
	if int(r.count) == len(r.buf) {
		return
	}
	r.buf[r.tail] = (uint64(gen) << 32) | uint64(idx)
	r.tail++
	if int(r.tail) == len(r.buf) {
		r.tail = 0
	}
	r.count++
}

func (r *s3Ring) popRaw() (gen, idx uint32, ok bool) {
	if r.count == 0 {
		return 0, 0, false
	}
	v := r.buf[r.head]
	r.head++
	if int(r.head) == len(r.buf) {
		r.head = 0
	}
	r.count--
	return uint32(v >> 32), uint32(v), true
}

func (c *Cache) s3PushLocked(r *s3Ring, isMain bool, gen, idx uint32) {
	if len(r.buf) == 0 {
		initCap := min(max(c.frameCount, 1), initialS3RingCap)
		r.buf = r.initial[:initCap:initCap]
	} else if int(r.count) == len(r.buf) {
		c.s3CompactRingLocked(r, isMain)
		if int(r.count) >= len(r.buf)*3/4 {
			if int(r.count) == len(r.buf) && len(r.buf) >= c.frameCount {
				return
			}
			if len(r.buf) < c.frameCount {
				newCap := min(len(r.buf)*2, c.frameCount)
				grown := make([]uint64, newCap)
				n := int(r.count)
				for i := range n {
					g, id, _ := r.popRaw()
					grown[i] = (uint64(g) << 32) | uint64(id)
				}
				r.buf = grown
				r.head = 0
				r.tail = uint32(n)
				r.count = uint32(n)
			}
		}
	}
	r.pushRaw(gen, idx)
}

func (c *Cache) s3CompactRingLocked(r *s3Ring, isMain bool) {
	// Walk exactly the original entries. A pop frees the tail slot even
	// when the ring was full and wrapped, so reinsertion cannot overwrite
	// an unread entry. Writing from physical index zero would lose entries.
	for range r.count {
		gen, idx, _ := r.popRaw()
		frame := c.residentFrame(int(idx))
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if (state == frameLoading || state == frameReady) &&
			uint32(frame.epoch.Load()) == gen &&
			(frame.flags.Load()&frameFlagInMain != 0) == isMain {
			r.pushRaw(gen, idx)
		}
	}
}

func (c *Cache) reserveS3FIFOLocked(span int) (int, bool) {
	if c.s3.small.count == 0 && c.s3.main.count == 0 {
		return 0, false
	}
	pageSize := c.options.PageSize
	activeCap := max(1, c.maxActiveSlots)
	shrunk := c.maxActiveSlots < c.frameCount
	smallTarget := max(1, activeCap/10)
	maxSteps := (int(c.s3.small.count) + int(c.s3.main.count) + activeCap) * 2
	skipped := 0
	mainBlocked := false

	for range maxSteps {
		if skipped >= activeCap {
			return 0, false
		}
		var fromMain bool
		switch {
		case int(c.s3.small.count) > smallTarget || (c.s3.small.count > 0 && (c.s3.main.count == 0 || mainBlocked)):
			fromMain = false
		case c.s3.main.count > 0:
			fromMain = true
		default:
			return 0, false
		}
		var gen, uIdx uint32
		var ok bool
		if fromMain {
			gen, uIdx, ok = c.s3.main.popRaw()
		} else {
			gen, uIdx, ok = c.s3.small.popRaw()
		}
		if !ok {
			return 0, false
		}
		index := int(uIdx)
		frame := c.residentFrame(index)
		if frame == nil || uint32(frame.epoch.Load()) != gen {
			continue
		}
		state := frame.state.Load()
		if state != frameLoading && state != frameReady {
			continue
		}
		inMain := frame.flags.Load()&frameFlagInMain != 0
		if inMain != fromMain {
			continue
		}
		if state == frameLoading {
			if fromMain {
				c.s3PushLocked(&c.s3.main, true, gen, uIdx)
				mainBlocked = true
			} else {
				c.s3PushLocked(&c.s3.small, false, gen, uIdx)
			}
			skipped++
			continue
		}
		frame.lock.Lock()
		if frame.state.Load() != frameReady || uint32(frame.epoch.Load()) != gen ||
			frame.dirty != 0 || c.framePinned(index, frame) ||
			frame.flags.Load()&frameFlagWritePinned != 0 {
			frame.lock.Unlock()
			if fromMain {
				c.s3PushLocked(&c.s3.main, true, gen, uIdx)
				mainBlocked = true
			} else {
				c.s3PushLocked(&c.s3.small, false, gen, uIdx)
			}
			skipped++
			continue
		}
		skipped = 0
		if !fromMain {
			if frame.s3Freq() > 0 {
				flags := frame.flags.Load()
				for !frame.flags.CompareAndSwap(flags, (flags&^frameFlagS3FreqMask)|frameFlagInMain) {
					flags = frame.flags.Load()
				}
				frame.lock.Unlock()
				c.s3PushLocked(&c.s3.main, true, gen, uIdx)
				c.s3.promotions++
				mainBlocked = false
				continue
			}
			key := frame.loadKey()
			evictedSpan := int(frame.reservationSpan)
			if !c.resetExtentLocked(index) {
				frame.lock.Unlock()
				continue
			}
			frame.lock.Unlock()
			c.s3GhostPushLocked(ghostKey(key), activeCap)
			c.evictions++
			c.s3.smallEvicts++
			if start, got := c.finishEvictedReserveLocked(index, evictedSpan, span, pageSize, shrunk); got {
				return start, true
			}
			continue
		}
		if frame.decS3Freq() {
			frame.lock.Unlock()
			c.s3PushLocked(&c.s3.main, true, gen, uIdx)
			continue
		}
		evictedSpan := int(frame.reservationSpan)
		if !c.resetExtentLocked(index) {
			frame.lock.Unlock()
			continue
		}
		frame.lock.Unlock()
		c.evictions++
		c.s3.mainEvicts++
		if start, got := c.finishEvictedReserveLocked(index, evictedSpan, span, pageSize, shrunk); got {
			return start, true
		}
	}
	return 0, false
}

func (c *Cache) s3GhostPushLocked(fp uint64, activeCap int) {
	s := &c.s3
	targetCap := max(1, activeCap-max(1, activeCap/10))
	if s.ghostCap < targetCap {
		s.ghostCap = targetCap
	}
	if len(s.ghostKeys) == 0 {
		initCap := min(s.ghostCap, initialS3GhostCap)
		gSize := s3TableSize(initCap)
		s.ghostKeys = s.initialKeys[:initCap:initCap]
		s.ghostLive = s.initialLive[:initCap:initCap]
		s.ghostTable = s.initialTable[:gSize:gSize]
		s.ghostMask = uint64(gSize - 1)
	}
	h := s3MixHash(fp)
	if s.ghostContainsLocked(fp, h) {
		return
	}
	if s.ghostHead == 0 && s.ghostCount != 0 && len(s.ghostKeys) < s.ghostCap {
		c.s3GhostGrowLocked()
	}
	if s.ghostTombs > len(s.ghostTable)/4 {
		s.ghostRehashLocked()
	}
	slot := s.ghostHead
	if s.ghostLive[slot] != 0 {
		old := s.ghostKeys[slot]
		s.ghostTableRemoveLocked(s3MixHash(old), uint32(slot))
		s.ghostLive[slot] = 0
		s.ghostCount--
	}
	s.ghostKeys[slot] = fp
	s.ghostLive[slot] = 1
	s.ghostCount++
	s.ghostTableInsertLocked(h, uint32(slot))
	s.ghostHead++
	if s.ghostHead == len(s.ghostKeys) {
		s.ghostHead = 0
	}
}

func (c *Cache) s3GhostGrowLocked() {
	s := &c.s3
	newCap := min(len(s.ghostKeys)*2, s.ghostCap)
	keys, live := make([]uint64, newCap), make([]uint8, newCap)
	copy(keys, s.ghostKeys)
	copy(live, s.ghostLive)
	gSize := s3TableSize(newCap)
	s.ghostHead = len(s.ghostKeys)
	s.ghostKeys, s.ghostLive = keys, live
	s.ghostTable, s.ghostMask = make([]uint32, gSize), uint64(gSize-1)
	s.ghostRehashLocked()
}

func (c *Cache) s3GhostPopLocked(fp uint64) bool {
	s := &c.s3
	if len(s.ghostTable) == 0 || s.ghostCount == 0 {
		return false
	}
	pos, slot, ok := s.ghostFindSlotLocked(fp, s3MixHash(fp))
	if !ok {
		return false
	}
	s.ghostTable[pos] = s3TableTomb
	s.ghostTombs++
	s.ghostLive[slot] = 0
	s.ghostCount--
	return true
}

func (s *s3State) ghostFindSlotLocked(fp, h uint64) (uint64, uint32, bool) {
	pos := h & s.ghostMask
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			return 0, 0, false
		}
		if e != s3TableTomb && s.ghostLive[e-1] != 0 && s.ghostKeys[e-1] == fp {
			return pos, e - 1, true
		}
		pos = (pos + 1) & s.ghostMask
	}
	return 0, 0, false
}

func (s *s3State) ghostContainsLocked(fp, h uint64) bool {
	_, _, ok := s.ghostFindSlotLocked(fp, h)
	return ok
}

func (s *s3State) ghostTableInsertLocked(h uint64, slot uint32) {
	pos, firstTomb := h&s.ghostMask, -1
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				pos = uint64(firstTomb)
				s.ghostTombs--
			}
			s.ghostTable[pos] = slot + 1
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & s.ghostMask
	}
	if firstTomb >= 0 {
		s.ghostTable[firstTomb] = slot + 1
		s.ghostTombs--
	}
}

func (s *s3State) ghostTableRemoveLocked(h uint64, slot uint32) {
	pos := h & s.ghostMask
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && e-1 == slot {
			s.ghostTable[pos] = s3TableTomb
			s.ghostTombs++
			return
		}
		pos = (pos + 1) & s.ghostMask
	}
}

func (s *s3State) ghostRehashLocked() {
	clear(s.ghostTable)
	s.ghostTombs = 0
	for i := range s.ghostKeys {
		if s.ghostLive[i] == 0 {
			continue
		}
		pos := s3MixHash(s.ghostKeys[i]) & s.ghostMask
		for s.ghostTable[pos] != s3TableEmpty {
			pos = (pos + 1) & s.ghostMask
		}
		s.ghostTable[pos] = uint32(i + 1)
	}
}
