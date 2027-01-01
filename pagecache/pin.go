package pagecache

import (
	"math/rand/v2"
	"sync/atomic"
)

const (
	numPinShards           = 64
	sharedPinHint          = numPinShards + 1
	localPinSlots          = 4
	pinContentionThreshold = 8

	pinDrainSpins             = 1 << 12
	markUnreachableDrainSpins = 32
)

type pinSlot struct {
	frame atomic.Uint32 // 0 = empty, frameIndex+1 = pinned
	hits  atomic.Uint64
	_     [112]byte
}

// acquirePinSlot publishes index+1 in a cache-owned slot. A nonzero
// token is the one-based slot index, owned until validation fails or the
// lease is released. Zero selects the frame's atomic pin counter.
func (c *Cache) acquirePinSlot(index int, hint *FrameHint) uint8 {
	target := uint32(index + 1)
	if !c.pinContended.Load() {
		if c.pinSlots[0].frame.CompareAndSwap(0, target) {
			return 1
		}
		return c.acquireLocalPin(target, hint)
	}
	return c.acquireDistributedPin(target, hint)
}

// Keep small nested reads on a few cache lines. Repeated contention
// or a full prefix switches this cache to distributed claims.
func (c *Cache) acquireLocalPin(target uint32, hint *FrameHint) uint8 {
	for i := uint8(1); i < localPinSlots; i++ {
		slot := &c.pinSlots[i]
		if slot.frame.Load() == 0 && slot.frame.CompareAndSwap(0, target) {
			if c.pinCollisions.Add(1) >= pinContentionThreshold {
				c.pinContended.Store(true)
			}
			return i + 1
		}
	}
	c.pinContended.Store(true)
	return c.acquireDistributedPin(target, hint)
}

// A private hint can reuse the same cache line on later reads. A busy
// slot indicates a shared hint or competing reader. Stop preferring that
// slot so a shared router hint does not serialize all its readers.
func (c *Cache) acquireDistributedPin(target uint32, hint *FrameHint) uint8 {
	if hint != nil {
		token := hint.pin.Load()
		if token == 0 {
			token = (c.pinSequence.Add(1) & (numPinShards - 1)) + 1
			hint.pin.CompareAndSwap(0, token)
		}
		if token != sharedPinHint {
			if c.pinSlots[token-1].frame.CompareAndSwap(0, target) {
				return uint8(token)
			}
			hint.pin.CompareAndSwap(token, sharedPinHint)
		}
	}
	// The random starting point only distributes contention. A successful
	// CAS owns the pin. The odd stride visits five distinct slots.
	start := uint8(rand.Uint32())
	for step := uint8(0); step < 5; step++ {
		i := (start + step*17) & (numPinShards - 1)
		if c.pinSlots[i].frame.CompareAndSwap(0, target) {
			return i + 1
		}
	}
	return 0
}

func (c *Cache) slotPinCount(index int) uint32 {
	target := uint32(index + 1)
	slots := c.pinSlots[:]
	if !c.pinContended.Load() {
		slots = c.pinSlots[:localPinSlots]
	}
	var n uint32
	for i := range slots {
		if slots[i].frame.Load() == target {
			n++
		}
	}
	return n
}

func (c *Cache) hasSlotPin(index int) bool {
	target := uint32(index + 1)
	slots := c.pinSlots[:]
	if !c.pinContended.Load() {
		slots = c.pinSlots[:localPinSlots]
	}
	for i := range slots {
		if slots[i].frame.Load() == target {
			return true
		}
	}
	return false
}

func (c *Cache) framePinCount(index int, frame *frameControl) uint32 {
	return frame.pins.Load() + c.slotPinCount(index)
}

func (c *Cache) framePinned(index int, frame *frameControl) bool {
	return frame.pins.Load() != 0 || c.hasSlotPin(index)
}

func (c *Cache) extentBytes(index int, length uint32) []byte {
	start := index << c.pageSizeShift
	end := start + int(length)
	return c.arena[start:end:end]
}

func (c *Cache) tryPinReady(hash uint64, key Key, lease *Lease) bool {
	if c.closing.Load() {
		return false
	}
	tbl := c.tableView.Load()
	if tbl == nil || len(tbl.slots) == 0 {
		return false
	}
	slots := tbl.slots
	mask := tbl.mask
	frameCount := uint(c.frameCount)
	for probe := uint64(0); probe <= mask; probe++ {
		entry := slots[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return false
		}
		if entry == cacheTableTombstone {
			continue
		}
		index := int(entry - 1)
		if uint(index) >= frameCount {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.offset.Load() != key.Offset || frame.generation.Load() != key.Generation {
			continue
		}
		if c.tryPinFrameReadyActive(index, frame, key, lease, nil) {
			return true
		}
	}
	return false
}

func (c *Cache) drainFramePins(index int, frame *frameControl) bool {
	return c.drainFramePinsToLimit(index, frame, 0, pinDrainSpins)
}

func (c *Cache) drainFramePinsTo(index int, frame *frameControl, target uint32) bool {
	return c.drainFramePinsToLimit(index, frame, target, pinDrainSpins)
}

func (c *Cache) drainFramePinsToLimit(index int, frame *frameControl, target uint32, maxSpins int) bool {
	if c.framePinCount(index, frame) <= target {
		return true
	}
	targetFrame := uint32(index + 1)
	stuckSlot := -1
	for range maxSpins {
		if frame.pins.Load() > target {
			continue
		}
		if stuckSlot >= 0 && c.pinSlots[stuckSlot].frame.Load() == targetFrame {
			continue
		}
		stuckSlot = -1
		total := frame.pins.Load()
		if total > target {
			continue
		}
		for i := range c.pinSlots {
			if c.pinSlots[i].frame.Load() == targetFrame {
				total++
				if total > target {
					stuckSlot = i
					break
				}
			}
		}
		if total <= target {
			return true
		}
	}
	return c.framePinCount(index, frame) <= target
}

func (f *frameControl) loadKey() Key {
	packed := f.lengthKind.Load()
	return Key{
		Offset:     f.offset.Load(),
		LogicalID:  f.logicalID.Load(),
		Generation: f.generation.Load(),
		Length:     uint32(packed >> 16),
		Kind:       uint16(packed),
	}
}

func (f *frameControl) length() uint32 { return uint32(f.lengthKind.Load() >> 16) }
func (f *frameControl) kind() uint16   { return uint16(f.lengthKind.Load()) }

func (f *frameControl) storeKey(key Key) {
	f.offset.Store(key.Offset)
	f.logicalID.Store(key.LogicalID)
	f.generation.Store(key.Generation)
	f.lengthKind.Store(uint64(key.Length)<<16 | uint64(key.Kind))
}

func (f *frameControl) matchKey(key *Key) bool {
	return f.offset.Load() == key.Offset &&
		f.logicalID.Load() == key.LogicalID &&
		f.generation.Load() == key.Generation &&
		f.lengthKind.Load() == uint64(key.Length)<<16|uint64(key.Kind)
}

func (c *Cache) tryPinFrameReady(index int, key Key, lease *Lease, hint *FrameHint) bool {
	if c.closing.Load() || index < 0 || index >= c.frameCount {
		return false
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return false
	}
	return c.tryPinFrameReadyActive(index, frame, key, lease, hint)
}

func (c *Cache) tryPinFrameReadyActive(index int, frame *frameControl, key Key, lease *Lease, hint *FrameHint) bool {
	epoch := frame.epoch.Load()
	slotToken := c.acquirePinSlot(index, hint)
	usedSlot := slotToken != 0
	var slot *pinSlot
	if usedSlot {
		slot = &c.pinSlots[slotToken-1]
	} else {
		if frame.pins.Add(1) == 0 {
			frame.pins.Add(^uint32(0))
			return false
		}
	}
	if c.closing.Load() || frame.epoch.Load() != epoch ||
		frame.state.Load() != frameReady || !frame.matchKey(&key) {
		if usedSlot {
			slot.frame.Store(0)
			if !c.framePinned(index, frame) && frame.flags.Load()&frameFlagDoomed != 0 {
				c.releaseDoomedAny(index)
			}
		} else if frame.pins.Add(^uint32(0)) == 0 &&
			frame.flags.Load()&frameFlagDoomed != 0 {
			c.releaseDoomedAny(index)
		}
		return false
	}
	if !frame.referenced.Load() {
		frame.referenced.Store(true)
	}
	if flags := frame.flags.Load(); flags&(frameFlagS3FreqMask|frameFlagPrefetched) != frameFlagS3FreqMask {
		if flags&frameFlagS3FreqMask != frameFlagS3FreqMask {
			frame.recordS3Hit()
			flags = frame.flags.Load()
		}
		if flags&frameFlagPrefetched != 0 {
			if frame.flags.CompareAndSwap(flags, flags&^frameFlagPrefetched) {
				c.prefetchHits.Add(1)
			}
		}
	}
	if usedSlot {
		slot.hits.Store(slot.hits.Load() + 1)
	} else if hits := frame.hits.Add(1); hits == 0 {
		c.cacheHitsBase.Add(1 << 32)
	}
	*lease = Lease{
		cache:         c,
		frame:         index,
		key:           key,
		payloadOffset: uint32(c.options.PayloadOffset),
		payloadLength: frame.payloadLength,
		page:          c.extentBytes(index, key.Length),
		epoch:         epoch,
		pinSlot:       slotToken,
	}
	return true
}

func (c *Cache) recordFrameHit(frame *frameControl) {
	if frame.hits.Load() != ^uint32(0) {
		frame.hits.Add(1)
		return
	}
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(1)
}

func (c *Cache) lookupLocked(hash uint64, key Key) (int, bool) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		entry := c.table[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return 0, false
		}
		if entry != cacheTableTombstone {
			index := int(entry - 1)
			if c.frameAt(index).loadKey() == key {
				return index, true
			}
		}
	}
	return 0, false
}

func (c *Cache) insertLocked(hash uint64, index int) {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
	} else if c.tombs > len(c.table)/4 {
		c.rebuildTableLocked()
	}
	c.insertTableSlotLocked(hash, index)
	c.tableLive++
}

func (c *Cache) insertTableSlotLocked(hash uint64, index int) {
	mask := uint64(len(c.table) - 1)
	firstTomb := -1
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := int((hash + probe) & mask)
		switch c.table[slot].Load() {
		case cacheTableEmpty:
			if firstTomb >= 0 {
				slot = firstTomb
				c.tombs--
			}
			c.table[slot].Store(uint32(index) + 1)
			return
		case cacheTableTombstone:
			if firstTomb < 0 {
				firstTomb = slot
			}
		}
	}
	if firstTomb >= 0 {
		c.table[firstTomb].Store(uint32(index) + 1)
		c.tombs--
		return
	}
	panic("pagecache: table capacity invariant")
}

func (c *Cache) removeLocked(hash uint64, key Key) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := (hash + probe) & mask
		entry := c.table[slot].Load()
		if entry == cacheTableEmpty {
			return
		}
		if entry != cacheTableTombstone && c.frameAt(int(entry-1)).loadKey() == key {
			c.table[slot].Store(cacheTableTombstone)
			c.tombs++
			if c.tableLive > 0 {
				c.tableLive--
			}
			return
		}
	}
}

func (c *Cache) rebuildTableLocked() {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
		return
	}
	for i := range c.table {
		c.table[i].Store(cacheTableEmpty)
	}
	c.repopulateTableLocked()
}

func keyHash(key Key) uint64 {
	x := key.Offset>>12 ^ key.Generation*0x9e3779b97f4a7c15 ^ uint64(key.Kind)<<48
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	return x ^ x>>27
}

func (c *Cache) releaseWithSlot(index int, key Key, epoch uint64, slotToken uint8) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	if slotToken != 0 {
		c.pinSlots[slotToken-1].frame.Store(0)
		if frame.flags.Load()&frameFlagDoomed == 0 {
			return
		}
		if !c.framePinned(index, frame) {
			c.releaseDoomed(index, key)
		}
		return
	}
	c.release(index, key, epoch)
}

func (c *Cache) release(index int, key Key, epoch uint64) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	if frame.epoch.Load() == epoch {
		if pins := frame.pins.Add(^uint32(0)); pins != 0 {
			return
		}
		if frame.flags.Load()&frameFlagDoomed == 0 {
			return
		}
		c.releaseDoomed(index, key)
		return
	}
	releaseDoomed := false
	frame.lock.Lock()
	if frame.offset.Load() == key.Offset && frame.generation.Load() == key.Generation && frame.pins.Load() != 0 {
		frame.pins.Add(^uint32(0))
		c.drainFramePins(index, frame)
		releaseDoomed = !c.framePinned(index, frame) && frame.flags.Load()&frameFlagDoomed != 0
	}
	frame.lock.Unlock()
	if releaseDoomed {
		c.releaseDoomed(index, key)
	}
}

func (c *Cache) releaseDoomed(index int, key Key) {
	c.releaseDoomedChecked(index, key, true)
}

func (c *Cache) releaseDoomedAny(index int) {
	c.releaseDoomedChecked(index, Key{}, false)
}

func (c *Cache) releaseDoomedChecked(index int, key Key, checkKey bool) {
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.drainFramePins(index, frame)
	if frame.state.Load() == frameReady && (!checkKey || frame.loadKey() == key) &&
		!c.framePinned(index, frame) &&
		frame.flags.Load()&frameFlagWritePinned == 0 &&
		frame.flags.Load()&frameFlagDoomed != 0 {
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}
