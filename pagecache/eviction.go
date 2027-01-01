package pagecache

import "github.com/thesyncim/vibemem/arenapool"

func (c *Cache) reserveLocked(span int) (int, bool) {
	if c.reservedSlots+span <= c.maxActiveSlots {
		if start, ok := c.blocks.take(span); ok {
			return start, true
		}
		if span > 1 {
			if start, ok := c.reserveWindowLocked(span); ok {
				return start, true
			}
		}
	} else if span > 1 && c.maxActiveSlots == c.frameCount {
		if start, ok := c.reserveWindowLocked(span); ok {
			return start, true
		}
	}
	return c.reserveClockLocked(span)
}

func (c *Cache) tryGrowActiveBudgetLocked(span int, force bool) bool {
	if c.budgetGrower == nil || c.maxActiveSlots >= c.frameCount ||
		c.reservedSlots+span <= c.maxActiveSlots {
		return false
	}
	needSlots := min(c.reservedSlots+span-c.maxActiveSlots, c.frameCount-c.maxActiveSlots)
	maxGrowSlots := c.frameCount - c.maxActiveSlots
	pageSize := int64(c.options.PageSize)
	grower := c.budgetGrower
	c.mu.Unlock()
	grower(int64(needSlots)*pageSize, int64(maxGrowSlots)*pageSize, force)
	c.mu.Lock()
	return true
}

type windowScore struct {
	empty      int
	referenced int
	freq       int
	hits       uint64
}

func (c *Cache) reserveWindowLocked(span int) (int, bool) {
	class := blockClassForSpan(span)
	bestStart, found := c.findWindowLocked(span, class, true)
	if !found {
		bestStart, found = c.findWindowLocked(span, class, false)
	}
	if !found || !c.evictWindowLocked(bestStart, span) {
		return 0, false
	}
	start, ok := c.blocks.take(span)
	if !ok {
		panic("pagecache: eviction did not free its reservation")
	}
	c.hand = start + span
	if c.hand == c.frameCount {
		c.hand = 0
	}
	return start, true
}

func (c *Cache) findWindowLocked(span int, class blockClass, matchingClassOnly bool) (int, bool) {
	zoneSlots := int(c.blocks.zoneSlots)
	zoneCount := len(c.blocks.zoneClasses)
	if span <= 0 || span > zoneSlots || zoneCount == 0 || len(c.evictionScratch) < span {
		return 0, false
	}
	scanZones := min(zoneCount, evictionScanZones)
	startZone := c.hand / zoneSlots
	if startZone >= zoneCount {
		startZone = 0
	}
	bestStart := 0
	best := windowScore{}
	found := false
	for scannedZone := range scanZones {
		zone := startZone + scannedZone
		if zone >= zoneCount {
			zone -= zoneCount
		}
		if matchingClassOnly {
			zc := c.blocks.zoneClasses[zone]
			if zc != class && zc != blockUnassigned {
				continue
			}
		}
		zoneStart := zone * zoneSlots
		zoneEnd := min(zoneStart+zoneSlots, c.frameCount)
		lastStart := zoneEnd - span
		if lastStart < zoneStart {
			continue
		}
		firstOffset := 0
		if scannedZone == 0 && c.hand >= zoneStart && c.hand <= lastStart {
			firstOffset = c.hand - zoneStart
		}
		startCount := lastStart - zoneStart + 1
		for scannedStart := 0; scannedStart < startCount; {
			offset := firstOffset + scannedStart
			if offset >= startCount {
				offset -= startCount
			}
			start := zoneStart + offset
			score, nextStart, ok := c.scoreWindowLocked(start, span)
			if !ok {
				skip := nextStart - start
				if maxSkip := startCount - offset; skip > maxSkip {
					skip = maxSkip
				}
				scannedStart += skip
				continue
			}
			if !found || score.empty > best.empty ||
				score.empty == best.empty && score.referenced < best.referenced ||
				score.empty == best.empty && score.referenced == best.referenced && score.freq < best.freq ||
				score.empty == best.empty && score.referenced == best.referenced && score.freq == best.freq && score.hits < best.hits {
				bestStart = start
				best = score
				found = true
				if score.empty == span || (score.referenced == 0 && score.hits <= 1) {
					return bestStart, true
				}
			}
			scannedStart++
		}
		if found && best.freq == 0 && best.hits == 0 {
			return bestStart, true
		}
	}
	return bestStart, found
}

// scoreWindowLocked scores [start, start+span) using lock-free pre-checks
// under c.mu. Callers must re-validate the winning window under each frame's
// lock before evicting (see prepareEvictWindowLocked). When ok is false,
// nextStart is the earliest window start > start that can avoid the blocker.
func (c *Cache) scoreWindowLocked(start, span int) (windowScore, int, bool) {
	end := start + span
	score := windowScore{}
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			score.empty++
			index++
			continue
		}
		switch frame.state.Load() {
		case frameEmpty:
			score.empty++
			index++
		case frameReady:
			extentSpan := int(frame.reservationSpan)
			flags := frame.flags.Load()
			if frame.dirty != 0 || flags&frameFlagWritePinned != 0 || c.framePinned(index, frame) {
				return windowScore{}, index + max(extentSpan, 1), false
			}
			if extentSpan <= 0 {
				return windowScore{}, index + 1, false
			}
			if extentSpan > end-index {
				if extentSpan > span {
					return windowScore{}, index + extentSpan, false
				}
				return windowScore{}, index, false
			}
			if freq := int((flags & frameFlagS3FreqMask) >> frameFlagS3FreqShift); freq != 0 {
				score.freq += freq
			}
			if frame.referenced.Load() {
				score.referenced++
			}
			hits := uint64(frame.hits.Load())
			if ^uint64(0)-score.hits < hits {
				score.hits = ^uint64(0)
			} else {
				score.hits += hits
			}
			index += extentSpan
		default:
			return windowScore{}, index + max(int(frame.reservationSpan), 1), false
		}
	}
	return score, 0, true
}

func (c *Cache) evictWindowLocked(start, span int) bool {
	count, ok := c.prepareEvictWindowLocked(start, span)
	if !ok {
		return false
	}
	return c.finishEvictWindowLocked(count)
}

func (c *Cache) prepareEvictWindowLocked(start, span int) (int, bool) {
	end := start + span
	count := 0
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			index++
			continue
		}
		switch frame.state.Load() {
		case frameEmpty:
			index++
		case frameReady:
			if frame.dirty != 0 || frame.flags.Load()&frameFlagWritePinned != 0 {
				return 0, false
			}
			extentSpan := int(frame.reservationSpan)
			if extentSpan <= 0 || extentSpan > end-index {
				return 0, false
			}
			c.evictionScratch[count] = uint32(index)
			count++
			index += extentSpan
		default:
			return 0, false
		}
	}
	for i := range count {
		c.frameAt(int(c.evictionScratch[i])).lock.Lock()
	}
	for i := range count {
		index := int(c.evictionScratch[i])
		frame := c.frameAt(index)
		extentSpan := int(frame.reservationSpan)
		if frame.state.Load() != frameReady || frame.dirty != 0 ||
			c.framePinned(index, frame) || frame.flags.Load()&frameFlagWritePinned != 0 ||
			index < start || extentSpan <= 0 || extentSpan > end-index {
			for locked := count - 1; locked >= 0; locked-- {
				c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
			}
			return 0, false
		}
	}
	return count, true
}

func (c *Cache) finishEvictWindowLocked(count int) bool {
	complete := true
	for i := range count {
		idx := int(c.evictionScratch[i])
		if c.resetExtentLocked(idx) {
			c.evictions++
			continue
		}
		complete = false
		doomed := c.frameAt(idx)
		doomed.flags.Or(frameFlagDoomed)
		doomed.referenced.Store(false)
	}
	for locked := count - 1; locked >= 0; locked-- {
		c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
	}
	return complete
}

func (c *Cache) reserveClockLocked(span int) (int, bool) {
	if start, ok := c.reserveS3FIFOLocked(span); ok {
		return start, true
	}
	pageSize := c.options.PageSize
	shrunk := c.maxActiveSlots < c.frameCount
	for range c.frameCount * 2 {
		index := c.hand
		c.hand++
		if c.hand == c.frameCount {
			c.hand = 0
		}
		if index >= c.frameHigh {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.state.Load() != frameReady {
			continue
		}
		frame.lock.Lock()
		if frame.state.Load() != frameReady || frame.dirty != 0 ||
			c.framePinned(index, frame) || frame.flags.Load()&frameFlagWritePinned != 0 {
			frame.lock.Unlock()
			continue
		}
		if frame.referenced.Load() {
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		evictedSpan := int(frame.reservationSpan)
		if !c.resetExtentLocked(index) {
			frame.lock.Unlock()
			continue
		}
		frame.lock.Unlock()
		c.evictions++
		if start, ok := c.finishEvictedReserveLocked(index, evictedSpan, span, pageSize, shrunk); ok {
			return start, true
		}
	}
	return 0, false
}

func (c *Cache) finishEvictedReserveLocked(index, evictedSpan, span, pageSize int, shrunk bool) (int, bool) {
	if c.reservedSlots+span <= c.maxActiveSlots {
		if start, ok := c.blocks.take(span); ok {
			if shrunk {
				c.reclaimUncoveredSlotsLocked(index, evictedSpan, start, span, pageSize)
			}
			return start, true
		}
	}
	if shrunk && evictedSpan > 0 {
		c.reclaimSlotRangeLocked(index, index+evictedSpan, pageSize)
	}
	return 0, false
}

func (c *Cache) reclaimSlotRangeLocked(start, end, pageSize int) {
	if start >= end {
		return
	}
	startByte := start * pageSize
	endByte := end * pageSize
	if endByte <= len(c.arena) {
		arenapool.Reclaim(c.arena[startByte:endByte])
	}
}

func (c *Cache) reclaimUncoveredSlotsLocked(evictedStart, evictedSpan, usedStart, usedSpan, pageSize int) {
	if evictedSpan <= 0 {
		return
	}
	evictedEnd, usedEnd := evictedStart+evictedSpan, usedStart+usedSpan
	if usedEnd <= evictedStart || usedStart >= evictedEnd {
		c.reclaimSlotRangeLocked(evictedStart, evictedEnd, pageSize)
		return
	}
	c.reclaimSlotRangeLocked(evictedStart, usedStart, pageSize)
	c.reclaimSlotRangeLocked(usedEnd, evictedEnd, pageSize)
}

func (c *Cache) beginExtentLocked(index, reservedSpan int, key Key, hash uint64) {
	c.frameHigh = max(c.frameHigh, index+reservedSpan)
	frame := c.frameAt(index)
	if frame.dirty != 0 {
		c.clearFrameDirtyLocked(index, frame)
	}
	for !c.drainFramePins(index, frame) {
	}
	frame.storeKey(key)
	frame.dirty = 0
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = uint8(reservedSpan)
	c.reservedSlots += reservedSpan
	c.insertLocked(hash, index)
	frame.state.Store(frameLoading)
	frame.referenced.Store(false)
	if c.s3GhostPopLocked(ghostKey(key)) {
		frame.flags.Store(frameFlagInMain)
		c.s3.ghostHits++
		c.s3PushLocked(&c.s3.main, true, uint32(frame.epoch.Load()), uint32(index))
	} else {
		frame.flags.Store(0)
		c.s3PushLocked(&c.s3.small, false, uint32(frame.epoch.Load()), uint32(index))
	}
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty, tail.payloadLength, tail.reservationSpan = 0, 0, 0
		tail.hits.Store(0)
		tail.state.Store(frameTail)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
}

func (c *Cache) resetExtentLocked(index int) bool {
	frame := c.frameAt(index)
	previous := frame.state.Load()
	frame.state.Store(frameExclusive)
	frame.epoch.Add(1)
	if !c.drainFramePins(index, frame) || c.framePinned(index, frame) {
		frame.state.Store(previous)
		return false
	}
	key := frame.loadKey()
	c.removeLocked(keyHash(key), key)
	reservedSpan := int(frame.reservationSpan)
	if frame.dirty != 0 {
		c.clearFrameDirtyLocked(index, frame)
	}
	frame.storeKey(Key{})
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = 0
	frame.state.Store(frameEmpty)
	frame.referenced.Store(false)
	frame.flags.Store(0)
	c.dropSidecar(index)
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty, tail.payloadLength, tail.reservationSpan = 0, 0, 0
		tail.hits.Store(0)
		tail.state.Store(frameEmpty)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
	c.blocks.put(index, reservedSpan)
	c.reservedSlots -= reservedSpan
	if c.hand > index && c.hand < index+reservedSpan {
		c.hand = index
	}
	return true
}

// ReclaimClean evicts up to targetBytes of clean, unpinned cached extents and
// advises the kernel to release their physical backing pages (MADV_DONTNEED).
// Cold (unreferenced) extents are evicted before hot ones.
func (c *Cache) ReclaimClean(targetBytes int64) int64 {
	if c == nil || targetBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0
	}
	reclaimed := c.reclaimCleanLocked(targetBytes)
	if reclaimed > 0 {
		c.cond.Broadcast()
	}
	return reclaimed
}

func (c *Cache) reclaimCleanLocked(targetBytes int64) int64 {
	if targetBytes <= 0 || c.frameCount == 0 {
		return 0
	}
	pageSize := c.options.PageSize
	var reclaimed int64
	for pass := 0; pass < 2 && reclaimed < targetBytes; pass++ {
		evictReferenced := pass == 1
		for scanned := 0; scanned < c.frameCount && reclaimed < targetBytes; {
			index := c.hand
			if index >= c.frameHigh {
				scanned += c.frameCount - index
				c.hand = 0
				continue
			}
			frame := c.residentFrame(index)
			step := 1
			if frame != nil && frame.state.Load() == frameReady {
				frame.lock.Lock()
				span := max(int(frame.reservationSpan), 1)
				if frame.state.Load() == frameReady &&
					frame.dirty == 0 &&
					!c.framePinned(index, frame) &&
					frame.flags.Load()&frameFlagWritePinned == 0 &&
					(evictReferenced || !frame.referenced.Load()) {
					if c.resetExtentLocked(index) {
						c.reclaimSlotRangeLocked(index, index+span, pageSize)
						c.evictions++
						reclaimed += int64(span * pageSize)
					}
				}
				frame.lock.Unlock()
				step = span
			}
			scanned += step
			c.hand = index + step
			if c.hand >= c.frameCount {
				c.hand = 0
			}
		}
	}
	return reclaimed
}

// ActiveBudgetBytes returns the cache's current active reservation ceiling.
func (c *Cache) ActiveBudgetBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	budget := int64(c.maxActiveSlots) * int64(c.options.PageSize)
	c.mu.Unlock()
	return budget
}

// SetActiveBudgetGrower registers a callback invoked without holding c.mu
// whenever admitting a page would exceed a shrunk active ceiling.
func (c *Cache) SetActiveBudgetGrower(grow func(minBytes, maxBytes int64, force bool) int64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.budgetGrower = grow
	c.mu.Unlock()
}

// ShrinkActiveBudget lowers the active reservation ceiling down to targetBytes
// (bounded below by max(MaxPageSize, DirtyReservedBytes)), reclaiming clean
// extents as needed.
func (c *Cache) ShrinkActiveBudget(targetBytes int64) (int64, bool) {
	return c.resizeActiveBudget(targetBytes, true)
}

// GrowActiveBudget raises the active reservation ceiling up to targetBytes
// (bounded above by arena capacity).
func (c *Cache) GrowActiveBudget(targetBytes int64) (int64, bool) {
	return c.resizeActiveBudget(targetBytes, false)
}

func (c *Cache) resizeActiveBudget(targetBytes int64, shrink bool) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, false
	}
	pageSize := int64(c.options.PageSize)
	arenaBytes := int64(c.frameCount) * pageSize
	if shrink {
		if targetBytes < 0 {
			targetBytes = 0
		} else if rem := targetBytes % pageSize; rem != 0 {
			targetBytes += pageSize - rem
		}
		minBytes := max(int64(c.options.MaxPageSize), int64(c.dirtyReservedBytes))
		targetSlots := int(min(max(targetBytes, minBytes), arenaBytes) / pageSize)
		if targetSlots < c.maxActiveSlots {
			c.maxActiveSlots = targetSlots
		}
		if c.reservedSlots > c.maxActiveSlots {
			if c.reclaimCleanLocked(int64(c.reservedSlots-c.maxActiveSlots)*pageSize) > 0 {
				c.cond.Broadcast()
			}
		}
	} else if targetSlots := int(min(max(targetBytes, 0), arenaBytes) / pageSize); targetSlots > c.maxActiveSlots {
		c.maxActiveSlots = targetSlots
		c.cond.Broadcast()
	}
	return int64(c.maxActiveSlots) * pageSize, true
}
