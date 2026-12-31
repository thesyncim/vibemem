package pagecache

import (
	"bytes"
	"fmt"
)

func (c *Cache) reserveDirtySlotLocked(hash uint64, key Key, reservedSpan int) (index, existing int, found bool, err error) {
	triedGrow := false
	triedForceGrow := false
	for {
		if c.closing.Load() || c.closed {
			return 0, 0, false, ErrClosed
		}
		if idx, ok := c.lookupLocked(hash, key); ok {
			return 0, idx, true, nil
		}
		if !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		var ok bool
		if reservedSpan == 1 {
			index, ok = c.reserveOpenSlotLocked()
		}
		if !ok {
			index, ok = c.reserveLocked(reservedSpan)
		}
		if ok {
			return index, 0, false, nil
		}
		if !triedForceGrow && c.tryGrowActiveBudgetLocked(reservedSpan, true) {
			triedForceGrow = true
			continue
		}
		if c.activeLoads == 0 {
			return 0, 0, false, ErrPinned
		}
		c.cond.Wait()
	}
}

func (c *Cache) clearFrameDirtyLocked(index int, frame *frameControl) {
	c.dirtyBytes -= uint64(frame.length())
	c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
	c.removeDirtyFrameLocked(index)
	frame.dirty = 0
}

func (c *Cache) setFrameDirtyLocked(index int, frame *frameControl, dirtyGeneration uint64) {
	frame.dirty = dirtyGeneration
	c.dirtyBytes += uint64(frame.length())
	c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
	c.recordDirtyFrameLocked(index)
}

// ReserveDirty reserves a write-pinned dirty frame slot for key and returns
// its frame index and capacity-clipped backing slice. Call SealDirty after
// populating the buffer, or ReleaseDirty to abort the reservation.
func (c *Cache) ReserveDirty(key Key, dirtyGeneration uint64) (int, []byte, error) {
	if err := c.validateKey(key); err != nil || dirtyGeneration == 0 || dirtyGeneration < key.Generation {
		return 0, nil, fmt.Errorf("%w: dirty key or generation", ErrInvalidRef)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	hash := keyHash(key)
	reservedSpan := int(key.Length) / c.options.PageSize
	index, _, found, err := c.reserveDirtySlotLocked(hash, key, reservedSpan)
	if err != nil {
		return 0, nil, err
	}
	if found {
		return 0, nil, fmt.Errorf("%w: duplicate dirty reservation", ErrInvalidRef)
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.flags.Or(frameFlagWritePinned)
	c.setFrameDirtyLocked(index, frame, dirtyGeneration)
	page := c.extentBytes(index, key.Length)
	frame.lock.Unlock()
	return index, page, nil
}

// DirtyReservationRefusal formats a diagnostic error explaining which holders
// occupy the cache arena when a dirty reservation fails.
func (c *Cache) DirtyReservationRefusal(length uint32, generation uint64) error {
	quantum := uint64(c.options.PageSize)
	var own, awaiting, buffered, leased, free uint64
	c.mu.Lock()
	free = uint64(c.frameCount-c.frameHigh) * quantum
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			free += quantum
			continue
		}
		switch frame.state.Load() {
		case frameEmpty:
			free += quantum
		case frameLoading, frameReady, frameExclusive:
			reserved := uint64(frame.reservationSpan) * quantum
			switch {
			case frame.dirty == generation:
				own += reserved
			case frame.dirty != 0:
				awaiting += reserved
				if frame.dirty == UnfencedDirtyGeneration {
					buffered += reserved
				}
			case c.framePinned(index, frame) || frame.flags.Load()&frameFlagWritePinned != 0:
				leased += reserved
			}
		}
	}
	capacity := uint64(c.frameCount) * quantum
	freeZones, zones := c.dirtyFreeZones, c.fullZones
	c.mu.Unlock()
	return fmt.Errorf(
		"%w: a %d-byte extent needs one contiguous run inside a %d-byte zone, "+
			"and %d of %d zones are free of dirty frames; of %d cache bytes, "+
			"generation %d holds %d dirty, other dirty hold %d (%d unfenced), "+
			"leases hold %d, and %d are free",
		ErrPinned, length, c.options.MaxPageSize, freeZones, zones,
		capacity, generation, own, awaiting, buffered, leased, free,
	)
}

// SealDirty publishes a writer-owned frame reserved by ReserveDirty without
// copying. Callers may clear write-pin ownership afterwards via ReleaseWritePin
// or MarkDurable.
func (c *Cache) SealDirty(index int, key Key, dirtyGeneration uint64, payloadLen int) error {
	if err := c.validateKey(key); err != nil || dirtyGeneration == 0 || dirtyGeneration < key.Generation ||
		payloadLen < 0 || c.options.PayloadOffset+payloadLen > int(key.Length) {
		return fmt.Errorf("%w: seal dirty arguments", ErrInvalidRef)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrClosed
	}
	if index < 0 || index >= c.frameCount {
		return ErrInvalidRef
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	if frame.state.Load() != frameLoading || frame.loadKey() != key ||
		frame.dirty != dirtyGeneration || frame.flags.Load()&frameFlagWritePinned == 0 {
		return fmt.Errorf("%w: dirty frame state mismatch", ErrInvalidRef)
	}
	frame.payloadLength = uint32(payloadLen)
	frame.referenced.Store(true)
	frame.state.Store(frameReady)
	c.cond.Broadcast()
	return nil
}

// AdmitBufferedDirty copies src into a newly reserved dirty frame marked
// buffered-owned so subsequent in-place edits via ReplaceLeasedDirty /
// ReplaceLeasedCanonicalDirty may mutate it until retired via MarkUnreachable
// or released via ReleaseWritePin.
func (c *Cache) AdmitBufferedDirty(key Key, src []byte, dirtyGeneration uint64) error {
	return c.AdmitDirty(key, src, dirtyGeneration, true)
}

// AdmitDirtyTrusted copies an already-validated src buffer into a newly
// reserved dirty frame without rerunning ValidateLoaded or Validate. Callers
// must pass the exact payloadLen previously verified for src[:key.Length].
func (c *Cache) AdmitDirtyTrusted(key Key, src []byte, dirtyGeneration uint64, payloadLen int, bufferedOwned bool) error {
	if err := c.validateKey(key); err != nil || dirtyGeneration == 0 || dirtyGeneration < key.Generation ||
		len(src) < int(key.Length) || payloadLen < 0 || c.options.PayloadOffset+payloadLen > int(key.Length) {
		return fmt.Errorf("%w: admit dirty arguments", ErrInvalidRef)
	}
	return c.admitDirtyValidated(key, src[:int(key.Length)], dirtyGeneration, payloadLen, bufferedOwned)
}

// AdmitDirty copies src into a newly reserved dirty frame (or updates an
// existing frame if identical bytes already exist) and publishes it as ready.
// When bufferedOwned is true, the frame is marked buffered-owned for in-place
// edits without setting frameFlagWritePinned, so MarkUnreachable can reclaim
// it immediately once unpinned.
func (c *Cache) AdmitDirty(key Key, src []byte, dirtyGeneration uint64, bufferedOwned bool) error {
	if err := c.validateKey(key); err != nil || dirtyGeneration == 0 || dirtyGeneration < key.Generation ||
		len(src) < int(key.Length) {
		return fmt.Errorf("%w: admit dirty arguments", ErrInvalidRef)
	}
	page := src[:int(key.Length)]
	payloadLen, err := c.validatePageBytes(key, page)
	if err != nil {
		return err
	}
	return c.admitDirtyValidated(key, page, dirtyGeneration, payloadLen, bufferedOwned)
}

func (c *Cache) admitDirtyValidated(
	key Key,
	page []byte,
	dirtyGeneration uint64,
	payloadLen int,
	bufferedOwned bool,
) error {
	hash := keyHash(key)
	reservedSpan := int(key.Length) / c.options.PageSize

	c.mu.Lock()
	defer c.mu.Unlock()
	index, existing, found, err := c.reserveDirtySlotLocked(hash, key, reservedSpan)
	if err != nil {
		return err
	}
	if found {
		frame := c.frameAt(existing)
		frame.lock.Lock()
		defer frame.lock.Unlock()
		if frame.state.Load() == frameReady && frame.loadKey() == key {
			if bytes.Equal(c.extentBytes(existing, key.Length), page) {
				if frame.dirty == 0 {
					c.setFrameDirtyLocked(existing, frame, dirtyGeneration)
				} else if frame.dirty != dirtyGeneration && frame.dirty != UnfencedDirtyGeneration {
					c.moveDirtyGenerationLocked(existing, frame.dirty, dirtyGeneration)
					frame.dirty = dirtyGeneration
				}
				if bufferedOwned {
					frame.flags.Or(frameFlagBufferedOwned)
				}
				frame.referenced.Store(true)
				return nil
			}
		}
		return fmt.Errorf("%w: conflicting resident dirty page", ErrInvalidRef)
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	copy(c.extentBytes(index, key.Length), page)
	frame.payloadLength = uint32(payloadLen)
	if bufferedOwned {
		frame.flags.Or(frameFlagBufferedOwned)
	}
	c.setFrameDirtyLocked(index, frame, dirtyGeneration)
	frame.referenced.Store(true)
	frame.state.Store(frameReady)
	frame.lock.Unlock()
	c.cond.Broadcast()
	return nil
}

// ReleaseDirty cancels a pending ReserveDirty reservation before SealDirty.
func (c *Cache) ReleaseDirty(index int, key Key, dirtyGeneration uint64) {
	if c == nil || index < 0 || index >= c.frameCount {
		return
	}
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	if frame.loadKey() == key && frame.dirty == dirtyGeneration &&
		frame.flags.Load()&frameFlagWritePinned != 0 {
		frame.flags.And(^uint32(frameFlagWritePinned | frameFlagBufferedOwned))
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}

// ReleaseWritePin clears writer ownership flags (write-pinned / buffered-owned)
// on key. If the frame was already marked unreachable (doomed) and has no
// reader pins, it is retired immediately.
func (c *Cache) ReleaseWritePin(key Key) {
	if c == nil {
		return
	}
	c.mu.Lock()
	index, ok := c.lookupLocked(keyHash(key), key)
	if !ok {
		c.mu.Unlock()
		return
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	frame.flags.And(^uint32(frameFlagWritePinned | frameFlagBufferedOwned))
	released := false
	if frame.flags.Load()&frameFlagDoomed != 0 && frame.state.Load() == frameReady {
		c.drainFramePins(index, frame)
		if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
			released = true
		}
	}
	frame.lock.Unlock()
	if released {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

// MarkDurable makes dirty extents with dirtyGeneration <= generation ordinary
// eviction candidates. UnfencedDirtyGeneration extents are skipped.
func (c *Cache) MarkDurable(generation uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		frame := c.frameAt(index)
		if frame.dirty == UnfencedDirtyGeneration || frame.dirty > generation {
			continue
		}
		frame.lock.Lock()
		frame.flags.And(^uint32(frameFlagWritePinned))
		c.clearFrameDirtyLocked(index, frame)
		frame.lock.Unlock()
	}
	c.mu.Unlock()
}

// MarkUnreachable releases exact page versions made unreachable by a newer
// root publication. Pinned or write-pinned frames are doomed and reclaimed
// immediately once their last pin drops.
func (c *Cache) MarkUnreachable(keys []Key) {
	MarkUnreachable(c, keys, identityKey)
}

// MarkUnreachable applies Cache.MarkUnreachable directly to a caller's
// references. The caller owns refs and must keep them immutable until return.
// Conversion runs under the cache lock and must be a pure, nonblocking
// function that does not call the cache. No references are retained.
func MarkUnreachable[T any](c *Cache, refs []T, keyFor func(T) Key) {
	if c == nil || len(refs) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	released := false
	for _, ref := range refs {
		key := keyFor(ref)
		if err := c.validateKey(key); err != nil {
			continue
		}
		index, ok := c.lookupLocked(keyHash(key), key)
		if !ok {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		if frame.state.Load() != frameReady {
			frame.lock.Unlock()
			continue
		}
		if frame.flags.Load()&frameFlagWritePinned != 0 {
			frame.flags.Or(frameFlagDoomed)
			frame.flags.And(^(uint32(frameFlagInMain) | frameFlagS3FreqMask))
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		c.drainFramePinsToLimit(index, frame, 0, markUnreachableDrainSpins)
		if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
			released = true
		} else {
			if frame.dirty != 0 {
				c.clearFrameDirtyLocked(index, frame)
			}
			frame.flags.Or(frameFlagDoomed)
			frame.flags.And(^(uint32(frameFlagInMain) | frameFlagS3FreqMask))
			frame.referenced.Store(false)
			if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
				released = true
			}
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
}

// DiscardDirty removes unreachable pages belonging to an aborted generation.
func (c *Cache) DiscardDirty(generation uint64) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	released := false
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		c.drainFramePins(index, frame)
		pinned := c.framePinned(index, frame)
		frame.lock.Unlock()
		if pinned {
			return ErrPinned
		}
	}
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		frame.flags.And(^uint32(frameFlagWritePinned | frameFlagBufferedOwned))
		if c.resetExtentLocked(index) {
			released = true
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
	return nil
}

func (c *Cache) recordDirtyFrameLocked(index int) {
	c.dirtyFrames = append(c.dirtyFrames, uint32(index))
	c.frameAt(index).dirtyPosition = uint32(len(c.dirtyFrames))
}

func (c *Cache) removeDirtyFrameLocked(index int) {
	pos := c.frameAt(index).dirtyPosition
	last := len(c.dirtyFrames) - 1
	moved := c.dirtyFrames[last]
	c.dirtyFrames[pos-1] = moved
	c.frameAt(int(moved)).dirtyPosition = pos
	c.dirtyFrames = c.dirtyFrames[:last]
	c.frameAt(index).dirtyPosition = 0
}
