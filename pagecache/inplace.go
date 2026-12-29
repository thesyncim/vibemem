package pagecache

import (
	"bytes"
	"fmt"
)

// ReplaceLeasedDirty edits one exclusively owned, write-pinned resident page
// in place without copying the full extent. The caller's lease must be the
// frame's sole reader pin. While bytes move, the frame briefly enters the
// exclusive state so lock-free validators fail closed.
func (c *Cache) ReplaceLeasedDirty(
	lease *Lease,
	key Key,
	valueOffset uint32,
	before, after []byte,
	dirtyGeneration uint64,
) (previousDirty uint64, err error) {
	if c == nil || lease == nil || lease.cache != c ||
		len(before) == 0 || len(before) != len(after) {
		return 0, ErrCanonicalBusy
	}
	if err := c.validateKey(key); err != nil {
		return 0, err
	}
	end := uint64(valueOffset) + uint64(len(after))
	if dirtyGeneration < key.Generation || end > uint64(key.Length) {
		return 0, fmt.Errorf("%w: in-place replacement shape", ErrInvalidRef)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, ErrClosed
	}
	index := lease.frame
	if index < 0 || index >= c.frameCount {
		return 0, ErrCanonicalBusy
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	if frame.state.Load() != frameReady || frame.loadKey() != key ||
		lease.key != key || c.framePinCount(index, frame) != 1 ||
		frame.flags.Load()&(frameFlagWritePinned|frameFlagBufferedOwned) == 0 {
		return 0, ErrCanonicalBusy
	}
	frame.state.Store(frameExclusive)
	if !c.drainFramePinsTo(index, frame, 1) || c.framePinCount(index, frame) != 1 {
		frame.state.Store(frameReady)
		return 0, ErrCanonicalBusy
	}
	page := c.extentBytes(index, key.Length)
	target := page[int(valueOffset):int(end)]
	if !bytes.Equal(target, before) {
		frame.state.Store(frameReady)
		return 0, ErrCanonicalChanged
	}
	previousDirty = frame.dirty
	copy(target, after)
	frame.flags.And(^uint32(frameFlagChecked))
	frame.flags.Or(frameFlagNeedsReseal)
	if previousDirty == 0 {
		c.setFrameDirtyLocked(index, frame, dirtyGeneration)
	} else {
		if previousDirty != dirtyGeneration {
			c.moveDirtyGenerationLocked(index, previousDirty, dirtyGeneration)
		}
		frame.dirty = dirtyGeneration
	}
	frame.referenced.Store(true)
	frame.state.Store(frameReady)
	return previousDirty, nil
}
