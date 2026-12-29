package pagecache

import (
	"bytes"
	"fmt"
)

func (c *Cache) validatePageBytes(key Key, page []byte) (int, error) {
	if c.options.ValidateLoaded != nil {
		n, err := c.options.ValidateLoaded(key, page)
		if err != nil {
			return 0, err
		}
		if n < 0 || c.options.PayloadOffset+n > len(page) {
			return 0, fmt.Errorf("%w: validated payload out of range", ErrInvalidRef)
		}
		return n, nil
	}
	if c.options.Validate != nil {
		if err := c.options.Validate(key, page); err != nil {
			return 0, err
		}
	}
	if len(page) < c.options.PayloadOffset+c.options.TrailerSize {
		return 0, ErrInvalidRef
	}
	return len(page) - c.options.PayloadOffset - c.options.TrailerSize, nil
}

func (c *Cache) swapCanonicalDirty(
	key Key, before, after []byte, dirtyGeneration uint64, restore bool,
) error {
	expected, target := before, after
	busyErr := ErrCanonicalBusy
	if restore {
		expected, target = after, before
		busyErr = ErrCanonicalChanged
	}
	if c == nil {
		return ErrClosed
	}
	if err := c.validateKey(key); err != nil || dirtyGeneration <= key.Generation ||
		len(expected) < int(key.Length) || len(target) < int(key.Length) {
		return fmt.Errorf("%w: canonical key, generation, or bytes", ErrInvalidRef)
	}
	expectedImg := expected[:int(key.Length)]
	targetImg := target[:int(key.Length)]
	if _, err := c.validatePageBytes(key, expectedImg); err != nil {
		return err
	}
	payloadLen, err := c.validatePageBytes(key, targetImg)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrClosed
	}
	index, ok := c.lookupLocked(keyHash(key), key)
	if !ok {
		return busyErr
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	eligible := frame.state.Load() == frameReady && !c.framePinned(index, frame)
	if restore {
		eligible = eligible && frame.dirty == dirtyGeneration
	} else {
		eligible = eligible && frame.dirty == 0 &&
			frame.flags.Load()&(frameFlagWritePinned|frameFlagDoomed) == 0
	}
	if !eligible {
		return busyErr
	}
	frame.state.Store(frameExclusive)
	if !c.drainFramePins(index, frame) || c.framePinned(index, frame) {
		frame.state.Store(frameReady)
		return busyErr
	}
	page := c.extentBytes(index, key.Length)
	if !bytes.Equal(page, expectedImg) {
		frame.state.Store(frameReady)
		return ErrCanonicalChanged
	}
	copy(page, targetImg)
	frame.flags.And(^uint32(frameFlagChecked))
	c.dropSidecar(index)
	frame.payloadLength = uint32(payloadLen)
	frame.referenced.Store(true)
	if restore {
		c.clearFrameDirtyLocked(index, frame)
	} else {
		c.setFrameDirtyLocked(index, frame, dirtyGeneration)
	}
	frame.state.Store(frameReady)
	return nil
}

// ReplaceCanonicalDirty atomically swaps one clean, unpinned resident page to
// an encoded after-image without changing its Key. On success the frame stays
// non-evictable until dirtyGeneration becomes durable.
func (c *Cache) ReplaceCanonicalDirty(key Key, before, after []byte, dirtyGeneration uint64) error {
	return c.swapCanonicalDirty(key, before, after, dirtyGeneration, false)
}

// RestoreCanonicalDirty reverses a successful ReplaceCanonicalDirty swap.
func (c *Cache) RestoreCanonicalDirty(key Key, before, after []byte, dirtyGeneration uint64) error {
	return c.swapCanonicalDirty(key, before, after, dirtyGeneration, true)
}
