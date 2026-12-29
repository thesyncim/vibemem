package pagecache

import (
	"fmt"
	"io"
	"sync"
)

type keyRing struct {
	mu    sync.Mutex
	buf   []Key
	head  int
	tail  int
	count int
}

func newKeyRing(capacity int) *keyRing {
	return &keyRing{buf: make([]Key, max(1, capacity))}
}

func (q *keyRing) Len() int {
	q.mu.Lock()
	n := q.count
	q.mu.Unlock()
	return n
}

func (q *keyRing) Empty() bool { return q.Len() == 0 }

func (q *keyRing) TryPush(k Key) bool {
	q.mu.Lock()
	if q.count == len(q.buf) {
		q.mu.Unlock()
		return false
	}
	q.buf[q.tail] = k
	q.tail++
	if q.tail == len(q.buf) {
		q.tail = 0
	}
	q.count++
	q.mu.Unlock()
	return true
}

func (q *keyRing) TryPop() (Key, bool) {
	q.mu.Lock()
	if q.count == 0 {
		q.mu.Unlock()
		return Key{}, false
	}
	k := q.buf[q.head]
	q.head++
	if q.head == len(q.buf) {
		q.head = 0
	}
	q.count--
	q.mu.Unlock()
	return k, true
}

func (c *Cache) load(key Key, pin, prefetch bool) (Lease, error) {
	if err := c.validateKey(key); err != nil {
		return Lease{}, err
	}
	hash := keyHash(key)
	if pin {
		var lease Lease
		if c.tryPinReady(hash, key, &lease) {
			return lease, nil
		}
	}

	c.mu.Lock()
	reservedSpan := int(key.Length) / c.options.PageSize
	triedGrow := false
	for {
		if c.closing.Load() || c.closed {
			c.mu.Unlock()
			return Lease{}, ErrClosed
		}
		if index, ok := c.lookupLocked(hash, key); ok {
			frame := c.frameAt(index)
			frame.lock.Lock()
			switch frame.state.Load() {
			case frameLoading:
				frame.lock.Unlock()
				if !pin {
					c.mu.Unlock()
					return Lease{}, nil
				}
				c.coalesced++
				c.cond.Wait()
				continue
			case frameReady:
				if !pin {
					frame.lock.Unlock()
					c.mu.Unlock()
					return Lease{}, nil
				}
				if frame.pins.Load() == ^uint32(0) {
					frame.lock.Unlock()
					c.mu.Unlock()
					return Lease{}, ErrPinned
				}
				frame.pins.Add(1)
				frame.referenced.Store(true)
				frame.recordS3Hit()
				c.recordFrameHit(frame)
				if frame.flags.Load()&frameFlagPrefetched != 0 {
					frame.flags.And(^uint32(frameFlagPrefetched))
					c.prefetchHits.Add(1)
				}
				lease := Lease{
					cache:         c,
					frame:         index,
					key:           key,
					payloadOffset: uint32(c.options.PayloadOffset),
					payloadLength: frame.payloadLength,
					page:          c.extentBytes(index, key.Length),
					epoch:         frame.epoch.Load(),
				}
				frame.lock.Unlock()
				c.mu.Unlock()
				return lease, nil
			default:
				frame.lock.Unlock()
			}
		}

		if !prefetch && !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		index, ok := c.reserveLocked(reservedSpan)
		if !ok {
			if prefetch {
				c.prefetchDropped++
				c.mu.Unlock()
				return Lease{}, nil
			}
			if c.activeLoads != 0 {
				c.cond.Wait()
				continue
			}
			c.mu.Unlock()
			return Lease{}, ErrPinned
		}
		if c.reader == nil {
			c.blocks.put(index, reservedSpan)
			c.mu.Unlock()
			return Lease{}, ErrInvalidRef
		}
		c.cacheMisses++
		frame := c.frameAt(index)
		frame.lock.Lock()
		c.beginExtentLocked(index, reservedSpan, key, hash)
		frame.referenced.Store(pin)
		if prefetch {
			frame.flags.Or(frameFlagPrefetched)
		}
		c.activeLoads++
		data := c.extentBytes(index, key.Length)
		frame.lock.Unlock()
		c.mu.Unlock()

		page := data[:int(key.Length):int(key.Length)]
		n, readErr := c.reader.ReadAt(page, int64(key.Offset))
		if readErr == nil && n != len(page) {
			readErr = io.ErrUnexpectedEOF
		}
		var payloadLen int
		if readErr == nil {
			payloadLen, readErr = c.validatePageBytes(key, page)
		}
		c.mu.Lock()
		c.pageReads++
		c.readBytes += uint64(n)
		c.activeLoads--
		frame = c.frameAt(index)
		frame.lock.Lock()
		if readErr == nil {
			frame.payloadLength = uint32(payloadLen)
			frame.state.Store(frameReady)
			if pin {
				frame.pins.Add(1)
			}
			c.cond.Broadcast()
			var lease Lease
			if pin {
				lease = Lease{
					cache:         c,
					frame:         index,
					key:           key,
					payloadOffset: uint32(c.options.PayloadOffset),
					payloadLength: uint32(payloadLen),
					page:          data,
					epoch:         frame.epoch.Load(),
				}
			}
			frame.lock.Unlock()
			c.mu.Unlock()
			return lease, nil
		}
		c.readErrors++
		for !c.resetExtentLocked(index) {
		}
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return Lease{}, readErr
	}
}

// Prefetch enqueues physically ordered, non-overlapping keys without blocking
// on I/O. Invalid order queues nothing. Queue exhaustion drops the remaining
// keys and increments Stats.PrefetchDropped.
func (c *Cache) Prefetch(keys []Key) (int, error) {
	var previousEnd uint64
	for i, key := range keys {
		if err := c.validateKey(key); err != nil {
			return 0, err
		}
		if i != 0 && key.Offset < previousEnd {
			return 0, fmt.Errorf("%w: prefetch keys are not physically ordered", ErrInvalidRef)
		}
		previousEnd = key.Offset + uint64(key.Length)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, ErrClosed
	}
	if len(keys) != 0 && c.prefetch == nil {
		c.initPrefetch()
		c.workers.Add(c.options.ReadConcurrency)
		for range c.options.ReadConcurrency {
			go c.runPrefetch()
		}
	}
	queued := 0
	for _, key := range keys {
		if c.prefetch.Len() >= c.options.PrefetchQueue || !c.prefetch.TryPush(key) {
			c.prefetchDropped += uint64(len(keys) - queued)
			if queued > 0 {
				c.signalPrefetchWake()
			}
			return queued, nil
		}
		queued++
		c.prefetchQueued++
	}
	if queued > 0 {
		c.signalPrefetchWake()
	}
	return queued, nil
}

func (c *Cache) initPrefetch() {
	c.prefetch = newKeyRing(c.options.PrefetchQueue)
	c.prefetchWake = make(chan struct{}, 1)
	c.prefetchStop = make(chan struct{})
}

func (c *Cache) signalPrefetchWake() {
	if c.prefetchWake == nil {
		return
	}
	select {
	case c.prefetchWake <- struct{}{}:
	default:
	}
}

func (c *Cache) tryPopPrefetch() (Key, bool) {
	if c.prefetch == nil {
		return Key{}, false
	}
	return c.prefetch.TryPop()
}

func (c *Cache) popPrefetch(multiConsumer bool) (Key, bool) {
	for {
		if key, ok := c.tryPopPrefetch(); ok {
			if multiConsumer && !c.prefetch.Empty() {
				c.signalPrefetchWake()
			}
			return key, ok
		}
		if c.prefetchClosed.Load() {
			return c.tryPopPrefetch()
		}
		select {
		case <-c.prefetchWake:
		case <-c.prefetchStop:
		}
	}
}

func (c *Cache) runPrefetch() {
	defer c.workers.Done()
	multi := c.options.ReadConcurrency > 1
	for {
		key, ok := c.popPrefetch(multi)
		if !ok {
			return
		}
		_, _ = c.load(key, false, true)
	}
}
