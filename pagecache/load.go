package pagecache

import (
	"fmt"
	"io"
	"runtime"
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

var errPrefetchOrder = fmt.Errorf("%w: prefetch keys are not physically ordered", ErrInvalidRef)

// Prefetch enqueues physically ordered, non-overlapping keys without blocking
// on I/O. Invalid order queues nothing. Queue exhaustion drops the remaining
// keys and increments Stats.PrefetchDropped.
func (c *Cache) Prefetch(keys []Key) (int, error) {
	return Prefetch(c, keys, identityKey)
}

// Prefetch enqueues a batch of caller-owned references with the same ordering
// and queue limits as Cache.Prefetch. It validates the entire batch before
// enqueueing. Each call to key must return the same Key for the same input,
// without blocking or calling the cache. It can run twice, including under
// the cache lock. The caller must keep refs immutable until Prefetch returns.
// Workers receive only Key values.
func Prefetch[T any](c *Cache, refs []T, key func(T) Key) (int, error) {
	if c == nil {
		return 0, ErrClosed
	}
	var previousEnd uint64
	for i, ref := range refs {
		k := key(ref)
		if err := c.validateKey(k); err != nil {
			return 0, err
		}
		if i != 0 && k.Offset < previousEnd {
			return 0, errPrefetchOrder
		}
		previousEnd = k.Offset + uint64(k.Length)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, ErrClosed
	}
	if len(refs) != 0 && c.prefetch == nil {
		c.initPrefetch()
		c.workers.Add(c.options.ReadConcurrency)
		for range c.options.ReadConcurrency {
			go c.runPrefetch()
		}
	}
	queued := 0
	for _, ref := range refs {
		if c.prefetch.Len() >= c.options.PrefetchQueue || !c.prefetch.TryPush(key(ref)) {
			c.prefetchDropped += uint64(len(refs) - queued)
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

func (c *Cache) initReadBackend() error {
	if c.options.AsyncReader != nil {
		initialized := make(chan error)
		c.workers.Add(1)
		go c.runNativePrefetch(initialized)
		if err := <-initialized; err == nil {
			return nil
		} else {
			c.workers.Wait()
			if c.options.RequireAsyncReader {
				return err
			}
		}
	}
	c.readBackend.Store(uint32(BackendPortable))
	return nil
}

type asyncPrefetchLoad struct {
	key   Key
	frame int
	done  bool
}

func (c *Cache) runNativePrefetch(initialized chan<- error) {
	defer c.workers.Done()
	runtime.LockOSThread()
	reader := c.options.AsyncReader
	if err := reader.Open(c.arena, c.options.ReadQueueDepth); err != nil {
		_ = reader.Close()
		runtime.UnlockOSThread()
		initialized <- err
		return
	}
	c.initPrefetch()
	c.readBackend.Store(uint32(BackendNative))
	initialized <- nil

	loads := make([]asyncPrefetchLoad, c.options.ReadQueueDepth)
	for {
		key, ok := c.popPrefetch(false)
		if !ok {
			_ = reader.Close()
			runtime.UnlockOSThread()
			return
		}
		count, prepErr := c.prepareNativePrefetch(reader, loads, 0, key)
		for prepErr == nil && count < len(loads) {
			next, open := c.tryPopPrefetch()
			if !open {
				break
			}
			count, prepErr = c.prepareNativePrefetch(reader, loads, count, next)
		}
		if count == 0 {
			continue
		}
		if prepErr == nil {
			prepErr = reader.SubmitAndWait(uint32(count))
		}
		if prepErr == nil {
			c.recordAsyncReadBatch(count)
			prepErr = c.completeNativePrefetch(reader, loads[:count])
		}
		if prepErr != nil {
			_ = reader.Close()
			for i := range count {
				if !loads[i].done {
					c.completePrefetch(loads[i], 0, prepErr)
				}
				loads[i] = asyncPrefetchLoad{}
			}
			c.readBackend.Store(uint32(BackendPortable))
			runtime.UnlockOSThread()
			c.runPortablePrefetch(false)
			return
		}
		clear(loads[:count])
	}
}

func (c *Cache) prepareNativePrefetch(
	reader AsyncReader,
	loads []asyncPrefetchLoad,
	count int,
	key Key,
) (int, error) {
	load, ok := c.beginPrefetch(key)
	if !ok {
		return count, nil
	}
	loads[count] = load
	arenaOffset := load.frame * c.options.PageSize
	if err := reader.PrepareRead(arenaOffset, int(key.Length), int64(key.Offset), uint64(count)); err != nil {
		return count + 1, err
	}
	return count + 1, nil
}

func (c *Cache) beginPrefetch(key Key) (asyncPrefetchLoad, bool) {
	if err := c.validateKey(key); err != nil {
		return asyncPrefetchLoad{}, false
	}
	hash := keyHash(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return asyncPrefetchLoad{}, false
	}
	if _, ok := c.lookupLocked(hash, key); ok {
		return asyncPrefetchLoad{}, false
	}
	reservedSpan := int(key.Length) / c.options.PageSize
	index, ok := c.reserveLocked(reservedSpan)
	if !ok {
		c.prefetchDropped++
		return asyncPrefetchLoad{}, false
	}
	c.cacheMisses++
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.flags.Or(frameFlagPrefetched)
	c.activeLoads++
	frame.lock.Unlock()
	return asyncPrefetchLoad{key: key, frame: index}, true
}

func (c *Cache) completeNativePrefetch(reader AsyncReader, loads []asyncPrefetchLoad) error {
	completions, err := reader.PopBatch(uint32(len(loads)))
	if err != nil {
		return err
	}
	if len(completions) != len(loads) {
		return fmt.Errorf("%w: async completion count %d != %d", ErrInvalidRef, len(completions), len(loads))
	}
	for _, comp := range completions {
		if comp.UserData >= uint64(len(loads)) {
			return fmt.Errorf("%w: async completion userdata out of range", ErrInvalidRef)
		}
		load := &loads[int(comp.UserData)]
		if load.done {
			return fmt.Errorf("%w: duplicate async completion", ErrInvalidRef)
		}
		load.done = true
		readErr := comp.Err
		n := 0
		if readErr == nil {
			n = comp.Bytes
			if n != int(load.key.Length) {
				readErr = io.ErrUnexpectedEOF
			}
		}
		c.completePrefetch(*load, n, readErr)
	}
	return nil
}

func (c *Cache) completePrefetch(load asyncPrefetchLoad, n int, readErr error) {
	var payloadLen int
	if readErr == nil {
		payloadLen, readErr = c.validatePageBytes(load.key, c.extentBytes(load.frame, load.key.Length))
	}
	c.mu.Lock()
	c.pageReads++
	if n > 0 {
		c.readBytes += uint64(n)
	}
	c.activeLoads--
	frame := c.frameAt(load.frame)
	frame.lock.Lock()
	if frame.state.Load() != frameLoading || frame.loadKey() != load.key {
		c.readErrors++
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return
	}
	if readErr == nil {
		frame.payloadLength = uint32(payloadLen)
		frame.state.Store(frameReady)
	} else {
		c.readErrors++
		for !c.resetExtentLocked(load.frame) {
		}
	}
	frame.lock.Unlock()
	c.cond.Broadcast()
	c.mu.Unlock()
}

func (c *Cache) recordAsyncReadBatch(count int) {
	c.mu.Lock()
	c.asyncReadBatches++
	if uint32(count) > c.largestReadBatch {
		c.largestReadBatch = uint32(count)
	}
	c.mu.Unlock()
}

func (c *Cache) runPrefetch() {
	defer c.workers.Done()
	c.runPortablePrefetch(c.options.ReadConcurrency > 1)
}

func (c *Cache) runPortablePrefetch(multi bool) {
	for {
		key, ok := c.popPrefetch(multi)
		if !ok {
			return
		}
		_, _ = c.load(key, false, true)
	}
}
