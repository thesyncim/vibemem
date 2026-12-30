package vibemem

import (
	"math/bits"
	"sync/atomic"
)

// ReturnBatchSize is the maximum number of handles per publication.
const ReturnBatchSize = 32

const (
	returnLanes         = 8
	frontLane           = returnLanes - 1
	reservedMask uint64 = 1<<frontLane - 1
	queueClosed  uint64 = 1 << frontLane
	drainStep    uint64 = queueClosed << 1
	frontCopying uint64 = ReturnBatchSize + 1
)

// ReturnQueue is a bounded multi-producer, single-consumer inbox. Supply a
// zero value at Worker initialization. Never copy or rebind it. One atomic
// mailbox holds a complete handle or the status of a batch. The remaining
// seven lanes share a reservation mask and a drain sequence number.
type ReturnQueue struct {
	front atomic.Uint64
	state atomic.Uint64
	upper atomic.Uint32 // largest valid low word for this owner, zero until bound
	seen  uint32        // owner-only, one bit per overflow lane
	ready [frontLane]atomic.Uint64
	_     [48]byte
	slots [returnLanes][ReturnBatchSize]WorkerHandle
}

func (q *ReturnQueue) bind(id uint8) bool {
	return q.upper.CompareAndSwap(0, uint32(id)<<24|(NumSizeClasses<<20-1))
}

// Only the owner can close or drain. Seal the mailbox first. A producer
// seeing the seal may still reserve an overflow lane until the final CAS.
// If it wins, restore the empty mailbox and leave the queue open.
func (q *ReturnQueue) shutdown() bool {
	state := q.state.Load()
	if state&reservedMask != 0 || !q.front.CompareAndSwap(0, queueClosed) {
		return false
	}
	if q.state.CompareAndSwap(state, queueClosed) {
		return true
	}
	q.front.Store(0)
	return false
}

func validReturn(h WorkerHandle, upper uint32) bool {
	// Every valid low word lies in one consecutive range of 15 classes.
	return upper-uint32(h) < NumSizeClasses<<20 && h>>32 != 0
}

// Borrow the high bit of the redundant owner byte for a publication
// phase. Batch lengths also leave this bit unused. The owner restores it
// from its own ID for singletons and masks it out of batch lengths.
const phaseBit = uint64(1) << 31

// Only the producer holding the reservation writes this lane. It cannot
// toggle the phase twice without an intervening drain, since only the
// owner can release its reservation. An old word can safely stay in place.
func (q *ReturnQueue) publishLane(i int, msg uint64) {
	prev := q.ready[i].Load()
	q.ready[i].Store(msg&^phaseBit | ^prev&phaseBit)
}

// SubmitOne transfers one handle using the same ownership rules as Submit.
func (q *ReturnQueue) SubmitOne(h WorkerHandle) error {
	if q == nil {
		return ErrClosed
	}
	upper := q.upper.Load()
	if upper == 0 {
		return ErrClosed
	}
	if !validReturn(h, upper) {
		if q.state.Load() == queueClosed {
			return ErrClosed
		}
		return ErrStaleHandle
	}
	if q.front.Load() == 0 && q.front.CompareAndSwap(0, uint64(h)) {
		return nil
	}
	for {
		state := q.state.Load()
		if state == queueClosed {
			return ErrClosed
		}
		free := ^state & reservedMask
		// With all seven lanes occupied the mailbox may have opened
		// again. Share the full-queue retry with batch senders.
		if free == 0 {
			return q.publish(nil, uint64(h))
		}
		claim := free & -free
		if q.state.CompareAndSwap(state, state|claim) {
			q.publishLane(bits.TrailingZeros64(claim), uint64(h))
			return nil
		}
	}
}

// Submit transfers an entire batch or none. On success callers must stop
// using the buffers. The caller can immediately reuse the handle slice.
// Generations are checked by Drain. ErrReturnsFull leaves ownership with
// the sender. Submissions are unordered and never wait for the owner.
func (q *ReturnQueue) Submit(handles []WorkerHandle) error {
	if len(handles) == 1 {
		return q.SubmitOne(handles[0])
	}
	return q.submitMany(handles)
}

func (q *ReturnQueue) submitMany(handles []WorkerHandle) error {
	if q == nil {
		return ErrClosed
	}
	if len(handles) == 0 || len(handles) > ReturnBatchSize {
		return ErrInvalidSize
	}
	upper := q.upper.Load()
	if upper == 0 || q.state.Load() == queueClosed {
		return ErrClosed
	}
	for _, h := range handles {
		if !validReturn(h, upper) {
			return ErrStaleHandle
		}
	}
	return q.publish(handles, frontCopying)
}

// Batches prefer overflow lanes, leaving the mailbox available for a
// singleton. If those seven lanes are busy, either kind can take the last
// lane. Recheck the sequence on failure: a drain can release and refill
// the same mask between the two observations.
func (q *ReturnQueue) publish(batch []WorkerHandle, msg uint64) error {
	for {
		state := q.state.Load()
		if state == queueClosed {
			return ErrClosed
		}
		free := ^state & reservedMask
		if free == 0 {
			if q.front.CompareAndSwap(0, msg) {
				if msg == frontCopying {
					n := copy(q.slots[frontLane][:], batch)
					q.front.Store(uint64(n))
				}
				return nil
			}
			if q.state.Load() == state {
				return ErrReturnsFull
			}
			continue
		}
		claim := free & -free
		if q.state.CompareAndSwap(state, state|claim) {
			i := bits.TrailingZeros64(claim)
			if msg == frontCopying {
				msg = uint64(copy(q.slots[i][:], batch))
			}
			q.publishLane(i, msg)
			return nil
		}
	}
}

// Drain processes batches published at entry. It consumes all ready entries,
// returning the successful count and the first error, including duplicate or
// stale handles. The owner chooses when to pay for this work.
func (w *Worker) Drain() (int, error) {
	if w == nil || w.shift == 0 {
		return 0, ErrClosed
	}
	q := w.queue
	if q == nil {
		return 0, nil
	}
	msg := q.front.Load()
	pending := q.state.Load() & reservedMask
	if pending == 0 {
		if msg == 0 || msg == frontCopying {
			return 0, nil
		}
		if msg>>32 != 0 {
			// The snapshot owns the whole message. No producer can change
			// this nonzero word, so a plain atomic store releases the lane.
			q.front.Store(0)
			if err := w.freeReturned(WorkerHandle(msg)); err != nil {
				return 0, err
			}
			return 1, nil
		}
	}
	return w.drainMany(q, msg, pending)
}

func (w *Worker) drainMany(q *ReturnQueue, msg, pending uint64) (int, error) {
	var first error
	n := 0
	consume := func(h WorkerHandle) {
		if err := w.freeReturned(h); err == nil {
			n++
		} else if first == nil {
			first = err
		}
	}
	if msg>>32 != 0 {
		q.front.Store(0)
		consume(WorkerHandle(msg))
	} else if msg != 0 && msg != frontCopying {
		for _, h := range q.slots[frontLane][:msg] {
			consume(h)
		}
		q.front.Store(0)
	}
	var released uint64
	for pending != 0 {
		i := bits.TrailingZeros64(pending)
		pending &= pending - 1
		word := q.ready[i].Load()
		if (uint32(word) >> 31) == q.seen>>i&1 {
			continue // reserved, not yet published
		}
		if word>>32 != 0 {
			consume(WorkerHandle(word&^phaseBit | uint64(w.id&128)<<24))
		} else {
			for _, h := range q.slots[i][:word&^phaseBit] {
				consume(h)
			}
		}
		released |= 1 << i
	}
	if released != 0 {
		q.seen ^= uint32(released)
		// Only the owner clears reservations. Subtracting a subset of
		// the set bits cannot borrow from a concurrent producer's bit.
		// Advance the sequence in the same atomic operation.
		q.state.Add(drainStep - released)
	}
	return n, first
}
