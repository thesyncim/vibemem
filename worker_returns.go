package vibemem

import (
	"math/bits"
	"sync/atomic"
)

// ReturnBatchSize is the maximum number of handles per publication.
const ReturnBatchSize = 32

const (
	returnLanes         = 8
	reservedMask uint64 = 1<<returnLanes - 1
	inlineBit    uint64 = 1 << (returnLanes - 1)
	// A valid inline return has nonzero generation and owns inlineBit.
	queueClosed uint64 = 1 << returnLanes
)

// ReturnQueue is a bounded multi-producer, single-consumer inbox. Supply a
// zero value at Worker initialization. Never copy or rebind it. One atomic
// word holds eight reservations and a complete single return, omitting the
// redundant owner byte. For each other lane a single atomic word publishes
// either a complete handle (nonzero generation) or a batch length (1..32).
type ReturnQueue struct {
	state atomic.Uint64
	upper atomic.Uint32 // largest valid low word for this owner, zero until bound
	_     uint32
	ready [returnLanes]atomic.Uint64
	_     [48]byte
	slots [returnLanes][ReturnBatchSize]WorkerHandle
}

func (q *ReturnQueue) bind(id uint8) bool {
	return q.upper.CompareAndSwap(0, uint32(id)<<24|(NumSizeClasses<<20-1))
}

func (q *ReturnQueue) shutdown() bool { return q.state.CompareAndSwap(0, queueClosed) }

func validReturn(h WorkerHandle, upper uint32) bool {
	// Every valid low word lies in one consecutive range of 15 classes.
	return upper-uint32(h) < NumSizeClasses<<20 && h>>32 != 0
}

// SubmitOne transfers one handle using the same ownership rules as Submit.
func (q *ReturnQueue) SubmitOne(h WorkerHandle) error {
	if q == nil {
		return ErrClosed
	}
	return q.submitHandle(h)
}

// submitHandle handles both SubmitOne and single-element batches.
func (q *ReturnQueue) submitHandle(h WorkerHandle) error {
	state := q.state.Load()
	upper := q.upper.Load()
	if upper == 0 || state == queueClosed {
		return ErrClosed
	}
	if !validReturn(h, upper) {
		return ErrStaleHandle
	}
	// Keep the generation in place. Move the class and slot into bits 8..31.
	msg := uint64(h)&workerGenMask | uint64(uint32(h)<<8) | inlineBit
	for {
		free := ^state & reservedMask
		if free == 0 {
			return ErrReturnsFull
		}
		claim := free & -free
		if state&inlineBit == 0 {
			claim = msg
		}
		if q.state.CompareAndSwap(state, state|claim) {
			if state&inlineBit != 0 {
				q.ready[bits.TrailingZeros64(claim)].Store(uint64(h))
			}
			return nil
		}
		state = q.state.Load()
		if state == queueClosed {
			return ErrClosed
		}
	}
}

// Submit transfers an entire batch or none. On success callers must stop
// using the buffers. The caller can immediately reuse the handle slice.
// Generations are checked by Drain. ErrReturnsFull leaves ownership with
// the sender. Submissions are unordered and never wait for the owner.
func (q *ReturnQueue) Submit(handles []WorkerHandle) error {
	if q == nil {
		return ErrClosed
	}
	if len(handles) == 1 {
		return q.submitHandle(handles[0])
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
	for {
		state := q.state.Load()
		if state == queueClosed {
			return ErrClosed
		}
		available := ^state & reservedMask
		if available == 0 {
			return ErrReturnsFull
		}
		i := bits.TrailingZeros64(available)
		if q.state.CompareAndSwap(state, state|1<<i) {
			n := copy(q.slots[i][:], handles)
			q.ready[i].Store(uint64(n))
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
	state := q.state.Load()
	if state == 0 {
		return 0, nil
	}
	pending := state & reservedMask
	var clearMask uint64
	n := 0
	var first error
	if state>>32 != 0 {
		h := WorkerHandle(state&workerGenMask | uint64(w.id)<<24 | uint64(uint32(state)>>8))
		// The snapshot contains the entire handle. Release its lane before
		// touching local metadata so the next producer can publish inline.
		if pending == inlineBit {
			q.state.And(reservedMask ^ inlineBit)
			if err := w.Free(h); err != nil {
				return 0, err
			}
			return 1, nil
		}
		if first = w.Free(h); first == nil {
			n++
		}
		clearMask = ^reservedMask | inlineBit
		pending &^= inlineBit
	}
	for pending != 0 {
		i := bits.TrailingZeros64(pending)
		pending &= pending - 1
		// Only the owner clears a publication. Its reservation stays set
		// until the entire batch has been consumed, so no exchange is needed.
		word := q.ready[i].Load()
		if word == 0 {
			continue // producer has reserved the lane but has not published it
		}
		if word>>32 != 0 {
			if err := w.Free(WorkerHandle(word)); err == nil {
				n++
			} else if first == nil {
				first = err
			}
		} else {
			for _, h := range q.slots[i][:word] {
				if err := w.Free(h); err == nil {
					n++
				} else if first == nil {
					first = err
				}
			}
		}
		q.ready[i].Store(0)
		clearMask |= 1 << i
	}
	// Keep reservations until all reads finish. A concurrent submission
	// into any other lane (including the inline lane) survives this clear.
	if clearMask != 0 {
		q.state.And(^clearMask)
	}
	return n, first
}
