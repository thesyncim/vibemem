package vibemem

import (
	"math/bits"
	"sync/atomic"
)

// ReturnBatchSize is the maximum number of handles per publication.
const ReturnBatchSize = 32
const (
	returnLanes  = 8
	reservedMask = 1<<returnLanes - 1
	queueOpen    = 1 << 31
	queueClosed  = 1 << 30
)

// ReturnQueue is a bounded multi-producer, single-consumer inbox. Supply a
// zero value at Worker initialization. Never copy or rebind it. One atomic
// word holds the owner ID, eight reservations and eight publication bits.
// Only the reserving producer writes a batch. Only the owner consumes it.
type ReturnQueue struct {
	state atomic.Uint32
	_     [124]byte
	slots [returnLanes]returnBatch
}

type returnBatch struct {
	handles [ReturnBatchSize]WorkerHandle
	count   int
	_       [120]byte
}

func queueState(id uint8) uint32          { return queueOpen | uint32(id)<<16 }
func (q *ReturnQueue) bind(id uint8) bool { return q.state.CompareAndSwap(0, queueState(id)) }
func (q *ReturnQueue) shutdown(id uint8) bool {
	return q.state.CompareAndSwap(queueState(id), queueClosed)
}

// Submit transfers an entire batch or none. On success callers must stop
// using the buffers. The caller can immediately reuse the handle slice.
// Generations are checked by Drain. ErrReturnsFull leaves ownership with
// the sender. Submissions are unordered and never wait for the owner.
func (q *ReturnQueue) Submit(handles []WorkerHandle) error {
	if q == nil {
		return ErrClosed
	}
	if len(handles) == 0 || len(handles) > ReturnBatchSize {
		return ErrInvalidSize
	}
	state := q.state.Load()
	if state&queueOpen == 0 {
		return ErrClosed
	}
	for _, h := range handles {
		if h.Owner() != uint8(state>>16) || h>>32 == 0 || uint32(h)>>20&15 >= NumSizeClasses {
			return ErrStaleHandle
		}
	}
	for {
		if state&queueOpen == 0 {
			return ErrClosed
		}
		available := ^state & reservedMask
		if available == 0 {
			return ErrReturnsFull
		}
		i := bits.TrailingZeros32(available)
		bit := uint32(1) << i
		if q.state.CompareAndSwap(state, state|bit) {
			batch := &q.slots[i]
			batch.count = copy(batch.handles[:], handles)
			q.state.Or(bit << returnLanes)
			return nil
		}
		state = q.state.Load()
	}
}

// Drain processes batches published at entry. It consumes all ready entries,
// returning the successful count and the first error, including duplicate or
// stale handles. The owner chooses when to pay for this work.
func (w *Worker) Drain() (int, error) {
	if w == nil || w.closed || w.payload == nil {
		return 0, ErrClosed
	}
	q := w.queue
	if q == nil {
		return 0, nil
	}
	ready := q.state.Load() >> returnLanes & reservedMask
	n := 0
	var first error
	for ready != 0 {
		i := bits.TrailingZeros32(ready)
		bit := uint32(1) << i
		batch := &q.slots[i]
		for _, h := range batch.handles[:batch.count] {
			if err := w.Free(h); err == nil {
				n++
			} else if first == nil {
				first = err
			}
		}
		ready &^= bit
		q.state.And(^(bit | bit<<returnLanes))
	}
	return n, first
}
