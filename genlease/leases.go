// Package genlease provides bounded, cache-line-isolated generation-lease
// tracking and fixed-memory dirty-set reconciliation for copy-on-write storage
// engines.
//
// Leases are backed by lazily allocated 4 KiB slot blocks (32 slots of 128 B
// each) so low-concurrency callers pay one block while supporting up to 1 Mi
// concurrent readers without bouncing adjacent coherence lines.
package genlease

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
)

var (
	// ErrLeaseCapacity applies bounded backpressure when every configured
	// generation lease is active.
	ErrLeaseCapacity = errors.New("vibemem/genlease: lease capacity exhausted")
	// ErrClosed reports acquisition after shutdown starts.
	ErrClosed = errors.New("vibemem/genlease: leases are closed")
	// ErrLeasesActive reports an attempted close while readers still protect
	// generations and their physical extents.
	ErrLeasesActive = errors.New("vibemem/genlease: leases are still active")
	// ErrInvalidArgument reports invalid options or arguments.
	ErrInvalidArgument = errors.New("vibemem/genlease: invalid argument")
)

// Options fixes snapshot tracking capacity at construction.
type Options struct {
	// MaxLeases is the maximum number of concurrently retained snapshots.
	// Zero defaults to 1024; valid range is [1, 1<<20].
	MaxLeases int
}

func (o Options) normalized() (Options, error) {
	if o.MaxLeases == 0 {
		o.MaxLeases = 1024
	}
	if o.MaxLeases < 1 || o.MaxLeases > 1<<20 {
		return Options{}, fmt.Errorf("%w: maximum leases %d", ErrInvalidArgument, o.MaxLeases)
	}
	return o, nil
}

// A slot owns its reuse counter. The bottom two bits move from free
// to reserved to published, then back to free in the next cycle. Keeping
// the generation separate leaves all 64 bits available to readers.
const (
	leasePhaseMask = 3
	leaseReserved  = 1
	leasePublished = 2
)

type leaseSlot struct {
	token      atomic.Uint64
	generation atomic.Uint64
	// Pad to a full 128-byte cache line (x86-64 64 B + Apple Silicon 128 B)
	// so adjacent active readers never bounce the same coherence line.
	_ [112]byte
}

// A reservation already blocks reclamation. Until its owner publishes
// the generation, zero is the conservative floor.
func (s *leaseSlot) load() (uint64, bool) {
	switch s.token.Load() & leasePhaseMask {
	case 0:
		return 0, false
	case leasePublished:
		return s.generation.Load(), true
	default:
		return 0, true
	}
}

// Stats is an O(scanned lease slots) accounting snapshot.
type Stats struct {
	Capacity          uint64
	Active            uint64
	MinimumGeneration uint64
}

type tableState uint8

const (
	stateOpen tableState = iota
	stateClosing
	stateClosed
)

const (
	leaseBlockShift = 5
	leaseBlockSize  = 1 << leaseBlockShift // 32 slots = 4 KiB
	leaseBlockMask  = leaseBlockSize - 1
)

type leaseBlock [leaseBlockSize]leaseSlot

// Leases owns a fixed-capacity snapshot table backed by lazily allocated
// 4 KiB blocks so small or low-concurrency callers pay 4 KiB instead of
// upfront capacity for every table. Explicit leases make page lifetime
// independent of Go GC timing and let copy-on-write reclamation prove that
// no reader can still dereference a retired extent.
//
// Safe for concurrent use by multiple readers and reclaimers.
type Leases struct {
	capacity    uint32
	blocks      []atomic.Pointer[leaseBlock]
	_           [96]byte
	allocBlocks atomic.Uint32
	_           [124]byte
	state       atomic.Uint32
	_           [124]byte
	scanned     atomic.Uint32
	_           [124]byte
}

// New creates a bounded lease table, reserving only the first 4 KiB block
// upfront and allocating additional blocks on demand.
func New(options Options) (*Leases, error) {
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	numBlocks := (normalized.MaxLeases + leaseBlockSize - 1) >> leaseBlockShift
	l := &Leases{
		capacity: uint32(normalized.MaxLeases),
		blocks:   make([]atomic.Pointer[leaseBlock], numBlocks),
	}
	l.blocks[0].Store(new(leaseBlock))
	l.allocBlocks.Store(1)
	return l, nil
}

func (l *Leases) slotAt(index uint32) *leaseSlot {
	bi := index >> leaseBlockShift
	b := l.blocks[bi].Load()
	if b == nil {
		nb := new(leaseBlock)
		if l.blocks[bi].CompareAndSwap(nil, nb) {
			b = nb
		} else {
			b = l.blocks[bi].Load()
		}
		for cur := l.allocBlocks.Load(); bi+1 > cur; cur = l.allocBlocks.Load() {
			if l.allocBlocks.CompareAndSwap(cur, bi+1) {
				break
			}
		}
	}
	return &b[index&leaseBlockMask]
}

func (l *Leases) residentSlotAt(index uint32) *leaseSlot {
	b := l.blocks[index>>leaseBlockShift].Load()
	if b == nil {
		return nil
	}
	return &b[index&leaseBlockMask]
}

// Lease is a single-owner snapshot token. Do not copy it after first use.
// Release is idempotent for one value.
type Lease struct {
	owner *Leases
	index uint32
	token uint64
}

// Release stops protecting the generation.
func (l *Lease) Release() {
	if l == nil || l.owner == nil {
		return
	}
	// Only this exact published token can advance the slot to free.
	if slot := l.owner.residentSlotAt(l.index); slot != nil {
		slot.token.CompareAndSwap(l.token, (l.token|leasePhaseMask)+1)
	}
	*l = Lease{}
}

// Include a slot in every subsequent scan BEFORE reserving it. The bound
// never shrinks, so release and reuse need no additional synchronization.
// As with a full scan, reclamation still requires an admission fence.
func (l *Leases) includeSlot(index uint32) {
	for n := l.scanned.Load(); index >= n; n = l.scanned.Load() {
		if l.scanned.CompareAndSwap(n, index+1) {
			return
		}
	}
}

func (l *Leases) scanLimit() uint32 {
	return l.scanned.Load()
}

// Acquire protects generation until the returned lease is released.
func (l *Leases) Acquire(generation uint64) (Lease, error) {
	if l == nil || tableState(l.state.Load()) != stateOpen {
		return Lease{}, ErrClosed
	}
	total := l.capacity
	for {
		curBlocks := l.allocBlocks.Load()
		curCap := curBlocks << leaseBlockShift
		if curCap > total {
			curCap = total
		}
		index := rand.Uint32() % curCap
		for probe := uint32(0); probe < curCap; probe++ {
			if probe != 0 {
				index++
				if index == curCap {
					index = 0
				}
			}
			l.includeSlot(index)
			slot := l.slotAt(index)
			free := slot.token.Load()
			if free&leasePhaseMask != 0 || !slot.token.CompareAndSwap(free, free+leaseReserved) {
				continue
			}
			if tableState(l.state.Load()) != stateOpen {
				slot.token.Store(free)
				return Lease{}, ErrClosed
			}
			token := free + leasePublished
			slot.generation.Store(generation)
			slot.token.Store(token)
			return Lease{owner: l, index: index, token: token}, nil
		}
		if curCap >= total {
			return Lease{}, ErrLeaseCapacity
		}
		// All currently allocated blocks are full; bring the next block online.
		nextIndex := curCap
		_ = l.slotAt(nextIndex)
		l.includeSlot(nextIndex)
	}
}

// Minimum returns the oldest active generation. If no reader is active it
// returns generation+1 (saturating at math.MaxUint64), denoting that every
// generation through current is free of reader references.
func (l *Leases) Minimum(current uint64) uint64 {
	if l == nil {
		return generationSuccessor(current)
	}
	minimum := generationSuccessor(current)
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		if slot := l.residentSlotAt(i); slot != nil {
			if gen, active := slot.load(); active && gen < minimum {
				minimum = gen
			}
		}
	}
	return minimum
}

// Pins reports whether any active lease pins generation or is still in the
// conservative reserved phase (reported as generation 0).
func (l *Leases) Pins(generation uint64) bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		if slot := l.residentSlotAt(i); slot != nil {
			if gen, active := slot.load(); active && (gen == 0 || gen == generation) {
				return true
			}
		}
	}
	return false
}

// AnyActive reports whether any lease slot is currently reserved or published.
func (l *Leases) AnyActive() bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		if slot := l.residentSlotAt(i); slot != nil && slot.token.Load()&leasePhaseMask != 0 {
			return true
		}
	}
	return false
}

// AnyAtOrAfter reports whether any active lease is reserved or pins a
// generation greater than or equal to generation.
func (l *Leases) AnyAtOrAfter(generation uint64) bool {
	if l == nil {
		return false
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		if slot := l.residentSlotAt(i); slot != nil {
			if gen, active := slot.load(); active && (gen == 0 || gen >= generation) {
				return true
			}
		}
	}
	return false
}

// Stats returns a point-in-time capacity, active-count, and minimum-generation
// snapshot relative to current.
func (l *Leases) Stats(current uint64) Stats {
	if l == nil {
		return Stats{MinimumGeneration: generationSuccessor(current)}
	}
	stats := Stats{
		Capacity:          uint64(l.capacity),
		MinimumGeneration: generationSuccessor(current),
	}
	limit := l.scanLimit()
	for i := uint32(0); i < limit; i++ {
		if slot := l.residentSlotAt(i); slot != nil {
			if gen, active := slot.load(); active {
				stats.Active++
				stats.MinimumGeneration = min(stats.MinimumGeneration, gen)
			}
		}
	}
	return stats
}

// BeginClose rejects new leases while retaining existing ones. It is separate
// from Close so shutdown can establish reader admission before performing
// persistence work, then test quiescence at final teardown.
func (l *Leases) BeginClose() {
	if l == nil {
		return
	}
	l.state.CompareAndSwap(uint32(stateOpen), uint32(stateClosing))
}

// Closing reports whether BeginClose or Close has rejected future acquisitions.
func (l *Leases) Closing() bool {
	if l == nil {
		return true
	}
	return tableState(l.state.Load()) != stateOpen
}

// Close prevents new leases. It returns ErrLeasesActive until every existing
// lease is released, then becomes idempotent.
func (l *Leases) Close() error {
	if l == nil {
		return nil
	}
	if tableState(l.state.Load()) == stateClosed {
		return nil
	}
	l.state.CompareAndSwap(uint32(stateOpen), uint32(stateClosing))
	if l.AnyActive() {
		return ErrLeasesActive
	}
	l.state.Store(uint32(stateClosed))
	return nil
}

func generationSuccessor(generation uint64) uint64 {
	if generation == ^uint64(0) {
		return generation
	}
	return generation + 1
}
