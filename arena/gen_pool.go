package arena

import "math"

// GenPool recycles superseded slice generations across fill/reset cycles so
// steady-state callers stop re-buying chunks once growth reaches its ceiling.
//
// Two lists separate live-aliased generations from reusable ones: a superseded
// generation may still be referenced by views emitted during the current fill
// until Recycle marks them dead. Retire collects the current fill's superseded
// chunks; Take draws from chunks promoted by earlier Recycle calls.
//
// The zero value is ready to use. Not safe for concurrent use.
type GenPool[T any] struct {
	free    [][]T
	retired [][]T
	// peak is the high-water count of generations superseded by a single fill.
	// It bounds how many free chunks Recycle retains.
	peak int
}

// Peak returns the high-water count of superseded generations recorded by Recycle.
func (p *GenPool[T]) Peak() int { return p.peak }

// FreeCount returns the number of recycled chunks currently available to Take.
func (p *GenPool[T]) FreeCount() int { return len(p.free) }

// RetiredCount returns the number of superseded chunks awaiting Recycle.
func (p *GenPool[T]) RetiredCount() int { return len(p.retired) }

// Retire records a generation that growth is about to supersede.
//
// A chunk with len == 0 aliases nothing committed, so it returns straight to
// the free list for immediate reuse within the same fill instead of waiting
// for Recycle.
func (p *GenPool[T]) Retire(chunk []T) {
	switch {
	case cap(chunk) == 0:
	case len(chunk) == 0:
		p.free = append(p.free, chunk)
	default:
		p.retired = append(p.retired, chunk)
	}
}

// Take returns the next generation chunk, preferring a recycled chunk whose
// capacity meets ChunkCap(prevCap, need, minCap, maxCap) over a fresh
// allocation. Searching newest-first matches geometric growth ordering.
//
// Recycled chunks are returned with len == 0 and are not cleared; callers
// using pointer-bearing element types should clear them before committing.
func (p *GenPool[T]) Take(need, prevCap, minCap, maxCap int) []T {
	want := ChunkCap(prevCap, need, minCap, maxCap)
	for i := len(p.free) - 1; i >= 0; i-- {
		if cap(p.free[i]) < want {
			continue
		}
		chunk := p.free[i]
		last := len(p.free) - 1
		p.free[i] = p.free[last]
		p.free[last] = nil
		p.free = p.free[:last]
		return chunk[:0]
	}
	return make([]T, 0, want)
}

// Recycle promotes chunks superseded during the current fill onto the free
// list once their views are dead. installedCap is the capacity of the chunk
// retained by the caller; smaller chunks cannot satisfy future requests under
// geometric growth and are dropped (with slice slots cleared so the GC can
// reclaim them). The free list is trimmed to the high-water peak count,
// retaining the largest (newest) tail.
func (p *GenPool[T]) Recycle(installedCap int) {
	p.peak = max(p.peak, len(p.retired))
	kept := 0
	for _, chunk := range p.free {
		if cap(chunk) >= installedCap {
			p.free[kept] = chunk
			kept++
		}
	}
	clear(p.free[kept:])
	p.free = p.free[:kept]
	for _, chunk := range p.retired {
		if cap(chunk) >= installedCap {
			p.free = append(p.free, chunk)
		}
	}
	clear(p.retired)
	p.retired = p.retired[:0]
	if len(p.free) > p.peak {
		n := copy(p.free, p.free[len(p.free)-p.peak:])
		clear(p.free[n:])
		p.free = p.free[:n]
	}
}

// Drop releases all retained free and retired slices.
func (p *GenPool[T]) Drop() { *p = GenPool[T]{} }

// ChunkCap sizes the next arena generation: double prev clamped within
// [minCap, maxCap], then at least need.
func ChunkCap(prev, need, minCap, maxCap int) int {
	var size int
	if prev > math.MaxInt/2 {
		size = maxCap
	} else {
		size = 2 * prev
	}
	if size < minCap {
		size = minCap
	}
	if size > maxCap {
		size = maxCap
	}
	if size < need {
		size = need
	}
	return size
}
