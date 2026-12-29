//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package arenapool

import "errors"

var errInvalidSize = errors.New("arenapool: size must be positive")

// Pool is a Go-heap fallback on platforms without Unix mmap.
type Pool struct {
	opts Options
}

// NewPool constructs a heap-fallback Pool.
func NewPool(opts Options) *Pool { return &Pool{opts: opts.normalized()} }

// Allocate returns a zeroed Go-heap byte slice of size bytes.
func (p *Pool) Allocate(size int) ([]byte, error) {
	if size <= 0 {
		return nil, errInvalidSize
	}
	return make([]byte, size), nil
}

// Release is a no-op on heap-fallback platforms.
func (p *Pool) Release([]byte) error { return nil }

// ReleaseDirectUnmap is a no-op on heap-fallback platforms.
func (p *Pool) ReleaseDirectUnmap([]byte) error { return nil }

// Drain is a no-op on heap-fallback platforms.
func (p *Pool) Drain() error { return nil }

// Stats returns zeros on heap-fallback platforms.
func (p *Pool) Stats() PoolStats { return PoolStats{} }

func reclaimRegion([]byte) {}
