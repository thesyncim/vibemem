//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package arenapool

import (
	"os"
	"runtime"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/thesyncim/vibemem/memlife"
)

type pooledEntry struct {
	ptr   uintptr
	arena []byte
}

// Pool caches exact-size anonymous mmap arenas within bounded entry and byte
// limits. It is safe for concurrent use.
type Pool struct {
	opts           Options
	mu             sync.Mutex
	live           map[uintptr]int
	releasing      map[uintptr]struct{}
	debugIDs       map[uintptr]uint64
	idle           []pooledEntry
	idleBytes      int64
	hits           uint64
	misses         uint64
	mincoreMu      sync.Mutex
	mincoreScratch []byte
	munmapFn       func([]byte) error
}

// NewPool constructs a Pool with the provided Options.
func NewPool(opts Options) *Pool {
	return &Pool{
		opts:     opts.normalized(),
		munmapFn: syscall.Munmap,
	}
}

func (p *Pool) munmapRetry(arena []byte) error {
	fn := p.munmapFn
	if fn == nil {
		fn = syscall.Munmap
	}
	for {
		err := fn(arena)
		if err != syscall.EINTR {
			return err
		}
	}
}

func (p *Pool) poolable(size int) bool {
	return size >= p.opts.MinPooledSize && size <= p.opts.MaxPooledSingleSize
}

func (p *Pool) recordDebugAlloc(arena []byte) {
	if len(arena) == 0 || !memlife.DebugTrackingEnabled() {
		return
	}
	ptr := uintptr(unsafe.Pointer(&arena[0]))
	runtime.KeepAlive(arena)
	id := memlife.TrackDebugAlloc(p.opts.Tag, uint64(cap(arena)))
	p.mu.Lock()
	if p.debugIDs == nil {
		p.debugIDs = make(map[uintptr]uint64)
	}
	p.debugIDs[ptr] = id
	p.mu.Unlock()
}

func (p *Pool) recordDebugFree(arena []byte) {
	if len(arena) == 0 {
		return
	}
	ptr := uintptr(unsafe.Pointer(&arena[0]))
	runtime.KeepAlive(arena)
	p.mu.Lock()
	var id uint64
	if p.debugIDs != nil {
		id = p.debugIDs[ptr]
		if id != 0 {
			delete(p.debugIDs, ptr)
		}
	}
	p.mu.Unlock()
	if id != 0 {
		memlife.TrackDebugFree(p.opts.Tag, id)
	}
}

// Allocate returns an anonymous read/write mapping of size bytes. For sizes
// within the configured pooling range, exact-size pre-faulted mappings are
// reused when available.
func (p *Pool) Allocate(size int) ([]byte, error) {
	if size <= 0 {
		return nil, syscall.EINVAL
	}
	if p.poolable(size) {
		p.mu.Lock()
		for i := len(p.idle) - 1; i >= 0; i-- {
			entry := p.idle[i]
			if cap(entry.arena) == size {
				last := len(p.idle) - 1
				p.idle[i] = p.idle[last]
				p.idle[last] = pooledEntry{}
				p.idle = p.idle[:last]
				p.idleBytes -= int64(size)
				if p.live == nil {
					p.live = make(map[uintptr]int)
				}
				p.live[entry.ptr] = size
				p.hits++
				p.mu.Unlock()
				return entry.arena, nil
			}
		}
		p.misses++
		p.mu.Unlock()
	}

	arena, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		return nil, err
	}
	memlife.AddLive(p.opts.Tag, uint64(cap(arena)))
	p.recordDebugAlloc(arena)
	if p.poolable(size) && len(arena) > 0 && len(arena) == cap(arena) {
		ptr := uintptr(unsafe.Pointer(&arena[0]))
		runtime.KeepAlive(arena)
		p.mu.Lock()
		if p.live == nil {
			p.live = make(map[uintptr]int)
		}
		p.live[ptr] = cap(arena)
		p.mu.Unlock()
	}
	return arena, nil
}

// Release returns a pool-eligible mapping to the bounded idle pool after
// clearing every resident OS page via mincore (without faulting virgin pages).
// Untracked slices, double releases, oversized mappings, or slices when the
// pool is full with a warm entry of the same size fall through to munmap.
func (p *Pool) Release(arena []byte) error {
	return p.releaseWithPolicy(arena, false)
}

// ReleaseDirectUnmap immediately unmaps arena without clearing resident pages
// or returning it to the idle pool.
func (p *Pool) ReleaseDirectUnmap(arena []byte) error {
	return p.releaseWithPolicy(arena, true)
}

func (p *Pool) isIdleLocked(ptr uintptr) bool {
	for _, entry := range p.idle {
		if entry.ptr == ptr {
			return true
		}
	}
	return false
}

func (p *Pool) releaseWithPolicy(arena []byte, directUnmap bool) error {
	if len(arena) > 0 && len(arena) == cap(arena) && p.poolable(cap(arena)) {
		ptr := uintptr(unsafe.Pointer(&arena[0]))
		runtime.KeepAlive(arena)

		p.mu.Lock()
		if _, busy := p.releasing[ptr]; busy {
			p.mu.Unlock()
			memlife.RecordDoubleFree(p.opts.Tag)
			return syscall.EINVAL
		}
		wantCap, tracked := p.live[ptr]
		if !tracked && p.isIdleLocked(ptr) {
			p.mu.Unlock()
			memlife.RecordDoubleFree(p.opts.Tag)
			return syscall.EINVAL
		}
		canPool := !directUnmap && tracked && wantCap == cap(arena)
		if canPool &&
			(len(p.idle) >= p.opts.MaxPooledEntries ||
				p.idleBytes+int64(cap(arena)) > p.opts.MaxPooledBytes) {
			for _, entry := range p.idle {
				if cap(entry.arena) == cap(arena) {
					canPool = false
					break
				}
			}
		}
		if canPool {
			if p.releasing == nil {
				p.releasing = make(map[uintptr]struct{})
			}
			p.releasing[ptr] = struct{}{}
		}
		p.mu.Unlock()

		if canPool {
			cleared := p.clearResidentPages(arena)
			var evicted []pooledEntry
			p.mu.Lock()
			delete(p.releasing, ptr)
			if cleared {
				if curCap, stillLive := p.live[ptr]; stillLive && curCap == cap(arena) {
					delete(p.live, ptr)
					for len(p.idle) > 0 &&
						(len(p.idle) >= p.opts.MaxPooledEntries ||
							p.idleBytes+int64(cap(arena)) > p.opts.MaxPooledBytes) {
						cold := p.idle[0]
						copy(p.idle, p.idle[1:])
						p.idle[len(p.idle)-1] = pooledEntry{}
						p.idle = p.idle[:len(p.idle)-1]
						p.idleBytes -= int64(cap(cold.arena))
						evicted = append(evicted, cold)
					}
					p.idle = append(p.idle, pooledEntry{ptr: ptr, arena: arena})
					p.idleBytes += int64(cap(arena))
					p.mu.Unlock()

					var failed []pooledEntry
					for _, cold := range evicted {
						if err := p.munmapRetry(cold.arena); err == nil {
							memlife.SubLive(p.opts.Tag, uint64(cap(cold.arena)))
							p.recordDebugFree(cold.arena)
						} else {
							failed = append(failed, cold)
						}
					}
					if len(failed) > 0 {
						p.mu.Lock()
						retained := make([]pooledEntry, len(failed)+len(p.idle))
						copy(retained, failed)
						copy(retained[len(failed):], p.idle)
						p.idle = retained
						for _, cold := range failed {
							p.idleBytes += int64(cap(cold.arena))
						}
						p.mu.Unlock()
					}
					return nil
				}
			}
			if p.isIdleLocked(ptr) {
				p.mu.Unlock()
				memlife.RecordDoubleFree(p.opts.Tag)
				return syscall.EINVAL
			}
			p.mu.Unlock()
		}

		if err := p.munmapRetry(arena); err != nil {
			return err
		}
		memlife.SubLive(p.opts.Tag, uint64(cap(arena)))
		p.recordDebugFree(arena)
		if tracked {
			p.mu.Lock()
			delete(p.live, ptr)
			p.mu.Unlock()
		}
		return nil
	}

	if err := p.munmapRetry(arena); err != nil {
		return err
	}
	memlife.SubLive(p.opts.Tag, uint64(cap(arena)))
	p.recordDebugFree(arena)
	return nil
}

// clearResidentPages zeroes only OS pages already resident in RAM so returning
// an arena to the pool never leaks prior contents and never faults untouched
// tail pages. Returns false if mincore fails.
func (p *Pool) clearResidentPages(arena []byte) bool {
	if len(arena) == 0 {
		return true
	}
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		return false
	}
	numPages := (len(arena) + pageSize - 1) / pageSize

	p.mincoreMu.Lock()
	defer p.mincoreMu.Unlock()
	if cap(p.mincoreScratch) < numPages {
		p.mincoreScratch = make([]byte, numPages)
	}
	vec := p.mincoreScratch[:numPages]
	clear(vec)

	var errno syscall.Errno
	for {
		_, _, errno = unix.Syscall(
			unix.SYS_MINCORE,
			uintptr(unsafe.Pointer(&arena[0])),
			uintptr(len(arena)),
			uintptr(unsafe.Pointer(&vec[0])),
		)
		if errno != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(arena)
	runtime.KeepAlive(vec)
	if errno != 0 {
		return false
	}

	for i := 0; i < numPages; {
		if vec[i]&1 == 0 {
			i++
			continue
		}
		start := i * pageSize
		j := i + 1
		for j < numPages && vec[j]&1 != 0 {
			j++
		}
		end := min(j*pageSize, len(arena))
		clear(arena[start:end])
		i = j
	}
	return true
}

// Drain unmaps every idle pooled arena and updates memlife live bytes
// accordingly. On error it retains any un-unmapped arenas in the idle pool
// so callers can retry, and returns the first error encountered.
func (p *Pool) Drain() error {
	p.mu.Lock()
	idle := p.idle
	p.idle = nil
	p.idleBytes = 0
	p.mu.Unlock()

	var firstErr error
	var retained []pooledEntry
	for _, entry := range idle {
		if err := p.munmapRetry(entry.arena); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			retained = append(retained, entry)
			continue
		}
		memlife.SubLive(p.opts.Tag, uint64(cap(entry.arena)))
		p.recordDebugFree(entry.arena)
	}
	if len(retained) > 0 {
		p.mu.Lock()
		for _, entry := range retained {
			p.idle = append(p.idle, entry)
			p.idleBytes += int64(cap(entry.arena))
		}
		p.mu.Unlock()
	}
	return firstErr
}

// Stats reports current idle count, idle mapped bytes, and lifetime exact-size
// pool hits and misses.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	s := PoolStats{
		Count:     len(p.idle),
		IdleBytes: uint64(max(p.idleBytes, 0)),
		Hits:      p.hits,
		Misses:    p.misses,
	}
	p.mu.Unlock()
	return s
}

func reclaimRegion(region []byte) {
	if len(region) == 0 {
		return
	}
	_ = unix.Madvise(region, unix.MADV_DONTNEED)
}
