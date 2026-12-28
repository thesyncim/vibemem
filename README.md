# vibemem

A pure-Go, zero-`unsafe`, zero-CGO off-heap memory allocator suite inspired by `jemalloc`.

- **Zero `"unsafe"` imports**
- **Zero CGO**
- **Single external dependency**: `golang.org/x/sys`
- **GC-invisible off-heap storage** via anonymous `mmap` extents on Unix (with safe Go-heap fallback on non-Unix platforms)
- **OS RSS reclamation** via `madvise(MADV_DONTNEED)` + `munmap` on idle extent decay, `Purge()`, and `Close()`
- **Hardware MMU guard-page sanitizer** (`-tags memguard`) using pure `unix.Mmap` + `unix.Mprotect(PROT_NONE)` for instant `SIGSEGV` on use-after-free and out-of-bounds access

## Components

| Type | Purpose |
| --- | --- |
| `Allocator` | Sharded `jemalloc`-style allocator (32 cache-line-padded shards, 15 segregated classes from 64 B to 1 MiB, direct-`mmap` for > 1 MiB) |
| `Lease` | Value-type RAII handle returned by `Acquire` / `AcquireWithShard` (idempotent `Release()`, `0 B/op, 0 allocs/op`) |
| `Handle` | 64-bit generation-tagged handle (`gen \| class \| shard \| extent \| slot`; `0` is always invalid) |
| `Slab` | Fixed-slot off-heap slab (optional mutex for single-owner per-core loops or concurrent use) |
| `TieredSlab` | Sorted size-classed `Slab` tiers with automatic anonymous `mmap` spill and Go-heap fallback |
| `ByteVec` | Pointer-free packed byte vector backed optionally by `*Allocator` |

## Usage

```go
package main

import (
    "log"

    "github.com/thesyncim/vibemem"
)

func main() {
    alloc := vibemem.New(
        vibemem.WithRedzoneCanary(true), // optional trailing canary checks without memguard
    )
    defer func() {
        if err := alloc.Close(); err != nil {
            log.Fatal(err)
        }
    }()

    // Value-type lease (0 B/op, 0 allocs/op on warm paths)
    lease, err := alloc.Acquire(4096)
    if err != nil {
        log.Fatal(err)
    }
    buf := lease.Bytes()
    buf[0] = 42
    lease.Release() // idempotent

    // Explicit generation-tagged handle
    h, data, err := alloc.AllocWithShard(0, 64)
    if err != nil {
        log.Fatal(err)
    }
    data[0] = 7
    if err := alloc.Free(h); err != nil {
        log.Fatal(err)
    }

    // Reclaim empty mmap extents back to the OS immediately
    alloc.Purge()
}
```

## Build Tags & Sanitizers

- **`-tags memguard`** (Unix): Wraps every allocation in `[PROT_NONE guard page] [data pages + canary gap] [PROT_NONE guard page]`.
  - Default right-aligned placement catches 1-byte overruns on the trailing guard page; `WithUnderflowGuard(true)` left-aligns to catch 1-byte underruns on the leading guard page.
  - `Free()` verifies the alignment-gap canary, poisons user bytes with `0xDB`, immediately calls `mprotect(dataPages, PROT_NONE)`, and keeps the mapping in a bounded quarantine ring with allocation and free stack traces (`runtime.Callers`).
  - Dangling `[]byte` reads or writes trigger an immediate hardware `SIGSEGV`.
  - Double-free panics with **both** the allocation stack trace and the first-free stack trace.
  - `Close()` panics with every leaked allocation's creation stack trace.
- **`-tags mempoison`** (also auto-enabled under `-race` and `-tags memguard`): Overwrites freed slots with `0xDB` (`PoisonPattern`).

## Benchmarks

Apple M4 Max (`darwin/arm64`, Go 1.27, median of 3 runs via `go test -bench=BenchmarkAllocator -benchmem -count=3`):

### 16-goroutine `RunParallel`

| Size | `Allocator` (`AllocWithShard`/`Free`) | `Slab` (mutex) | `make([]byte, n)` | Speedup vs `make` |
| --- | ---: | ---: | ---: | ---: |
| 64 B | **10.05 ns/op** (0 B, 0 allocs) | 169.6 ns/op (0 B, 0 allocs) | 48.66 ns/op (64 B, 1 alloc) | **4.8×** |
| 4 KiB | **16.74 ns/op** (0 B, 0 allocs) | 162.6 ns/op (0 B, 0 allocs) | 1,710 ns/op (4,096 B, 1 alloc) | **102×** |
| 64 KiB | **29.24 ns/op** (0 B, 0 allocs) | 174.5 ns/op (0 B, 0 allocs) | 11,285 ns/op (65,538 B, 1 alloc) | **386×** |
| 256 KiB | **8.40 ns/op** (0 B, 0 allocs) | 174.5 ns/op (0 B, 0 allocs) | 14,854 ns/op (262,146 B, 1 alloc) | **1,768×** |

### Single-threaded

| Size | `Allocator` | `Slab` (single-owner) | `make([]byte, n)` |
| --- | ---: | ---: | ---: |
| 64 B | 43.63 ns/op (0 B, 0 allocs) | 26.75 ns/op (0 B, 0 allocs) | 48.08 ns/op (64 B, 1 alloc) |
| 4 KiB | 32.10 ns/op (0 B, 0 allocs) | 38.69 ns/op (0 B, 0 allocs) | 2,210 ns/op (4,096 B, 1 alloc) |
| 64 KiB | 29.18 ns/op (0 B, 0 allocs) | 14.57 ns/op (0 B, 0 allocs) | 19,627 ns/op (65,537 B, 1 alloc) |
| 256 KiB | 50.17 ns/op (0 B, 0 allocs) | 20.36 ns/op (0 B, 0 allocs) | 16,108 ns/op (262,144 B, 1 alloc) |

### GC Impact

Allocating and faulting in **128 MiB** (512 × 256 KiB) from `Allocator` (`TestAllocatorZeroGCHeapImpact`):
- `goHeapDelta`: **~52 KiB** (metadata only)
- `gcCyclesDelta`: **0**

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
go test -tags memguard -count=1 -v ./...
go test -tags mempoison -count=1 ./...
go test -fuzz=FuzzAllocator -fuzztime=5s .
```

## License

MIT
