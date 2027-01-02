# vibemem

A pure-Go, zero-CGO off-heap memory management suite modeled on `jemalloc`, with lifecycle tracking (`memlife`), mmap-backed scratch spilling (`spill`), bounded scratch buffer leasing (`scratchlease`), anonymous metadata blocks (`storemem`), immutable slab arenas / generational slice recyclers (`arena`), pooled anonymous mmap arenas (`arenapool`), a fixed-budget S3-FIFO/CLOCK buffer pool (`pagecache`), an external merge-sort engine (`extsort`), cache-line-isolated generation leases and dirty-set reconciliation (`genlease`), pointer-free arena-backed key/value interning (`intern`), and restartable online generation-migration primitives (`genmigrate`).

- **Zero CGO** across all packages
- **Zero `"unsafe"` imports** in `vibemem`, `scratchlease`, `storemem`, `arena`, `pagecache`, `extsort`, `genlease`, `intern`, and `genmigrate`; `memlife` isolates `"unsafe"` to 1 file (`memlife/typed_lease.go`, encapsulating `unsafe.Slice` for `TypedLease[T]`), `spill` isolates `"unsafe"` to 2 Unix `mmap` files (`spill/mmap_unix.go`, `spill/trim_darwin.go`), and `arenapool` isolates `"unsafe"` to `arenapool/pool_unix.go` (`mincore` + pointer identity)
- **Minimal dependencies**: `golang.org/x/sys` (`v0.51.0`), `github.com/thesyncim/vibekit` (`v0.10.0`, `bufpoison`, `holepunch`, `pagechecksum`, `pageio`), `github.com/thesyncim/vibejson` (`v0.11.1`, `x/byteview`, `x/keyhash`)
- **GC-invisible storage**: anonymous `mmap` extents on Unix (Go-heap fallback on `!unix`)
- **OS RSS reclamation**: `munmap` on idle extent decay, `Purge()`, and `Close()`
- **SIMD acceleration** (`GOEXPERIMENT=simd`, Go 1.27 `simd/archsimd`): NEON 128-bit (`arm64`) and runtime-guarded AVX2 256-bit (`amd64`) kernels for buffer poisoning and keyed canary verification
- **Hardware guard-page sanitizer** (`-tags memguard`): pure `unix.Mmap` + `unix.Mprotect(PROT_NONE)` for immediate `SIGSEGV` on use-after-free and out-of-bounds access

## Documentation

- [docs/README.md](docs/README.md) — Documentation index
- [docs/architecture.md](docs/architecture.md) — Sharded magazines, size classes, extent decay, handle encoding, SIMD kernels, and `memguard` internals
- [docs/api.md](docs/api.md) — Exported API, options, `Stats` fields, errors, and ownership contracts
- [docs/testing.md](docs/testing.md) — Verification matrix, `memguard` subprocess proofs, fuzzing, differential oracle, and benchmark reproduction

## Packages

| Package | `unsafe` | Purpose |
| --- | --- | --- |
| `github.com/thesyncim/vibemem` | None | Sharded `jemalloc`-style off-heap allocator (`Allocator`, `Lease`, `Handle`, `LocalSlab`, `Slab`, `TieredSlab`, `ByteVec`) |
| `github.com/thesyncim/vibemem/memlife` | 1 file | Tag-based lifecycle/leak tracking, `Backend`/`Arena`/`Region`, `VibeMemBackend`, `MmapBackend`, `HeapBackend`, `OffHeapSlab`, `TieredSlab` (with bounded 1..256 MiB warm spill pool), `TypedLease[T]`, `LeaseGroup`, `ByteVec`, `Pool`/`BytePool` |
| `github.com/thesyncim/vibemem/spill` | 2 Unix files | Unlinked scratch `File` with `mmap`-backed `Log`, `Array`, `Index`, and unmapped `Scratch` (zero-page retired address pool) |
| `github.com/thesyncim/vibemem/scratchlease` | None | Bounded, single-owner scratch buffer pools: `Pool[T]` (32 cache-line-padded atomic slots), `Elastic[T]` (up to 64 stacked buffers), and `WithFirst[T]` (inline + elastic spare) |
| `github.com/thesyncim/vibemem/storemem` | None | Pointer-free anonymous `mmap` metadata `Block` (`Allocate`, `MappedBytes`) with Go-heap fallback on non-Unix platforms and `memlife` tracking |
| `github.com/thesyncim/vibemem/arena` | None | Zero-`unsafe` immutable-slab `ByteSlabArena` (optional `memlife.TieredSlab` off-heap leasing) and generational slice recycler `GenPool[T]` (`ChunkCap`) |
| `github.com/thesyncim/vibemem/arenapool` | 1 Unix file | Pooled exact-size anonymous `mmap` arenas (3..128 MiB) with `mincore` resident-only scrubbing, FIFO eviction, `MADV_DONTNEED` reclamation, and `memlife` tracking |
| `github.com/thesyncim/vibemem/pagecache` | None | Fixed-budget buffer pool with pointer-free lazy frame blocks (`<= 88 B`), 64-shard seqlock pinning, exact-span zone allocator, S3-FIFO + CLOCK eviction, dirty-zone placement, and portable prefetch |
| `github.com/thesyncim/vibemem/extsort` | None | Stdlib-only external merge-sort engine with pluggable `PageCodec` (`DefaultCodec` CRC32C), bounded `RunBuilder`, 64-level `RunSet` binary merge ladder, multi-pass `MergeRuns`, and `ForEachMerged` |
| `github.com/thesyncim/vibemem/genlease` | None | Stdlib-only bounded generation-lease table with lazily allocated 4 KiB blocks (128 B cache-line-isolated slots) and fixed-memory coalescing `DirtySet` reconciliation |
| `github.com/thesyncim/vibemem/intern` | None | Pointer-free arena-backed `KeyInterner` (decoded-content JSON key interning with `HashKeys` fast path), `ValueInterner` (with occurrence counts), and `SeenSet` |
| `github.com/thesyncim/vibemem/genmigrate` | None | Restartable online generation-migration primitives: dual-slot `SGMIGR00` `Manifest`/`ManifestStore` with fault injection, staging extent chain & allocator, normalized retirement lists, `ChainedSink`, `DirtySet` reconciliation, `extsort`-backed exact-index run builder/merger, streaming leaf emission, catalog staging, and install validation |

## Components (root package `vibemem`)

| Type | Purpose |
| --- | --- |
| `Allocator` | Sharded `jemalloc`-style allocator (32 cache-line-padded shards, 15 segregated classes 64 B..1 MiB, direct-`mmap` for > 1 MiB) |
| `Lease` | Value-type RAII handle returned by `Acquire` / `AcquireWithShard` (idempotent `Release()`, `0 B/op, 0 allocs/op`) |
| `Handle` | 64-bit generation-tagged handle (`gen \| class \| shard \| extent \| slot`; `0` always invalid) |
| [`Worker`](docs/api.md#worker) | One owner with bounded size classes. Choose on-demand mapping, upfront reservation or caller storage. Supports single and batched remote returns. |
| [`BatchSlab`](docs/api.md#batchslab) | Up to 64 equal-size buffers that start together and can finish in any order. |
| [`LocalSlab`](docs/api.md#localslab) | One worker per slab. On Unix both payload and slot metadata live in the mapping. No locks in allocation or free. |
| `Slab` | Fixed-slot off-heap slab (optional mutex for single-owner or concurrent use) |
| `TieredSlab` | Sorted size-classed `Slab` tiers with anonymous `mmap` spill and Go-heap fallback |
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

See [example_test.go](example_test.go), [memlife/example_test.go](memlife/example_test.go), [spill/example_test.go](spill/example_test.go), [scratchlease/example_test.go](scratchlease/example_test.go), [storemem/example_test.go](storemem/example_test.go), [arena/example_test.go](arena/example_test.go), [arenapool/example_test.go](arenapool/example_test.go), [pagecache/example_test.go](pagecache/example_test.go), and [extsort/example_test.go](extsort/example_test.go) for runnable `Example*` doc tests covering all nine packages.

## Build Tags

- **`-tags memguard`** (Unix): Wraps every allocation in `[PROT_NONE] [data pages + canary gap] [PROT_NONE]`. Right-aligned by default (1-byte overrun triggers `SIGSEGV`); `WithUnderflowGuard(true)` left-aligns (1-byte underrun triggers `SIGSEGV`). On `Free()`, verifies the gap canary, poisons user bytes with `0xDB`, calls `mprotect(dataPages, PROT_NONE)`, and retains the mapping in a bounded quarantine ring with allocation and free stack traces. Double-free panics with both stacks; `Close()` panics with creation stacks for every leaked allocation.
- **`-tags mempoison`** (auto-enabled under `-race` and `-tags memguard`): Overwrites freed slots with `0xDB` (`PoisonPattern`).
- **`GOEXPERIMENT=simd`** (Go 1.27 `simd/archsimd`): Enables NEON (`arm64`) and AVX2 (`amd64`, runtime-guarded) kernels for `PoisonFill` and 128-bit keyed canary fill/verify, with a bit-identical pure-Go `uint64` fallback.

## Benchmarks

Environment: Apple M4 Max, `darwin/arm64`, `go1.27.0`. Allocator and `make([]byte, n)` numbers are medians of 3 runs (`go test -bench=BenchmarkAllocator -benchmem -count=3`).

### 16-goroutine `RunParallel` vs `Slab` and `make([]byte, n)`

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

### Head-to-head `Parallel16` vs `libjemalloc 5.4.0`

Measured in an external CGO test harness (`GOEXPERIMENT=simd`, `-count=1`) linking Homebrew `libjemalloc 5.4.0-0-g7a34f18502e7b222724097cdcd499b437d189acc`. Differential test ran 25,000 paired ops (13,097 allocs / 13,097 frees) with 0 mismatches, 0 leaks, and 0 canary violations.

| Size | `vibemem` (pure Go) | `libjemalloc 5.4.0` (via CGO) |
| --- | ---: | ---: |
| 64 B | **12.63 ns/op** (0 B, 0 allocs) | 23.28 ns/op |
| 4 KiB | **10.35 ns/op** (0 B, 0 allocs) | 17.22 ns/op |
| 64 KiB | **6.415 ns/op** (0 B, 0 allocs) | 42.82 ns/op |
| 256 KiB | **6.670 ns/op** (0 B, 0 allocs) | 56.81 ns/op |

*`libjemalloc` calls from Go include CGO call-boundary overhead; `vibemem` avoids CGO and `unsafe` entirely.*

### NEON SIMD vs `uint64` Scalar (16 KiB page, `GOEXPERIMENT=simd`, median of 3 runs)

| Operation | NEON (`simd/archsimd`) | Pure-Go `uint64` scalar | Speedup |
| --- | ---: | ---: | ---: |
| `PoisonFill` (`0xDB`) | **284.6 ns/op (57.6 GB/s)** | 840.5 ns/op (19.5 GB/s) | **2.95×** |
| `VerifyCanary` (128-bit keyed) | **317.7 ns/op (51.6 GB/s)** | 852.5 ns/op (19.2 GB/s) | **2.68×** |

### `v0.4.0` Packages (`GOMAXPROCS=2`, median of 3 runs, Apple M4 Max `darwin/arm64`, `go1.27.0`)

| Benchmark | Time / op | Bytes / op | Allocs / op |
| --- | ---: | ---: | ---: |
| `arenapool.BenchmarkPoolAllocateRelease-2` (4 MiB warm pool round-trip) | **172.8 µs/op** | 0 B/op | 0 allocs/op |
| `pagecache.BenchmarkCacheHotReadParallel-2` (hinted seqlock hot hit + release) | **101.9 ns/op** | 0 B/op | 0 allocs/op |
| `extsort.BenchmarkRunBuilderAndMerge-2` (512 records, 4 KiB CRC32C pages) | **1.037 ms/op** | 307,224 B/op | 99 allocs/op |
| `pagecache.BenchmarkCacheV031Paths/reservation_bytes` (`-cpu=1`) | **4.160 ns/op** | 0 B/op | 0 allocs/op |
| `pagecache.BenchmarkCacheV031Paths/acquire_release_hit` (`-cpu=1`) | **80.36 ns/op** | 0 B/op | 0 allocs/op |

On an Apple M4 Max with Go 1.27.0, eight single-CPU samples of
`BenchmarkFirstGhost` and `BenchmarkDemandMiss` each measured **0 B/op and
0 allocs/op**. These benchmarks cover the first ghost insertion and repeated
4 KiB demand misses after metadata growth. Each cache reserves 3,200 bytes
inline for its initial queues and ghost directory. Construction, larger
working sets, and worker startup have separate allocation costs.

On the same machine, eight single-CPU samples of
`BenchmarkContendedPinAfterGC` measured **0 B/op and 0 allocs/op**
with eight outstanding page leases and two forced collections per
iteration. The test covers the first acquisition and release after
the collections. A cache owns 64 pin slots for its lifetime. Each
8-byte `FrameHint` can remember a preferred slot. Use a hint per reader
for hot keys. Sharing one hint or omitting it is safe but can increase
cache-line traffic under contention. See the [pin tests](docs/testing.md#fixed-budget-buffer-pool-pagecache)
for separate throughput measurements.

### GC Impact

On Unix each extent stores its slot table in the same anonymous mapping as its payload. The first descriptor per bin fits inside the allocator. Reusing established bins with `AllocWithShard` avoids Go heap allocation on the normal path. Allocator construction, directory growth, the large-allocation map, automatic shard selection after pool eviction, diagnostics and non-Unix fallback can allocate. Use [LocalSlab](docs/api.md#localslab) for fixed-capacity single-owner workers.

Measure the full lifecycle with `BenchmarkAllocatorFootprint` and steady-state reuse with `BenchmarkBufferRing`. The former includes construction and reports mapped bytes separately from Go B/op.

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
go test -tags memguard -v -count=1 ./...
go test -tags mempoison -count=1 ./...
GOEXPERIMENT=simd go test -race -count=1 ./...
go test -fuzz=FuzzAllocator -fuzztime=5s .
go test -fuzz=FuzzBlockAllocator -fuzztime=5s ./pagecache
go test -fuzz=FuzzOpenRunPage -fuzztime=5s ./extsort
```

## License

MIT
