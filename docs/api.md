# API Reference

Package import path: `github.com/thesyncim/vibemem`

## Constants

| Constant | Value | Description |
| --- | --- | --- |
| `NumSizeClasses` | `15` | Number of segregated size classes (`64 B` to `1 MiB`). |
| `MaxSizeClassBytes` | `1 << 20` (`1 MiB`) | Largest size served from extent bins; larger requests use direct `mmap`. |
| `NumShards` | `32` | Number of cache-line-padded allocator shards. |
| `PoisonEnabled` | `bool` | `true` under `-race`, `-tags mempoison`, or `-tags memguard`; `false` otherwise. |
| `PoisonPattern` | `byte(0xDB)` | Byte written across freed buffers when `PoisonEnabled` is true (or always under `memguard`). |

## Sentinel Errors

| Error | Meaning |
| --- | --- |
| `ErrClosed` | Operation attempted on a closed `Allocator` or `Slab`. |
| `ErrDoubleFree` | `Free` called with zero, invalid, stale, or already-freed handle. |
| `ErrInvalidSize` | Non-positive, overflowing, or out-of-range allocation size or slab configuration. |
| `ErrLeakDetected` | Returned by `Allocator.Close()` when unfreed allocations remain live. |
| `ErrCanaryCorrupt` | Returned by `Allocator.Free()` when redzone canary bytes were modified. |
| `ErrStaleHandle` | Exported sentinel for stale handle errors. |

## Build & Runtime Probes

- `func OutsideHeap() bool` — reports whether anonymous `mmap` outside the Go heap is used on the current OS (`true` on `unix`, `false` on fallback platforms).
- `func MemguardEnabled() bool` — reports whether `-tags memguard` hardware guard pages are active.
- `func SIMDEnabled() bool` — reports whether `simd/archsimd` acceleration is active on the current CPU and build.
- `func SizeClassIndex(size int) (int, bool)` — returns the size class index for `size` in `[1, MaxSizeClassBytes]`, or `(0, false)` otherwise.
- `func SizeClassBytes(c int) int` — returns the slot byte size for class `c`, or `0` if out of range.

## `Allocator`

```go
func New(opts ...Option) *Allocator
```

Safe for concurrent use across all methods. Callers must not retain or access slices returned by `Alloc`, `Acquire`, or `Bytes` after `Free`, `Release`, or `Close`.

### Options

| Option | Effect |
| --- | --- |
| `WithRedzoneCanary(enabled bool)` | Reserves `16` trailing canary bytes per allocation and verifies them on `Free` (non-`memguard` builds). |
| `WithStrictMode(enabled bool)` | Panics immediately on double-free, canary corruption, and `Close` leaks instead of only returning errors. |
| `WithUnderflowGuard(enabled bool)` | Under `-tags memguard`, left-aligns user buffers so byte `0` touches the leading `PROT_NONE` guard page. |
| `WithQuarantineLimit(maxEntries int, maxBytes int64)` | Under `-tags memguard`, overrides the default quarantine ring limits (`1,024` entries, `64 MiB`). Values `<= 0` keep defaults. |
| `WithMaxEmptyExtentsPerBin(n int)` | Empty extents kept warm per `(shard, class)` bin before immediate `madvise`+`munmap` reclamation (default `1`, negative clamped to `0`). |

### Methods

| Method | Behavior |
| --- | --- |
| `Alloc(size int) (Handle, []byte, error)` | Allocates `size` bytes (`size <= 0` returns `ErrInvalidSize`). Uses per-P sticky shard selection. Warm calls: `0 B/op, 0 allocs/op`. |
| `AllocWithShard(shard, size int) (Handle, []byte, error)` | Allocates from `shard & (NumShards - 1)`. |
| `Acquire(size int) (Lease, error)` | Value-type RAII wrapper over `Alloc`. `size == 0` returns an empty `Lease{}` and `nil`. |
| `AcquireWithShard(shard, size int) (Lease, error)` | Value-type RAII wrapper over `AllocWithShard`. `size == 0` returns an empty `Lease{}` and `nil`. |
| `Bytes(h Handle) ([]byte, bool)` | Returns the clipped `len == cap == reqSize` slice if `h` is live; otherwise increments `StaleHandles` and returns `(nil, false)`. |
| `Free(h Handle) error` | Releases `h`. Rejects invalid/stale/double-frees with `ErrDoubleFree` (panics in strict/`memguard` mode). Checks redzone canary when enabled. |
| `Purge() int` | Reclaims all empty mmap extents (or quarantined `memguard` mappings) and returns the count reclaimed. |
| `Stats() Stats` | Returns a point-in-time snapshot of allocator counters. |
| `AssertNoLeaks(t testingTB)` | Fails `t` if `LiveObjects`, `DoubleFrees`, or `CanaryViolations` is non-zero. |
| `Close() error` | Idempotent. Unmaps all backing OS memory. Returns wrapped `ErrLeakDetected` if allocations were live (panics in strict/`memguard` mode with creation stacks under `memguard`). |

### `Handle` and `Lease`

- `type Handle uint64` — generation-tagged handle; `0` is always invalid.
- `type Lease struct`
  - `Bytes() []byte` — clipped mutable slice, or `nil` after `Release()`.
  - `Handle() Handle` — underlying handle, or `0` after `Release()`.
  - `Valid() bool` — reports whether the lease currently owns a live allocation.
  - `(*Lease).Release()` — frees the underlying allocation idempotently on the same variable.

### `Stats`

| Field | Type | Description |
| --- | --- | --- |
| `LiveObjects` | `uint64` | Currently unfreed allocations (sharded + large). |
| `LiveBytes` | `uint64` | Sum of exact requested bytes across live allocations. |
| `MappedBytes` | `uint64` | Total currently mapped OS bytes (extents + large, or live + quarantined under `memguard`). |
| `ReclaimedBytes` | `uint64` | Cumulative bytes unmapped via extent decay, `Purge()`, or `Close()`. |
| `ReclaimedExtents` | `uint64` | Cumulative extents (or `memguard` mappings) reclaimed. |
| `Extents` | `uint64` | Currently mapped extent count (`0` under `memguard`). |
| `LargeAllocs` | `uint64` | Currently live direct-`mmap` allocations (or all live allocations under `memguard`). |
| `TotalAllocs` | `uint64` | Cumulative successful allocations. |
| `TotalFrees` | `uint64` | Cumulative successful frees. |
| `DoubleFrees` | `uint64` | Rejected zero, invalid, stale, or duplicate `Free` calls. |
| `StaleHandles` | `uint64` | Failed `Bytes(h)` lookups. |
| `CanaryViolations` | `uint64` | Redzone or alignment-gap canary mismatches detected on `Free`. |
| `QuarantinedCount` | `uint64` | Quarantined `PROT_NONE` mappings under `-tags memguard`. |
| `QuarantinedBytes` | `uint64` | Total bytes held in `memguard` quarantine. |

## `Slab`

Fixed-slot allocator over a single anonymous `mmap` block. `slotSize` is rounded up to 8-byte alignment. Safe for concurrent use only when `threadSafe == true`.

- `type SlabHandle uint64` — lower 32 bits slot index, upper 32 bits generation (`0` invalid).
- `func NewSlab(slotSize, capacity int, threadSafe bool) (*Slab, error)`
- `(*Slab).Alloc() (SlabHandle, []byte, bool)`
- `(*Slab).Bytes(h SlabHandle) ([]byte, bool)`
- `(*Slab).Free(h SlabHandle) error` — returns `ErrDoubleFree` on stale/double-free; poisons slot when `PoisonEnabled`.
- `(*Slab).LiveSlots() int`
- `(*Slab).DoubleFrees() uint64`
- `(*Slab).CapBytes() int`
- `(*Slab).SlotSize() int`
- `(*Slab).Capacity() int`
- `(*Slab).Close() error` — idempotent.

## `TieredSlab`

Sorted size-classed `Slab` tiers with anonymous `mmap` spill and Go-heap fallback. Safe for concurrent use when `threadSafe == true`.

- `type SlabTier struct { Size int; Capacity int }`
- `func NewTieredSlab(tiers []SlabTier, threadSafe bool) (*TieredSlab, error)` — sorts tiers ascending by `Size`.
- `(*TieredSlab).TierCount() int`
- `(*TieredSlab).TierStats(i int) (slotSize, capacity, live int, ok bool)`
- `(*TieredSlab).SpillStats() (count, bytes uint64)`
- `(*TieredSlab).Acquire(size int) SlabLease` — exact-fit tier -> larger tier -> `mmap` spill -> Go-heap fallback.
- `(*TieredSlab).AcquireTier(tier, size int) (SlabLease, bool)` — strict single-tier reservation with no overflow/spill/fallback.
- `(*TieredSlab).Close() error` — idempotent.
- `type SlabLease struct`
  - `Bytes() []byte`
  - `IsOffHeap() bool`
  - `IsSpill() bool`
  - `(*SlabLease).Release()` — idempotent.

## `ByteVec`

Pointer-free packed byte vector (`data []byte` + `offs []uint32`). Zero value is an empty Go-heap-backed vector. Not safe for concurrent use.

- `func NewByteVec(alloc *Allocator) ByteVec` — uses `alloc` when non-nil, Go heap otherwise.
- `(*ByteVec).Len() int` — number of items stored.
- `(*ByteVec).ByteLen() int` — total payload bytes stored.
- `(*ByteVec).At(i int) []byte` — clipped slice aliasing item `i`, or `nil` out of bounds. Invalidated by `Append`, `AppendString`, `Reserve`, `Reset`, or `Release`.
- `(*ByteVec).Append(b []byte)`
- `(*ByteVec).AppendString(s string)`
- `(*ByteVec).Reserve(count, bytes int)`
- `(*ByteVec).Reset()` — retains backing capacity/lease for zero-allocation reuse.
- `(*ByteVec).Release()` — idempotent; releases any backing `Allocator` lease.
