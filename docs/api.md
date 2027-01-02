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
| `WithMaxEmptyExtentsPerBin(n int)` | Empty extents kept warm per `(shard, class)` bin before immediate `munmap` reclamation (default `1`, negative clamped to `0`). |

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
| `Stats() Stats` | Samples counters across shards. Concurrent updates can span the scan. |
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
| `MappedBytes` | `uint64` | Total currently mapped OS bytes (extent payloads, slot tables, page rounding and large mappings, or live + quarantined under `memguard`). |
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

## `LocalSlab`

Use one zero-value `LocalSlab` per worker for fixed-size buffers. Call `Init(slotSize, capacity)` once. Never copy an initialized slab or share access across workers. `Alloc`, `Bytes`, `Free`, `LiveSlots`, `CapBytes` and `Close` follow the signatures below. Exhaustion returns false without spilling. Handles belong to their original slab. A slice expires on free or close.

```go
var pages vibemem.LocalSlab
if err := pages.Init(4096, 64); err != nil {
    return err
}
defer pages.Close()
h, page, ok := pages.Alloc()
if !ok {
    return errors.New("page pool exhausted")
}
page[0] = 1
return pages.Free(h)
```

Both slab types include eight bytes per slot for metadata in the mapping. `CapBytes` reports the whole mapping including page rounding. Non-Unix systems use a Go slice as backing storage.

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

---

# Package `memlife`

Package import path: `github.com/thesyncim/vibemem/memlife`

## Tags and Accounting

- `type Tag uint8` — subsystem identifiers: `TagStoreMem`, `TagStoreIOArena`, `TagScratchLease`, `TagSpill`, `TagVGraph`, `TagExprJIT`, `TagByteMap`, `TagQueryScratch`, `TagStorageSlab`, `TagTinScratch`, `NumTags`.
  - `(Tag).String() string`
- `type TagStats struct` — `Tag`, `LiveBytes`, `LiveAllocs`, `PeakBytes`, `TotalAllocs`, `TotalFrees`, `DoubleFrees`, `UseAfterClose`.
- `type Stats struct` — `Epoch`, `Tags [NumTags]TagStats`, and aggregate `Total*` fields.
- `type LeakRecord struct` — `ID`, `Tag`, `Size`, `Stack`.
- Atomic counters & snapshots:
  - `func LiveBytes(tag Tag) uint64`
  - `func LiveAllocs(tag Tag) uint64`
  - `func AddLive(tag Tag, size uint64)` / `func SubLive(tag Tag, size uint64)`
  - `func RecordAlloc(tag Tag, size uint64) uint64` / `func RecordFree(tag Tag, id, size uint64)`
  - `func TrackDebugAlloc(tag Tag, size uint64) uint64` / `func TrackDebugFree(tag Tag, id uint64) bool`
  - `func RecordDoubleFree(tag Tag)` / `func RecordUseAfterClose(tag Tag)`
  - `func TagSnapshot(tag Tag) TagStats` / `func Snapshot() Stats` / `func Reset()`
- Debug tracking & leak assertions:
  - `func DebugTrackingEnabled() bool`
  - `func EnableDebugTracking() func()` (refcounted)
  - `func Leaks(minEpoch uint64, tags ...Tag) []LeakRecord`
  - `func AssertNoLeaks(t testingTB, tags ...Tag)`
  - `func AssertDeltaZero(t testingTB, before Stats, tags ...Tag)`

## Sentinel Errors

`ErrClosed`, `ErrDoubleFree`, `ErrUseAfterClose`, `ErrPinned`, `ErrInvalidSize`, `ErrBackendClosed`.

## `Backend`, `Arena`, and `Region`

- `type Backend interface`: `Name() string`, `Alloc(size int, tag Tag) (*Region, error)`, `NewArena(tag Tag, capBytes int) (Arena, error)`, `Close() error`.
  - `type HeapBackend struct` — `NewHeapBackend() *HeapBackend`
  - `type MmapBackend struct` — `NewMmapBackend() Backend` (anonymous `mmap` on Unix, heap fallback on `!unix`)
  - `type VibeMemBackend struct` — `NewVibeMemBackend(opts ...vibemem.Option) Backend`, plus `Purge() int` and `Stats() vibemem.Stats`
- `type Arena interface`: `Tag() Tag`, `Cap() int`, `Used() int`, `Alloc(size int) (*Region, error)`, `Reset() error`, `Close() error`.
- `type Region struct` — `NewRegion(tag Tag, data []byte, release func([]byte) error) *Region`, `Tag()`, `Len()`, `Bytes() ([]byte, error)`, `Pin() error`, `Unpin() error`, `Close() error` (idempotent), `Release() error` (strict once-only).

## Tagged Pools and Data Structures

- `type Pool[T any] struct` — `NewPool[T any](init func() *T, reset func(*T) bool) Pool[T]`, `Get() *T`, `Put(v *T)`.
- `type BytePool struct` — `NewBytePool(defaultCap, maxCap int) BytePool`, `Get(minCap int) *[]byte`, `Put(bp *[]byte)`.
- Slice helpers: `ResetSlice[S ~[]E, E any](s S, maxCap int) S`, `ReuseCap[S ~[]E, E any](s S, maxCap int) S`, `ReuseBytes(b []byte, maxCap int) []byte`.
- `type OffHeapSlab struct` / `type SlabHandle uint64` — `NewOffHeapSlab(tag Tag, slotSize, capacity int, threadSafe bool) (*OffHeapSlab, error)`, `Alloc()`, `Bytes(h)`, `Free(h)`, `LiveSlots()`, `CapBytes()`, `SlotSize()`, `Capacity()`, `Close()`.
- `type TieredSlab struct` / `type SlabTier struct` / `type SlabLease struct` — `NewTieredSlab(tag Tag, tiers []SlabTier, threadSafe bool) (*TieredSlab, error)`, `Tag()`, `TierCount()`, `TierStats(i)`, `SpillStats()`, `PurgeSpill()`, `Acquire(size)`, `AcquireTier(tier, size)`, `Close()`. Oversized spills in `[DefaultMinSpillPoolBytes, DefaultMaxSpillPoolSingleBytes]` (1 MiB..256 MiB) are retained in a bounded inline idle pool (`DefaultMaxSpillIdleBytes` = 512 MiB, `DefaultMaxSpillIdleEntries` = 16) for `0 B/op, 0 allocs/op` warm reuse; `PurgeSpill()` and `Close()` unmap all idle entries.
  - `SlabLease` methods: `Bytes()`, `Valid()`, `IsOffHeap()`, `IsSpill()`, `Release()`.
- `type Scalar interface` — `~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 | ~int64 | ~uint64 | ~float32 | ~float64`.
- `type TypedLease[T Scalar] struct` — `AcquireTyped[T](slab *TieredSlab, count int) (TypedLease[T], []T)`, `LeaseAsTyped[T](lease SlabLease, count int) (TypedLease[T], []T)` (encapsulating `unsafe.Slice` in `memlife/typed_lease.go` with overflow and alignment checks). Methods: `Slice() []T`, `Len() int`, `Valid() bool`, `IsOffHeap() bool`, `IsSpill() bool`, `Release()`.
- `type LeaseGroup struct` — value-type owner with `InlineLeaseGroupCap` (8) inline `SlabLease` slots plus overflow slice. Methods: `Add(l SlabLease)`, `AcquireBytes(slab *TieredSlab, n int) (SlabLease, []byte)`, `Len() int`, `ReleaseAll()` (LIFO order, clears refs, reusable at `0 allocs/op`). Helper: `GroupAcquireTyped[T Scalar](g *LeaseGroup, slab *TieredSlab, count int) []T`.
- `type ByteVec struct` — `NewByteVec(tag Tag, backend Backend) ByteVec`, `Len()`, `ByteLen()`, `At(i)`, `Append(b)`, `AppendString(s)`, `Reserve(count, bytes)`, `Reset()`, `Release()`.

---

# Package `spill`

Package import path: `github.com/thesyncim/vibemem/spill`

## Constants, Errors, and Probes

- `const Supported` — `true` on `unix`, `false` otherwise.
- `const MaxRecordBytes = math.MaxUint32`.
- `var ErrUnsupported` — returned by `Create` when `Supported` is `false`.
- `func RetainedAddressBytes() uint64` — total virtual bytes parked in the retired-mapping zero-page address pool (`0` on `!unix`).

## `File`

- `func Create(dir string) (*File, error)` — opens an anonymous (`O_TMPFILE`) or immediately-unlinked scratch file in `dir` (`os.TempDir` if empty).
- `(*File).Create(dir string) error` — reopens a zero or closed `File`.
- `(*File).Err() error` — returns the error that poisoned the file, if any.
- `(*File).Size() uint64` — current file length in bytes.
- `(*File).Close() error` — retires every mapping, records `memlife.RecordFree(memlife.TagSpill, ...)`, and closes the descriptor.

## `Log`, `Array`, and `Index`

- `type Ref struct { Region uint32; Len uint32; Off uint64 }`
- `type Log struct` — `NewLog(f *File) *Log`, `Reset(f *File)`, `Flush() error`, `Bytes() uint64`, `Append(b []byte) (Ref, error)`, `Get(ref Ref) []byte`.
- `type Array struct` — `NewArray(f *File, width int) *Array`, `Reset(f *File, width int)`, `Flush() error`, `Len() uint64`, `Append(rec []byte) (uint64, error)`, `Get(i uint64) []byte`, `Set(i uint64, rec []byte) error`, `Truncate(n uint64)`.
- `type Index struct` — `NewIndex(f *File) *Index`, `Reset(f *File)`, `Len() uint64`, `Find(hash uint64, match func(ord uint64) bool) (uint64, bool)`, `Insert(hash, ord uint64) error`, `Delete(hash, ord uint64) error`.

## `Scratch`

- `type Scratch struct` — unmapped, unlinked scratch file (`OpenScratch(dir string) (Scratch, error)`, `Close() error`; on Unix also `Truncate(int64) error`, `ReadAt([]byte, int64) (int, error)`, `WriteAt([]byte, int64) (int, error)`).

---

# Package `scratchlease`

Package import path: `github.com/thesyncim/vibemem/scratchlease`

All types are safe for concurrent use; do not copy after first use.

- `type Pool[T any] struct` — up to 32 idle pointers in 128-byte-strided atomic slots.
  - `(*Pool[T]).Get() *T` — returns an idle buffer or `nil`.
  - `(*Pool[T]).Put(t *T) bool` — returns `false` for `nil` or full pool.
- `type Elastic[T any] struct` — LIFO stack of up to 64 idle pointers (8 inline + lazy 56 overflow).
  - `(*Elastic[T]).Get() *T` — returns an idle buffer or `nil`.
  - `(*Elastic[T]).Put(t *T) bool` — returns `false` for `nil` or full stack.
- `type WithFirst[T any] struct` — 1 inline buffer plus `Elastic[T]` spare.
  - `(*WithFirst[T]).Acquire() *T` — returns a zeroed buffer owned exclusively by the caller.
  - `(*WithFirst[T]).Release(b *T)` — zeroes `b` and returns it; nil or duplicate inline releases record a double-free under `memlife.TagScratchLease`.

---

# Package `storemem`

Package import path: `github.com/thesyncim/vibemem/storemem`

- `func MappedBytes() uint64` — live bytes mapped outside the Go heap (`memlife.TagStoreMem`); single atomic load.
- `func Allocate(size int) (*Block, error)` — allocates a zeroed fixed-size byte block (`mmap` on Unix, Go heap elsewhere).
- `type Block struct` — not safe for concurrent `Close` and use.
  - `(*Block).Bytes() []byte` — mutable view; invalid after `Close`.
  - `(*Block).Len() int`
  - `(*Block).OutsideHeap() bool`
  - `(*Block).Close() error` — idempotent; leaves state intact if unmap fails.

---

# Package `arena`

Package import path: `github.com/thesyncim/vibemem/arena`

- Constants: `DefaultByteSlabMinBytes = 4 << 10`, `DefaultByteSlabMaxBytes = 256 << 10`.
- `type ByteSlabArena struct` — zero-value ready, not safe for concurrent use.
  - `(*ByteSlabArena).EnableOffHeap(pool *memlife.TieredSlab, tier int)` — opts into leasing slabs matching `tier`'s slot size (`nil` disables).
  - `(*ByteSlabArena).Alloc(need int) []byte` — clipped `len == cap == need` slice from immutable slab.
  - `(*ByteSlabArena).AppendBytes(src []byte) []byte`
  - `(*ByteSlabArena).AppendString(s string) string` — zero extra heap allocation via `vibejson/x/byteview`.
  - `(*ByteSlabArena).Reset()` — retains warmed slabs and off-heap leases.
  - `(*ByteSlabArena).ScrubAndReset()` — zeros used bytes before resetting lengths.
  - `(*ByteSlabArena).ResetExact(need int)` — single-slab fast path for known upfront size.
  - `(*ByteSlabArena).Release()` — idempotent; releases leased off-heap slots and drops storage.
  - `(*ByteSlabArena).Len() int`, `Cap() int`, `SlabCount() int`, `LargeSlabCount() int`.
- `type GenPool[T any] struct` — zero-value ready, not safe for concurrent use.
  - `(*GenPool[T]).Retire(chunk []T)` — parks empty chunks in `free`, non-empty chunks in `retired`.
  - `(*GenPool[T]).Take(need, prevCap, minCap, maxCap int) []T` — newest-first reuse satisfying `ChunkCap`.
  - `(*GenPool[T]).Recycle(installedCap int)` — promotes chunks `>= installedCap`, clears and drops smaller chunks, trims to high-water `Peak()`.
  - `(*GenPool[T]).Drop()`
  - `(*GenPool[T]).Peak() int`, `FreeCount() int`, `RetiredCount() int`.
- `func ChunkCap(prev, need, minCap, maxCap int) int` — overflow-safe geometric growth clamped to `[minCap, maxCap]`, then at least `need`.

---

# Package `arenapool`

Package import path: `github.com/thesyncim/vibemem/arenapool`

Isolates `unsafe` strictly to `arenapool/pool_unix.go` (`mincore` resident-page scanning and pointer identity tracking); non-Unix fallback is zero-`unsafe`.

- Constants: `DefaultMinPooledSize = 3 << 20`, `DefaultMaxPooledSingleSize = 128 << 20`, `DefaultMaxPooledBytes = 256 << 20`, `DefaultMaxPooledEntries = 8`.
- `type Options struct` — `MinPooledSize`, `MaxPooledSingleSize`, `MaxPooledBytes`, `MaxPooledEntries`, `Tag` (defaults to `memlife.TagStoreIOArena`).
- `type PoolStats struct` — `Count`, `IdleBytes`, `Hits`, `Misses`.
- `var Default *Pool` — process-wide pool backing package-level helpers (`MappedBytes`, `Allocate`, `Release`, `ReleaseDirectUnmap`, `Reclaim`, `Drain`, `Stats`).
- `type Pool struct` — safe for concurrent use.
  - `func NewPool(opts Options) *Pool`
  - `(*Pool).Allocate(size int) ([]byte, error)` — reuses exact-size pre-faulted anonymous `mmap` arenas in range.
  - `(*Pool).Release(arena []byte) error` — scrubs only resident pages via `mincore` and returns to bounded FIFO idle pool; detects double releases via `memlife.RecordDoubleFree`.
  - `(*Pool).ReleaseDirectUnmap(arena []byte) error` — immediate unmap without scrubbing or pooling.
  - `(*Pool).Drain() error` — unmaps all idle arenas, retaining failed unmaps for retry.
  - `(*Pool).Stats() PoolStats`

---

# Package `pagecache`

Package import path: `github.com/thesyncim/vibemem/pagecache`

Zero CGO, zero `"unsafe"`. Backed by `arenapool`, `memlife.NewPool`, and a bounded portable prefetch queue.

- Errors: `ErrClosed`, `ErrPinned`, `ErrInvalidRef`, `ErrLeaseClosed`, `ErrCanonicalBusy`, `ErrCanonicalChanged`.
- Constant: `UnfencedDirtyGeneration = ^uint64(0)`.
- `type Key struct` — `Offset`, `LogicalID`, `Generation`, `Length`, `Kind`.
- `type FrameHint struct` — atomic frame-index hint (`Store`, `Load`, `Reset`).
- `type ReadBackend uint32` — `BackendPortable`, `BackendNative`.
- `type AsyncCompletion struct` — `UserData`, `Bytes`, `Err`.
- `type AsyncReader interface` — `Open(arena []byte, queueDepth int) error`, `PrepareRead(arenaOffset, length int, fileOffset int64, userData uint64) error`, `SubmitAndWait(count uint32) error`, `PopBatch(max uint32) ([]AsyncCompletion, error)`, `Close() error`.
- `type Options struct` — `PageSize`, `MaxPageSize`, `ResidentBytes`, `DataStart`, `PrefetchQueue`, `ReadConcurrency`, `ReadQueueDepth`, `AsyncReader`, `RequireAsyncReader`, `SingleQuantumKind`, `ValidateKey`, `ValidateLoaded`, `Validate`, `PayloadOffset`, `TrailerSize`, `ArenaPool`.
- `type Stats struct` — capacity, residency, pin, hit/miss/coalesce, prefetch, `AsyncReadBatches`, `LargestReadBatch`, eviction, cross-class, and S3-FIFO counters.
- `type DirtyPlacement struct` — `FreeZones`, `UnfencedExtents`, `UnfencedValuePages`.
- `func Prefetch[T any](c *Cache, refs []T, key func(T) Key) (int, error)` validates the complete input before queueing any keys. The queue retains only copied keys. Conversion can run twice per reference.
- `func MarkUnreachable[T any](c *Cache, refs []T, key func(T) Key)` retires exact page versions. Pinned pages remain readable until the final lease release.
- Both functions borrow immutable references for the call. Supply a pure key conversion that never blocks, reenters the cache or changes the input. Conversion may execute under the cache lock.
- `type Cache struct` — safe for concurrent use.
  - `func New(reader io.ReaderAt, opts Options) (*Cache, error)`
  - `(*Cache).Acquire(key Key) (Lease, error)` / `AcquireHinted(key Key, hint *FrameHint) (Lease, error)` / `ReadInto(key Key, dst []byte) (int, error)`
  - `(*Cache).Prefetch(keys []Key) (int, error)` — physically ordered, non-overlapping keys.
  - `(*Cache).ReadBackend() ReadBackend` / `ReservationBytes(length uint32) uint64` / `Invalidate(key Key) bool`
  - `(*Cache).ReserveDirty(key Key, dirtyGeneration uint64) (int, []byte, error)` / `SealDirty` / `ReleaseDirty` / `AdmitDirty` / `AdmitBufferedDirty` / `AdmitDirtyTrusted` / `ReleaseWritePin`
  - `(*Cache).MarkDurable(generation uint64)` / `MarkUnreachable(keys []Key)` / `DiscardDirty(generation uint64) error`
  - `(*Cache).DirtyPlacement() DirtyPlacement` / `DirtyWindow() (dirty, capacity uint64)` / `DirtyReservedBytes() uint64` / `DirtyCapacityAvailable() uint64` / `DirtyReservationRefusal(length uint32, generation uint64) error`
  - `(*Cache).ReplaceLeasedDirty(lease *Lease, key Key, valueOffset uint32, before, after []byte, dirtyGeneration uint64) (uint64, error)` / `ReplaceLeasedCanonicalDirty(lease *Lease, from, to Key, valueOffset uint32, before, after []byte, dirtyGeneration uint64) (uint64, error)` / `NeedsReseal(key Key) bool` / `ClearNeedsReseal(key Key) bool`
  - `(*Cache).ReplaceCanonicalDirty(key Key, before, after []byte, dirtyGeneration uint64) error` / `RestoreCanonicalDirty`
  - `(*Cache).ReclaimClean(targetBytes int64) int64` / `ActiveBudgetBytes() int64` / `SetActiveBudgetGrower` / `ShrinkActiveBudget` / `GrowActiveBudget`
  - `(*Cache).Stats() Stats` / `Close() error` / `CloseDiscard() error`
- `type Lease struct` — single-owner handle (`Key`, `FrameIndex`, `Epoch`, `Payload`, `Page`, `Sidecar`, `SetSidecar`, `Release`, `Close`).

For repeated reads, keep a `FrameHint` per reader. Sharing one hint
across readers is safe. `Reset` clears the cached index and preferred
slot without affecting any existing lease.

A page lease keeps its frame pinned until `Release` or `Close`. Transfer
the lease to another goroutine only after the current owner stops using
it. Release exactly once and keep no page or payload slices afterward.
A failed acquisition leaves no pin. `Cache.Close` returns `ErrPinned`
while leases remain. Release them and retry close.

---

# Package `extsort`

Package import path: `github.com/thesyncim/vibemem/extsort`

Zero CGO, zero `"unsafe"`, standard library only.

- Constants: `DefaultFormatVersion = 1`, `DefaultMaxKeyBytes = 512`, `MaxFanIn = 64`.
- Errors: `ErrInvalidWrite`, `ErrCorruptRun`.
- Types: `PageRef`, `PageHeader`, `Record`, `PageCodec`, `Page`, `Sink`, `Region`, `RunReader`, `RunPageView`, `RunIterator`, `RunBuilder`, `RunSet`.
- Functions & Methods:
  - `func DefaultCodec() PageCodec` — CRC32C-authenticated 40-byte header + 4-byte trailer storing the full 16-byte `StoreID`.
  - `func CompareRecord(a, b Record) int`
  - `func EncodeRunPage(...) ([]byte, error)` / `OpenRunPage(...) (RunPageView, error)`
  - `func NewRunBuilder(...) (*RunBuilder, error)` / `NewStreamingRunBuilder(...) (*RunBuilder, error)` (`Add`, `Finish`, `FinishReuse`)
  - `func NewRunSet(...) (*RunSet, error)` (`Add`, `Finish`, `FinishReuse`)
  - `func MergePair(...) (Region, error)` / `MergeRuns(...) (Region, error)`
  - `func ForEachMerged(...) error` — ordered streaming consumer verifying contiguity, ordinals, and strict ascending order.


### Repeated streaming merges

Flush the streaming builder with `builder.Finish()` before calling `set.FinishReuse()`. The latter empties the ladder on success and retains one merge workspace. Reuse the same builder, set and staging pool for the next batch once consumers have finished with the previous output. Call `set.Finish()` on the empty ladder to drop scratch. A rejected merge preserves the ladder for retry. The sink owns any pages already staged and must handle abandoned output.

## Worker

Use a zero-value Worker per event loop when you can bound the number of live
buffers by size class. For one fixed size and local frees, LocalSlab has less
work per operation. For concurrent allocation from the same pool use Allocator.
See [ExampleWorker](../worker_example_test.go) for a complete lifecycle.

Set `WorkerConfig.Slots` at each `SizeClassIndex` you need, up to 1,048,576
per class. The hard limits are the same in all three modes.

| Method | When to use it | Mapping behavior |
| --- | --- | --- |
| `Init` | High limits across several sizes with variable demand | On 64-bit Unix with multiple classes and more than 1 MiB of configured payload, maps metadata up front and payload blocks on first use. Otherwise behaves like `InitFixed`. |
| `InitFixed` | Requests cannot tolerate new mappings | Reserves the full payload and metadata at startup, as in the original Worker. Each Unix mapping is page-rounded. Other targets use heap slices. |
| `InitRegion` | Existing memory budget or lease | Borrows exclusive storage of at least the sum returned by `Layout`. Only metadata is cleared. Keep the lease through `Close`. |

On-demand mapping can fail on first use or after trimming. The slot stays
available for retry. This path can enter the OS and incur Go runtime bookkeeping.
If every slot is used, cache spacing and page rounding can cost more address
space than the fixed layout. Use `Stats` for current mapped bytes. These exclude
the Worker and queue objects. Buffer contents can include previous data.

1. Keep the Worker on one goroutine. Never copy an initialized Worker or queue.
   Alloc returns ErrWorkerFull when its class is full. Drain, apply backpressure
   or free local buffers before retrying. Stats counts pending returns as live.
2. For remote consumers, assign unique IDs across communicating workers and
   supply a fresh ReturnQueue per owner. Transfer the view and handle together
   with synchronization. Finish all view access before calling `SubmitOne(h)`
   or `Submit(handles)`. Each submission transfers 1–32 live handles belonging
   to that owner. On error the sender retains all handles. On ErrReturnsFull
   arrange for the owner to Drain before retrying. Up to eight submissions
   can be outstanding. Only these two queue methods are concurrent.
3. Drain processes ready batches in unspecified order. It checks generations
   and continues past errors. Never resubmit a successful batch. Stop producers,
   drain and free all live slots before Close. Never reuse views after return
   or handles across worker lifetimes. The 32-bit generation wraps and skips zero.
   Handles are for trusted callers.

Adaptive doubles per-slot storage from 8 to 16 bytes. Pass stable stream IDs
to AllocFor and call AdvanceEpoch at meaningful application boundaries.
Trim unmaps empty on-demand blocks and advises whole idle pages in retained
Unix mappings. It returns the sum of unmapped and advised bytes. Advice may
repeat. Compare Stats before and after Trim to measure address space returned.
Measure RSS separately. Trim leaves borrowed and heap storage alone. Schedule
it outside latency-sensitive loops. Worker honors poison on free and provides
no guard pages or redzones.

### Reusing a completed job

If a consumer already sends the job back over a synchronized channel, its
completion can transfer ownership of the buffer back to the Worker. Once
the owner has received the completed job and all previous accesses have
ended, it can call `next, buf, err := w.Reissue(job.Handle)` to start another
lifetime in the same slot. The request size and stream stay fixed. On success
the old handle and views expire, the generation advances, and Stats records
one free and one allocation. Free the last handle before closing the Worker.

Choose exactly one transfer mechanism per lifetime. A handle sent through
ReturnQueue must be drained and cannot also be reissued on a completion
message. A stale completion returns ErrStaleHandle without ending a newer
lifetime. No generation check can stop a consumer from writing through a
slice it kept after transferring ownership.

`LocalSlab.Reissue(h)` provides the equivalent operation for a fixed-size
pool. It returns `(next SlabHandle, buf []byte, ok bool)`. A stale handle
returns false. Both reissue methods start new generations at the original
address and apply the configured free poison. Neither clears old data in a
normal build. Clip the returned slice before handing out a shorter view.

## BatchSlab

Use one zero-value slab per owner when a scratch batch always begins together
but completes in arbitrary order. `Init(size, count)` reserves a single
mapping on Unix for 1–64 buffers of exactly `size` bytes. Page-sized slots
are staggered by 128 bytes. Count the full `CapBytes()` against the budget
even between batches. Non-Unix systems use a heap slice.

Call `id, err := slab.Begin()` once per group. Obtain each view with
`slab.Bytes(id, index)`. After the consumer has finished all access and
transferred ownership back, the owner calls `slab.Release(id, index)`.
Only the owner may invoke slab methods. An index is reusable in the next
batch after all slots have been released. `Begin` returns ErrBatchBusy while
any are live, and Close refuses leaks. A BatchID is local to one slab and
wraps after 2^64−1 batches. Views may contain data from a previous batch.
Use Worker if requests arrive independently or sizes vary across buffers.
