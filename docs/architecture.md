# Architecture

`vibemem` provides off-heap memory allocation, lifecycle tracking (`memlife`), `mmap`-backed scratch spilling (`spill`), bounded scratch buffer leasing (`scratchlease`), anonymous metadata blocks (`storemem`), and immutable slab/generational arenas (`arena`) in pure Go with zero CGO. The `vibemem`, `memlife`, `scratchlease`, `storemem`, and `arena` packages have zero `unsafe` imports; `spill` isolates `unsafe` to two Unix `mmap` files (`spill/mmap_unix.go` and `spill/trim_darwin.go`). Dependencies are `golang.org/x/sys`, `github.com/thesyncim/vibekit/bufpoison` (used by `memlife`), and `github.com/thesyncim/vibejson/x/byteview` (used by `arena` and `spill` on Unix). On Unix platforms, backing memory comes from anonymous `mmap` mappings outside the Go garbage-collected heap. On non-Unix platforms (`!unix`), allocation falls back to Go byte slices while preserving identical API semantics.

## Sharded Magazines

`Allocator` partitions small and medium allocations across `NumShards = 32` independent shards (`allocShard`):

- Each shard has 15 independently locked bins. On 64-bit targets a bin fits its first extent descriptor in a 128-byte structure. Each additional directory allocation grows geometrically.
- Each shard counts live bytes, allocations and frees. `Stats()` reads frees before allocations and derives the number of live objects from the difference. A concurrent snapshot can span several updates. Quiescent counters are exact.
- Callers on pinned event loops or reactors use `AllocWithShard(shard, size)` / `AcquireWithShard(shard, size)` directly.
- General callers (`Alloc` / `Acquire`) select a shard via a `sync.Pool` storing pointers to pre-allocated `shardToken` entries inside `Allocator`. Because `sync.Pool` maintains per-P private slots, steady-state shard selection performs zero heap allocations and avoids global atomic contention.

## Size Classes and Extent Geometry

Requests in `[1, MaxSizeClassBytes]` (`1..1,048,576` B) map to one of 15 power-of-two size classes in O(1) via `bits.Len(uint(size - 1))`. Requests exceeding `MaxSizeClassBytes` bypass extent bins and use direct anonymous `mmap` mappings tracked in `largeTable`.

| Class | Slot Size | Payload per extent | Slots / Extent |
| ---: | ---: | ---: | ---: |
| 0 | 64 B | 256 KiB | 4,096 |
| 1 | 128 B | 256 KiB | 2,048 |
| 2 | 256 B | 256 KiB | 1,024 |
| 3 | 512 B | 256 KiB | 512 |
| 4 | 1 KiB | 256 KiB | 256 |
| 5 | 2 KiB | 256 KiB | 128 |
| 6 | 4 KiB | 256 KiB | 64 |
| 7 | 8 KiB | 256 KiB | 32 |
| 8 | 16 KiB | 512 KiB | 32 |
| 9 | 32 KiB | 512 KiB | 16 |
| 10 | 64 KiB | 1 MiB | 16 |
| 11 | 128 KiB | 1 MiB | 8 |
| 12 | 256 KiB | 1 MiB | 4 |
| 13 | 512 KiB | 2 MiB | 4 |
| 14 | 1 MiB | 2 MiB | 2 |

The table shows usable payload. For a class with N slots the allocator requests one mapping of payload bytes plus 8 × N bytes, rounded up to the OS page size. On a 16 KiB page system the 64-byte class maps 288 KiB and the 4 KiB class maps 272 KiB. `MappedBytes` includes the tail and page rounding. Physical residency depends on which pages have been touched.

The tail stores one little-endian word per slot. The upper half holds its 25-bit generation. The lower half holds either the exact request size or a next-free index with bit 31 set. A zero word means the slot has never been used. First use walks untouched slots in order. Freed slots link back to the next available index. An allocation returns a slice whose capacity ends at the request boundary.

The Go directory holds mapping references, counts and generation history. Three 16-bit fields per directory entry provide storage for the bin’s partial, empty and unmapped index stacks. Stack positions are independent of descriptor identity. Removal from the partial stack moves the last entry into the gap and repairs its back-reference under the bin lock.

When several extents have room, allocation samples the two ends of the partial list and uses the fuller one. This can let short-lived extents drain without moving live buffers. It cannot compact existing handles or eliminate size-class rounding.

## Extent Decay and RSS Reclamation

Unmapping releases the slot table with the payload. The directory preserves the generation high-water mark for remapping and reuses its storage until close. Generations wrap after 25 bits. Handles must remain scoped to their allocator and lifetime.

When the last live slot in an extent is freed (`ext.live == 0`):

- If the bin holds fewer than `maxEmptyExtBin` (default `1`) empty extents, the extent stays warm for zero-syscall reuse.
- Otherwise the allocator unmaps the entire extent. A failed unmap leaves the slot links intact for reuse or a later purge.

Calling `Purge()` reclaims all remaining warm empty extents across all shards and classes. In `-tags memguard` mode, `Purge()` unmaps quarantined `PROT_NONE` mappings while preserving lightweight stack tombstones for double-free diagnostics. `Close()` unmaps all extents and large mappings unconditionally.

## Handle Encoding and Value-Type Lease

`Handle` is a 64-bit unsigned integer (safe on 32-bit targets). Because `gen` is always non-zero, `Handle(0)` is unconditionally invalid.

Normal sharded extent handle (`class` in `0..14`):

```text
bits  0..15 (16 bits): slot   (0..65,535)
bits 16..29 (14 bits): extent (0..16,383)
bits 30..34 ( 5 bits): shard  (0..31)
bits 35..38 ( 4 bits): class  (0..14)
bits 39..63 (25 bits): gen    (1..33,554,431; never 0)
```

Large direct-`mmap` / `memguard` handle (`class == 15`):

```text
bits  0..34 (35 bits): id     (monotonic allocation ID)
bits 35..38 ( 4 bits): class  (15)
bits 39..63 (25 bits): gen    (1..33,554,431; never 0)
```

`Free(h)` validates the generation and live request size in the slot word under the bin lock, rejecting zero, stale, out-of-range, and already-freed handles with `ErrDoubleFree` (or panicking under `WithStrictMode(true)` / `-tags memguard`).

`Lease` is a value struct `{alloc *Allocator, handle Handle, buf []byte}`. Returning it by value keeps warm `Acquire`/`Release` at `0 B/op, 0 allocs/op`. Calling `Release()` twice on the same `Lease` variable is idempotent; releasing a copied alias hits strict double-free detection.

## SIMD Poisoning and Redzone Canary Kernels

Both buffer poisoning (`PoisonPattern = 0xDB`) and 128-bit keyed canary fill/verification dispatch to architecture-specific kernels built on Go 1.27 `simd/archsimd` when compiled with `GOEXPERIMENT=simd`:

- `simd_arm64.go` (`go1.27 && !go1.28 && goexperiment.simd && arm64`): NEON 128-bit (`Uint8x16`), 64 B unrolled store loops and branchless `Xor`/`Or` canary verification accumulator.
- `simd_amd64.go` (`go1.27 && !go1.28 && goexperiment.simd && amd64`): AVX2 256-bit (`Uint8x32`), 128 B unrolled loops with `NotEqual(zero).ToBits()`, runtime-guarded by `archsimd.X86.AVX2()`.
- `simd_generic.go`: pure-Go `uint64` word-at-a-time fallback producing bit-identical output across all platforms and build modes.

When `WithRedzoneCanary(true)` is enabled (non-`memguard` mode), each allocation reserves `16` trailing bytes immediately after `size`, initialized with a deterministic handle-bound 128-bit pattern (`makeCanaryBlock(h)`), and verified on `Free()`.

## Hardware Guard-Page Sanitizer (`-tags memguard`)

On Unix builds with `-tags memguard` (`memguard_unix.go`), `Allocator` routes every allocation through `memguardState` using pure `unix.Mmap` and `unix.Mprotect`:

```text
+-----------------------+-----------------------------------+------------------------+
| Leading Guard Page    | Data Pages (RW while live)        | Trailing Guard Page    |
| PROT_NONE (1 OS page) | [canary gap | user] or [user|gap] | PROT_NONE (1 OS page)  |
+-----------------------+-----------------------------------+------------------------+
```

- The entire mapping is created with `PROT_NONE` first; only `dataPages` is upgraded to `PROT_READ|PROT_WRITE`.
- Default right-aligned placement puts the last byte of the user slice directly against the trailing `PROT_NONE` guard page (1-byte overrun triggers hardware `SIGSEGV`).
- `WithUnderflowGuard(true)` switches to left-aligned placement, putting byte `0` directly against the leading `PROT_NONE` guard page (1-byte underrun triggers hardware `SIGSEGV`).
- The alignment gap inside `dataPages` is filled with `makeCanaryBlock(h)` and verified on `Free()`.
- On `Free()`:
  1. Verifies the alignment-gap canary (panics with offset, expected/actual bytes, and allocation stack on mismatch).
  2. Overwrites the user slice with `0xDB` (`fillByteImpl`).
  3. Immediately calls `unix.Mprotect(dataPages, unix.PROT_NONE)`. Any dangling `[]byte` read or write faults with hardware `SIGSEGV`.
  4. Records `freePCs` via `runtime.Callers` and appends the mapping to a bounded FIFO quarantine ring (default `1,024` entries / `64 MiB`).
  5. Evicted mappings are unmapped; stack tombstones remain in a bounded ring (`4,096` entries) so subsequent double-frees still panic with both allocation and first-free stack traces.
- `Close()` checks all remaining live entries, formats each leaked handle, size, and full creation stack trace, unmaps all mappings, and panics if any leak was found.

## Auxiliary Components (root package `vibemem`)

- `LocalSlab` stores a generation and free-list link in eight bytes per slot after the payload. A live word matches the full handle because its low half links to its own index. A free word points elsewhere or to the end marker. A high-water mark excludes untouched slots and resets on close. This keeps slot metadata outside the Go heap on Unix. The owning worker must serialize use, including teardown.
- `Slab`: fixed-slot allocator over a single anonymous `mmap` block with 8-byte aligned slots, 64-bit generation-tagged `SlabHandle`, optional mutex (`threadSafe`), and poison-on-free.
- `TieredSlab`: sorted array of `Slab` tiers returning value-type `SlabLease`. Allocation falls through exact-fit tier -> larger tier -> anonymous `mmap` spill -> Go-heap fallback. `AcquireTier` strictly restricts allocation to a single tier.
- `ByteVec`: pointer-free packed byte vector (`data []byte` + `offs []uint32`, `len(items)+1` boundaries). Backed by `*Allocator` via `Lease` when non-nil, or Go heap when nil.

## Lifecycle Control Plane (`memlife`)

Package `github.com/thesyncim/vibemem/memlife` provides a pluggable allocator interface and tag-based accounting layer designed so callers can swap heap, anonymous `mmap`, or `vibemem.Allocator` storage without losing ownership or leak diagnostics.

- **Cache-line-padded tag counters**: `tagCounters` tracks `liveBytes`, `liveAllocs`, `peakBytes`, `totalAllocs`, `totalFrees`, `doubleFrees`, and `useAfterClose` per `Tag` (`TagStoreMem`..`TagTinScratch`), padded to 128 bytes to avoid false sharing across Apple Silicon and x86 prefetcher pairs.
- **Zero-alloc production fast path**: `RecordAlloc` / `RecordFree` execute atomics only and return `0` when debug tracking is disabled. Enabling debug tracking (`EnableDebugTracking()`, refcounted) records up to 16 `runtime.Callers` PCs per live allocation so `Leaks`, `AssertNoLeaks`, and `AssertDeltaZero` print full creation stacks.
- **Strict `Region` & `Arena` ownership**: `Region` enforces pin-counted borrowing (`Pin`/`Unpin`), idempotent `Close()`, strict once-only `Release()` (recording `ErrDoubleFree`), and `ErrUseAfterClose` checks. If a release callback fails, the region stays open and charged so `LiveBytes` matches still-mapped OS memory.
- **Backends**:
  - `HeapBackend` — Go byte slices; serves as fallback and executable contract reference.
  - `MmapBackend` — anonymous page-rounded `syscall.Mmap` mappings on Unix (heap fallback on `!unix`).
  - `VibeMemBackend` — delegates `Alloc` and `NewArena` to a sharded `*vibemem.Allocator`, exposing `Purge()` and `Stats()`. Closing the backend purges empty extents immediately. Outstanding regions and arenas remain usable. Their final release triggers another purge to reclaim newly empty extents and guard quarantine entries.
- **Tagged pools and structures**: `Pool[T]` (bounded generic `sync.Pool` wrapper with `reset` drop hook), `BytePool` (zero-boxing `*[]byte` pool using `vibekit/bufpoison` on return), `OffHeapSlab`, `TieredSlab` (with bounded inline FIFO idle pool for 1..256 MiB analytical mmap spills, capped at 512 MiB / 16 entries), `TypedLease[T]` (sole file importing `unsafe` in `memlife/typed_lease.go` to project aligned `SlabLease` buffers as `[]T`), `LeaseGroup` (8 inline `SlabLease` slots + overflow slice with LIFO `ReleaseAll()`), and `ByteVec` (all charged to `memlife.Tag`).

## Disk-Backed Scratch Spilling (`spill`)

Package `github.com/thesyncim/vibemem/spill` keeps working sets in unlinked scratch files so size is bounded by disk rather than the Go heap.

- **Anonymous/unlinked scratch files**: On Linux, `openAnonymous` tries `O_TMPFILE | O_RDWR | O_EXCL | O_CLOEXEC | O_LARGEFILE` first so no directory entry ever exists; other Unix platforms create and immediately unlink the file. Non-Unix platforms report `Supported == false` and return `ErrUnsupported` from `Create` (while `OpenScratch` falls back to `os.CreateTemp` + `os.Remove`).
- **Write with `pwrite`, read via read-only `MAP_SHARED`**: Writes go through `unix.Pwrite` (never through the mapping) so a full disk surfaces as a clean write error instead of `SIGBUS`. Any I/O error poisons `File` via an atomic error pointer so that call and all subsequent calls return the same error.
- **64 KiB aligned regions & coalesced writes**: Every region offset and length is aligned to `align = 64 KiB`. `Log` and `Array` coalesce small appends into a pooled `256 KiB` write buffer from `memlife.NewBytePool(256<<10, 1<<20)` and flush on full buffer, region rollover, explicit `Flush()`, or before reads (`Get`/`Set`).
- **Retired-address zero-page pool (`spill/mmap_unix.go`)**: Retired mappings are replaced in place (`MAP_PRIVATE | MAP_ANON | MAP_FIXED | PROT_READ`) with anonymous zero pages and parked in a length-keyed pool (`RetainedAddressBytes()`). Stale slices read zeros rather than faulting, and future mappings of the same length reuse the virtual address range.
- **Resident-set trimming**: After `trimBytes = 32 MiB` of accounted reads, `touch` trims live regions:
  - Non-Darwin Unix (`spill/trim_unix.go`): `madvise(MADV_DONTNEED)` drops page-table entries while keeping bytes in the page cache.
  - Darwin (`spill/trim_darwin.go`): remaps the same file range over itself (`MAP_SHARED | MAP_FIXED`), avoiding Darwin's `MADV_DONTNEED` no-op on shared mappings and avoiding `MS_INVALIDATE` eviction/writeback.
- **Accounting**: Every live region is registered with `memlife.RecordAlloc(memlife.TagSpill, ...)` and released with `memlife.RecordFree` on `unmap` / `Close`.
- **Structures**:
  - `Log` — append-only variable-length bytes (`Ref`), regions double from `1 MiB` up to `1 GiB`.
  - `Array` — fixed-width records (`1..64 KiB`) supporting `Append`, `Get`, `Set`, and `Truncate`; regions double from `4,096` records up to `1 GiB`.
  - `Index` — open-addressing hash table (`hash uint64` -> `ord uint64`, 16 B slots) grown in-place across fresh zeroed regions without staging on the Go heap.
  - `Scratch` — unmapped, unlinked file supporting `ReadAt`, `WriteAt`, `Truncate`, and `Close` (Darwin truncates to 0 on final close if written to discard dirty pages).

## Bounded Scratch Leasing (`scratchlease`)

Package `github.com/thesyncim/vibemem/scratchlease` provides zero-`unsafe`, bounded idle pools where a checked-out buffer always belongs to a single caller:

- **`Pool[T]`**: 32 lock-free `atomic.Pointer[T]` slots spaced at 128-byte stride (`[120]byte` padding) to avoid false sharing on Apple Silicon and x86 prefetcher pairs.
- **`Elastic[T]`**: mutex-protected LIFO stack caching up to 64 idle buffers — 8 inline slots plus a lazily allocated `[56]*T` overflow block on the ninth idle return.
- **`WithFirst[T]`**: pairs one inline `T` buffer (acquired via CAS) with an `Elastic[T]` spare stack. `Release` zeroes the buffer and records nil or duplicate inline releases under `memlife.TagScratchLease`.

## Anonymous Metadata Blocks (`storemem`)

Package `github.com/thesyncim/vibemem/storemem` owns fixed-size, pointer-free byte blocks (`Block`):

- On Unix (`darwin`, `dragonfly`, `freebsd`, `linux`, `netbsd`, `openbsd`), `Allocate` maps anonymous memory via `syscall.Mmap` and updates `memlife.TagStoreMem` only after `Mmap`/`Munmap` succeeds so `MappedBytes()` stays exact on every error path.
- On other platforms, `Allocate` falls back to a Go `[]byte` slice with identical `Block` semantics and `OutsideHeap() == false`.
- When `memlife.DebugTrackingEnabled()` is true, off-heap blocks record creation and free stacks under `memlife.TagStoreMem`.

## Immutable Slab Arenas and Generational Pools (`arena`)

Package `github.com/thesyncim/vibemem/arena` provides two zero-`unsafe`, single-owner reusable allocators:

- **`ByteSlabArena`**: geometric bump allocator (`4 KiB` to `256 KiB` standard slabs, dedicated exact-sized slabs above `256 KiB`) where previously filled slabs never move or reallocate, preventing earlier subslices from pinning abandoned arrays. Callers with deterministic `Release()` can call `EnableOffHeap(pool, tier)` to lease max-sized slabs from a `memlife.TieredSlab` tier with clean Go-heap fallback.
- **`GenPool[T]`**: recycles superseded slice generations across fill/reset cycles using separate `free` and `retired` lists bounded by the high-water `peak` count. Chunks smaller than `installedCap` are cleared and dropped during `Recycle` so GC can reclaim early growth rungs; `ChunkCap` computes overflow-safe geometric growth clamped to `[minCap, maxCap]`.

## Pooled Anonymous Arenas (`arenapool`)

Package `github.com/thesyncim/vibemem/arenapool` caches exact-size anonymous `mmap` arenas (3 MiB..128 MiB by default, up to 8 entries / 256 MiB idle) to eliminate repeated OS zero-fill soft page faults across arena create/release cycles:

- On `Release`, `mincore` identifies already-resident OS pages and zeroes only those contiguous runs, preventing cross-tenant data leakage without faulting virgin tail pages.
- Eviction is FIFO (keeping the hottest arenas resident); failed `munmap` calls keep arenas at the front of the idle list and charged under `memlife.TagStoreIOArena` so `MappedBytes()` remains exact and retries occur on subsequent evictions or `Drain`.
- `Reclaim` invokes `madvise(MADV_DONTNEED)` to release physical backing pages immediately.
- Non-Unix platforms fall back cleanly to zero-`unsafe` Go-heap slices.

## Fixed-Budget Buffer Pool (`pagecache`)

Package `github.com/thesyncim/vibemem/pagecache` is a zero-`unsafe`, fixed-budget buffer pool built over `arenapool` and `memlife.NewPool`:

- **Pointer-free frame directory**: Frames (`frameControl`, <= 88 bytes, zero Go pointers) live in lazy 256-slot blocks so small working sets on large `ResidentBytes` budgets allocate minimal metadata. Parsed user metadata attaches via separate lazy `sidecarBlock` atomic pointers checked by frame epoch.
- **Page pins** use 64 slots spaced 128 bytes apart inside the cache.
  A reader tries the first four slots while contention is low. Under
  contention a reader with its own frame hint first tries the same slot
  on successive reads. A busy preferred slot disables this preference
  until hint reset. Without a preference, the reader picks a random start
  and tries up to five slots at a stride of 17. Each hint holds a 32-bit
  frame number and a 32-bit preference. Neither field owns a pin.
  A successful compare-and-swap publishes the frame number in the slot.
  If every probe misses, the reader increments the frame's pin counter.
  Both paths validate the epoch, ready state and full key before lending
  page bytes. Failure drops the claim immediately. A successful claim
  belongs to the lease until release, even across collections. Retirement
  checks both the slots and the counter before recycling the frame.
- **Exact-span zone allocator**: `blockAllocator` partitions the arena into `MaxPageSize` zones segregated by small (`< 4` quanta) vs large spans, using lazy 256-slot narrow (`uint16`) or wide (`uint32`) block arrays and coalescing strictly within zone boundaries.
- **S3-FIFO + CLOCK eviction**: Scan-resistant `small` and `main` epoch-tagged rings with an open-addressed ghost table promote returning pages directly to `main`; a 2-bit saturating frequency counter avoids atomic RMWs once hot. Multi-quantum extents use bounded exact-span victim window scoring.
  The cache owns 3,200 bytes of inline storage for two 64-entry rings and a 128-entry ghost directory with a 256-slot index. The first zone allocator block is reserved alongside the first 256 frames at construction. Additional blocks and larger queues grow on demand. Compaction visits the original ring length, requeuing each valid entry after removing it. This preserves logical order through wraparound.
- **Dirty-zone placement & fencing**: Per-zone dirty counts and an open-zone bitmap place single-quantum dirty pages into already-dirty zones first, preserving whole `FreeZones` for multi-quantum extents. `UnfencedDirtyGeneration` survives `MarkDurable` until retired via `ReleaseWritePin` / `MarkUnreachable`.
- **Portable I/O & coalescing**: Concurrent demand misses coalesce on `frameLoading`; bounded prefetch requests queue into a zero-dependency ring drained by portable `io.ReaderAt` workers.

## External Merge-Sort Engine (`extsort`)

Package `github.com/thesyncim/vibemem/extsort` is a zero-`unsafe`, stdlib-only external merge-sort engine for ordered `(IndexID, Key, TileID, Mask)` bitmask records:

- **`PageCodec` abstraction**: Frames fixed-size run pages with pluggable header, trailer, seal, open, and key-validation hooks. `DefaultCodec` provides a self-contained CRC32C format with a 40-byte header carrying the full 16-byte `StoreID`.
- **Bounded run builder**: `RunBuilder` caps unsorted windows by both descriptor count and key-arena bytes, sorting and OR-coalescing duplicate keys into contiguous authenticated run pages.
- **64-level binary ladder & k-way merge**: `RunSet` merges equal-level runs immediately (`O(log runs)` descriptors and rewrite work); `MergeRuns` performs multi-pass fixed-fan-in (`MaxFanIn = 64`) merges rediscovering run boundaries purely from page headers.
- **`ForEachMerged`**: Streams merged records in ascending order while validating contiguity, page ordinals, termination flags, and strict inter-page ordering.

## Worker ownership and placement

A Worker maps a contiguous metadata range per class. A live word stores
the requested size in bits 0–20, the block index in bits 21–26, a live
bit at 31 and the full generation in bits 32–63. A free word contains
the next slot, route and next generation, ready to install as the lane
head. Zero terminates the chain. Releasing a payload block preserves the
links. Ordinary workers use eight bytes per slot. Adaptive workers use
another eight for the allocation epoch, stream and lane.

Each class stores the owner and class bits of its handles. Subtracting
that prefix from the low 32 bits leaves a valid index only if the result
is below the class limit. A different prefix is at least 2²⁰ away even
across unsigned wraparound. That equals the maximum slot count. The unused
class code 15 selects a zero-capacity entry. A second comparison checks
the generation and live bit together before accessing a buffer. A free
link can contain a matching generation but always has its live bit clear.

The owner updates counters directly. No TLS lookup, thread pinning, background
goroutine or queue polling is required to allocate or free locally.

The Worker holds a fixed directory of 64 slices with signed displacements. Fixed storage uses
one slice per class. In on-demand mode the layout allows one partial block
per class and divides the remaining directory entries in proportion to
configured bytes. The target block size has a 64 KiB floor. A division on
first issue determines the block for a slot. The directory index travels
with the slot in both the live word and the free-list head.
The public handle keeps all 32 generation bits. Reuse computes the payload
offset from the slot index, stride and a displacement in the directory.
The index stays valid across unmapping and regrowth because block boundaries
are fixed for the worker lifetime. This adds one integer per directory entry
and keeps the normal per-slot metadata at eight bytes.

In growing workers, slots at least 4 KiB wide start at staggered offsets
across consecutive blocks. On 4 KiB pages the gap is 64 bytes. This makes
the stride an odd number of 64-byte cache lines, visiting all 64 offsets
in a page before repeating. Other page sizes retain the 128-byte step
and 128-position cycle. Padding stays outside the capacity-clipped views.
Fixed and caller-owned mappings retain the exact configured layout.

Adaptive placement learns from age at free, including time queued for return.
Long-lived streams grow from the high end of each class and short-lived ones
from the low end. Either can reuse the other's free slots at capacity. This
can concentrate survivors without moving live views. Incorrect predictions
can leave mixed pages and add bookkeeping cost.

The remote queue reserves eight lanes in the low byte of a single atomic
word. One lane can publish a complete handle in the other 56 bits because
the owner ID is fixed. A single compare-and-swap transfers ownership there.
Other producers reserve a lane and publish an atomic word beside the mask.
A nonzero generation identifies a single handle. A small positive value
identifies the length of a copied batch. Single returns leave the batch
arrays untouched. If just the inline slot is present, the owner can release
that reservation immediately after copying the handle. For other lanes
the owner loads the publication, skips unfinished entries and resets each
consumed word before releasing its reservation. Batch reservations stay
held until all reads of the batch complete. Shutdown
can change the state to closed only while the whole word is empty.
