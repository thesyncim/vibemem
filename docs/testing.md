# Testing and Verification

## Standard Commands

```bash
go vet ./...
go test -v -count=1 ./...
go test -race -count=1 ./...
go test -tags memguard -v -count=1 ./...
go test -tags mempoison -count=1 ./...
GOEXPERIMENT=simd go test -race -count=1 ./...
GOEXPERIMENT=simd go test -tags memguard -count=1 ./...
go test -fuzz=FuzzAllocator -fuzztime=5s .
```

## Cross-Platform Build Matrix

```bash
for target in linux/amd64 linux/arm64 linux/386 darwin/arm64 windows/386 windows/amd64; do
  os="${target%/*}"
  arch="${target#*/}"
  GOOS="$os" GOARCH="$arch" go build ./...
done
GOOS=linux GOARCH=amd64 GOEXPERIMENT=simd go build ./...
GOOS=darwin GOARCH=arm64 GOEXPERIMENT=simd go build ./...
GOOS=windows GOARCH=amd64 go test -c -o /dev/null .
GOOS=windows GOARCH=amd64 go test -c -o /dev/null ./memlife
GOOS=windows GOARCH=amd64 go test -c -o /dev/null ./spill
GOOS=windows GOARCH=amd64 go test -c -o /dev/null ./scratchlease
GOOS=windows GOARCH=amd64 go test -c -o /dev/null ./storemem
GOOS=windows GOARCH=amd64 go test -c -o /dev/null ./arena
```

## Test Coverage

### Allocator Lifecycle, Concurrency, and GC Impact (`allocator_test.go`)

- `TestSizeClasses` — boundary validation across `1..4 MiB`.
- `TestAllocatorAllClassesAndLarge` — round-trip integrity across all 15 size classes plus direct-`mmap` large allocations (> 1 MiB).
- `TestAllocatorInvalidArgsAndZeroLease` — invalid sizes, zero handles, and empty `Lease` idempotency.
- `TestAllocatorDoubleFreeAndStaleHandle` — zero/stale/duplicate frees, slot-reuse generation bumps, `Lease` alias double-free, large `mmap` double-free, and poison verification (`PoisonEnabled`).
- `TestAllocatorConcurrentDoubleFreeRace` — 8-goroutine synchronized double-free race (asserts exactly `1` success and `7` `ErrDoubleFree` per round).
- `TestAllocatorRedzoneCanaryDetection` — trailing overwrite detection in sharded and large allocations (both error return and strict-mode panic).
- `TestAllocatorLeakDetectionOnClose` — asserts `ErrLeakDetected` while verifying all OS mappings are still reclaimed.
- `TestAllocatorPurgeAndExtentGrowthDecay` — fills 3 extents on one shard, verifies immediate excess decay to 1 warm extent, `Purge()` reclamation to 0 mapped bytes, and stale handle rejection after extent recycling.
- `TestAllocatorConcurrentStormRace` — 16-goroutine alloc/write/verify/free/purge storm across all size classes and large direct-`mmap`.
- `TestAllocatorZeroAllocsWarmPath` — `testing.AllocsPerRun == 0` on warm `Alloc`/`Free`, `AcquireWithShard`/`Release`, and canary mode.
- `TestAllocatorZeroGCHeapImpact` — allocates and faults in 128 MiB (512 × 256 KiB) off-heap and verifies `NumGC` delta is `0` and Go `HeapAlloc` delta stays negligible (~52 KiB metadata).
- `FuzzAllocator` — stateful fuzzing across small/medium/large allocations, payload verification, `Purge`, and leak checks.

### Hardware MMU Sanitizer Subprocess Proofs (`memguard_test.go`)

Under `go test -tags memguard -v -count=1 ./...`, each failure mode spawns an isolated helper subprocess and asserts the expected crash or panic output:

| Test | Mode | Verified Outcome |
| --- | --- | --- |
| `TestMemguardReadAfterFreeSIGSEGV` | `uaf_read` | Hardware `SIGSEGV` (`exit status 2`) on dangling `[]byte` read. |
| `TestMemguardWriteAfterFreeSIGSEGV` | `uaf_write` | Hardware `SIGSEGV` (`exit status 2`) on dangling `[]byte` write. |
| `TestMemguardOOBRightGuardSIGSEGV` | `oob_right_guard` | Hardware `SIGSEGV` reading 1 byte past right-aligned buffer into trailing `PROT_NONE` page. |
| `TestMemguardOOBLeftGuardSIGSEGV` | `oob_left_guard` | Hardware `SIGSEGV` reading 1 byte before left-aligned buffer into leading `PROT_NONE` page. |
| `TestMemguardDoubleFreeStacks` | `double_free` | Panic includes both allocation stack trace (`memguardHelperAllocSite`) and first-free stack trace (`memguardHelperFirstFreeSite`). |
| `TestMemguardLeakOnCloseStacks` | `leak_on_close` | Panic reports leaked allocation count, size, and creation stack trace. |
| `TestMemguardSubpageGapCanaryPanic` | `canary_gap` | Panic reports `leading-gap` canary corruption and allocation stack trace. |
| `TestMemguardQuarantineAndConcurrentStorm` | in-process | 8-goroutine storm verifying quarantine cap enforcement and `Purge()` reclamation. |

### SIMD Equivalence (`simd_test.go`)

- `TestSIMDByteFillEquivalence` — compares `fillByteImpl` against `fillByteScalar` for lengths `0..16,256`.
- `TestSIMDCanaryFillAndVerifyEquivalence` — compares `fillCanaryImpl` and `verifyCanaryImpl` against scalar equivalents, flipping byte offsets across clean and tail-misaligned lengths.

### `jemalloc` Differential Testing (`jemalloc_oracle_test.go`)

- `TestJemallocSizeClassInvariants` — checks power-of-two progression, 256 KiB extent alignment, minimum slot count, and `< 2×` internal waste for sizes `>= 64 B`.
- `TestJemallocDifferentialOracle` — 25,000 deterministic randomized operations (`AllocWithShard`, `Bytes`, `Free`, stale probes, double-free probes, `Purge`) comparing payload bytes and every `Stats()` counter against an independent reference model.
- External `libjemalloc 5.4.0` comparison: verified outside this repository via a separate CGO test module linking `/opt/homebrew/opt/jemalloc` (keeping `vibemem` zero-CGO), running 25,000 paired operations (`13,097` allocs / `13,097` frees) with `0` mismatches, `0` leaks, and `0` canary violations.

### Auxiliary Allocators (`slab_test.go`) & Doc Examples (`example_test.go`)

- `TestSlabLifecycleAndPoison`, `TestSlabConcurrentRace`
- `TestTieredSlabSpillAndZeroAllocs`
- `TestByteVecOffHeapAndReset`
- `ExampleAllocator_lease`, `ExampleAllocator_stats`, `ExampleSlab`, `ExampleTieredSlab`, `ExampleByteVec`

### Lifecycle Tracking (`memlife/`)

- `tracker_test.go` — atomic counter updates, zero-alloc fast path, debug stack capture, double-free detection, `AssertDeltaZero`, `HeapBackend`/`MmapBackend`/`Region`/`Arena` contract tests, pin/unpin races, and release-error accounting retention.
- `vibemem_backend_test.go` — `VibeMemBackend` contract, `LiveBytes` exactness, `Purge()`, and `BenchmarkVibeMemAllocatorAcquireRelease`.
- `pool_test.go` — `Pool[T]` and `BytePool` min/max/drop bounds, `ResetSlice`/`ReuseCap`/`ReuseBytes`, warm zero-alloc checks, and `BenchmarkPoolGetPut` / `BenchmarkBytePoolGetPut`.
- `mmap_slab_test.go` — `OffHeapSlab` validation, single-owner lifecycle, concurrent `-race`, warm zero-allocs, and `BenchmarkOffHeapSlabAllocFree`.
- `tiered_slab_test.go` — `TieredSlab` tier sorting, overflow, `mmap` spill, heap fallback, steady-state zero-allocs, concurrent `-race`, and leak checks.
- `byte_vec_test.go` — `ByteVec` empty/growth, `MmapBackend` leak check, and reset zero-allocs.
- `example_test.go` — `ExampleVibeMemBackend`, `ExampleHeapBackend_arena`, `ExampleBytePool`, `ExampleByteVec`, `ExampleTieredSlab`.

### Disk-Backed Spilling (`spill/`)

- `spill_test.go` — `Log` multi-region integrity, `Array` `Set`/`Truncate`, `Index` `Find`/`Delete`/`grow`, flat Go-heap growth check, write-failure poisoning, and embedded-NUL rejection.
- `coalesce_test.go` — verifies coalesced write buffers reduce syscall counts and release cleanly with zero `memlife` leaks.
- `reuse_test.go` — `File.Create` reuse after `Close` and `BenchmarkFileReuse`.
- `trim_test.go` — verifies resident-set trimming keeps live mapped views valid and readable.
- `scratch_darwin_test.go` — verifies Darwin scratch truncation happens only on final close.
- `example_test.go` (`//go:build unix`) — `ExampleLog`, `ExampleArray`, `ExampleIndex`.

### Bounded Scratch Leasing (`scratchlease/`)

- `pool_test.go` — `TestLeaseOverlap` (24-goroutine race), `TestBounded`, `TestWithFirstDoubleFreeAndNilRelease`.
- `elastic_test.go` — `TestElasticBounded` (inline/overflow boundary, GC survival, pointer clearing), `TestWithFirstSurge` (64 warm leases at 0 allocs), `TestElasticConcurrentRaceAndZeroAllocs`.
- `pool_pad_test.go` — `TestPoolZeroAllocsAndStress`, `BenchmarkPoolGetPutParallel` (64 B vs 128 B stride).
- `example_test.go` — `ExamplePool`, `ExampleElastic`, `ExampleWithFirst`.

### Anonymous Metadata Blocks (`storemem/`)

- `block_test.go` — `TestBlock`, `TestBlockZeroAndNegativeSizeAndNilReceiver`, `TestMappedBytesTracksLiveBlocks`, `TestBlockDebugTrackingAndConcurrent`, `TestMappedBytesUnchangedOnErrors`, `TestMappedBytesAllocatesNothing`.
- `example_test.go` — `ExampleAllocate`.

### Immutable Slab Arenas and Generational Pools (`arena/`)

- `arena_test.go` — `TestByteSlabArenaMultiSlabAndOversized`, `TestByteSlabArenaZeroAllocsWarmAndResetExact`, `TestByteSlabArenaOffHeapLifecycleAndZeroLeak` (0 allocs warm, value-copy `Release`, `memlife.AssertDeltaZero`), `TestByteSlabArenaConcurrentIndependent`, `TestGenPoolLifecycleAndZeroAllocs`.
- `example_test.go` — `ExampleByteSlabArena`, `ExampleGenPool`.

### Pooled Anonymous Arenas (`arenapool/`)

- `pool_unix_test.go` — `TestPoolReuseClearsResidentPagesAndTracksBytes`, `TestPoolDoubleReleaseDetected`, `TestPoolEvictionAndDrainRetry`, `TestPoolConcurrentAllocateRelease`, `TestPoolDirectSmallAndReclaim`, `BenchmarkPoolAllocateRelease`.
- `example_test.go` — `ExamplePool`.

### Fixed-Budget Buffer Pool (`pagecache/`)

- `cache_test.go` — `TestFrameControlPointerFreeAndCompact` (pointer-free + `<= 88 B`), `TestCacheAcquireHintedSidecarAndPrefetch`, `TestCacheCoalescesConcurrentMisses`, `TestCacheDirtyZonesInPlaceCanonicalAndReclaim`, `TestCacheS3FIFOScanResistance`, `TestCacheDiscardDirtyAndRefusalDiagnostic`, `BenchmarkCacheHotReadParallel`.
- `pin_test.go` checks the first contended acquisition after two collections, a failed key check, hint reset with active leases, and retirement with more leases than slots. `BenchmarkContendedPinAfterGC` includes the two collections in each iteration. Use `BenchmarkCacheHotReadParallel` for reader-local hints and `BenchmarkPinSharing` for a shared hint and direct lookup without a hint.
- `batch_test.go` checks whole-batch prefetch validation, queue ownership, deferred retirement under an active lease and zero-allocation demand misses in a bounded working set.
- `directory_test.go` exhausts rotations and stale-entry masks in an eight-slot ring and verifies ghost growth at the first wrap. `BenchmarkFirstGhost` resets the eviction metadata and inserts a single ghost. `BenchmarkDemandMiss` scans 1,024 pages through a 256-page cache after metadata growth.
- `blocks_fuzz_test.go` — `FuzzBlockAllocator` (zone boundaries, no double allocation, full reclamation).
- `example_test.go` — `ExampleCache`.

### External Merge-Sort Engine (`extsort/`)

- `extsort_test.go` — `TestRunBuilderAndMergeRunsCoalesceAndOrder`, `TestStreamingRunSetBinaryLadder`, `TestOpenRunPageRejectsCorruptionAndStoreMismatch`, `BenchmarkRunBuilderAndMerge`.
- `extsort_fuzz_test.go` — `FuzzOpenRunPage`.
- `example_test.go` — `ExampleRunSet`.

## Benchmark Reproduction

```bash
go test -run=^$ -bench=BenchmarkAllocator -benchmem -count=3 .
GOEXPERIMENT=simd go test -run=^$ -bench='Benchmark(PoisonFill|VerifyCanary)' -benchmem -count=3 .
go test -run=^$ -bench=. -benchmem -count=1 ./memlife ./spill ./scratchlease ./arenapool ./pagecache ./extsort
```

### Worker scaling and memory

```bash
go test . -race -run 'Worker|ReturnQueue' -count 5
go test . -run '^$' -bench '^Benchmark(WorkerSessionChurn|SessionChurn|WorkerHandoff|WorkerLocal|WorkerReturn|WorkerReturnBurst)$' -benchmem -cpu 1,4,8,16 -count 5
go test . -run '^$' -bench '^BenchmarkWorker(Footprint|ControlBytes)$' -benchtime 1x
```

WorkerSessionChurn samples mappings before close, after all growth. Its
reserved-B metric sums worker high-water marks. SessionChurn reports warm
mappings after releasing the live set. Use WorkerFootprint for a matched
comparison of peak virtual memory during synchronized bursts. On Linux
with access to /proc/self/pagemap the same replay counts present pages
in the Worker mappings before and after the final trim. These snapshots
exclude unrelated process memory. WorkerControlBytes measures storage
for the Worker and ReturnQueue structs separately. WorkerReturn
measures the queue cycle on one goroutine. WorkerHandoff includes channels
and consumer scheduling. Run timing benchmarks without debug build tags.

### Comparing reuse policies

`BenchmarkWorkerSessionChurn` and `BenchmarkSessionChurn` retain the
original independent allocation contract. `BenchmarkBatchSessionChurn`
reserves 24 same-size temporary slots together. `BenchmarkFixedSessionChurn`
also preallocates each of the 128 persistent positions at the maximum request
size plus a 128-byte cache gap. It reissues in place, clipping each view.
The variants use the same size stream, writes and out-of-order temporary
releases. Compare the timings alongside reserved bytes. The fixed path
spends more virtual memory and requires a known maximum size.

`BenchmarkWorkerCompletion` uses the job channel as the sole return signal.
It measures a different protocol from `BenchmarkWorkerHandoff`, where the
consumer independently releases each job via the allocator or return queue.

The Worker benchmarks workflow alternates the PR base and candidate on the
same hosted VM. It checks for at least 95% guest CPU idle time in the second
preceding each process and records the CPU topology. On a four-vCPU runner
the 16-worker test is oversubscribed.

`BenchmarkSplitSessionChurn` uses the same calls to the random generator
and the same writes as the fixed variant. It reserves 128 slots of 16 KiB
plus 128 bytes, and 32 slots of 64 KiB plus 128 bytes per owner. The 16,385
byte request fits in the smaller tier. A tier change acquires the destination
before releasing the old slot. The benchmark fails if the budget runs out.
Applications with more than 32 concurrent large requests per owner need
backpressure, a different split or an overflow allocator.

`BenchmarkWorkerReturnBurst` measures eight individual publications followed
by one drain on a single goroutine. It isolates the work when several returns
are waiting. Use the channel handoff cases for end-to-end remote timings.
