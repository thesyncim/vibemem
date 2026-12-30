# Documentation Index

Technical documentation for `github.com/thesyncim/vibemem` (`vibemem`, `memlife`, `spill`, `scratchlease`, `storemem`, `arena`, `arenapool`, `pagecache`, `extsort`, `genlease`, `intern`, and `genmigrate`):

- [architecture.md](architecture.md) — Sharded `jemalloc`-style layout, size classes, extent lifecycle and unmapping, 64-bit `Handle` encoding, value-type `Lease`, SIMD poison/canary kernels, `-tags memguard` guard-page sanitizer internals, `memlife` lifecycle tracking and backends, `spill` unlinked `mmap` scratch design, `scratchlease` bounded pools, `storemem` metadata blocks, `arena` slab/generational allocators, `arenapool` pooled anonymous `mmap` arenas, `pagecache` S3-FIFO/CLOCK buffer pool, and `extsort` external merge-sort engine.
- [api.md](api.md) — Complete reference of exported constants, errors, types, options, methods, `Stats` fields, concurrency guarantees, and ownership contracts across all nine packages.
- [testing.md](testing.md) — Test matrix, `-race`, `-tags memguard` subprocess `SIGSEGV` proofs, `-tags mempoison`, fuzz targets (`FuzzAllocator`, `FuzzBlockAllocator`, `FuzzOpenRunPage`), `jemalloc` differential oracle and external `libjemalloc 5.4.0` comparison, GC-impact test, subpackage test suites, and benchmark reproduction commands.
