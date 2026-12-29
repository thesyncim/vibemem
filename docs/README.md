# Documentation Index

Technical documentation for `github.com/thesyncim/vibemem` (`vibemem`, `memlife`, `spill`, `scratchlease`, `storemem`, and `arena`):

- [architecture.md](architecture.md) — Sharded `jemalloc`-style layout, size classes, extent lifecycle and `madvise` decay, 64-bit `Handle` encoding, value-type `Lease`, SIMD poison/canary kernels, `-tags memguard` guard-page sanitizer internals, `memlife` lifecycle tracking and backends, `spill` unlinked `mmap` scratch design, `scratchlease` bounded pools, `storemem` metadata blocks, and `arena` slab/generational allocators.
- [api.md](api.md) — Complete reference of exported constants, errors, types, options, methods, `Stats` fields, concurrency guarantees, and ownership contracts across all six packages.
- [testing.md](testing.md) — Test matrix, `-race`, `-tags memguard` subprocess `SIGSEGV` proofs, `-tags mempoison`, `FuzzAllocator`, `jemalloc` differential oracle and external `libjemalloc 5.4.0` comparison, GC-impact test, `memlife`/`spill`/`scratchlease`/`storemem`/`arena` test suites, and benchmark reproduction commands.
