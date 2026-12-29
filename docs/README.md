# Documentation Index

Technical documentation for `github.com/thesyncim/vibemem` (`vibemem`, `memlife`, and `spill`):

- [architecture.md](architecture.md) — Sharded `jemalloc`-style layout, size classes, extent lifecycle and `madvise` decay, 64-bit `Handle` encoding, value-type `Lease`, SIMD poison/canary kernels, `-tags memguard` guard-page sanitizer internals, `memlife` lifecycle tracking and backends, and `spill` unlinked `mmap` scratch design.
- [api.md](api.md) — Complete reference of exported constants, errors, types, options, methods, `Stats` fields, concurrency guarantees, and ownership contracts across `vibemem`, `memlife`, and `spill`.
- [testing.md](testing.md) — Test matrix, `-race`, `-tags memguard` subprocess `SIGSEGV` proofs, `-tags mempoison`, `FuzzAllocator`, `jemalloc` differential oracle and external `libjemalloc 5.4.0` comparison, GC-impact test, `memlife`/`spill` test suites, and benchmark reproduction commands.
