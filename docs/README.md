# Documentation Index

Technical documentation for `github.com/thesyncim/vibemem`:

- [architecture.md](architecture.md) — Sharded `jemalloc`-style layout, size classes, extent lifecycle and `madvise` decay, 64-bit `Handle` encoding, value-type `Lease`, SIMD poison/canary kernels, and `-tags memguard` guard-page sanitizer internals.
- [api.md](api.md) — Complete reference of exported constants, errors, types, options, methods, `Stats` fields, concurrency guarantees, and ownership contracts.
- [testing.md](testing.md) — Test matrix, `-race`, `-tags memguard` subprocess `SIGSEGV` proofs, `-tags mempoison`, `FuzzAllocator`, `jemalloc` differential oracle and external `libjemalloc 5.4.0` comparison, GC-impact test, and benchmark reproduction commands.
