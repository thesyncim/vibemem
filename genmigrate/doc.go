// Package genmigrate implements the durable, restartable state-machine
// primitives for online copy-on-write generation migration.
//
// It coordinates bounded migration manifests (dual-slot fsync-ordered records
// with programmable crash-fault injection), crash-ordered incremental staging
// extent allocation and backward-chained extent accounting, normalized
// retirement lists and bounded batch retirement, a chained build sink that
// bounds memory independently of source file size, coalescing dirty-set
// reconciliation built on github.com/thesyncim/vibemem/genlease, external-sort
// exact-index run construction built on github.com/thesyncim/vibemem/extsort,
// streaming leaf emission, catalog staging, and writer-exclusive install
// validation.
//
// All on-disk wire layouts are parameterized by Config so callers retain full
// ownership of page envelopes, format versions, page-kind ordinals, and
// checksum policies without coupling vibemem to any database engine.
package genmigrate
