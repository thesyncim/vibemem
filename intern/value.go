package intern

import (
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// ValueInterner maps distinct raw value spans to dense uint32 identifiers
// backed by an append-only internArena, tracking per-id occurrence counts and
// total distinct bytes. Zero value is ready; not safe for concurrent use.
type ValueInterner struct {
	internArena
	counts []uint32 // id -> occurrences interned so far, saturating at max uint32
	bytes  int64    // total distinct value bytes held across all chunks
}

// Len returns the number of distinct interned values. Identifiers are dense:
// every id in [0, Len) is assigned.
func (in *ValueInterner) Len() int {
	return len(in.spans)
}

// Bytes returns the total distinct value bytes held across all arena chunks.
func (in *ValueInterner) Bytes() int64 {
	return in.bytes
}

// Reset removes every interned value while retaining the table, span arrays,
// count arrays, and arena chunks for reuse. IDs assigned after Reset start
// again at zero. Byte slices returned before Reset become invalid.
func (in *ValueInterner) Reset() {
	in.reset()
	in.counts = in.counts[:0]
	in.bytes = 0
}

// Value returns the raw span of an interned value. The slice borrows the
// interner's arena: it remains valid until Reset and must not be modified.
func (in *ValueInterner) Value(id uint32) []byte {
	return in.spanBytes(id)
}

// Count returns how many times an interned value has been interned, saturating
// at the uint32 maximum.
func (in *ValueInterner) Count(id uint32) uint32 {
	return in.counts[id]
}

// Intern returns value's identifier, assigning the next dense one on first
// appearance and bumping the occurrence count on every appearance. The raw span
// is copied, so value may be reused or discarded after the call.
func (in *ValueInterner) Intern(value []byte) uint32 {
	return in.intern(keyhash.Bytes(value), byteview.String(value))
}

// InternString is Intern for a value already held as a string.
func (in *ValueInterner) InternString(value string) uint32 {
	return in.intern(keyhash.String(value), value)
}

// Lookup returns value's identifier without assigning one or bumping its count.
func (in *ValueInterner) Lookup(value []byte) (uint32, bool) {
	return in.lookup(keyhash.Bytes(value), byteview.String(value))
}

// LookupString is Lookup for a string value.
func (in *ValueInterner) LookupString(value string) (uint32, bool) {
	return in.lookup(keyhash.String(value), value)
}

func (in *ValueInterner) intern(hash uint32, value string) uint32 {
	id, slot, found, haveSlot := in.probe(hash, value)
	if found {
		if in.counts[id] != ^uint32(0) {
			in.counts[id]++
		}
		return id
	}
	id = in.insertAt(hash, value, slot, haveSlot, "vibemem/intern: ValueInterner exceeds 32-bit identifiers")
	in.counts = append(in.counts, 1)
	in.bytes += int64(len(value))
	return id
}
