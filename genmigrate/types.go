package genmigrate

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibekit/holepunch"
	"github.com/thesyncim/vibekit/pagechecksum"
	"github.com/thesyncim/vibemem/genlease"
)

const (
	// DefaultPhysicalPageQuantum is the standard 4 KiB page alignment quantum.
	DefaultPhysicalPageQuantum = uint32(4096)
	// DefaultMaxPhysicalPageSize is the standard 64 MiB physical extent bound.
	DefaultMaxPhysicalPageSize = uint32(64 << 20)
	// PageRefEncodedBytes is the fixed little-endian wire size of a PageRef.
	PageRefEncodedBytes = 32
)

var (
	// ErrManifestCorrupt reports a malformed, truncated, out-of-order, or
	// checksum-invalid migration manifest, staging chain page, retirement list
	// page, or exact-index run page.
	ErrManifestCorrupt = errors.New("vibemem/genmigrate: corrupt generation migration manifest")
	// ErrManifestNotFound reports that neither manifest slot holds a valid record.
	ErrManifestNotFound = errors.New("vibemem/genmigrate: generation migration manifest not found")
	// ErrInvalidWrite reports invalid caller input or a rejected non-monotonic
	// migration state transition.
	ErrInvalidWrite = errors.New("vibemem/genmigrate: invalid write")
	// ErrBatchState reports misuse of a build sink or unrooted page handle.
	ErrBatchState = errors.New("vibemem/genmigrate: invalid batch state")
	// ErrQueueFull reports that the bounded dirty set reached capacity before
	// draining, providing explicit foreground backpressure.
	ErrQueueFull = errors.New("vibemem/genmigrate: dirty set is full")
	// ErrFaultInjected is returned when a programmed manifest fault fires.
	ErrFaultInjected = errors.New("vibemem/genmigrate: fault injected")
	// ErrExactIndexCorrupt reports malformed exact-index run data during leaf emission.
	ErrExactIndexCorrupt = errors.New("vibemem/genmigrate: corrupt exact index run")
	// ErrStarved reports that bounded reconciliation exhausted its configured
	// round budget while dirty work remained.
	ErrStarved = genlease.ErrReconcileStarved
)

// PageKind identifies the payload schema carried inside a caller-owned page envelope.
type PageKind uint8

// PageRef locates and identifies one immutable physical page.
type PageRef struct {
	Offset     uint64
	LogicalID  uint64
	Generation uint64
	Length     uint32
	Kind       PageKind
}

// PageHeader is the decoded identity header of one physical page.
type PageHeader struct {
	StoreID       [16]byte
	Generation    uint64
	LogicalID     uint64
	PageSize      uint32
	PayloadLength uint32
	Kind          PageKind
}

// MatchesRef compares identity fields carried in both the header and ref.
func (h *PageHeader) MatchesRef(ref PageRef) bool {
	return h.LogicalID == ref.LogicalID &&
		h.Generation == ref.Generation &&
		h.PageSize == ref.Length &&
		h.Kind == ref.Kind
}

// Matches compares store identity and page reference fields.
func (h *PageHeader) Matches(storeID [16]byte, ref PageRef) bool {
	return h.StoreID == storeID && h.MatchesRef(ref)
}

// FreeExtent aliases holepunch.Extent so callers can pass retired extents
// directly to sparse-file hole-punching without conversion.
type FreeExtent = holepunch.Extent

// Reservation describes a previously published, collision-free physical and
// logical range reserved for unrooted migration writes.
type Reservation struct {
	Offset         uint64
	Length         uint64
	FirstLogicalID uint64
	LogicalIDCount uint64
}

// BuildPage is one page borrowed from an incremental build sink.
// Builders must call Stage before requesting another page when required by the sink.
type BuildPage interface {
	Bytes() []byte
	Ref() PageRef
	Stage() error
}

// BuildSink is the allocation surface shared by migration builders.
type BuildSink interface {
	AllocatePage(kind PageKind, length uint32, logicalID uint64) (BuildPage, error)
	StoreIdentity() [16]byte
	BuildGeneration() uint64
	BuildFileEnd() uint64
	BuildNextLogicalID() uint64
	MaxBuildPageBytes() int
}

// PageKinds maps the logical page roles used during migration to the caller's
// durable PageKind ordinals.
type PageKinds struct {
	PrimaryCatalog PageKind
	PrimaryLeaf    PageKind
	PrimaryExact   PageKind
	CatalogSegment PageKind
	StagingChain   PageKind
	RetirementList PageKind
	ExactRun       PageKind
	Padding        PageKind
}

// Config parameterizes wire format constants, page-kind ordinals, and page
// envelope callbacks so genmigrate remains independent of any concrete store format.
type Config struct {
	FormatVersion       uint32
	PhysicalPageQuantum uint32
	MaxPhysicalPageSize uint32
	PageHeaderSize      int
	PageTrailerSize     int

	PrimaryLeafLogicalIDBase uint64
	PrimaryLeafMinBytes      uint32
	PrimaryLeafMaxBytes      uint32

	Kinds PageKinds

	InitPage            func(dst []byte, hdr PageHeader) ([]byte, error)
	SealPage            func(dst []byte) error
	SealInitializedPage func(dst []byte) error
	OpenPage            func(src []byte) (PageHeader, []byte, error)
	// Checksum computes the 32-bit CRC-32C trailer checksum. When nil,
	// pagechecksum.Checksum is used.
	Checksum func(data []byte) uint32
}

func (c Config) quantum() uint32 {
	if c.PhysicalPageQuantum == 0 {
		return DefaultPhysicalPageQuantum
	}
	return c.PhysicalPageQuantum
}

func (c Config) maxPageSize() uint32 {
	if c.MaxPhysicalPageSize == 0 {
		return DefaultMaxPhysicalPageSize
	}
	return c.MaxPhysicalPageSize
}

func (c Config) checksum(data []byte) uint32 {
	if c.Checksum != nil {
		return c.Checksum(data)
	}
	return pagechecksum.Checksum(data)
}

func (c Config) validPhysicalPageSize(pageSize uint32) bool {
	q := c.quantum()
	return q != 0 &&
		q&(q-1) == 0 &&
		pageSize >= q &&
		pageSize <= c.maxPageSize() &&
		pageSize&(pageSize-1) == 0
}

func (c Config) sealTrailer(image []byte, trailer int) {
	sum := c.checksum(image[:trailer])
	binary.LittleEndian.PutUint32(image[trailer:trailer+4], sum)
	binary.LittleEndian.PutUint32(image[trailer+4:trailer+8], ^sum)
}

func (c Config) checksumOK(image []byte, trailer int) bool {
	sum := binary.LittleEndian.Uint32(image[trailer : trailer+4])
	return binary.LittleEndian.Uint32(image[trailer+4:trailer+8]) == ^sum &&
		c.checksum(image[:trailer]) == sum
}

func (c Config) sealInitialized(page []byte) error {
	if c.SealInitializedPage != nil {
		return c.SealInitializedPage(page)
	}
	if c.SealPage != nil {
		return c.SealPage(page)
	}
	return fmt.Errorf("%w: missing page seal callback", ErrInvalidWrite)
}

func (c Config) seal(page []byte) error {
	if c.SealPage != nil {
		return c.SealPage(page)
	}
	return fmt.Errorf("%w: missing page seal callback", ErrInvalidWrite)
}

func (c Config) initPage(dst []byte, hdr PageHeader) ([]byte, error) {
	if c.InitPage == nil {
		return nil, fmt.Errorf("%w: missing page init callback", ErrInvalidWrite)
	}
	return c.InitPage(dst, hdr)
}

func (c Config) openPage(src []byte) (PageHeader, []byte, error) {
	if c.OpenPage == nil {
		return PageHeader{}, nil, fmt.Errorf("%w: missing page open callback", ErrInvalidWrite)
	}
	return c.OpenPage(src)
}

func (c Config) validatePageEnvelope() error {
	q := c.quantum()
	if q == 0 || q&(q-1) != 0 || c.PageHeaderSize < 0 || c.PageTrailerSize < 0 ||
		uint64(c.PageHeaderSize)+uint64(c.PageTrailerSize) >= uint64(q) {
		return fmt.Errorf("%w: invalid page envelope geometry", ErrInvalidWrite)
	}
	return nil
}

// EncodePageRef writes ref in canonical 32-byte little-endian layout into dst.
// dst must be at least PageRefEncodedBytes long.
func EncodePageRef(dst []byte, ref PageRef) {
	binary.LittleEndian.PutUint64(dst[0:8], ref.Offset)
	binary.LittleEndian.PutUint64(dst[8:16], ref.LogicalID)
	binary.LittleEndian.PutUint64(dst[16:24], ref.Generation)
	binary.LittleEndian.PutUint32(dst[24:28], ref.Length)
	dst[28] = byte(ref.Kind)
	clear(dst[29:32])
}

// DecodePageRef reads a PageRef from the canonical 32-byte little-endian layout.
// src must be at least PageRefEncodedBytes long.
func DecodePageRef(src []byte) PageRef {
	return PageRef{
		Offset:     binary.LittleEndian.Uint64(src[0:8]),
		LogicalID:  binary.LittleEndian.Uint64(src[8:16]),
		Generation: binary.LittleEndian.Uint64(src[16:24]),
		Length:     binary.LittleEndian.Uint32(src[24:28]),
		Kind:       PageKind(src[28]),
	}
}

func allZero(b []byte) bool {
	if len(b) == 8 {
		return binary.LittleEndian.Uint64(b) == 0
	}
	for i := 0; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for i := len(b) &^ 7; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}
