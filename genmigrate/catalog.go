package genmigrate

import "fmt"

// CatalogSegmentHeader describes one sequential catalog segment page.
type CatalogSegmentHeader struct {
	StoreID    [16]byte
	Generation uint64
	LogicalID  uint64
	Ordinal    uint16
	Next       PageRef
}

// CatalogBounds pins the store and physical range bounds validated by a catalog encoder.
type CatalogBounds struct {
	StoreID        [16]byte
	Generation     uint64
	PageSize       uint32
	DataStart      uint64
	FileEnd        uint64
	NextLogicalID  uint64
	TotalBytes     uint32
	ExpectedDigest [32]byte
}

// CatalogSpec adapts a caller-owned immutable schema/index catalog for
// sequential page-at-a-time staging.
type CatalogSpec struct {
	CanonicalSize int
	Digest        [32]byte
	SegmentCount  func(pageSize uint32) (int, bool)
	EncodeSegment func(dst []byte, header CatalogSegmentHeader, bounds CatalogBounds) (int, error)
}

// StagedPageCatalog summarizes a staged catalog chain.
type StagedPageCatalog struct {
	Head   PageRef
	Digest [32]byte
	Bytes  uint32
	Pages  uint16
}

func catalogSegmentRef(head PageRef, pageSize uint32, ordinal uint64, kind PageKind) PageRef {
	return PageRef{
		Offset:     head.Offset + ordinal*uint64(pageSize),
		LogicalID:  head.LogicalID + ordinal,
		Generation: head.Generation,
		Length:     pageSize,
		Kind:       kind,
	}
}

// StageCatalog emits a canonical schema/index catalog directly into sink one
// allocation-quantum page at a time. The sink must provide physically and
// logically sequential allocation for the chain; any deviation fails closed.
func StageCatalog(
	sink BuildSink,
	spec CatalogSpec,
	cfg Config,
	pageSize uint32,
) (StagedPageCatalog, error) {
	var staged StagedPageCatalog
	if sink == nil || pageSize == 0 || int(pageSize) > sink.MaxBuildPageBytes() ||
		spec.CanonicalSize < 0 ||
		(spec.CanonicalSize > 0 && (spec.SegmentCount == nil || spec.EncodeSegment == nil)) {
		return staged, fmt.Errorf("%w: staged page catalog", ErrInvalidWrite)
	}
	if spec.CanonicalSize == 0 {
		return staged, nil
	}
	if uint64(spec.CanonicalSize) > uint64(^uint32(0)) {
		return staged, fmt.Errorf("%w: staged page catalog geometry", ErrInvalidWrite)
	}
	count, ok := spec.SegmentCount(pageSize)
	if !ok || count < 1 || count > int(^uint16(0)) {
		return staged, fmt.Errorf("%w: staged page catalog geometry", ErrInvalidWrite)
	}
	if contiguous, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		if err := contiguous.EnsureContiguousBuildBytes(uint64(count) * uint64(pageSize)); err != nil {
			return staged, err
		}
	}
	initialNextID := sink.BuildNextLogicalID()
	var head PageRef
	for ordinal := 0; ordinal < count; ordinal++ {
		page, err := sink.AllocatePage(cfg.Kinds.CatalogSegment, pageSize, 0)
		if err != nil {
			return staged, err
		}
		ref := page.Ref()
		if ordinal == 0 {
			head = ref
		} else if ref != catalogSegmentRef(head, pageSize, uint64(ordinal), cfg.Kinds.CatalogSegment) {
			return staged, fmt.Errorf("%w: non-contiguous staged page catalog", ErrInvalidWrite)
		}
		var next PageRef
		if ordinal+1 < count {
			next = catalogSegmentRef(head, pageSize, uint64(ordinal+1), cfg.Kinds.CatalogSegment)
		}
		finalFileEnd := max(
			sink.BuildFileEnd(), head.Offset+uint64(count)*uint64(pageSize),
		)
		finalNextID := max(
			sink.BuildNextLogicalID()+uint64(count-ordinal-1),
			initialNextID+uint64(count),
		)
		bounds := CatalogBounds{
			StoreID:        sink.StoreIdentity(),
			Generation:     sink.BuildGeneration(),
			PageSize:       pageSize,
			DataStart:      head.Offset,
			FileEnd:        finalFileEnd,
			NextLogicalID:  finalNextID,
			TotalBytes:     uint32(spec.CanonicalSize),
			ExpectedDigest: spec.Digest,
		}
		if _, err := spec.EncodeSegment(
			page.Bytes(),
			CatalogSegmentHeader{
				StoreID:    sink.StoreIdentity(),
				Generation: sink.BuildGeneration(),
				LogicalID:  ref.LogicalID,
				Ordinal:    uint16(ordinal),
				Next:       next,
			},
			bounds,
		); err != nil {
			return staged, err
		}
		if err := page.Stage(); err != nil {
			return staged, err
		}
	}
	return StagedPageCatalog{
		Head:   head,
		Digest: spec.Digest,
		Bytes:  uint32(spec.CanonicalSize),
		Pages:  uint16(count),
	}, nil
}
