package genmigrate

import "fmt"

// SourceCatalogExtent reconstructs the old schema/index catalog's contiguous
// physical run from manifest's immutable source lineage. segmentCount returns
// the number of catalog segment pages required for total bytes at pageSize.
func SourceCatalogExtent(
	manifest Manifest,
	pageSize uint32,
	segmentCount func(total, pageSize uint32) uint16,
) (FreeExtent, bool, error) {
	if pageSize == 0 || segmentCount == nil {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement page size", ErrInvalidWrite)
	}
	if manifest.SourceCatalogHead == (PageRef{}) {
		if manifest.SourceCatalogBytes != 0 {
			return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement shape", ErrInvalidWrite)
		}
		return FreeExtent{}, false, nil
	}
	segments := segmentCount(manifest.SourceCatalogBytes, pageSize)
	if segments == 0 || manifest.SourceCatalogHead.Length != pageSize {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement shape", ErrInvalidWrite)
	}
	length := uint64(segments) * uint64(pageSize)
	if manifest.SourceCatalogHead.Offset > ^uint64(0)-length {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement overflow", ErrInvalidWrite)
	}
	return FreeExtent{Offset: manifest.SourceCatalogHead.Offset, Length: length}, true, nil
}
