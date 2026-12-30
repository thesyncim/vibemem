package genmigrate

import (
	"fmt"
	"os"
)

// AppendStagingRetirements appends every staging extent recorded in manifest's
// backward chain tagged with retiredGeneration.
func AppendStagingRetirements(
	dst []FreeExtent,
	file *os.File,
	manifest Manifest,
	scratch []byte,
	retiredGeneration uint64,
	cfg Config,
) ([]FreeExtent, error) {
	if retiredGeneration == 0 {
		return dst, fmt.Errorf("%w: abandoned migration retirement", ErrInvalidWrite)
	}
	return appendStagingChainExtents(
		dst, file, manifest, scratch, "abandoned migration retirement", 0, retiredGeneration, cfg,
	)
}
