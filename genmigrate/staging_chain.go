package genmigrate

import (
	"encoding/binary"
	"fmt"
	"os"
)

const (
	stagingChainHeaderBytes = 88
	stagingExtentBytes      = 40
)

// StagingExtent names one exact incremental reservation. Its first
// physical/logical page is the chain link page itself; DataBytes records the
// prefix after that page already filled by the migration.
type StagingExtent struct {
	Offset         uint64
	Length         uint64
	FirstLogicalID uint64
	LogicalIDCount uint64
	DataBytes      uint64
}

func (e StagingExtent) valid(pageSize uint32) bool {
	quantum := uint64(pageSize)
	return quantum != 0 &&
		e.Offset != 0 && e.Offset%quantum == 0 && e.Length >= quantum &&
		e.Length%quantum == 0 && e.Offset <= ^uint64(0)-e.Length &&
		e.FirstLogicalID != 0 && e.LogicalIDCount != 0 &&
		e.FirstLogicalID <= ^uint64(0)-e.LogicalIDCount &&
		e.DataBytes <= e.Length-quantum && e.DataBytes%quantum == 0
}

// EncodeStagingChainPage seals one immutable backward chain link. Cumulative
// witnesses make omission and rollback fail closed.
func EncodeStagingChainPage(
	dst []byte,
	storeID, migrationID [16]byte,
	generation, logicalID, sequence uint64,
	previous PageRef,
	cumulativeExtentCount, cumulativeAllocatedBytes, cumulativeUsedBytes uint64,
	extents []StagingExtent,
	cfg Config,
) ([]byte, error) {
	if err := cfg.validatePageEnvelope(); err != nil {
		return nil, err
	}
	payloadBytes := stagingChainHeaderBytes + len(extents)*stagingExtentBytes
	if migrationID == ([16]byte{}) || sequence == 0 || len(extents) == 0 ||
		len(extents) > int(^uint16(0)) ||
		payloadBytes > len(dst)-cfg.PageHeaderSize-cfg.PageTrailerSize ||
		(previous != (PageRef{}) && (previous.Kind != cfg.Kinds.StagingChain ||
			previous.Generation == 0 || previous.Generation > generation)) {
		return nil, fmt.Errorf("%w: migration staging chain fields", ErrInvalidWrite)
	}
	payload, err := cfg.initPage(dst, PageHeader{
		StoreID:       storeID,
		Generation:    generation,
		LogicalID:     logicalID,
		PageSize:      uint32(len(dst)),
		PayloadLength: uint32(payloadBytes),
		Kind:          cfg.Kinds.StagingChain,
	})
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], cfg.FormatVersion)
	binary.LittleEndian.PutUint16(payload[4:6], uint16(len(extents)))
	binary.LittleEndian.PutUint64(payload[8:16], sequence)
	copy(payload[16:32], migrationID[:])
	EncodePageRef(payload[32:64], previous)
	binary.LittleEndian.PutUint64(payload[64:72], cumulativeExtentCount)
	binary.LittleEndian.PutUint64(payload[72:80], cumulativeAllocatedBytes)
	binary.LittleEndian.PutUint64(payload[80:88], cumulativeUsedBytes)

	var allocated, used uint64
	for index, extent := range extents {
		if !extent.valid(uint32(len(dst))) ||
			index != 0 && extents[index-1].Offset+extents[index-1].Length > extent.Offset ||
			allocated > ^uint64(0)-extent.Length ||
			used > ^uint64(0)-uint64(len(dst))-extent.DataBytes {
			return nil, fmt.Errorf("%w: migration staging extent", ErrInvalidWrite)
		}
		allocated += extent.Length
		used += uint64(len(dst)) + extent.DataBytes
		at := stagingChainHeaderBytes + index*stagingExtentBytes
		binary.LittleEndian.PutUint64(payload[at:at+8], extent.Offset)
		binary.LittleEndian.PutUint64(payload[at+8:at+16], extent.Length)
		binary.LittleEndian.PutUint64(payload[at+16:at+24], extent.FirstLogicalID)
		binary.LittleEndian.PutUint64(payload[at+24:at+32], extent.LogicalIDCount)
		binary.LittleEndian.PutUint64(payload[at+32:at+40], extent.DataBytes)
	}
	if cumulativeExtentCount < uint64(len(extents)) ||
		cumulativeAllocatedBytes < allocated || cumulativeUsedBytes < used ||
		(previous == (PageRef{}) && (cumulativeExtentCount != uint64(len(extents)) ||
			cumulativeAllocatedBytes != allocated || cumulativeUsedBytes != used)) {
		return nil, fmt.Errorf("%w: migration staging cumulative witnesses", ErrInvalidWrite)
	}
	if err := cfg.sealInitialized(dst); err != nil {
		return nil, err
	}
	return dst, nil
}

// StagingChainPageView is a zero-copy authenticated view over one staging chain link.
type StagingChainPageView struct {
	payload                  []byte
	migrationID              [16]byte
	previous                 PageRef
	sequence                 uint64
	cumulativeExtentCount    uint64
	cumulativeAllocatedBytes uint64
	cumulativeUsedBytes      uint64
	count                    uint16
	pageSize                 uint32
}

// OpenStagingChainPage validates and opens one staging chain link page.
func OpenStagingChainPage(
	src []byte, expected PageRef, storeID, migrationID [16]byte, generation uint64, cfg Config,
) (StagingChainPageView, error) {
	var view StagingChainPageView
	if expected.Kind != cfg.Kinds.StagingChain || !cfg.validPhysicalPageSize(expected.Length) ||
		len(src) != int(expected.Length) || expected.Generation == 0 || expected.Generation > generation {
		return view, ErrManifestCorrupt
	}
	header, payload, err := cfg.openPage(src)
	if err != nil || header.StoreID != storeID || header.Generation != expected.Generation ||
		header.LogicalID != expected.LogicalID || header.Kind != expected.Kind ||
		len(payload) < stagingChainHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != cfg.FormatVersion ||
		!allZero(payload[6:8]) {
		return view, ErrManifestCorrupt
	}
	view.payload = payload
	view.pageSize = uint32(len(src))
	view.count = binary.LittleEndian.Uint16(payload[4:6])
	view.sequence = binary.LittleEndian.Uint64(payload[8:16])
	copy(view.migrationID[:], payload[16:32])
	view.previous = DecodePageRef(payload[32:64])
	view.cumulativeExtentCount = binary.LittleEndian.Uint64(payload[64:72])
	view.cumulativeAllocatedBytes = binary.LittleEndian.Uint64(payload[72:80])
	view.cumulativeUsedBytes = binary.LittleEndian.Uint64(payload[80:88])
	wantBytes := stagingChainHeaderBytes + int(view.count)*stagingExtentBytes
	if view.count == 0 || view.sequence == 0 || view.migrationID != migrationID ||
		wantBytes != len(payload) ||
		(view.previous != (PageRef{}) && (view.previous.Kind != cfg.Kinds.StagingChain ||
			view.previous.Generation == 0 || view.previous.Generation > generation)) {
		return StagingChainPageView{}, ErrManifestCorrupt
	}
	it := view.Iterator()
	var previous StagingExtent
	var allocated, used uint64
	for index := 0; index < int(view.count); index++ {
		extent, ok := it.Next()
		if !ok || index != 0 && previous.Offset+previous.Length > extent.Offset ||
			allocated > ^uint64(0)-extent.Length ||
			used > ^uint64(0)-uint64(len(src))-extent.DataBytes {
			return StagingChainPageView{}, ErrManifestCorrupt
		}
		allocated += extent.Length
		used += uint64(len(src)) + extent.DataBytes
		previous = extent
	}
	if _, ok := it.Next(); ok || view.cumulativeExtentCount < uint64(view.count) ||
		view.cumulativeAllocatedBytes < allocated || view.cumulativeUsedBytes < used ||
		(view.previous == (PageRef{}) && (view.cumulativeExtentCount != uint64(view.count) ||
			view.cumulativeAllocatedBytes != allocated || view.cumulativeUsedBytes != used)) {
		return StagingChainPageView{}, ErrManifestCorrupt
	}
	return view, nil
}

// MigrationID returns the migration identity pinned by this link.
func (v StagingChainPageView) MigrationID() [16]byte { return v.migrationID }

// Previous returns the preceding link reference, or zero for the first link.
func (v StagingChainPageView) Previous() PageRef { return v.previous }

// Sequence returns the 1-based monotonic link sequence.
func (v StagingChainPageView) Sequence() uint64 { return v.sequence }

// CumulativeExtentCount returns the cumulative extent count through this link.
func (v StagingChainPageView) CumulativeExtentCount() uint64 { return v.cumulativeExtentCount }

// CumulativeAllocatedBytes returns cumulative allocated bytes through this link.
func (v StagingChainPageView) CumulativeAllocatedBytes() uint64 { return v.cumulativeAllocatedBytes }

// CumulativeUsedBytes returns cumulative used bytes through this link.
func (v StagingChainPageView) CumulativeUsedBytes() uint64 { return v.cumulativeUsedBytes }

// Iterator returns a zero-allocation iterator over this link's extents.
func (v StagingChainPageView) Iterator() StagingExtentIterator {
	return StagingExtentIterator{
		payload:   v.payload,
		remaining: v.count,
		at:        stagingChainHeaderBytes,
		pageSize:  v.pageSize,
	}
}

// StagingExtentIterator iterates extents recorded in a StagingChainPageView.
type StagingExtentIterator struct {
	payload   []byte
	remaining uint16
	at        int
	pageSize  uint32
}

// Next decodes and validates the next staging extent.
func (it *StagingExtentIterator) Next() (StagingExtent, bool) {
	if it == nil || it.remaining == 0 || it.at+stagingExtentBytes > len(it.payload) {
		return StagingExtent{}, false
	}
	record := it.payload[it.at : it.at+stagingExtentBytes]
	extent := StagingExtent{
		Offset:         binary.LittleEndian.Uint64(record[0:8]),
		Length:         binary.LittleEndian.Uint64(record[8:16]),
		FirstLogicalID: binary.LittleEndian.Uint64(record[16:24]),
		LogicalIDCount: binary.LittleEndian.Uint64(record[24:32]),
		DataBytes:      binary.LittleEndian.Uint64(record[32:40]),
	}
	if !extent.valid(it.pageSize) {
		it.remaining = 0
		return StagingExtent{}, false
	}
	it.at += stagingExtentBytes
	it.remaining--
	return extent, true
}

func walkStagingChain(
	file *os.File,
	manifest Manifest,
	scratch []byte,
	op string,
	minOffset uint64,
	cfg Config,
	visit func(PageRef, StagingChainPageView) error,
) error {
	if file == nil ||
		manifest.StagingChainTail != (PageRef{}) && len(scratch) < int(manifest.StagingChainTail.Length) {
		return fmt.Errorf("%w: %s", ErrInvalidWrite, op)
	}
	for chain := manifest.StagingChainTail; chain != (PageRef{}) && chain.Offset >= minOffset; {
		if chain.Length == 0 || uint64(chain.Length) > uint64(len(scratch)) {
			return ErrManifestCorrupt
		}
		page := scratch[:chain.Length]
		if _, err := file.ReadAt(page, int64(chain.Offset)); err != nil {
			return err
		}
		view, err := OpenStagingChainPage(
			page, chain, manifest.StoreID, manifest.MigrationID, manifest.TargetGeneration, cfg,
		)
		if err != nil {
			return err
		}
		if err := visit(chain, view); err != nil {
			return err
		}
		chain = view.Previous()
	}
	return nil
}
