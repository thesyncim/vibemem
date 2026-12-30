package genmigrate

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

// ExtentReserveFunc publishes one exact collision-proof physical/logical
// high-water reservation and waits for it to become durable.
type ExtentReserveFunc func(
	bytes, logicalIDs uint64,
) (reservation Reservation, publishedFileEnd uint64, err error)

// PendingExtentState classifies a pending staging-growth intent against the
// selected root's high waters.
type PendingExtentState uint8

const (
	// PendingIntent means the allocator root never published the reservation.
	PendingIntent PendingExtentState = iota + 1
	// PendingPublished means the allocator root published the reservation but
	// its staging chain link was not yet installed in the manifest.
	PendingPublished
)

// AppendStagingExtent performs the four crash-ordered cuts for one incremental
// same-file reservation: durable intent, durable allocator high waters,
// authenticated chain link page, then durable tail installation. The returned
// reservation excludes the chain page and is ready for staged data.
func AppendStagingExtent(
	file *os.File,
	manifestStore *ManifestStore,
	expectedFileEnd, expectedNextLogicalID uint64,
	pageSize uint32,
	dataBytes, dataLogicalIDs uint64,
	reserve ExtentReserveFunc,
) (Reservation, Manifest, error) {
	var data Reservation
	if file == nil || manifestStore == nil || reserve == nil {
		return data, Manifest{}, fmt.Errorf("%w: migration staging append", ErrInvalidWrite)
	}
	cfg := manifestStore.Config()
	if !cfg.validPhysicalPageSize(pageSize) || dataBytes == 0 ||
		dataBytes%uint64(pageSize) != 0 || dataLogicalIDs == 0 ||
		expectedFileEnd == 0 || expectedFileEnd%uint64(pageSize) != 0 ||
		expectedNextLogicalID == 0 || dataBytes > ^uint64(0)-uint64(pageSize) ||
		dataLogicalIDs == ^uint64(0) {
		return data, Manifest{}, fmt.Errorf("%w: migration staging append", ErrInvalidWrite)
	}
	manifest, err := manifestStore.Load()
	if err != nil || manifest.Phase == PhasePublished ||
		manifest.Phase == PhaseAbandoned && manifest.RetirementListWritten() ||
		manifest.PendingExtentBytes != 0 {
		if err != nil {
			return data, Manifest{}, err
		}
		return data, Manifest{}, fmt.Errorf("%w: migration staging state", ErrInvalidWrite)
	}
	totalBytes := uint64(pageSize) + dataBytes
	totalLogicalIDs := dataLogicalIDs + 1
	pending := manifest
	pending.PendingExtentOffset = expectedFileEnd
	pending.PendingExtentBytes = totalBytes
	pending.PendingFirstLogicalID = expectedNextLogicalID
	pending.PendingLogicalIDCount = totalLogicalIDs
	if err := manifestStore.Advance(pending); err != nil {
		// The intent may be durable despite the error: return it so the caller
		// treats the growth as outcome-unknown.
		return data, pending, err
	}
	loaded, err := manifestStore.Load()
	if err != nil {
		return data, pending, err
	}
	pending = loaded
	reservation, publishedFileEnd, err := reserve(totalBytes, totalLogicalIDs)
	if err != nil {
		return data, pending, err
	}
	if reservation.Offset != expectedFileEnd || reservation.Length != totalBytes ||
		reservation.FirstLogicalID != expectedNextLogicalID ||
		reservation.LogicalIDCount != totalLogicalIDs ||
		publishedFileEnd != expectedFileEnd+totalBytes {
		return data, pending, fmt.Errorf("%w: migration reservation witness", ErrInvalidWrite)
	}
	linked, err := linkStagingExtent(file, manifestStore, pending, reservation, pageSize, publishedFileEnd)
	if err != nil {
		return data, pending, err
	}
	data = Reservation{
		Offset:         reservation.Offset + uint64(pageSize),
		Length:         dataBytes,
		FirstLogicalID: reservation.FirstLogicalID + 1,
		LogicalIDCount: dataLogicalIDs,
	}
	return data, linked, nil
}

func linkStagingExtent(
	file *os.File,
	manifestStore *ManifestStore,
	manifest Manifest,
	reservation Reservation,
	pageSize uint32,
	publishedFileEnd uint64,
) (Manifest, error) {
	cfg := manifestStore.Config()
	totalBytes := reservation.Length
	extent := StagingExtent{
		Offset:         reservation.Offset,
		Length:         reservation.Length,
		FirstLogicalID: reservation.FirstLogicalID,
		LogicalIDCount: reservation.LogicalIDCount,
		DataBytes:      totalBytes - uint64(pageSize),
	}
	chainRef := PageRef{
		Offset:     reservation.Offset,
		LogicalID:  reservation.FirstLogicalID,
		Generation: manifest.TargetGeneration,
		Length:     pageSize,
		Kind:       cfg.Kinds.StagingChain,
	}
	if manifest.StagingChainSequence == ^uint64(0) ||
		manifest.StagingExtentCount == ^uint64(0) ||
		manifest.StagingAllocatedBytes > ^uint64(0)-totalBytes ||
		manifest.StagingUsedBytes > ^uint64(0)-totalBytes {
		return manifest, fmt.Errorf("%w: migration staging counter overflow", ErrInvalidWrite)
	}
	image := make([]byte, pageSize)
	_, err := EncodeStagingChainPage(
		image, manifest.StoreID, manifest.MigrationID, manifest.TargetGeneration,
		chainRef.LogicalID, manifest.StagingChainSequence+1,
		manifest.StagingChainTail, manifest.StagingExtentCount+1,
		manifest.StagingAllocatedBytes+totalBytes,
		manifest.StagingUsedBytes+totalBytes,
		[]StagingExtent{extent},
		cfg,
	)
	if err != nil {
		return manifest, err
	}
	if _, err := file.WriteAt(image, int64(chainRef.Offset)); err != nil {
		return manifest, err
	}
	if err := pageio.DataSync(file); err != nil {
		return manifest, err
	}
	linked := manifest
	linked.clearPendingExtent()
	linked.StagingChainTail = chainRef
	linked.StagingChainSequence++
	linked.StagingExtentCount++
	linked.StagingAllocatedBytes += totalBytes
	linked.StagingUsedBytes += totalBytes
	linked.TargetFileEnd = publishedFileEnd
	if err := manifestStore.Advance(linked); err != nil {
		return manifest, err
	}
	return manifestStore.Load()
}

// ResolvePendingExtent settles a staging growth interrupted after its manifest
// intent. It must run at open before anything can allocate, when the selected
// root's high waters still decide the reservation exactly.
func ResolvePendingExtent(
	file *os.File,
	manifestStore *ManifestStore,
	pageSize uint32,
	fileEnd, nextLogicalID uint64,
) error {
	manifest, err := manifestStore.Load()
	if err != nil || manifest.PendingExtentBytes == 0 {
		return err
	}
	if manifest.Phase.targetRequired() {
		return fmt.Errorf("%w: staging growth pending after the target was staged", ErrManifestCorrupt)
	}
	reservation, state, err := InspectPendingExtent(manifest, fileEnd, nextLogicalID, manifestStore.Config())
	if err != nil {
		return err
	}
	if state == PendingPublished {
		_, err = linkStagingExtent(file, manifestStore, manifest, reservation, pageSize, fileEnd)
		return err
	}
	abandoned := manifest
	abandoned.Phase = PhaseAbandoned
	abandoned.clearPendingExtent()
	abandoned.RetirementList = RetirementListHead{}
	abandoned.RetirementCursor = RetirementCursor{}
	return manifestStore.Advance(abandoned)
}

// InspectPendingExtent distinguishes a synced intent from a
// published-but-unlinked reservation using only authenticated manifest and
// state-root high waters.
func InspectPendingExtent(
	manifest Manifest, fileEnd, nextLogicalID uint64, cfg Config,
) (Reservation, PendingExtentState, error) {
	var reservation Reservation
	if manifest.PendingExtentBytes == 0 || !validStagingState(manifest, cfg) {
		return reservation, 0, fmt.Errorf("%w: no pending migration extent", ErrInvalidWrite)
	}
	reservation = Reservation{
		Offset:         manifest.PendingExtentOffset,
		Length:         manifest.PendingExtentBytes,
		FirstLogicalID: manifest.PendingFirstLogicalID,
		LogicalIDCount: manifest.PendingLogicalIDCount,
	}
	if fileEnd == reservation.Offset && nextLogicalID == reservation.FirstLogicalID {
		return reservation, PendingIntent, nil
	}
	if fileEnd == reservation.Offset+reservation.Length &&
		nextLogicalID == reservation.FirstLogicalID+reservation.LogicalIDCount {
		return reservation, PendingPublished, nil
	}
	return Reservation{}, 0, fmt.Errorf("%w: ambiguous migration extent high waters", ErrManifestCorrupt)
}
