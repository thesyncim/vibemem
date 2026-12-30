package genmigrate

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

const (
	// ManifestBytes is the fixed byte size of one durable manifest slot.
	ManifestBytes = 4096
	// ManifestHeaderBytes is the fixed header prefix before the variable cursor.
	ManifestHeaderBytes = 608
	// ManifestTrailerAt is the offset of the CRC-32C + complement trailer.
	ManifestTrailerAt = ManifestBytes - 8
	manifestMagic     = "SGMIGR00"
)

// Phase identifies the monotonic lifecycle phase of a generation migration.
type Phase uint8

const (
	// PhaseCopying copies source pages into staging extents.
	PhaseCopying Phase = iota + 1
	// PhaseCatchingUp reconciles concurrent mutations captured since the cut.
	PhaseCatchingUp
	// PhaseReady marks a complete staged target awaiting conditional install.
	PhaseReady
	// PhasePublished marks an installed target whose retirement list is draining.
	PhasePublished
	// PhaseAbandoned marks a migration whose target was never installed and
	// whose staging extents are freed through a retirement list of their own.
	PhaseAbandoned
)

func (p Phase) retiring() bool {
	return p == PhasePublished || p == PhaseAbandoned
}

func (p Phase) targetRequired() bool {
	return p == PhaseReady || p == PhasePublished
}

// Manifest is one bounded, restartable migration cut. Cursor is the last fully
// copied bytewise key; capture sequences delimit the ordered mutation suffix
// that must be applied before conditional publication.
type Manifest struct {
	StoreID                                                     [16]byte
	MigrationID                                                 [16]byte
	Phase                                                       Phase
	SourceGeneration                                            uint64
	TargetGeneration                                            uint64
	CapturedSequence                                            uint64
	AppliedSequence                                             uint64
	SourceFileEnd                                               uint64
	TargetFileEnd                                               uint64
	SourcePrimaryRoot, SourceExactIndexRoot, SourceCatalogHead  PageRef
	TargetPrimaryRoot, TargetExactIndexRoot, TargetCatalogHead  PageRef
	SourceCatalogBytes, SourceIndexCount                        uint32
	ManifestSequence                                            uint64
	StagingChainTail                                            PageRef
	StagingExtentCount, StagingAllocatedBytes, StagingUsedBytes uint64
	PendingExtentOffset, PendingExtentBytes                     uint64
	PendingFirstLogicalID, PendingLogicalIDCount                uint64
	StagingChainSequence                                        uint64
	SourceNextLogicalID                                         uint64
	RetirementList                                              RetirementListHead
	RetirementCursor                                            RetirementCursor
	RetirementOrdinal                                           uint64
	RetirementIntentGeneration                                  uint64
	RetirementIntentCursor                                      RetirementCursor
	RetirementIntentOrdinal                                     uint64
	Cursor                                                      []byte
}

func (m *Manifest) clearPendingExtent() {
	m.PendingExtentOffset, m.PendingExtentBytes = 0, 0
	m.PendingFirstLogicalID, m.PendingLogicalIDCount = 0, 0
}

func (m *Manifest) clearRetirementIntent() {
	m.RetirementIntentGeneration = 0
	m.RetirementIntentCursor = RetirementCursor{}
	m.RetirementIntentOrdinal = 0
}

// RetirementListWritten reports whether the manifest pins a retirement list.
func (m Manifest) RetirementListWritten() bool {
	return m.RetirementList.Tail != (PageRef{})
}

// RetirementDone reports whether every entry in the retirement list has been retired.
func (m Manifest) RetirementDone() bool {
	return m.RetirementListWritten() && m.RetirementCursor.Page == (PageRef{})
}

func validRetirementState(m Manifest, cfg Config) bool {
	list := m.RetirementList
	if list.Tail == (PageRef{}) {
		return list == (RetirementListHead{}) &&
			m.RetirementCursor == (RetirementCursor{}) &&
			m.RetirementOrdinal == 0 && m.RetirementIntentGeneration == 0 &&
			m.RetirementIntentCursor == (RetirementCursor{}) &&
			m.RetirementIntentOrdinal == 0 &&
			(m.Phase < PhaseReady || m.Phase == PhaseAbandoned)
	}
	if !validRoot(list.Tail, cfg.Kinds.RetirementList, true, cfg) ||
		list.Tail.Generation != m.TargetGeneration || list.Pages == 0 ||
		list.Entries < list.Pages || list.Start == 0 || list.Start > list.Tail.Offset ||
		m.Phase < PhaseReady ||
		!validCursor(m, m.RetirementCursor, m.RetirementOrdinal, cfg) ||
		(m.RetirementOrdinal != 0 && !m.Phase.retiring()) {
		return false
	}
	if m.RetirementIntentGeneration == 0 {
		return m.RetirementIntentCursor == (RetirementCursor{}) &&
			m.RetirementIntentOrdinal == 0
	}
	return m.Phase.retiring() &&
		m.RetirementIntentOrdinal > m.RetirementOrdinal &&
		validCursor(m, m.RetirementIntentCursor, m.RetirementIntentOrdinal, cfg)
}

func validCursor(m Manifest, cursor RetirementCursor, ordinal uint64, cfg Config) bool {
	if ordinal > m.RetirementList.Entries {
		return false
	}
	if cursor.Page == (PageRef{}) {
		return cursor.Entry == 0 && ordinal == m.RetirementList.Entries
	}
	return ordinal < m.RetirementList.Entries &&
		validRoot(cursor.Page, cfg.Kinds.RetirementList, true, cfg) &&
		cursor.Page.Generation == m.TargetGeneration &&
		cursor.Page.Offset >= m.RetirementList.Start &&
		cursor.Entry < uint64(RetirementListCapacity(cursor.Page.Length, cfg))
}

func validRoot(ref PageRef, kind PageKind, required bool, cfg Config) bool {
	if ref == (PageRef{}) {
		return !required
	}
	return ref.Offset != 0 && ref.LogicalID != 0 && ref.Generation != 0 &&
		ref.Length != 0 && cfg.validPhysicalPageSize(ref.Length) && ref.Kind == kind
}

func validPrimaryRoot(ref PageRef, required bool, cfg Config) bool {
	if ref == (PageRef{}) {
		return !required
	}
	if ref.Offset == 0 || ref.LogicalID == 0 || ref.Generation == 0 || ref.Length == 0 {
		return false
	}
	switch ref.Kind {
	case cfg.Kinds.PrimaryCatalog:
		return cfg.validPhysicalPageSize(ref.Length)
	case cfg.Kinds.PrimaryLeaf:
		q := cfg.quantum()
		return ref.LogicalID == cfg.PrimaryLeafLogicalIDBase &&
			ref.Length >= cfg.PrimaryLeafMinBytes &&
			ref.Length <= cfg.PrimaryLeafMaxBytes &&
			q != 0 && ref.Length%q == 0
	default:
		return false
	}
}

func validStagingState(m Manifest, cfg Config) bool {
	tailAbsent := m.StagingChainTail == (PageRef{})
	countsAbsent := m.StagingExtentCount == 0 && m.StagingAllocatedBytes == 0 &&
		m.StagingUsedBytes == 0 && m.StagingChainSequence == 0
	mask := uint64(cfg.quantum()) - 1
	if tailAbsent != countsAbsent || m.StagingUsedBytes > m.StagingAllocatedBytes ||
		(!tailAbsent && !validRoot(m.StagingChainTail, cfg.Kinds.StagingChain, true, cfg)) ||
		m.StagingChainTail.Generation > m.TargetGeneration ||
		(m.PendingExtentOffset == 0) != (m.PendingExtentBytes == 0) ||
		(m.PendingExtentOffset == 0) != (m.PendingFirstLogicalID == 0) ||
		(m.PendingExtentOffset == 0) != (m.PendingLogicalIDCount == 0) ||
		m.PendingExtentOffset&mask != 0 || m.PendingExtentBytes&mask != 0 ||
		m.PendingExtentOffset > ^uint64(0)-m.PendingExtentBytes ||
		m.PendingFirstLogicalID > ^uint64(0)-m.PendingLogicalIDCount ||
		(m.PendingExtentBytes != 0 && m.Phase == PhasePublished) {
		return false
	}
	return true
}

func validManifestFields(m Manifest, cursorBytes int, cfg Config) bool {
	return m.StoreID != ([16]byte{}) && m.MigrationID != ([16]byte{}) &&
		m.Phase >= PhaseCopying && m.Phase <= PhaseAbandoned &&
		m.SourceGeneration != 0 && m.TargetGeneration > m.SourceGeneration &&
		m.AppliedSequence <= m.CapturedSequence && cursorBytes >= 0 &&
		cursorBytes <= ManifestTrailerAt-ManifestHeaderBytes &&
		validPrimaryRoot(m.SourcePrimaryRoot, true, cfg) &&
		validRoot(m.SourceExactIndexRoot, cfg.Kinds.PrimaryExact, false, cfg) &&
		validRoot(m.SourceCatalogHead, cfg.Kinds.CatalogSegment, false, cfg) &&
		validPrimaryRoot(m.TargetPrimaryRoot, m.Phase.targetRequired(), cfg) &&
		validRoot(m.TargetExactIndexRoot, cfg.Kinds.PrimaryExact, false, cfg) &&
		validRoot(m.TargetCatalogHead, cfg.Kinds.CatalogSegment, false, cfg) &&
		(m.SourceCatalogBytes == 0) == (m.SourceCatalogHead == (PageRef{})) &&
		(m.SourceIndexCount == 0) == (m.SourceExactIndexRoot == (PageRef{})) &&
		validRetirementState(m, cfg) &&
		validStagingState(m, cfg) &&
		m.SourcePrimaryRoot.Generation <= m.SourceGeneration &&
		m.TargetPrimaryRoot.Generation <= m.TargetGeneration
}

// EncodeManifest serializes m into dst using the canonical 4,096-byte SGMIGR00
// layout sealed with CRC-32C and its bitwise complement. It performs zero heap
// allocations.
func EncodeManifest(dst []byte, m Manifest, cfg Config) ([]byte, error) {
	if len(dst) < ManifestBytes || !validManifestFields(m, len(m.Cursor), cfg) {
		return nil, fmt.Errorf("%w: fields", ErrInvalidWrite)
	}
	image := dst[:ManifestBytes]
	clear(image)
	copy(image[:8], manifestMagic)
	binary.LittleEndian.PutUint32(image[8:12], cfg.FormatVersion)
	image[12] = byte(m.Phase)
	copy(image[16:32], m.StoreID[:])
	copy(image[32:48], m.MigrationID[:])
	binary.LittleEndian.PutUint64(image[48:56], m.SourceGeneration)
	binary.LittleEndian.PutUint64(image[56:64], m.TargetGeneration)
	binary.LittleEndian.PutUint64(image[64:72], m.CapturedSequence)
	binary.LittleEndian.PutUint64(image[72:80], m.AppliedSequence)
	binary.LittleEndian.PutUint64(image[80:88], m.SourceFileEnd)
	binary.LittleEndian.PutUint64(image[88:96], m.TargetFileEnd)
	EncodePageRef(image[128:160], m.SourcePrimaryRoot)
	EncodePageRef(image[160:192], m.SourceExactIndexRoot)
	EncodePageRef(image[192:224], m.SourceCatalogHead)
	EncodePageRef(image[224:256], m.TargetPrimaryRoot)
	EncodePageRef(image[256:288], m.TargetExactIndexRoot)
	EncodePageRef(image[288:320], m.TargetCatalogHead)
	binary.LittleEndian.PutUint32(image[320:324], uint32(len(m.Cursor)))
	binary.LittleEndian.PutUint32(image[324:328], m.SourceCatalogBytes)
	binary.LittleEndian.PutUint32(image[328:332], m.SourceIndexCount)
	binary.LittleEndian.PutUint64(image[336:344], m.ManifestSequence)
	binary.LittleEndian.PutUint64(image[344:352], m.RetirementOrdinal)
	binary.LittleEndian.PutUint64(image[352:360], m.RetirementList.Entries)
	binary.LittleEndian.PutUint64(image[360:368], m.RetirementList.Start)
	EncodePageRef(image[368:400], m.StagingChainTail)
	binary.LittleEndian.PutUint64(image[400:408], m.StagingExtentCount)
	binary.LittleEndian.PutUint64(image[408:416], m.StagingAllocatedBytes)
	binary.LittleEndian.PutUint64(image[416:424], m.StagingUsedBytes)
	binary.LittleEndian.PutUint64(image[424:432], m.PendingExtentOffset)
	binary.LittleEndian.PutUint64(image[432:440], m.PendingExtentBytes)
	binary.LittleEndian.PutUint64(image[440:448], m.PendingFirstLogicalID)
	binary.LittleEndian.PutUint64(image[448:456], m.PendingLogicalIDCount)
	binary.LittleEndian.PutUint64(image[456:464], m.StagingChainSequence)
	binary.LittleEndian.PutUint64(image[464:472], m.SourceNextLogicalID)
	EncodePageRef(image[472:504], m.RetirementList.Tail)
	binary.LittleEndian.PutUint64(image[504:512], m.RetirementList.Pages)
	EncodePageRef(image[512:544], m.RetirementCursor.Page)
	binary.LittleEndian.PutUint64(image[544:552], m.RetirementCursor.Entry)
	binary.LittleEndian.PutUint64(image[552:560], m.RetirementIntentGeneration)
	binary.LittleEndian.PutUint64(image[560:568], m.RetirementIntentOrdinal)
	EncodePageRef(image[568:600], m.RetirementIntentCursor.Page)
	binary.LittleEndian.PutUint64(image[600:608], m.RetirementIntentCursor.Entry)
	copy(image[ManifestHeaderBytes:], m.Cursor)
	cfg.sealTrailer(image, ManifestTrailerAt)
	return image, nil
}

// OpenManifest validates and decodes a canonical 4,096-byte SGMIGR00 manifest.
// The returned Cursor aliases src. It performs zero heap allocations.
func OpenManifest(src []byte, cfg Config) (Manifest, error) {
	var m Manifest
	if len(src) != ManifestBytes ||
		!bytes.Equal(src[:8], []byte(manifestMagic)) ||
		binary.LittleEndian.Uint32(src[8:12]) != cfg.FormatVersion {
		return m, ErrManifestCorrupt
	}
	if !cfg.checksumOK(src, ManifestTrailerAt) {
		return m, ErrManifestCorrupt
	}
	m.Phase = Phase(src[12])
	copy(m.StoreID[:], src[16:32])
	copy(m.MigrationID[:], src[32:48])
	m.SourceGeneration = binary.LittleEndian.Uint64(src[48:56])
	m.TargetGeneration = binary.LittleEndian.Uint64(src[56:64])
	m.CapturedSequence = binary.LittleEndian.Uint64(src[64:72])
	m.AppliedSequence = binary.LittleEndian.Uint64(src[72:80])
	m.SourceFileEnd = binary.LittleEndian.Uint64(src[80:88])
	m.TargetFileEnd = binary.LittleEndian.Uint64(src[88:96])
	m.SourcePrimaryRoot = DecodePageRef(src[128:160])
	m.SourceExactIndexRoot = DecodePageRef(src[160:192])
	m.SourceCatalogHead = DecodePageRef(src[192:224])
	m.TargetPrimaryRoot = DecodePageRef(src[224:256])
	m.TargetExactIndexRoot = DecodePageRef(src[256:288])
	m.TargetCatalogHead = DecodePageRef(src[288:320])
	m.SourceCatalogBytes = binary.LittleEndian.Uint32(src[324:328])
	m.SourceIndexCount = binary.LittleEndian.Uint32(src[328:332])
	m.ManifestSequence = binary.LittleEndian.Uint64(src[336:344])
	m.RetirementOrdinal = binary.LittleEndian.Uint64(src[344:352])
	m.RetirementList.Entries = binary.LittleEndian.Uint64(src[352:360])
	m.RetirementList.Start = binary.LittleEndian.Uint64(src[360:368])
	m.StagingChainTail = DecodePageRef(src[368:400])
	m.StagingExtentCount = binary.LittleEndian.Uint64(src[400:408])
	m.StagingAllocatedBytes = binary.LittleEndian.Uint64(src[408:416])
	m.StagingUsedBytes = binary.LittleEndian.Uint64(src[416:424])
	m.PendingExtentOffset = binary.LittleEndian.Uint64(src[424:432])
	m.PendingExtentBytes = binary.LittleEndian.Uint64(src[432:440])
	m.PendingFirstLogicalID = binary.LittleEndian.Uint64(src[440:448])
	m.PendingLogicalIDCount = binary.LittleEndian.Uint64(src[448:456])
	m.StagingChainSequence = binary.LittleEndian.Uint64(src[456:464])
	m.SourceNextLogicalID = binary.LittleEndian.Uint64(src[464:472])
	m.RetirementList.Tail = DecodePageRef(src[472:504])
	m.RetirementList.Pages = binary.LittleEndian.Uint64(src[504:512])
	m.RetirementCursor.Page = DecodePageRef(src[512:544])
	m.RetirementCursor.Entry = binary.LittleEndian.Uint64(src[544:552])
	m.RetirementIntentGeneration = binary.LittleEndian.Uint64(src[552:560])
	m.RetirementIntentOrdinal = binary.LittleEndian.Uint64(src[560:568])
	m.RetirementIntentCursor.Page = DecodePageRef(src[568:600])
	m.RetirementIntentCursor.Entry = binary.LittleEndian.Uint64(src[600:608])
	cursorBytes := int(binary.LittleEndian.Uint32(src[320:324]))
	if !validManifestFields(m, cursorBytes, cfg) ||
		!allZero(src[96:128]) || !allZero(src[332:336]) ||
		!allZero(src[ManifestHeaderBytes+cursorBytes:ManifestTrailerAt]) {
		return Manifest{}, ErrManifestCorrupt
	}
	m.Cursor = src[ManifestHeaderBytes : ManifestHeaderBytes+cursorBytes]
	return m, nil
}

// ValidateAdvance rejects rollback or identity substitution before a newer
// manifest record is made durable.
func ValidateAdvance(previous, next Manifest, cfg Config) error {
	// Until its abandon list is recorded, an Abandoned manifest may drop a list
	// written for a target that was never installed and a growth intent whose
	// root never published; the abandon list replaces them.
	abandoning := next.Phase == PhaseAbandoned && !next.RetirementListWritten() &&
		!(previous.Phase == PhaseAbandoned && previous.RetirementListWritten())
	if previous.StoreID != next.StoreID || previous.MigrationID != next.MigrationID ||
		previous.SourceGeneration != next.SourceGeneration ||
		previous.TargetGeneration != next.TargetGeneration || next.Phase < previous.Phase ||
		next.CapturedSequence < previous.CapturedSequence ||
		next.AppliedSequence < previous.AppliedSequence ||
		next.AppliedSequence > next.CapturedSequence ||
		next.SourceFileEnd != previous.SourceFileEnd ||
		next.SourceNextLogicalID != previous.SourceNextLogicalID ||
		next.SourcePrimaryRoot != previous.SourcePrimaryRoot ||
		next.SourceExactIndexRoot != previous.SourceExactIndexRoot ||
		next.SourceCatalogHead != previous.SourceCatalogHead ||
		next.SourceCatalogBytes != previous.SourceCatalogBytes ||
		next.SourceIndexCount != previous.SourceIndexCount ||
		(previous.ManifestSequence != 0 && next.ManifestSequence <= previous.ManifestSequence) ||
		next.RetirementOrdinal < previous.RetirementOrdinal ||
		(previous.RetirementListWritten() && !abandoning && next.RetirementList != previous.RetirementList) ||
		(previous.RetirementListWritten() && !abandoning &&
			next.RetirementOrdinal == previous.RetirementOrdinal &&
			next.RetirementCursor != previous.RetirementCursor) ||
		!validRetirementState(next, cfg) ||
		previous.TargetPrimaryRoot != (PageRef{}) && next.TargetPrimaryRoot != previous.TargetPrimaryRoot ||
		previous.TargetExactIndexRoot != (PageRef{}) && next.TargetExactIndexRoot != previous.TargetExactIndexRoot ||
		previous.TargetCatalogHead != (PageRef{}) && next.TargetCatalogHead != previous.TargetCatalogHead ||
		!validPrimaryRoot(next.SourcePrimaryRoot, true, cfg) ||
		!validPrimaryRoot(next.TargetPrimaryRoot, next.Phase.targetRequired(), cfg) ||
		next.SourcePrimaryRoot.Generation > next.SourceGeneration ||
		next.TargetPrimaryRoot.Generation > next.TargetGeneration ||
		next.TargetFileEnd < previous.TargetFileEnd ||
		next.StagingExtentCount < previous.StagingExtentCount ||
		next.StagingAllocatedBytes < previous.StagingAllocatedBytes ||
		next.StagingUsedBytes < previous.StagingUsedBytes ||
		next.StagingChainSequence < previous.StagingChainSequence ||
		(previous.StagingChainTail != (PageRef{}) &&
			next.StagingExtentCount == previous.StagingExtentCount &&
			next.StagingChainTail != previous.StagingChainTail) ||
		(next.StagingExtentCount > previous.StagingExtentCount &&
			(next.StagingChainTail == previous.StagingChainTail ||
				next.StagingChainSequence <= previous.StagingChainSequence)) ||
		(previous.PendingExtentBytes != 0 && next.PendingExtentBytes != 0 &&
			(next.PendingExtentOffset != previous.PendingExtentOffset ||
				next.PendingExtentBytes != previous.PendingExtentBytes ||
				next.PendingFirstLogicalID != previous.PendingFirstLogicalID ||
				next.PendingLogicalIDCount != previous.PendingLogicalIDCount)) ||
		(previous.PendingExtentBytes != 0 && next.PendingExtentBytes == 0 && !abandoning &&
			next.StagingExtentCount == previous.StagingExtentCount) ||
		!validStagingState(next, cfg) ||
		(next.Phase == PhaseCopying &&
			bytes.Compare(next.Cursor, previous.Cursor) < 0) ||
		(next.Phase.targetRequired() &&
			next.AppliedSequence != next.CapturedSequence) {
		return fmt.Errorf("%w: non-monotonic advance", ErrInvalidWrite)
	}
	return nil
}
