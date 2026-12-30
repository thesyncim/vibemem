package genmigrate

import (
	"encoding/binary"
	"fmt"
	"os"
	"slices"
)

const (
	retirementListHeaderBytes = 80
	retirementEntryBytes      = 16
)

// RetirementListCapacity returns the number of entries one list page of
// pageSize bytes holds under cfg.
func RetirementListCapacity(pageSize uint32, cfg Config) int {
	overhead := uint64(cfg.PageHeaderSize) + uint64(cfg.PageTrailerSize) + retirementListHeaderBytes
	if uint64(pageSize) <= overhead || uint64(pageSize) > uint64(^uint(0)>>1) {
		return 0
	}
	return int((uint64(pageSize) - overhead) / retirementEntryBytes)
}

// RetirementCursor names the next list entry to retire: entry Entry of list
// page Page. A zero Page means the list is exhausted.
type RetirementCursor struct {
	Page  PageRef
	Entry uint64
}

// RetirementListHead is the durable description of one written retirement list,
// recorded in the migration manifest.
type RetirementListHead struct {
	Tail    PageRef
	Pages   uint64
	Entries uint64
	// Start is the file offset at which the list's own staging extents begin;
	// every staging extent at or past it holds only list pages and padding.
	Start uint64
}

// NormalizeRetirements sorts extents by offset and merges adjacent ones.
// Overlaps mean the same physical space was collected twice and fail with
// ErrManifestCorrupt rather than being merged silently.
func NormalizeRetirements(extents []FreeExtent, quantum uint32) ([]FreeExtent, error) {
	if quantum == 0 {
		return nil, fmt.Errorf("%w: retirement quantum", ErrInvalidWrite)
	}
	slices.SortFunc(extents, func(a, b FreeExtent) int {
		switch {
		case a.Offset < b.Offset:
			return -1
		case a.Offset > b.Offset:
			return 1
		default:
			return 0
		}
	})
	out := extents[:0]
	for _, extent := range extents {
		if extent.Offset == 0 || extent.Length == 0 ||
			extent.Offset%uint64(quantum) != 0 || extent.Length%uint64(quantum) != 0 ||
			extent.Offset > ^uint64(0)-extent.Length {
			return nil, fmt.Errorf("%w: retirement extent [%d,+%d)", ErrInvalidWrite, extent.Offset, extent.Length)
		}
		if n := len(out); n != 0 {
			last := &out[n-1]
			end := last.Offset + last.Length
			if extent.Offset < end {
				return nil, fmt.Errorf("%w: retirement extents [%d,%d) and [%d,%d) overlap",
					ErrManifestCorrupt, last.Offset, end,
					extent.Offset, extent.Offset+extent.Length)
			}
			if extent.Offset == end {
				last.Length += extent.Length
				continue
			}
		}
		out = append(out, FreeExtent{Offset: extent.Offset, Length: extent.Length})
	}
	return out, nil
}

// WriteRetirementList writes normalized extents as backward-linked list pages
// through sink, which must allocate in staging space holding nothing else, and
// returns the list head. The caller syncs the sink.
func WriteRetirementList(
	sink BuildSink,
	migrationID [16]byte,
	pageSize uint32,
	start uint64,
	extents []FreeExtent,
	cfg Config,
) (RetirementListHead, error) {
	head := RetirementListHead{Start: start}
	capacity := RetirementListCapacity(pageSize, cfg)
	if sink == nil || migrationID == ([16]byte{}) || capacity <= 0 || len(extents) == 0 || start == 0 {
		return head, fmt.Errorf("%w: migration retirement list", ErrInvalidWrite)
	}
	var cumulativeBytes uint64
	for at := 0; at < len(extents); at += capacity {
		chunk := extents[at:min(at+capacity, len(extents))]
		page, err := sink.AllocatePage(cfg.Kinds.RetirementList, pageSize, 0)
		if err != nil {
			return head, err
		}
		ref := page.Ref()
		if ref.Offset < start {
			return head, fmt.Errorf("%w: retirement list page below its staging start", ErrInvalidWrite)
		}
		payload, err := cfg.initPage(page.Bytes(), PageHeader{
			StoreID:       sink.StoreIdentity(),
			Generation:    ref.Generation,
			LogicalID:     ref.LogicalID,
			PageSize:      pageSize,
			PayloadLength: uint32(retirementListHeaderBytes + len(chunk)*retirementEntryBytes),
			Kind:          cfg.Kinds.RetirementList,
		})
		if err != nil {
			return head, err
		}
		binary.LittleEndian.PutUint32(payload[0:4], cfg.FormatVersion)
		binary.LittleEndian.PutUint32(payload[4:8], uint32(len(chunk)))
		binary.LittleEndian.PutUint64(payload[8:16], head.Pages+1)
		copy(payload[16:32], migrationID[:])
		EncodePageRef(payload[32:64], head.Tail)
		for index, extent := range chunk {
			if cumulativeBytes > ^uint64(0)-extent.Length {
				return head, fmt.Errorf("%w: retirement byte count overflow", ErrInvalidWrite)
			}
			entry := payload[retirementListHeaderBytes+index*retirementEntryBytes:]
			binary.LittleEndian.PutUint64(entry[0:8], extent.Offset)
			binary.LittleEndian.PutUint64(entry[8:16], extent.Length)
			cumulativeBytes += extent.Length
		}
		binary.LittleEndian.PutUint64(payload[64:72], head.Entries+uint64(len(chunk)))
		binary.LittleEndian.PutUint64(payload[72:80], cumulativeBytes)
		if err := cfg.sealInitialized(page.Bytes()); err != nil {
			return head, err
		}
		if err := page.Stage(); err != nil {
			return head, err
		}
		head.Tail = ref
		head.Pages++
		head.Entries += uint64(len(chunk))
	}
	return head, nil
}

// RetirementListPage is one authenticated retirement list page.
type RetirementListPage struct {
	Previous          PageRef
	Sequence          uint64
	CumulativeEntries uint64
	CumulativeBytes   uint64
	Bytes, First, End uint64
	entries           []byte
}

func (older RetirementListPage) follows(newer RetirementListPage) bool {
	return older.Sequence < newer.Sequence &&
		newer.Sequence-older.Sequence == 1 &&
		older.CumulativeEntries <= newer.CumulativeEntries &&
		newer.CumulativeEntries-older.CumulativeEntries == uint64(newer.Len()) &&
		older.CumulativeBytes <= newer.CumulativeBytes &&
		newer.CumulativeBytes-older.CumulativeBytes == newer.Bytes &&
		older.End < newer.First
}

// Len returns the number of entries stored on this page.
func (p RetirementListPage) Len() int {
	return len(p.entries) / retirementEntryBytes
}

// Entry decodes the index-th extent entry on this page.
func (p RetirementListPage) Entry(index int) FreeExtent {
	at := p.entries[index*retirementEntryBytes:]
	return FreeExtent{
		Offset: binary.LittleEndian.Uint64(at[0:8]),
		Length: binary.LittleEndian.Uint64(at[8:16]),
	}
}

type retirementListWalk struct {
	file     *os.File
	manifest Manifest
	scratch  []byte
	cfg      Config
	newer    RetirementListPage
	started  bool
}

func (w *retirementListWalk) read(ref PageRef) (RetirementListPage, error) {
	page, err := readRetirementListPage(w.file, w.manifest, ref, w.scratch, w.cfg)
	if err != nil {
		return page, err
	}
	if w.started && !page.follows(w.newer) {
		return RetirementListPage{}, fmt.Errorf(
			"%w: retirement list page %d does not precede page %d",
			ErrManifestCorrupt, page.Sequence, w.newer.Sequence,
		)
	}
	w.newer, w.started = page, true
	return page, nil
}

// OpenRetirementListPage authenticates one retirement list page belonging to manifest.
func OpenRetirementListPage(
	src []byte, ref PageRef, manifest Manifest, pageSize uint32, cfg Config,
) (RetirementListPage, error) {
	var view RetirementListPage
	if ref.Kind != cfg.Kinds.RetirementList || ref.Length != pageSize ||
		!cfg.validPhysicalPageSize(pageSize) || len(src) != int(pageSize) ||
		ref.Generation != manifest.TargetGeneration ||
		ref.Offset < manifest.RetirementList.Start {
		return view, ErrManifestCorrupt
	}
	header, payload, err := cfg.openPage(src)
	if err != nil || header.StoreID != manifest.StoreID || header.Generation != ref.Generation ||
		header.LogicalID != ref.LogicalID || header.Kind != ref.Kind ||
		len(payload) < retirementListHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != cfg.FormatVersion ||
		[16]byte(payload[16:32]) != manifest.MigrationID {
		return view, ErrManifestCorrupt
	}
	count := int(binary.LittleEndian.Uint32(payload[4:8]))
	view.Sequence = binary.LittleEndian.Uint64(payload[8:16])
	view.Previous = DecodePageRef(payload[32:64])
	view.CumulativeEntries = binary.LittleEndian.Uint64(payload[64:72])
	view.CumulativeBytes = binary.LittleEndian.Uint64(payload[72:80])
	if count == 0 || count > RetirementListCapacity(pageSize, cfg) ||
		len(payload) != retirementListHeaderBytes+count*retirementEntryBytes ||
		view.Sequence == 0 || (view.Sequence == 1) != (view.Previous == (PageRef{})) ||
		view.CumulativeEntries < uint64(count) ||
		(view.Sequence == 1 && view.CumulativeEntries != uint64(count)) {
		return RetirementListPage{}, ErrManifestCorrupt
	}
	view.entries = payload[retirementListHeaderBytes:]
	quantum := uint64(pageSize)
	var end, totalBytes uint64
	for index := range count {
		extent := view.Entry(index)
		if extent.Offset == 0 || extent.Length == 0 || extent.Offset%quantum != 0 ||
			extent.Length%quantum != 0 || extent.Offset > ^uint64(0)-extent.Length ||
			extent.Offset <= end && index != 0 || totalBytes > ^uint64(0)-extent.Length {
			return RetirementListPage{}, ErrManifestCorrupt
		}
		if index == 0 {
			view.First = extent.Offset
		}
		end = extent.Offset + extent.Length
		totalBytes += extent.Length
	}
	if view.CumulativeBytes < totalBytes || (view.Sequence == 1 && view.CumulativeBytes != totalBytes) {
		return RetirementListPage{}, ErrManifestCorrupt
	}
	view.Bytes, view.End = totalBytes, end
	return view, nil
}

func readRetirementListPage(
	file *os.File, manifest Manifest, ref PageRef, scratch []byte, cfg Config,
) (RetirementListPage, error) {
	pageSize := manifest.RetirementList.Tail.Length
	if file == nil || !cfg.validPhysicalPageSize(pageSize) || len(scratch) < int(pageSize) {
		return RetirementListPage{}, fmt.Errorf("%w: retirement list read", ErrInvalidWrite)
	}
	image := scratch[:pageSize]
	if _, err := file.ReadAt(image, int64(ref.Offset)); err != nil {
		return RetirementListPage{}, err
	}
	view, err := OpenRetirementListPage(image, ref, manifest, pageSize, cfg)
	if err != nil {
		return view, err
	}
	if ref == manifest.RetirementList.Tail &&
		(view.Sequence != manifest.RetirementList.Pages ||
			view.CumulativeEntries != manifest.RetirementList.Entries) {
		return RetirementListPage{}, ErrManifestCorrupt
	}
	return view, nil
}

// AppendRetirementBatch appends at most limit list entries starting at cursor to
// dst and returns the advanced cursor.
func AppendRetirementBatch(
	dst []FreeExtent,
	file *os.File,
	manifest Manifest,
	cursor RetirementCursor,
	limit int,
	scratch []byte,
	cfg Config,
) ([]FreeExtent, RetirementCursor, error) {
	if manifest.RetirementList.Tail == (PageRef{}) || limit <= 0 {
		return dst, cursor, fmt.Errorf("%w: retirement batch", ErrInvalidWrite)
	}
	walk := retirementListWalk{file: file, manifest: manifest, scratch: scratch, cfg: cfg}
	for added := 0; cursor.Page != (PageRef{}) && added < limit; {
		page, err := walk.read(cursor.Page)
		if err != nil {
			return dst, cursor, err
		}
		if cursor.Entry >= uint64(page.Len()) {
			return dst, cursor, ErrManifestCorrupt
		}
		for ; cursor.Entry < uint64(page.Len()) && added < limit; cursor.Entry++ {
			dst = append(dst, page.Entry(int(cursor.Entry)))
			added++
		}
		if cursor.Entry == uint64(page.Len()) {
			cursor = RetirementCursor{Page: page.Previous}
		}
	}
	return dst, cursor, nil
}

// VisitRetirementList visits every list entry not yet retired starting at
// cursor, newest page first.
func VisitRetirementList(
	file *os.File,
	manifest Manifest,
	cursor RetirementCursor,
	scratch []byte,
	cfg Config,
	visit func(FreeExtent) error,
) error {
	if visit == nil {
		return fmt.Errorf("%w: retirement list visitor", ErrInvalidWrite)
	}
	walk := retirementListWalk{file: file, manifest: manifest, scratch: scratch, cfg: cfg}
	for cursor.Page != (PageRef{}) {
		page, err := walk.read(cursor.Page)
		if err != nil {
			return err
		}
		if cursor.Entry >= uint64(page.Len()) {
			return ErrManifestCorrupt
		}
		for index := int(cursor.Entry); index < page.Len(); index++ {
			if err := visit(page.Entry(index)); err != nil {
				return err
			}
		}
		cursor = RetirementCursor{Page: page.Previous}
	}
	return nil
}

func appendStagingChainExtents(
	dst []FreeExtent,
	file *os.File,
	manifest Manifest,
	scratch []byte,
	op string,
	minOffset, retiredGeneration uint64,
	cfg Config,
) ([]FreeExtent, error) {
	err := walkStagingChain(
		file, manifest, scratch, op, minOffset, cfg,
		func(_ PageRef, view StagingChainPageView) error {
			it := view.Iterator()
			for {
				extent, ok := it.Next()
				if !ok {
					return nil
				}
				if minOffset != 0 && extent.Offset < minOffset {
					return ErrManifestCorrupt
				}
				dst = append(dst, FreeExtent{
					Offset:            extent.Offset,
					Length:            extent.Length,
					RetiredGeneration: retiredGeneration,
				})
			}
		},
	)
	return dst, err
}

// AppendListExtents appends the staging extents allocated at or past
// manifest.RetirementList.Start.
func AppendListExtents(
	dst []FreeExtent, file *os.File, manifest Manifest, scratch []byte, cfg Config,
) ([]FreeExtent, error) {
	if manifest.RetirementList.Start == 0 {
		return dst, fmt.Errorf("%w: migration list extents", ErrInvalidWrite)
	}
	return appendStagingChainExtents(dst, file, manifest, scratch, "migration list extents", manifest.RetirementList.Start, 0, cfg)
}

// AppendChainLinks appends the chain link page of every staging extent so they
// can be included on a retirement list before any extent is freed.
func AppendChainLinks(
	dst []FreeExtent, file *os.File, manifest Manifest, scratch []byte, cfg Config,
) ([]FreeExtent, error) {
	err := walkStagingChain(
		file, manifest, scratch, "migration chain links", 0, cfg,
		func(chain PageRef, _ StagingChainPageView) error {
			dst = append(dst, FreeExtent{Offset: chain.Offset, Length: uint64(chain.Length)})
			return nil
		},
	)
	return dst, err
}
