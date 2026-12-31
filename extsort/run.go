// Package extsort implements a pure-Go, zero-CGO, zero-unsafe external
// merge-sort engine for ordered (IndexID, Key, TileID, Mask) bitmask records
// stored in contiguous sequences of fixed-size authenticated run pages.
//
// Callers supply a PageCodec to frame pages with their own header, trailer,
// checksum, and key validation rules, or use DefaultCodec for a standalone
// CRC32C-authenticated page format.
package extsort

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	// DefaultFormatVersion is the format version written by DefaultCodec.
	DefaultFormatVersion = uint32(1)
	// DefaultMaxKeyBytes is the default maximum key length accepted by DefaultCodec.
	DefaultMaxKeyBytes = 512

	defaultHeaderBytes  = 40
	defaultTrailerBytes = 4

	runHeaderBytes = 32
	runRecordBytes = 20
	runFlagLast    = uint32(1)
)

var (
	// ErrInvalidWrite reports invalid builder, sink, record, or page arguments.
	ErrInvalidWrite = errors.New("extsort: invalid write")
	// ErrCorruptRun reports malformed, truncated, out-of-order, or misidentified run pages.
	ErrCorruptRun = errors.New("extsort: corrupt run page")

	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
)

// PageRef identifies one fixed-size physical run page.
type PageRef struct {
	Offset     uint64
	LogicalID  uint64
	Generation uint64
	Length     uint32
	Kind       uint16
}

// PageHeader carries the authenticated identity and payload length of a run page.
type PageHeader struct {
	StoreID       [16]byte
	Generation    uint64
	LogicalID     uint64
	PageSize      uint32
	PayloadLength uint32
	Kind          uint16
}

// Record is one ordered posting-mask tuple. Duplicate (IndexID, Key, TileID)
// tuples are coalesced by bitwise ORing Mask.
type Record struct {
	IndexID uint32
	Key     []byte
	TileID  uint32
	Mask    uint64
}

// CompareRecord orders records strictly by (IndexID, Key, TileID).
func CompareRecord(a, b Record) int {
	if a.IndexID != b.IndexID {
		if a.IndexID < b.IndexID {
			return -1
		}
		return 1
	}
	if cmp := bytes.Compare(a.Key, b.Key); cmp != 0 {
		return cmp
	}
	if a.TileID != b.TileID {
		if a.TileID < b.TileID {
			return -1
		}
		return 1
	}
	return 0
}

// PageCodec plugs page framing, authentication, and key validation into extsort.
type PageCodec struct {
	HeaderSize    int
	TrailerSize   int
	FormatVersion uint32
	PageKind      uint16
	MaxKeyBytes   int
	ValidPageSize func(uint32) bool
	ValidateKey   func([]byte) bool
	InitPage      func(dst []byte, hdr PageHeader) ([]byte, error)
	SealPage      func(dst []byte) error
	OpenPage      func(src []byte) (PageHeader, []byte, error)
}

// DefaultCodec returns a self-contained CRC32C-authenticated PageCodec.
func DefaultCodec() PageCodec {
	return PageCodec{
		HeaderSize:    defaultHeaderBytes,
		TrailerSize:   defaultTrailerBytes,
		FormatVersion: DefaultFormatVersion,
		PageKind:      1,
		MaxKeyBytes:   DefaultMaxKeyBytes,
		ValidPageSize: validPowerOfTwoPageSize,
		ValidateKey:   func(k []byte) bool { return len(k) > 0 && len(k) <= DefaultMaxKeyBytes },
		InitPage:      defaultInitPage,
		SealPage:      defaultSealPage,
		OpenPage:      defaultOpenPage,
	}
}

func (c PageCodec) normalized() (PageCodec, error) {
	if c.HeaderSize == 0 && c.TrailerSize == 0 && c.InitPage == nil && c.OpenPage == nil && c.SealPage == nil {
		return DefaultCodec(), nil
	}
	if c.HeaderSize < 0 || c.TrailerSize < 0 || c.InitPage == nil || c.OpenPage == nil || c.SealPage == nil {
		return PageCodec{}, fmt.Errorf("%w: incomplete page codec", ErrInvalidWrite)
	}
	if c.FormatVersion == 0 {
		c.FormatVersion = DefaultFormatVersion
	}
	if c.MaxKeyBytes <= 0 {
		c.MaxKeyBytes = DefaultMaxKeyBytes
	}
	if c.MaxKeyBytes > math.MaxUint16 {
		return PageCodec{}, fmt.Errorf("%w: max key bytes", ErrInvalidWrite)
	}
	if c.ValidPageSize == nil {
		c.ValidPageSize = validPowerOfTwoPageSize
	}
	if c.ValidateKey == nil {
		maxKey := c.MaxKeyBytes
		c.ValidateKey = func(k []byte) bool { return len(k) > 0 && len(k) <= maxKey }
	}
	return c, nil
}

func validPowerOfTwoPageSize(n uint32) bool {
	return n >= 512 && n&(n-1) == 0
}

func defaultInitPage(dst []byte, hdr PageHeader) ([]byte, error) {
	if len(dst) < defaultHeaderBytes+defaultTrailerBytes || hdr.PageSize != uint32(len(dst)) {
		return nil, ErrInvalidWrite
	}
	if int(hdr.PayloadLength) > len(dst)-defaultHeaderBytes-defaultTrailerBytes {
		return nil, ErrInvalidWrite
	}
	clear(dst[:defaultHeaderBytes])
	binary.LittleEndian.PutUint32(dst[0:4], hdr.PayloadLength)
	binary.LittleEndian.PutUint16(dst[4:6], hdr.Kind)
	binary.LittleEndian.PutUint64(dst[8:16], hdr.Generation)
	binary.LittleEndian.PutUint64(dst[16:24], hdr.LogicalID)
	copy(dst[24:40], hdr.StoreID[:])
	return dst[defaultHeaderBytes : defaultHeaderBytes+int(hdr.PayloadLength)], nil
}

func defaultSealPage(dst []byte) error {
	if len(dst) < defaultHeaderBytes+defaultTrailerBytes {
		return ErrInvalidWrite
	}
	sum := crc32.Checksum(dst[:len(dst)-defaultTrailerBytes], crc32cTable)
	binary.LittleEndian.PutUint32(dst[len(dst)-defaultTrailerBytes:], sum)
	return nil
}

func defaultOpenPage(src []byte) (PageHeader, []byte, error) {
	if len(src) < defaultHeaderBytes+defaultTrailerBytes {
		return PageHeader{}, nil, ErrCorruptRun
	}
	want := binary.LittleEndian.Uint32(src[len(src)-defaultTrailerBytes:])
	got := crc32.Checksum(src[:len(src)-defaultTrailerBytes], crc32cTable)
	if want != got {
		return PageHeader{}, nil, ErrCorruptRun
	}
	payloadLen := binary.LittleEndian.Uint32(src[0:4])
	if int(payloadLen) > len(src)-defaultHeaderBytes-defaultTrailerBytes {
		return PageHeader{}, nil, ErrCorruptRun
	}
	var hdr PageHeader
	hdr.PayloadLength = payloadLen
	hdr.Kind = binary.LittleEndian.Uint16(src[4:6])
	hdr.Generation = binary.LittleEndian.Uint64(src[8:16])
	hdr.LogicalID = binary.LittleEndian.Uint64(src[16:24])
	hdr.PageSize = uint32(len(src))
	copy(hdr.StoreID[:], src[24:40])
	return hdr, src[defaultHeaderBytes : defaultHeaderBytes+int(payloadLen)], nil
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// EncodeRunPage encodes one strictly ordered external-sort run page into dst
// using codec without per-record heap allocations.
func EncodeRunPage(
	codec PageCodec,
	dst []byte,
	storeID [16]byte,
	generation, logicalID, runID uint64,
	pageOrdinal uint32,
	last bool,
	records []Record,
) ([]byte, error) {
	codec, err := codec.normalized()
	if err != nil {
		return nil, err
	}
	payloadBytes := runHeaderBytes
	for i := range records {
		payloadBytes += runRecordBytes + len(records[i].Key)
	}
	if runID == 0 || len(records) == 0 || payloadBytes > len(dst)-codec.HeaderSize-codec.TrailerSize {
		return nil, fmt.Errorf("%w: run page size", ErrInvalidWrite)
	}
	payload, err := codec.InitPage(dst, PageHeader{
		StoreID:       storeID,
		Generation:    generation,
		LogicalID:     logicalID,
		PageSize:      uint32(len(dst)),
		PayloadLength: uint32(payloadBytes),
		Kind:          codec.PageKind,
	})
	if err != nil {
		return nil, err
	}
	clear(payload[:runHeaderBytes])
	binary.LittleEndian.PutUint32(payload[0:4], codec.FormatVersion)
	binary.LittleEndian.PutUint64(payload[8:16], runID)
	binary.LittleEndian.PutUint32(payload[16:20], pageOrdinal)
	binary.LittleEndian.PutUint32(payload[20:24], uint32(len(records)))
	if last {
		binary.LittleEndian.PutUint32(payload[24:28], runFlagLast)
	}
	at := runHeaderBytes
	var previous Record
	for i := range records {
		rec := records[i]
		if rec.Mask == 0 || len(rec.Key) == 0 || len(rec.Key) > codec.MaxKeyBytes || len(rec.Key) > math.MaxUint16 || !codec.ValidateKey(rec.Key) ||
			i != 0 && CompareRecord(previous, rec) >= 0 {
			return nil, fmt.Errorf("%w: run record order", ErrInvalidWrite)
		}
		binary.LittleEndian.PutUint32(payload[at:at+4], rec.IndexID)
		binary.LittleEndian.PutUint32(payload[at+4:at+8], rec.TileID)
		binary.LittleEndian.PutUint64(payload[at+8:at+16], rec.Mask)
		binary.LittleEndian.PutUint16(payload[at+16:at+18], uint16(len(rec.Key)))
		binary.LittleEndian.PutUint16(payload[at+18:at+20], 0)
		copy(payload[at+runRecordBytes:], rec.Key)
		at += runRecordBytes + len(rec.Key)
		previous = rec
	}
	if err := codec.SealPage(dst); err != nil {
		return nil, err
	}
	return dst, nil
}

// RunPageView is a validated zero-copy view over one decoded run page.
type RunPageView struct {
	codec       PageCodec
	payload     []byte
	runID       uint64
	pageOrdinal uint32
	count       uint32
	last        bool
}

// OpenRunPage authenticates and validates src against expected, storeID, and
// generation, verifying strict record order and exact payload length.
func OpenRunPage(
	codec PageCodec,
	src []byte,
	expected PageRef,
	storeID [16]byte,
	generation uint64,
) (RunPageView, error) {
	codec, err := codec.normalized()
	if err != nil {
		return RunPageView{}, ErrCorruptRun
	}
	if expected.Kind != codec.PageKind || !codec.ValidPageSize(expected.Length) ||
		len(src) != int(expected.Length) || expected.Generation == 0 || expected.Generation > generation {
		return RunPageView{}, ErrCorruptRun
	}
	hdr, payload, err := codec.OpenPage(src)
	if err != nil {
		return RunPageView{}, ErrCorruptRun
	}
	if hdr.StoreID != storeID || hdr.Generation != expected.Generation || hdr.LogicalID != expected.LogicalID ||
		hdr.Kind != codec.PageKind || len(payload) < runHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != codec.FormatVersion ||
		!allZero(payload[4:8]) || !allZero(payload[28:32]) {
		return RunPageView{}, ErrCorruptRun
	}
	flags := binary.LittleEndian.Uint32(payload[24:28])
	view := RunPageView{
		codec:       codec,
		payload:     payload,
		runID:       binary.LittleEndian.Uint64(payload[8:16]),
		pageOrdinal: binary.LittleEndian.Uint32(payload[16:20]),
		count:       binary.LittleEndian.Uint32(payload[20:24]),
		last:        flags == runFlagLast,
	}
	if view.runID == 0 || view.count == 0 || flags&^runFlagLast != 0 {
		return RunPageView{}, ErrCorruptRun
	}
	it := view.Iterator()
	var previous Record
	for i := uint32(0); i < view.count; i++ {
		rec, ok := it.Next()
		if !ok || i != 0 && CompareRecord(previous, rec) >= 0 {
			return RunPageView{}, ErrCorruptRun
		}
		previous = rec
	}
	if _, ok := it.Next(); ok || it.at != len(payload) {
		return RunPageView{}, ErrCorruptRun
	}
	return view, nil
}

// RunID returns the run identifier encoded in the page header.
func (v RunPageView) RunID() uint64 { return v.runID }

// PageOrdinal returns the zero-based page index within the run.
func (v RunPageView) PageOrdinal() uint32 { return v.pageOrdinal }

// Len returns the number of records on the page.
func (v RunPageView) Len() int { return int(v.count) }

// Last reports whether this page terminates its run.
func (v RunPageView) Last() bool { return v.last }

// Iterator returns a zero-alloc forward iterator over the page's records.
func (v RunPageView) Iterator() RunIterator {
	return RunIterator{
		codec:     v.codec,
		payload:   v.payload,
		remaining: v.count,
		at:        runHeaderBytes,
	}
}

// RunIterator sequentially decodes validated records from a RunPageView.
type RunIterator struct {
	codec     PageCodec
	payload   []byte
	remaining uint32
	at        int
}

// Next returns the next record and true, or (zero, false) at end of page or
// on malformed encoding. Returned Key slices alias the backing page buffer.
func (it *RunIterator) Next() (Record, bool) {
	if it == nil || it.remaining == 0 || it.at+runRecordBytes > len(it.payload) {
		return Record{}, false
	}
	rec := it.payload[it.at:]
	keyBytes := int(binary.LittleEndian.Uint16(rec[16:18]))
	end := it.at + runRecordBytes + keyBytes
	if keyBytes == 0 || keyBytes > it.codec.MaxKeyBytes || end > len(it.payload) || !allZero(rec[18:20]) {
		it.remaining = 0
		return Record{}, false
	}
	result := Record{
		IndexID: binary.LittleEndian.Uint32(rec[0:4]),
		TileID:  binary.LittleEndian.Uint32(rec[4:8]),
		Mask:    binary.LittleEndian.Uint64(rec[8:16]),
		Key:     it.payload[it.at+runRecordBytes : end],
	}
	if result.Mask == 0 || !it.codec.ValidateKey(result.Key) {
		it.remaining = 0
		return Record{}, false
	}
	it.at = end
	it.remaining--
	return result, true
}
