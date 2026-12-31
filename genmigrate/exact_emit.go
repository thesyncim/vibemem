package genmigrate

import (
	"bytes"
	"fmt"
	"math/bits"
)

// ExactLiveLookup resolves the live chunk-0 row bitmask for tileID.
type ExactLiveLookup func(tileID uint32) (chunk0 uint64, ok bool)

// ExactLeafPosting carries one validated chunk-0 posting for leaf emission.
type ExactLeafPosting struct {
	TileID     uint32
	Rows       uint16
	Chunk0Mask uint64
	LiveChunk0 uint64
}

// ExactLeafTerm bundles one canonical term key and its ordered postings.
type ExactLeafTerm struct {
	Key      []byte
	Postings []ExactLeafPosting
}

// ExactLeafEmitter receives one cut leaf (piece=true for giant-term stripe pieces).
type ExactLeafEmitter func(indexID uint32, leaf []ExactLeafTerm, piece bool) error

// ExactLeafSpec supplies caller-specific leaf cutting geometry without coupling
// genmigrate to a concrete term-leaf codec.
type ExactLeafSpec struct {
	HeaderBytes       int
	DescriptorBytes   int
	StripeTiles       int
	Budget            int
	ValidateKey       func(key []byte) bool
	IsRunCut          func(key []byte) bool
	EstimateTermBytes func(keyLen, postings int) int
	EstimateLeafBytes func(termCount, termBytes int) int
	IsGiant           func(termBytes, budget int) bool
	StripeOf          func(tileID uint32) uint32
	CutGiant          func(indexID uint32, term ExactLeafTerm, budget int, emit ExactLeafEmitter) error
	Live              ExactLiveLookup
	Emit              ExactLeafEmitter
}

// StreamExactRun authenticates every page of a single merged run region and
// invokes emit for each record in strictly ascending canonical order.
func StreamExactRun(
	cfg ExactRunConfig,
	read ExactRunReader,
	region ExactRunRegion,
	storeID [16]byte,
	generation uint64,
	emit func(ExactRunRecord) error,
) error {
	if read == nil || emit == nil || region.Runs != 1 || region.Pages == 0 ||
		storeID == ([16]byte{}) || generation == 0 {
		return fmt.Errorf("%w: exact run stream", ErrInvalidWrite)
	}
	page := make([]byte, region.First.Length)
	previousKey := make([]byte, 0, cfg.MaxKeyBytes)
	var previous ExactRunRecord
	havePrevious := false
	var runID uint64
	for pageAt := uint64(0); pageAt < region.Pages; pageAt++ {
		ref, ok := region.RefAt(pageAt, cfg.Kinds.ExactRun)
		if !ok {
			return ErrManifestCorrupt
		}
		if err := read(ref, page); err != nil {
			return err
		}
		view, err := OpenExactRunPage(cfg, page, ref, storeID, generation)
		if err != nil {
			return err
		}
		if view.PageOrdinal() != uint32(pageAt) || view.Last() != (pageAt+1 == region.Pages) {
			return ErrManifestCorrupt
		}
		if pageAt == 0 {
			runID = view.RunID()
		} else if view.RunID() != runID {
			return ErrManifestCorrupt
		}
		it := view.Iterator()
		for {
			record, ok := it.Next()
			if !ok {
				break
			}
			if havePrevious && CompareExactRunRecord(previous, record) >= 0 {
				return ErrManifestCorrupt
			}
			if err := emit(record); err != nil {
				return err
			}
			previous = record
			if len(record.Key) > cap(previousKey) {
				previousKey = make([]byte, len(record.Key))
			} else {
				previousKey = previousKey[:len(record.Key)]
			}
			copy(previousKey, record.Key)
			previous.Key = previousKey
			havePrevious = true
		}
	}
	return nil
}

// StreamExactLeaves consumes one fully merged exact-index run and cuts output
// leaves incrementally. Non-giant state is bounded by one output leaf; giant
// state is bounded by one StripeTiles stripe.
func StreamExactLeaves(
	cfg ExactRunConfig,
	read ExactRunReader,
	region ExactRunRegion,
	storeID [16]byte,
	generation uint64,
	spec ExactLeafSpec,
) error {
	if read == nil || region.Runs != 1 || region.Pages == 0 ||
		storeID == ([16]byte{}) || generation == 0 ||
		cfg.MaxKeyBytes == 0 ||
		spec.HeaderBytes < 0 || spec.DescriptorBytes < 0 || spec.StripeTiles < 1 ||
		spec.Budget <= spec.HeaderBytes ||
		spec.ValidateKey == nil || spec.IsRunCut == nil ||
		spec.EstimateTermBytes == nil || spec.EstimateLeafBytes == nil ||
		spec.IsGiant == nil || spec.StripeOf == nil || spec.CutGiant == nil ||
		spec.Live == nil || spec.Emit == nil {
		return fmt.Errorf("%w: exact run leaf stream", ErrInvalidWrite)
	}
	postingCapacity := spec.Budget/(1+5+10) + 2
	state := exactLeafStream{
		spec:         spec,
		termKey:      make([]byte, cfg.MaxKeyBytes),
		leafTerms:    make([]ExactLeafTerm, 0, spec.Budget/(spec.DescriptorBytes+2)+2),
		leafKeys:     make([]byte, 0, spec.Budget),
		leafPostings: make([]ExactLeafPosting, 0, postingCapacity),
		termPostings: make([]ExactLeafPosting, 0, max(postingCapacity, spec.StripeTiles)+2),
	}
	err := StreamExactRun(cfg, read, region, storeID, generation, func(record ExactRunRecord) error {
		if !state.hasTerm || state.indexID != record.IndexID || !bytes.Equal(state.termKey[:state.termKeyLen], record.Key) {
			if err := state.finishTerm(); err != nil {
				return err
			}
			if state.hasIndex && state.indexID != record.IndexID {
				if err := state.flushLeaf(); err != nil {
					return err
				}
			}
			if len(record.Key) > len(state.termKey) {
				return ErrExactIndexCorrupt
			}
			state.indexID, state.hasIndex, state.hasTerm = record.IndexID, true, true
			state.termKeyLen = copy(state.termKey, record.Key)
		}
		return state.appendPosting(record.TileID, record.Mask)
	})
	if err != nil {
		return err
	}
	if err := state.finishTerm(); err != nil {
		return err
	}
	return state.flushLeaf()
}

type exactLeafStream struct {
	spec          ExactLeafSpec
	indexID       uint32
	hasIndex      bool
	hasTerm       bool
	giant         bool
	termKey       []byte
	termKeyLen    int
	termPostings  []ExactLeafPosting
	leafTerms     []ExactLeafTerm
	leafKeys      []byte
	leafPostings  []ExactLeafPosting
	leafTermBytes int
}

func (s *exactLeafStream) appendPosting(tileID uint32, mask uint64) error {
	liveMask, ok := s.spec.Live(tileID)
	if !ok || mask == 0 || mask&^liveMask != 0 || len(s.termPostings) == cap(s.termPostings) {
		return ErrExactIndexCorrupt
	}
	posting := ExactLeafPosting{
		TileID:     tileID,
		Rows:       uint16(bits.OnesCount64(mask)),
		Chunk0Mask: mask,
		LiveChunk0: liveMask,
	}
	if s.giant && len(s.termPostings) != 0 &&
		s.spec.StripeOf(s.termPostings[len(s.termPostings)-1].TileID) != s.spec.StripeOf(tileID) {
		if err := s.emitGiantStripe(); err != nil {
			return err
		}
	}
	s.termPostings = append(s.termPostings, posting)
	if !s.giant && s.spec.IsGiant(s.spec.EstimateTermBytes(s.termKeyLen, len(s.termPostings)), s.spec.Budget) {
		if err := s.flushLeaf(); err != nil {
			return err
		}
		s.giant = true
		lastStripe := s.spec.StripeOf(s.termPostings[len(s.termPostings)-1].TileID)
		keep := len(s.termPostings) - 1
		for keep > 0 && s.spec.StripeOf(s.termPostings[keep-1].TileID) == lastStripe {
			keep--
		}
		if keep != 0 {
			prefix := s.termPostings[keep:]
			s.termPostings = s.termPostings[:keep]
			if err := s.emitGiantStripe(); err != nil {
				return err
			}
			s.termPostings = append(s.termPostings[:0], prefix...)
		}
	}
	return nil
}

func (s *exactLeafStream) finishTerm() error {
	if !s.hasTerm {
		return nil
	}
	if s.giant {
		if err := s.emitGiantStripe(); err != nil {
			return err
		}
	} else if err := s.appendLeafTerm(); err != nil {
		return err
	}
	s.termPostings = s.termPostings[:0]
	s.hasTerm, s.giant, s.termKeyLen = false, false, 0
	return nil
}

func (s *exactLeafStream) appendLeafTerm() error {
	key := s.termKey[:s.termKeyLen]
	if !s.spec.ValidateKey(key) || len(s.termPostings) == 0 {
		return ErrExactIndexCorrupt
	}
	estimate := s.spec.EstimateTermBytes(s.termKeyLen, len(s.termPostings))
	if s.spec.IsRunCut(key) || len(s.leafTerms) != 0 &&
		s.spec.EstimateLeafBytes(len(s.leafTerms)+1, s.leafTermBytes+estimate) > s.spec.Budget {
		if err := s.flushLeaf(); err != nil {
			return err
		}
	}
	if len(s.leafTerms) == cap(s.leafTerms) ||
		s.termKeyLen > cap(s.leafKeys)-len(s.leafKeys) ||
		len(s.termPostings) > cap(s.leafPostings)-len(s.leafPostings) {
		return fmt.Errorf("%w: exact leaf stream bound", ErrInvalidWrite)
	}
	keyAt := len(s.leafKeys)
	s.leafKeys = append(s.leafKeys, key...)
	postingAt := len(s.leafPostings)
	s.leafPostings = append(s.leafPostings, s.termPostings...)
	s.leafTerms = append(s.leafTerms, ExactLeafTerm{
		Key:      s.leafKeys[keyAt:len(s.leafKeys):len(s.leafKeys)],
		Postings: s.leafPostings[postingAt:len(s.leafPostings):len(s.leafPostings)],
	})
	s.leafTermBytes += estimate
	return nil
}

func (s *exactLeafStream) emitGiantStripe() error {
	if len(s.termPostings) == 0 {
		return nil
	}
	key := s.termKey[:s.termKeyLen]
	if !s.spec.ValidateKey(key) {
		return ErrExactIndexCorrupt
	}
	for start := 0; start < len(s.termPostings); {
		stripe := s.spec.StripeOf(s.termPostings[start].TileID)
		end := start + 1
		for end < len(s.termPostings) && s.spec.StripeOf(s.termPostings[end].TileID) == stripe {
			end++
		}
		term := ExactLeafTerm{Key: key, Postings: s.termPostings[start:end:end]}
		if err := s.spec.CutGiant(s.indexID, term, s.spec.Budget, s.spec.Emit); err != nil {
			return err
		}
		start = end
	}
	s.termPostings = s.termPostings[:0]
	return nil
}

func (s *exactLeafStream) flushLeaf() error {
	if len(s.leafTerms) == 0 {
		return nil
	}
	if err := s.spec.Emit(s.indexID, s.leafTerms, false); err != nil {
		return err
	}
	s.leafTerms = s.leafTerms[:0]
	s.leafKeys = s.leafKeys[:0]
	s.leafPostings = s.leafPostings[:0]
	s.leafTermBytes = 0
	return nil
}
