package genmigrate

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

// ManifestStore is a two-slot, fsync-ordered durable migration record.
// Each slot is independently authenticated; a torn newest slot falls back to
// the preceding sequence after restart.
type ManifestStore struct {
	file   *os.File
	offset int64
	cfg    Config
}

// OpenManifestStore opens a two-slot manifest store at the aligned file offset.
func OpenManifestStore(file *os.File, offset int64, cfg Config) (*ManifestStore, error) {
	if file == nil || offset < 0 || offset%ManifestBytes != 0 {
		return nil, fmt.Errorf("%w: migration manifest store", ErrInvalidWrite)
	}
	return &ManifestStore{file: file, offset: offset, cfg: cfg}, nil
}

// Config returns the format configuration bound to this manifest store.
func (s *ManifestStore) Config() Config {
	if s == nil {
		return Config{}
	}
	return s.cfg
}

// Load reads both slots and returns the highest-sequence authenticated manifest.
func (s *ManifestStore) Load() (Manifest, error) {
	var best Manifest
	var bestImage [ManifestBytes]byte
	found := false
	for slot := 0; slot < 2; slot++ {
		var image [ManifestBytes]byte
		_, readErr := s.file.ReadAt(image[:], s.offset+int64(slot*ManifestBytes))
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return Manifest{}, readErr
		}
		candidate, err := OpenManifest(image[:], s.cfg)
		if err != nil || candidate.ManifestSequence == 0 {
			continue
		}
		if found && (candidate.StoreID != best.StoreID || candidate.MigrationID != best.MigrationID) {
			return Manifest{}, ErrManifestCorrupt
		}
		if found && candidate.ManifestSequence == best.ManifestSequence &&
			!bytes.Equal(image[:], bestImage[:]) {
			return Manifest{}, ErrManifestCorrupt
		}
		if found {
			high, low := candidate.ManifestSequence, best.ManifestSequence
			if high < low {
				high, low = low, high
			}
			if high-low > 1 {
				return Manifest{}, ErrManifestCorrupt
			}
		}
		if !found || candidate.ManifestSequence > best.ManifestSequence {
			best, found = candidate, true
			copy(bestImage[:], image[:])
		}
	}
	if !found {
		return Manifest{}, ErrManifestNotFound
	}
	best.Cursor = append([]byte(nil), best.Cursor...)
	return best, nil
}

// Create writes a fresh manifest (sequence 1) into a newly reserved dual-slot
// region, clearing the opposite slot in the same synced write.
func (s *ManifestStore) Create(manifest Manifest) error {
	manifest.ManifestSequence = 1
	var image [2 * ManifestBytes]byte
	if _, err := EncodeManifest(image[ManifestBytes:], manifest, s.cfg); err != nil {
		return err
	}
	return s.writeAt(image[:], s.offset)
}

// Advance validates identity and monotonic progress before writing the opposite
// slot and syncing it. The caller-supplied ManifestSequence is ignored.
func (s *ManifestStore) Advance(next Manifest) error {
	previous, err := s.Load()
	if err != nil {
		return err
	}
	if previous.ManifestSequence == ^uint64(0) {
		return fmt.Errorf("%w: manifest sequence exhausted", ErrInvalidWrite)
	}
	next.ManifestSequence = previous.ManifestSequence + 1
	if err := ValidateAdvance(previous, next, s.cfg); err != nil {
		return err
	}
	var image [ManifestBytes]byte
	encoded, err := EncodeManifest(image[:], next, s.cfg)
	if err != nil {
		return err
	}
	slot := next.ManifestSequence & 1
	return s.writeAt(encoded, s.offset+int64(slot)*ManifestBytes)
}

func (s *ManifestStore) writeAt(image []byte, at int64) error {
	if mode := manifestFaultAt(s.file); mode != ManifestFaultNone {
		return s.fault(mode, image, at)
	}
	if _, err := s.file.WriteAt(image, at); err != nil {
		return err
	}
	return pageio.DataSync(s.file)
}

// RecordRetirementIntent records, before a retirement root publishes at
// generation, the cursor and ordinal that root's batch reaches.
func (s *ManifestStore) RecordRetirementIntent(
	generation uint64, cursor RetirementCursor, ordinal uint64,
) error {
	m, err := s.Load()
	if err != nil {
		return err
	}
	if generation == 0 || m.RetirementIntentGeneration != 0 {
		return fmt.Errorf("%w: retirement intent", ErrInvalidWrite)
	}
	m.RetirementIntentGeneration = generation
	m.RetirementIntentCursor = cursor
	m.RetirementIntentOrdinal = ordinal
	return s.Advance(m)
}

// AdoptRetirementIntent advances the retirement cursor to the recorded intent
// once its corresponding root is durable.
func (s *ManifestStore) AdoptRetirementIntent() error {
	m, err := s.Load()
	if err != nil {
		return err
	}
	if m.RetirementIntentGeneration == 0 {
		return fmt.Errorf("%w: no retirement intent", ErrInvalidWrite)
	}
	m.RetirementCursor, m.RetirementOrdinal = m.RetirementIntentCursor, m.RetirementIntentOrdinal
	m.clearRetirementIntent()
	return s.Advance(m)
}

// ResolveRetirementIntent settles a pending retirement intent against the
// selected root before allocation resumes. freed reports whether an extent
// lies inside the selected root's free or fenced set.
func (s *ManifestStore) ResolveRetirementIntent(
	rootGeneration uint64, scratch []byte, freed func(FreeExtent) bool,
) error {
	m, err := s.Load()
	if err != nil || m.RetirementIntentGeneration == 0 {
		return err
	}
	if freed == nil {
		return fmt.Errorf("%w: retirement intent resolver", ErrInvalidWrite)
	}
	want := m.RetirementIntentOrdinal - m.RetirementOrdinal
	if want > uint64(math.MaxInt) {
		return ErrManifestCorrupt
	}
	batch, cursor, err := AppendRetirementBatch(
		make([]FreeExtent, 0, min(want, 1<<16)), s.file, m, m.RetirementCursor, int(want), scratch, s.cfg,
	)
	if err != nil {
		return err
	}
	if uint64(len(batch)) != want || cursor != m.RetirementIntentCursor {
		return fmt.Errorf("%w: retirement intent does not match the list", ErrManifestCorrupt)
	}
	contained := 0
	for _, extent := range batch {
		if freed(extent) {
			contained++
		}
	}
	landed := rootGeneration >= m.RetirementIntentGeneration
	switch {
	case landed && contained == len(batch):
		m.RetirementCursor, m.RetirementOrdinal = m.RetirementIntentCursor, m.RetirementIntentOrdinal
	case !landed && contained == 0:
	default:
		return fmt.Errorf(
			"%w: retirement intent at generation %d against root %d with %d of %d extents free",
			ErrManifestCorrupt, m.RetirementIntentGeneration,
			rootGeneration, contained, len(batch),
		)
	}
	m.clearRetirementIntent()
	return s.Advance(m)
}
