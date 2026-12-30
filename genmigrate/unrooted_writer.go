package genmigrate

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

// UnrootedWriter durably fills one previously published reservation in ascending
// physical order. Sequentiality makes the manifest cursor a complete bounded
// crash-resume witness without retaining a per-page bitmap.
type UnrootedWriter struct {
	file        *os.File
	reservation Reservation
	storeID     [16]byte
	generation  uint64
	written     uint64
	cfg         Config
}

// NewUnrootedWriter constructs a sequential writer over reservation.
func NewUnrootedWriter(
	file *os.File,
	reservation Reservation,
	storeID [16]byte,
	generation, resumeBytes uint64,
	cfg Config,
) (*UnrootedWriter, error) {
	mask := uint64(cfg.quantum()) - 1
	if file == nil || reservation.Length == 0 || storeID == ([16]byte{}) || generation == 0 ||
		resumeBytes > reservation.Length || resumeBytes&mask != 0 || cfg.OpenPage == nil {
		return nil, fmt.Errorf("%w: unrooted writer", ErrInvalidWrite)
	}
	return &UnrootedWriter{
		file:        file,
		reservation: reservation,
		storeID:     storeID,
		generation:  generation,
		written:     resumeBytes,
		cfg:         cfg,
	}, nil
}

// Append validates image against ref and writes it at the next sequential offset.
func (w *UnrootedWriter) Append(ref PageRef, image []byte) error {
	if w == nil ||
		ref.Offset != w.reservation.Offset+w.written ||
		ref.Generation != w.generation ||
		ref.Length == 0 ||
		uint64(ref.Length) > w.reservation.Length-w.written ||
		len(image) != int(ref.Length) {
		return fmt.Errorf("%w: unrooted append bounds", ErrInvalidWrite)
	}
	header, _, err := w.cfg.openPage(image)
	if err != nil || !header.Matches(w.storeID, ref) {
		if err != nil {
			return fmt.Errorf("%w: unrooted append page: %v", ErrInvalidWrite, err)
		}
		return fmt.Errorf("%w: unrooted append page", ErrInvalidWrite)
	}
	for at := 0; at < len(image); {
		n, writeErr := w.file.WriteAt(image[at:], int64(ref.Offset)+int64(at))
		if writeErr != nil {
			return writeErr
		}
		if n == 0 {
			return fmt.Errorf("%w: zero-length unrooted write", ErrInvalidWrite)
		}
		at += n
	}
	w.written += uint64(ref.Length)
	return nil
}

// Sync flushes data written to the underlying file to durable storage.
func (w *UnrootedWriter) Sync() error {
	if w == nil {
		return ErrInvalidWrite
	}
	return pageio.DataSync(w.file)
}

// WrittenBytes returns the number of bytes appended so far, including any resume offset.
func (w *UnrootedWriter) WrittenBytes() uint64 {
	if w == nil {
		return 0
	}
	return w.written
}

// Reservation returns the backing reservation bounds.
func (w *UnrootedWriter) Reservation() Reservation {
	if w == nil {
		return Reservation{}
	}
	return w.reservation
}
