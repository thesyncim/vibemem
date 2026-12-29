package extsort

// ForEachMerged streams every record from a single-run Region in strictly
// ascending order, authenticating each page and verifying run contiguity,
// ordinal sequence, termination flag, and strict inter-page ordering.
// Records passed to fn reuse page-backed slices valid only for the duration of
// the callback.
func ForEachMerged(
	codec PageCodec,
	read RunReader,
	region Region,
	storeID [16]byte,
	generation uint64,
	fn func(Record) error,
) error {
	codec, err := codec.normalized()
	if err != nil {
		return err
	}
	if read == nil || fn == nil || region.Pages == 0 || region.Runs != 1 ||
		region.First.Kind != codec.PageKind || !codec.ValidPageSize(region.First.Length) {
		return ErrCorruptRun
	}
	page := make([]byte, int(region.First.Length))
	previousKey := make([]byte, codec.MaxKeyBytes)
	var previous Record
	var havePrevious bool
	var runID uint64
	for pageAt := uint64(0); pageAt < region.Pages; pageAt++ {
		ref, ok := region.RefAt(pageAt)
		if !ok {
			return ErrCorruptRun
		}
		if err := read(ref, page); err != nil {
			return err
		}
		view, err := OpenRunPage(codec, page, ref, storeID, generation)
		if err != nil {
			return err
		}
		if pageAt == 0 {
			runID = view.RunID()
		} else if view.RunID() != runID {
			return ErrCorruptRun
		}
		if view.PageOrdinal() != uint32(pageAt) || view.Last() != (pageAt+1 == region.Pages) {
			return ErrCorruptRun
		}
		it := view.Iterator()
		for {
			rec, ok := it.Next()
			if !ok {
				break
			}
			if havePrevious && CompareRecord(previous, rec) >= 0 {
				return ErrCorruptRun
			}
			if err := fn(rec); err != nil {
				return err
			}
			previous = rec
			n := copy(previousKey, rec.Key)
			previous.Key = previousKey[:n:n]
			havePrevious = true
		}
	}
	return nil
}
