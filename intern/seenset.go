package intern

// SeenSet is a pointer-free open-addressed set of 64-bit hashes.
// It replaces map[uint64]struct{} so sighting state holds zero Go pointers
// and avoids map-bucket allocations. Zero value is ready; not safe for
// concurrent use.
type SeenSet struct {
	slots   []uint64
	count   int
	hasZero bool
}

// Len returns the number of distinct hashes recorded since construction or the
// last Reset.
func (s *SeenSet) Len() int {
	n := s.count
	if s.hasZero {
		n++
	}
	return n
}

// Reset clears the set while retaining the underlying slot slice for reuse.
func (s *SeenSet) Reset() {
	clear(s.slots)
	s.count = 0
	s.hasZero = false
}

// AddOrSeen inserts h and reports whether h was already present.
func (s *SeenSet) AddOrSeen(h uint64) bool {
	if h == 0 {
		if s.hasZero {
			return true
		}
		s.hasZero = true
		return false
	}
	if len(s.slots) == 0 || (s.count+1)*4 >= len(s.slots)*3 {
		s.grow()
	}
	mask := uint64(len(s.slots) - 1)
	for slot := (h ^ (h >> 32)) & mask; ; slot = (slot + 1) & mask {
		cur := s.slots[slot]
		if cur == h {
			return true
		}
		if cur == 0 {
			s.slots[slot] = h
			s.count++
			return false
		}
	}
}

func (s *SeenSet) grow() {
	size := max(len(s.slots)*2, 64)
	next := make([]uint64, size)
	mask := uint64(size - 1)
	for _, h := range s.slots {
		if h == 0 {
			continue
		}
		slot := (h ^ (h >> 32)) & mask
		for next[slot] != 0 {
			slot = (slot + 1) & mask
		}
		next[slot] = h
	}
	s.slots = next
}
