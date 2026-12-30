package vibemem

import "encoding/binary"

// Trim unmaps empty growth blocks and advises whole idle pages in retained
// mappings. The return value counts unmapped and advised bytes. Advice may
// repeat across calls. No-op on caller-owned regions and heap-backed targets.
// Call only from the owner.
func (w *Worker) Trim() (int, error) {
	if w == nil || w.shift == 0 {
		return 0, ErrClosed
	}
	if !outsideHeap || !w.owned {
		return 0, nil
	}
	total := 0
	base := 0
	for class := range w.classes {
		b := &w.classes[class]
		if b.limit == 0 {
			continue
		}
		r := &w.ranges[class]
		for block := uint32(0); block*b.blockSlots < b.limit; block++ {
			data := w.blocks[r.blockBase+block].data
			if data == nil {
				continue
			}
			first := block * b.blockSlots
			last := min(first+b.blockSlots, b.limit)
			start := b.skew(block)
			if w.payload != nil {
				// Fixed classes share the initial mapping. Align advice relative to
				// that mapping even when the class begins in the middle of a page.
				data = w.payload
				start = base
				base += int(b.limit) * b.stride
			}
			end := start + int(last-first)*b.stride
			idle := start
			for i := first; i < last; i++ {
				if i >= r.low && i < r.high {
					i = r.high - 1
					continue
				}
				off := int(b.meta) + (int(i) << w.shift)
				n := binary.LittleEndian.Uint32(w.meta[off:])
				if n&workerLive == 0 {
					continue
				}
				pos := start + int(i-first)*b.stride
				count, err := trimWorkerRange(data, idle, pos)
				total += count
				if err != nil {
					return total, err
				}
				idle = pos + b.stride
			}
			if w.payload == nil && idle == start {
				if err := mmapRelease(data); err != nil {
					return total, err
				}
				w.blocks[r.blockBase+block] = workerBlock{}
				total += cap(data)
				continue
			}
			count, err := trimWorkerRange(data, idle, end)
			total += count
			if err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

func trimWorkerRange(data []byte, start, end int) (int, error) {
	page := osPageSize()
	lo := (start + page - 1) &^ (page - 1)
	hi := end &^ (page - 1)
	if lo >= hi {
		return 0, nil
	}
	if err := madviseDontNeed(data[lo:hi]); err != nil {
		return 0, err
	}
	return hi - lo, nil
}
