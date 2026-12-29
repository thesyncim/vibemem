package vibemem

import "encoding/binary"

// Trim advises the OS that whole idle payload pages can be reclaimed.
// It inspects only previously issued magazine ranges. It never relocates
// buffers or touches their contents. The return value counts advised bytes,
// which can include pages advised previously. No-op on caller-owned regions
// and heap-backed targets. Call only from the owner.
func (w *Worker) Trim() (int, error) {
	if w == nil || w.closed || w.payload == nil {
		return 0, ErrClosed
	}
	if !outsideHeap || !w.owned {
		return 0, nil
	}
	page := osPageSize()
	total := 0
	for class := range w.classes {
		b := &w.classes[class]
		width := sizeClassTable[class]
		for _, span := range [2][2]uint32{{0, b.low}, {b.high, b.limit}} {
			start := b.base + int(span[0])*width
			for i := span[0]; i < span[1]; i++ {
				off := b.meta + (int(i) << w.shift)
				n := binary.LittleEndian.Uint32(w.meta[off+4:])
				if n == 0 || n&freeLink != 0 {
					continue
				}
				end := b.base + int(i)*width
				count, err := w.trimRange(start, end, page)
				total += count
				if err != nil {
					return total, err
				}
				start = end + width
			}
			count, err := w.trimRange(start, b.base+int(span[1])*width, page)
			total += count
			if err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

func (w *Worker) trimRange(start, end, page int) (int, error) {
	lo := (start + page - 1) &^ (page - 1)
	hi := end &^ (page - 1)
	if lo >= hi {
		return 0, nil
	}
	if err := madviseDontNeed(w.payload[lo:hi]); err != nil {
		return 0, err
	}
	return hi - lo, nil
}
