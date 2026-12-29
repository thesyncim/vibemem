package pagecache

import "math/bits"

const noBlock = ^uint32(0)

const smallLargeBoundary = 4

type blockClass uint8

const (
	blockUnassigned blockClass = iota
	blockSmall
	blockLarge
	blockClassCount
)

// Links are one-based so zero means absent at either width.
type blockLink[T uint16 | uint32] struct {
	next, prev T
}

const (
	blockDirShift = 8
	blockDirSize  = 1 << blockDirShift
	blockDirMask  = blockDirSize - 1
)

type blockNarrow struct {
	spans [blockDirSize]uint8
	links [blockDirSize]blockLink[uint16]
}

type blockWide struct {
	spans [blockDirSize]uint8
	links [blockDirSize]blockLink[uint32]
}

// blockAllocator is a bounded exact-span run allocator over the cache arena.
// Free runs never cross max-page-sized zone boundaries. Each zone's runs live
// in exact-length lists belonging to the zone's current size class.
// Backing arrays are partitioned into lazy 256-slot blocks and zones are seeded
// on demand.
type blockAllocator struct {
	heads            []uint32
	narrowBlocks     []*blockNarrow
	wideBlocks       []*blockWide
	zoneClasses      []blockClass
	zoneSeeded       []uint64
	zoneSeededInline uint64
	totalSlots       uint32
	zoneSlots        uint32
	fullZones        uint32
	nextFreeZone     uint32
	zoneShift        uint8
	tailSize         uint8
	isWide           bool
	crossClassTakes  uint64
}

func (b *blockAllocator) init(slots, maxSpan int) {
	b.totalSlots = uint32(slots)
	b.zoneSlots = uint32(maxSpan)
	b.zoneShift = uint8(bits.TrailingZeros32(uint32(maxSpan)))
	b.fullZones = uint32(slots) >> b.zoneShift
	b.tailSize = uint8(slots & (maxSpan - 1))
	b.nextFreeZone = 0
	b.isWide = slots > 1<<16-1
	b.crossClassTakes = 0

	zones := (slots + maxSpan - 1) / maxSpan
	blockCount := (slots + blockDirSize - 1) / blockDirSize

	b.heads = make([]uint32, int(blockClassCount)*maxSpan)
	for i := range b.heads {
		b.heads[i] = noBlock
	}
	if !b.isWide {
		b.narrowBlocks = make([]*blockNarrow, blockCount)
		b.wideBlocks = nil
	} else {
		b.narrowBlocks = nil
		b.wideBlocks = make([]*blockWide, blockCount)
	}
	b.zoneClasses = make([]blockClass, zones)
	if zones <= 64 {
		b.zoneSeeded = nil
		b.zoneSeededInline = 0
	} else {
		b.zoneSeeded = make([]uint64, (zones+63)/64)
		b.zoneSeededInline = 0
	}
}

func (b *blockAllocator) isZoneSeeded(zone uint32) bool {
	if b.zoneSeeded == nil {
		return b.zoneSeededInline&(uint64(1)<<zone) != 0
	}
	return b.zoneSeeded[zone>>6]&(uint64(1)<<(zone&63)) != 0
}

func (b *blockAllocator) seedZone(zone uint32) {
	start := zone * b.zoneSlots
	end := min(start+b.zoneSlots, b.totalSlots)
	if b.zoneSeeded == nil {
		b.zoneSeededInline |= uint64(1) << zone
	} else {
		b.zoneSeeded[zone>>6] |= uint64(1) << (zone & 63)
	}
	b.ensureBlock(start)
	if end > start+1 {
		b.ensureBlock(end - 1)
	}
	b.add(start, uint8(end-start))
}

func (b *blockAllocator) ensureBlock(index uint32) {
	bi := index >> blockDirShift
	if !b.isWide {
		if b.narrowBlocks[bi] == nil {
			b.narrowBlocks[bi] = new(blockNarrow)
		}
		return
	}
	if b.wideBlocks[bi] == nil {
		b.wideBlocks[bi] = new(blockWide)
	}
}

func (b *blockAllocator) spanAt(index uint32) uint8 {
	if !b.isWide {
		if blk := b.narrowBlocks[index>>blockDirShift]; blk != nil {
			return blk.spans[index&blockDirMask]
		}
		return 0
	}
	if blk := b.wideBlocks[index>>blockDirShift]; blk != nil {
		return blk.spans[index&blockDirMask]
	}
	return 0
}

func (b *blockAllocator) setSpan(index uint32, span uint8) {
	if !b.isWide {
		b.narrowBlocks[index>>blockDirShift].spans[index&blockDirMask] = span
		return
	}
	b.wideBlocks[index>>blockDirShift].spans[index&blockDirMask] = span
}

func (b *blockAllocator) take(span int) (int, bool) {
	want := uint8(span)
	class := blockClassForSpan(span)
	other := blockLarge
	if class == blockLarge {
		other = blockSmall
	}

	index, foundSpan, ok := b.takeClass(class, want)
	if !ok {
		index, foundSpan, ok = b.takeClass(blockUnassigned, want)
		if !ok {
			if want <= b.tailSize && b.fullZones < uint32(len(b.zoneClasses)) && !b.isZoneSeeded(b.fullZones) {
				b.seedZone(b.fullZones)
				index, foundSpan, ok = b.takeClass(blockUnassigned, want)
			} else {
				for b.nextFreeZone < b.fullZones {
					z := b.nextFreeZone
					b.nextFreeZone++
					if !b.isZoneSeeded(z) {
						b.seedZone(z)
						index, foundSpan, ok = b.takeClass(blockUnassigned, want)
						break
					}
				}
			}
		}
		if !ok {
			index, foundSpan, ok = b.takeClass(other, want)
			if !ok {
				return 0, false
			}
			b.crossClassTakes++
		}
	}

	if b.zoneClass(index) == blockUnassigned {
		b.setZoneClass(index>>b.zoneShift, class)
	}
	if foundSpan > want {
		b.add(index+uint32(want), foundSpan-want)
	}
	return int(index), true
}

func (b *blockAllocator) takeAt(slot int) {
	at := uint32(slot)
	zone := at >> b.zoneShift
	if !b.isZoneSeeded(zone) {
		b.seedZone(zone)
	}
	zoneStart := zone << b.zoneShift
	head := at
	for head > zoneStart && b.spanAt(head) == 0 {
		head--
	}
	span := b.spanAt(head)
	if span == 0 || head+uint32(span) <= at {
		panic("pagecache: free-run invariant at slot")
	}
	b.remove(head, span)
	if b.zoneClass(head) == blockUnassigned {
		b.setZoneClass(zone, blockSmall)
	}
	if left := at - head; left > 0 {
		b.add(head, uint8(left))
	}
	if right := head + uint32(span) - (at + 1); right > 0 {
		b.add(at+1, uint8(right))
	}
}

func (b *blockAllocator) put(index, span int) {
	current := uint32(index)
	mergedSpan := uint8(span)
	zone := current >> b.zoneShift
	zoneStart := zone << b.zoneShift
	zoneEnd := min(zoneStart+b.zoneSlots, b.totalSlots)

	var previous uint32
	hasPrevious := false
	for candidate := zoneStart; candidate < current; candidate++ {
		candidateSpan := b.spanAt(candidate)
		if candidateSpan != 0 && candidate+uint32(candidateSpan) == current {
			previous = candidate
			hasPrevious = true
			break
		}
	}
	if hasPrevious {
		prevSpan := b.spanAt(previous)
		b.remove(previous, prevSpan)
		current = previous
		mergedSpan += prevSpan
	}

	next := current + uint32(mergedSpan)
	if next < zoneEnd {
		if nextSpan := b.spanAt(next); nextSpan != 0 {
			b.remove(next, nextSpan)
			mergedSpan += nextSpan
		}
	}

	if current == zoneStart && current+uint32(mergedSpan) == zoneEnd {
		b.setZoneClass(zone, blockUnassigned)
	}
	b.add(current, mergedSpan)
}

func blockClassForSpan(span int) blockClass {
	if span < smallLargeBoundary {
		return blockSmall
	}
	return blockLarge
}

func (b *blockAllocator) takeClass(class blockClass, want uint8) (uint32, uint8, bool) {
	span := want
	for span <= uint8(b.zoneSlots) && b.head(class, span) == noBlock {
		span++
	}
	if span > uint8(b.zoneSlots) {
		return 0, 0, false
	}
	index := b.head(class, span)
	b.removeClass(index, span, class)
	return index, span, true
}

func (b *blockAllocator) zoneClass(index uint32) blockClass {
	return b.zoneClasses[index>>b.zoneShift]
}

func (b *blockAllocator) setZoneClass(zone uint32, class blockClass) {
	old := b.zoneClasses[zone]
	if old == class {
		return
	}
	start := zone * b.zoneSlots
	end := min(start+b.zoneSlots, b.totalSlots)
	for i := start; i < end; i++ {
		span := b.spanAt(i)
		if span == 0 {
			continue
		}
		b.removeClass(i, span, old)
		b.addClass(i, span, class)
	}
	b.zoneClasses[zone] = class
}

func (b *blockAllocator) listIndex(class blockClass, span uint8) int {
	return int(class)*int(b.zoneSlots) + int(span) - 1
}

func (b *blockAllocator) head(class blockClass, span uint8) uint32 {
	return b.heads[b.listIndex(class, span)]
}

func (b *blockAllocator) setHead(class blockClass, span uint8, index uint32) {
	b.heads[b.listIndex(class, span)] = index
}

func (b *blockAllocator) add(index uint32, span uint8) {
	b.addClass(index, span, b.zoneClass(index))
}

func linkAdd[T uint16 | uint32](head, index uint32, linkAt func(uint32) *blockLink[T]) {
	*linkAt(index) = blockLink[T]{next: T(head + 1)}
	if head != noBlock {
		linkAt(head).prev = T(index + 1)
	}
}

func linkRemove[T uint16 | uint32](head *uint32, index uint32, linkAt func(uint32) *blockLink[T]) {
	link := *linkAt(index)
	if link.prev == 0 {
		*head = uint32(link.next) - 1
	} else {
		linkAt(uint32(link.prev) - 1).next = link.next
	}
	if link.next != 0 {
		linkAt(uint32(link.next) - 1).prev = link.prev
	}
}

func (b *blockAllocator) narrowLink(i uint32) *blockLink[uint16] {
	return &b.narrowBlocks[i>>blockDirShift].links[i&blockDirMask]
}

func (b *blockAllocator) wideLink(i uint32) *blockLink[uint32] {
	return &b.wideBlocks[i>>blockDirShift].links[i&blockDirMask]
}

func (b *blockAllocator) addClass(index uint32, span uint8, class blockClass) {
	head := b.head(class, span)
	b.ensureBlock(index)
	b.setSpan(index, span)
	if !b.isWide {
		linkAdd(head, index, b.narrowLink)
	} else {
		linkAdd(head, index, b.wideLink)
	}
	b.setHead(class, span, index)
}

func (b *blockAllocator) remove(index uint32, span uint8) {
	b.removeClass(index, span, b.zoneClass(index))
}

func (b *blockAllocator) removeClass(index uint32, span uint8, class blockClass) {
	if b.spanAt(index) != span {
		panic("pagecache: free-run invariant")
	}
	b.setSpan(index, 0)
	head := &b.heads[b.listIndex(class, span)]
	if !b.isWide {
		linkRemove(head, index, b.narrowLink)
		return
	}
	linkRemove(head, index, b.wideLink)
}
