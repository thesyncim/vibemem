package pagecache

import "math/bits"

// DirtyPlacement is one consistent view of the dirty set's zone placement.
type DirtyPlacement struct {
	// FreeZones counts the whole MaxPageSize zones that hold no dirty frame.
	FreeZones int
	// UnfencedExtents counts dirty extents at UnfencedDirtyGeneration.
	UnfencedExtents int
	// UnfencedValuePages counts single-quantum extents matching
	// Options.SingleQuantumKind among UnfencedExtents.
	UnfencedValuePages int
}

// DirtyPlacement reports how many whole zones are free of dirty frames and how
// many extents are held at UnfencedDirtyGeneration.
func (c *Cache) DirtyPlacement() DirtyPlacement {
	if c == nil {
		return DirtyPlacement{}
	}
	c.mu.Lock()
	p := DirtyPlacement{
		FreeZones:          c.dirtyFreeZones,
		UnfencedExtents:    c.unfencedExtents,
		UnfencedValuePages: c.unfencedValuePages,
	}
	c.mu.Unlock()
	return p
}

// UnfencedDirtyGeneration is the dirty generation of a page no durability mark
// releases: MarkDurable skips it, so the page stays dirty until retired via
// MarkUnreachable.
const UnfencedDirtyGeneration = ^uint64(0)

func (c *Cache) adjustDirtyLocked(index int, span uint8, generation uint64, delta int) {
	if generation == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, delta)
	}
	bytes := uint64(span) * uint64(c.options.PageSize)
	zone := index >> c.zoneShift
	if delta > 0 {
		c.dirtyReservedBytes += bytes
		if c.dirtyZoneSlots[zone] == 0 && zone < c.fullZones {
			c.dirtyFreeZones--
		}
		c.dirtyZoneSlots[zone] += uint16(span)
	} else {
		c.dirtyReservedBytes -= bytes
		c.dirtyZoneSlots[zone] -= uint16(span)
		if c.dirtyZoneSlots[zone] == 0 && zone < c.fullZones {
			c.dirtyFreeZones++
		}
	}
	c.refreshOpenZoneLocked(zone)
}

func (c *Cache) chargeDirtyLocked(index int, span uint8, generation uint64) {
	c.adjustDirtyLocked(index, span, generation, 1)
}

func (c *Cache) dischargeDirtyLocked(index int, span uint8, generation uint64) {
	c.adjustDirtyLocked(index, span, generation, -1)
}

func (c *Cache) moveDirtyGenerationLocked(index int, previous, next uint64) {
	span := c.frameAt(index).reservationSpan
	if previous == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, -1)
	}
	if next == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, 1)
	}
}

func (c *Cache) countUnfencedLocked(index int, span uint8, delta int) {
	c.unfencedExtents += delta
	if span == 1 && c.options.SingleQuantumKind != 0 && c.frameAt(index).kind() == c.options.SingleQuantumKind {
		c.unfencedValuePages += delta
	}
}

func (c *Cache) refreshOpenZoneLocked(zone int) {
	zoneSlots := int(c.blocks.zoneSlots)
	capacity := min(zoneSlots, c.frameCount-(zone<<c.zoneShift))
	dirty := int(c.dirtyZoneSlots[zone])
	word, bit := zone>>6, uint64(1)<<(zone&63)
	if dirty < capacity && (dirty != 0 || zone >= c.fullZones) {
		c.dirtyOpenZones[word] |= bit
	} else {
		c.dirtyOpenZones[word] &^= bit
	}
}

func (c *Cache) resetOpenZonesLocked() {
	clear(c.dirtyOpenZones)
	for zone := c.fullZones; zone < len(c.dirtyZoneSlots); zone++ {
		c.refreshOpenZoneLocked(zone)
	}
}

func (c *Cache) reserveOpenSlotLocked() (int, bool) {
	zoneSlots := int(c.blocks.zoneSlots)
	zoneShift := c.zoneShift
	frameCount := c.frameCount
	for word, open := range c.dirtyOpenZones {
		for open != 0 {
			zone := (word << 6) + bits.TrailingZeros64(open)
			open &= open - 1
			start := zone << zoneShift
			if index, ok := c.claimOpenSlotLocked(start, min(start+zoneSlots, frameCount)); ok {
				return index, true
			}
		}
	}
	return 0, false
}

func (c *Cache) claimOpenSlotLocked(start, end int) (int, bool) {
	empty, victim, victimSpan := -1, -1, 0
	coldVictim := false
	for index := start; index < end; {
		frame := c.frameAt(index)
		switch frame.state.Load() {
		case frameEmpty:
			if empty < 0 {
				empty = index
			}
			index++
		case frameReady:
			span := max(int(frame.reservationSpan), 1)
			cold := !frame.referenced.Load()
			if frame.dirty == 0 && !c.framePinned(index, frame) &&
				frame.flags.Load()&frameFlagWritePinned == 0 &&
				(victim < 0 || cold && !coldVictim) {
				victim, victimSpan, coldVictim = index, span, cold
			}
			index += span
		default:
			index++
		}
	}
	if empty >= 0 && c.reservedSlots+1 <= c.maxActiveSlots {
		c.blocks.takeAt(empty)
		return empty, true
	}
	if victim < 0 || !c.evictWindowLocked(victim, victimSpan) {
		return 0, false
	}
	c.blocks.takeAt(victim)
	if c.maxActiveSlots < c.frameCount {
		c.reclaimSlotRangeLocked(victim+1, victim+victimSpan, c.options.PageSize)
	}
	return victim, true
}
