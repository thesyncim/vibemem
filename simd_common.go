package vibemem

import "encoding/binary"

// SIMDEnabled reports whether hardware SIMD acceleration (Go 1.27 simd/archsimd
// under GOEXPERIMENT=simd) is active on the current CPU and build.
func SIMDEnabled() bool {
	return simdActive()
}

func makeCanaryBlock(h Handle) [16]byte {
	var pat [16]byte
	x := uint64(h) ^ 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	y := x + 0x9e3779b97f4a7c15
	y = (y ^ (y >> 30)) * 0xbf58476d1ce4e5b9
	y = (y ^ (y >> 27)) * 0x94d049bb133111eb
	y ^= y >> 31
	binary.LittleEndian.PutUint64(pat[0:8], x)
	binary.LittleEndian.PutUint64(pat[8:16], y)
	for i := range pat {
		if pat[i] == 0 {
			pat[i] = 0xA5
		}
	}
	return pat
}

func fillByteScalar(dst []byte, val byte) {
	if len(dst) == 0 {
		return
	}
	w := uint64(val) * 0x0101010101010101
	i := 0
	for ; i+8 <= len(dst); i += 8 {
		binary.LittleEndian.PutUint64(dst[i:i+8], w)
	}
	for ; i < len(dst); i++ {
		dst[i] = val
	}
}

func fillCanaryScalar(dst []byte, pat [16]byte) {
	if len(dst) == 0 {
		return
	}
	lo := binary.LittleEndian.Uint64(pat[0:8])
	hi := binary.LittleEndian.Uint64(pat[8:16])
	i := 0
	for ; i+16 <= len(dst); i += 16 {
		binary.LittleEndian.PutUint64(dst[i:i+8], lo)
		binary.LittleEndian.PutUint64(dst[i+8:i+16], hi)
	}
	for ; i < len(dst); i++ {
		dst[i] = pat[i&15]
	}
}

func verifyCanaryScalar(dst []byte, pat [16]byte) (badOff int, want, got byte, ok bool) {
	if len(dst) == 0 {
		return 0, 0, 0, true
	}
	lo := binary.LittleEndian.Uint64(pat[0:8])
	hi := binary.LittleEndian.Uint64(pat[8:16])
	i := 0
	for ; i+16 <= len(dst); i += 16 {
		if binary.LittleEndian.Uint64(dst[i:i+8]) != lo ||
			binary.LittleEndian.Uint64(dst[i+8:i+16]) != hi {
			return findFirstMismatch(dst, pat, i, i+16)
		}
	}
	for ; i < len(dst); i++ {
		w := pat[i&15]
		if dst[i] != w {
			return i, w, dst[i], false
		}
	}
	return 0, 0, 0, true
}

func findFirstMismatch(dst []byte, pat [16]byte, start, end int) (badOff int, want, got byte, ok bool) {
	if end > len(dst) {
		end = len(dst)
	}
	for i := start; i < end; i++ {
		w := pat[i&15]
		if dst[i] != w {
			return i, w, dst[i], false
		}
	}
	return 0, 0, 0, true
}
