//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package vibemem

import (
	"encoding/binary"
	"simd/archsimd"
)

func simdActive() bool { return true }

func fillByteImpl(dst []byte, val byte) {
	n := len(dst)
	if n < 16 {
		fillByteScalar(dst, val)
		return
	}
	v := archsimd.BroadcastUint8x16(val)
	i := 0
	for ; i+64 <= n; i += 64 {
		v.Store(dst[i : i+16])
		v.Store(dst[i+16 : i+32])
		v.Store(dst[i+32 : i+48])
		v.Store(dst[i+48 : i+64])
	}
	for ; i+16 <= n; i += 16 {
		v.Store(dst[i : i+16])
	}
	if i < n {
		fillByteScalar(dst[i:], val)
	}
}

func fillCanaryImpl(dst []byte, pat [16]byte) {
	n := len(dst)
	if n < 16 {
		fillCanaryScalar(dst, pat)
		return
	}
	v := archsimd.LoadUint8x16Array(&pat)
	i := 0
	for ; i+64 <= n; i += 64 {
		v.Store(dst[i : i+16])
		v.Store(dst[i+16 : i+32])
		v.Store(dst[i+32 : i+48])
		v.Store(dst[i+48 : i+64])
	}
	for ; i+16 <= n; i += 16 {
		v.Store(dst[i : i+16])
	}
	for ; i < n; i++ {
		dst[i] = pat[i&15]
	}
}

func verifyCanaryImpl(dst []byte, pat [16]byte) (badOff int, want, got byte, ok bool) {
	n := len(dst)
	if n < 16 {
		return verifyCanaryScalar(dst, pat)
	}
	v := archsimd.LoadUint8x16Array(&pat)
	acc := archsimd.BroadcastUint8x16(0)
	i := 0
	for ; i+64 <= n; i += 64 {
		d0 := archsimd.LoadUint8x16(dst[i : i+16]).Xor(v)
		d1 := archsimd.LoadUint8x16(dst[i+16 : i+32]).Xor(v)
		d2 := archsimd.LoadUint8x16(dst[i+32 : i+48]).Xor(v)
		d3 := archsimd.LoadUint8x16(dst[i+48 : i+64]).Xor(v)
		acc = acc.Or(d0.Or(d1)).Or(d2.Or(d3))
	}
	for ; i+16 <= n; i += 16 {
		acc = acc.Or(archsimd.LoadUint8x16(dst[i : i+16]).Xor(v))
	}
	var tmp [16]byte
	acc.Store(tmp[:])
	if binary.LittleEndian.Uint64(tmp[0:8])|binary.LittleEndian.Uint64(tmp[8:16]) != 0 {
		return findFirstMismatch(dst, pat, 0, i)
	}
	for ; i < n; i++ {
		w := pat[i&15]
		if dst[i] != w {
			return i, w, dst[i], false
		}
	}
	return 0, 0, 0, true
}
