//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package vibemem

import "simd/archsimd"

var hasAVX2 = archsimd.X86.AVX2()

func simdActive() bool { return hasAVX2 }

func fillByteImpl(dst []byte, val byte) {
	if !hasAVX2 || len(dst) < 32 {
		fillByteScalar(dst, val)
		return
	}
	n := len(dst)
	v := archsimd.BroadcastUint8x32(val)
	i := 0
	for ; i+128 <= n; i += 128 {
		v.Store(dst[i : i+32])
		v.Store(dst[i+32 : i+64])
		v.Store(dst[i+64 : i+96])
		v.Store(dst[i+96 : i+128])
	}
	for ; i+32 <= n; i += 32 {
		v.Store(dst[i : i+32])
	}
	if i < n {
		fillByteScalar(dst[i:], val)
	}
}

func fillCanaryImpl(dst []byte, pat [16]byte) {
	if !hasAVX2 || len(dst) < 32 {
		fillCanaryScalar(dst, pat)
		return
	}
	var pat32 [32]byte
	copy(pat32[0:16], pat[:])
	copy(pat32[16:32], pat[:])
	v := archsimd.LoadUint8x32Array(&pat32)
	n := len(dst)
	i := 0
	for ; i+128 <= n; i += 128 {
		v.Store(dst[i : i+32])
		v.Store(dst[i+32 : i+64])
		v.Store(dst[i+64 : i+96])
		v.Store(dst[i+96 : i+128])
	}
	for ; i+32 <= n; i += 32 {
		v.Store(dst[i : i+32])
	}
	for ; i < n; i++ {
		dst[i] = pat[i&15]
	}
}

func verifyCanaryImpl(dst []byte, pat [16]byte) (badOff int, want, got byte, ok bool) {
	if !hasAVX2 || len(dst) < 32 {
		return verifyCanaryScalar(dst, pat)
	}
	var pat32 [32]byte
	copy(pat32[0:16], pat[:])
	copy(pat32[16:32], pat[:])
	v := archsimd.LoadUint8x32Array(&pat32)
	zero := archsimd.BroadcastUint8x32(0)
	acc := zero
	n := len(dst)
	i := 0
	for ; i+128 <= n; i += 128 {
		d0 := archsimd.LoadUint8x32(dst[i : i+32]).Xor(v)
		d1 := archsimd.LoadUint8x32(dst[i+32 : i+64]).Xor(v)
		d2 := archsimd.LoadUint8x32(dst[i+64 : i+96]).Xor(v)
		d3 := archsimd.LoadUint8x32(dst[i+96 : i+128]).Xor(v)
		acc = acc.Or(d0.Or(d1)).Or(d2.Or(d3))
	}
	for ; i+32 <= n; i += 32 {
		acc = acc.Or(archsimd.LoadUint8x32(dst[i : i+32]).Xor(v))
	}
	if acc.NotEqual(zero).ToBits() != 0 {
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
