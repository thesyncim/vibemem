//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package vibemem

func simdActive() bool { return false }

func fillByteImpl(dst []byte, val byte) {
	fillByteScalar(dst, val)
}

func fillCanaryImpl(dst []byte, pat [16]byte) {
	fillCanaryScalar(dst, pat)
}

func verifyCanaryImpl(dst []byte, pat [16]byte) (badOff int, want, got byte, ok bool) {
	return verifyCanaryScalar(dst, pat)
}
