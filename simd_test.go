package vibemem

import (
	"bytes"
	"testing"
)

func TestSIMDByteFillEquivalence(t *testing.T) {
	lengths := []int{0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257, 4096, 16256}
	for _, n := range lengths {
		got := make([]byte, n)
		want := make([]byte, n)
		fillByteImpl(got, PoisonPattern)
		fillByteScalar(want, PoisonPattern)
		if !bytes.Equal(got, want) {
			t.Fatalf("fillByte mismatch at len=%d", n)
		}
	}
	t.Logf("SIMDEnabled()=%v", SIMDEnabled())
}

func TestSIMDCanaryFillAndVerifyEquivalence(t *testing.T) {
	pat := makeCanaryBlock(0x123456789ABCDEF)
	lengths := []int{0, 1, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257, 16256}
	for _, n := range lengths {
		got := make([]byte, n)
		want := make([]byte, n)
		fillCanaryImpl(got, pat)
		fillCanaryScalar(want, pat)
		if !bytes.Equal(got, want) {
			t.Fatalf("fillCanary mismatch at len=%d", n)
		}
		if _, _, _, ok := verifyCanaryImpl(got, pat); !ok {
			t.Fatalf("verifyCanaryImpl failed on clean buffer len=%d", n)
		}
		if _, _, _, ok := verifyCanaryScalar(want, pat); !ok {
			t.Fatalf("verifyCanaryScalar failed on clean buffer len=%d", n)
		}

		// Flip every single byte offset for small/medium buffers, and sampled offsets for huge buffers.
		step := 1
		if n > 300 {
			step = 97
		}
		for pos := 0; pos < n; pos += step {
			got[pos] ^= 0x55
			goff, gw, gg, gok := verifyCanaryImpl(got, pat)
			soff, sw, sg, sok := verifyCanaryScalar(got, pat)
			got[pos] ^= 0x55
			if gok || sok || goff != soff || gw != sw || gg != sg || goff != pos {
				t.Fatalf("verify mismatch len=%d pos=%d: impl=(%d,0x%02x,0x%02x,%v) scalar=(%d,0x%02x,0x%02x,%v)",
					n, pos, goff, gw, gg, gok, soff, sw, sg, sok)
			}
		}
	}
}

func BenchmarkPoisonFill(b *testing.B) {
	buf := make([]byte, 16<<10) // 16 KiB Apple Silicon page
	b.Run("Impl", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		for range b.N {
			fillByteImpl(buf, PoisonPattern)
		}
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		for range b.N {
			fillByteScalar(buf, PoisonPattern)
		}
	})
}

func BenchmarkVerifyCanary(b *testing.B) {
	pat := makeCanaryBlock(0xCAFEBABE12345678)
	buf := make([]byte, 16<<10) // 16 KiB memguard gap
	fillCanaryImpl(buf, pat)
	b.Run("Impl", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		for range b.N {
			if _, _, _, ok := verifyCanaryImpl(buf, pat); !ok {
				b.Fatal("unexpected mismatch")
			}
		}
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		for range b.N {
			if _, _, _, ok := verifyCanaryScalar(buf, pat); !ok {
				b.Fatal("unexpected mismatch")
			}
		}
	})
}
