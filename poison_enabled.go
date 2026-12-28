//go:build race || mempoison || memguard

package vibemem

// PoisonEnabled reports whether freed buffers are overwritten with PoisonPattern.
const PoisonEnabled = true

// PoisonPattern is the byte written over freed buffers when PoisonEnabled is true.
// It is intentionally invalid UTF-8 and easy to spot in memory dumps.
const PoisonPattern byte = 0xDB

func poisonFill(b []byte) {
	b = b[:cap(b)]
	for i := range b {
		b[i] = PoisonPattern
	}
}
