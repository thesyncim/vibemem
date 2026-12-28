//go:build !unix || !memguard

package vibemem

const memguardEnabled = false

type memguardState struct{}

func newMemguardState(_ allocatorConfig) *memguardState { return nil }

func (g *memguardState) alloc(_, _ int) (Handle, []byte, error) {
	return 0, nil, ErrInvalidSize
}

func (g *memguardState) bytes(_ Handle) ([]byte, bool) { return nil, false }

func (g *memguardState) free(_ Handle, _ int) error { return ErrClosed }

func (g *memguardState) purge() int { return 0 }

func (g *memguardState) stats() Stats { return Stats{} }

func (g *memguardState) close() error { return nil }
