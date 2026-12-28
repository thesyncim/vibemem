//go:build !unix

package vibemem

const outsideHeap = false

func osPageSize() int {
	return 4096
}

func mmapAlloc(size int) ([]byte, error) {
	if size < 0 {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return nil, nil
	}
	return make([]byte, size), nil
}

func mmapRelease(_ []byte) error {
	return nil
}
