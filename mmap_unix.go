//go:build unix

package vibemem

import (
	"math"
	"os"

	"golang.org/x/sys/unix"
)

const outsideHeap = true

func osPageSize() int {
	page := os.Getpagesize()
	if page <= 0 {
		return 4096
	}
	return page
}

func roundUpPageSize(size int) (int, error) {
	if size < 0 {
		return 0, ErrInvalidSize
	}
	if size == 0 {
		return 0, nil
	}
	page := osPageSize()
	rem := page - 1
	if size > math.MaxInt-rem {
		return 0, ErrInvalidSize
	}
	return (size + rem) &^ rem, nil
}

func mmapAlloc(size int) ([]byte, error) {
	rounded, err := roundUpPageSize(size)
	if err != nil || rounded == 0 {
		return nil, err
	}
	return unix.Mmap(-1, 0, rounded, unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_PRIVATE|unix.MAP_ANON)
}

func mmapRelease(data []byte) error {
	if cap(data) == 0 {
		return nil
	}
	return unix.Munmap(data[:cap(data)])
}
