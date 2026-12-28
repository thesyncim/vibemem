//go:build unix

package vibemem

import "golang.org/x/sys/unix"

func madviseDontNeed(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Madvise(b, unix.MADV_DONTNEED)
}

func madviseFree(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	if err := unix.Madvise(b, unix.MADV_FREE); err != nil {
		return unix.Madvise(b, unix.MADV_DONTNEED)
	}
	return nil
}
