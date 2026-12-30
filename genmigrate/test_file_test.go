package genmigrate

import (
	"os"
	"testing"
)

type testFile = os.File

func createTempFile(t *testing.T, pattern string) (*os.File, error) {
	t.Helper()
	return os.CreateTemp(t.TempDir(), pattern)
}
