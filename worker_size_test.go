package vibemem

import (
	"encoding/binary"
	"os"
	"reflect"
	"runtime"
	"testing"
)

// Report caller-owned control storage separately from the page-rounded
// mappings reported by BenchmarkWorkerFootprint.
func BenchmarkWorkerControlBytes(b *testing.B) {
	b.ReportMetric(float64(reflect.TypeFor[Worker]().Size()), "worker-B")
	b.ReportMetric(float64(reflect.TypeFor[ReturnQueue]().Size()), "queue-B")
}

// Linux exposes one 64-bit entry per virtual page in /proc/self/pagemap.
// Count only the present bit in this process's Worker mappings. Neither
// uncommitted pages nor the Go heap belong in this measurement.
func workerResidentBytes(b *testing.B, pages *os.File, w *Worker) int {
	if pages == nil {
		return 0
	}
	page := os.Getpagesize()
	total := 0
	count := func(data []byte) {
		if cap(data) == 0 {
			return
		}
		addr := reflect.ValueOf(data).Pointer()
		off := int64(addr/uintptr(page)) * 8
		entries := make([]byte, cap(data)/page*8)
		if _, err := pages.ReadAt(entries, off); err != nil {
			b.Fatal(err)
		}
		for len(entries) > 0 {
			total += int(binary.NativeEndian.Uint64(entries)>>63) * page
			entries = entries[8:]
		}
	}
	count(w.meta)
	if w.payload != nil {
		count(w.payload)
	} else {
		for i := range w.blocks {
			count(w.blocks[i].data)
		}
	}
	runtime.KeepAlive(w)
	return total
}

func workerPageMap(b *testing.B) *os.File {
	if runtime.GOOS != "linux" {
		return nil
	}
	f, err := os.Open("/proc/self/pagemap")
	if err != nil {
		b.Logf("per-mapping residency unavailable: %v", err)
		return nil
	}
	b.Cleanup(func() { _ = f.Close() })
	return f
}
