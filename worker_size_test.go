package vibemem

import (
	"reflect"
	"testing"
)

// Report caller-owned control storage separately from the page-rounded
// mappings reported by BenchmarkWorkerFootprint.
func BenchmarkWorkerControlBytes(b *testing.B) {
	b.ReportMetric(float64(reflect.TypeFor[Worker]().Size()), "worker-B")
	b.ReportMetric(float64(reflect.TypeFor[ReturnQueue]().Size()), "queue-B")
}
