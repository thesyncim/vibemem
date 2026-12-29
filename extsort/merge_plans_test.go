package extsort

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

// Reuse extsort_test.go's sink and input distribution. The read counter
// excludes the final verification walk. Stage count includes initial runs.
type fixtureSortResult struct {
	sink   *memSink
	final  Region
	reads  int
	stages int
}

func fixtureKeys() [256][16]byte {
	var keys [256][16]byte
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i][:8], uint64(i*7919))
	}
	return keys
}

func fixtureSort(keys *[256][16]byte, fan int) (fixtureSortResult, error) {
	codec := DefaultCodec()
	sink := newMemSink([16]byte{1}, 1, 4096)
	reads := 0
	read := func(ref PageRef, dst []byte) error {
		reads++
		return sink.read(ref, dst)
	}
	var builder *RunBuilder
	var ladder *RunSet
	var err error
	if fan == 0 {
		ladder, err = NewRunSet(codec, sink, read, 4096)
		if err != nil {
			return fixtureSortResult{}, err
		}
		builder, err = NewStreamingRunBuilder(codec, sink, 4096, 64, 4096, ladder.Add)
	} else {
		builder, err = NewRunBuilder(codec, sink, 4096, 64, 4096)
	}
	if err != nil {
		return fixtureSortResult{}, err
	}
	for i := range 512 {
		key := keys[(i*37)%len(keys)][:]
		if err := builder.Add(uint32(i%2), key, uint32(i%8), 1<<uint(i%64)); err != nil {
			return fixtureSortResult{}, err
		}
	}
	region, err := builder.Finish()
	if err != nil {
		return fixtureSortResult{}, err
	}
	if ladder != nil {
		region, err = ladder.Finish()
	} else {
		region, err = MergeRuns(codec, sink, read, region, 4096, fan)
	}
	if err != nil {
		return fixtureSortResult{}, err
	}
	return fixtureSortResult{sink, region, reads, len(sink.pages)}, nil
}

func TestMergePlans(t *testing.T) {
	keys := fixtureKeys()
	for _, fan := range []int{0, 2, 4, 8} {
		result, err := fixtureSort(&keys, fan)
		if err != nil {
			t.Fatal(err)
		}
		// 37 is coprime to 256. The second half repeats all tuples,
		// including their masks. Check against the original input.
		seen := [256]bool{}
		err = ForEachMerged(DefaultCodec(), result.sink.read, result.final, [16]byte{1}, 1, func(r Record) error {
			if len(r.Key) != 16 {
				return fmt.Errorf("unexpected key length %d", len(r.Key))
			}
			// 173 is the inverse of 37 modulo 256.
			k := binary.BigEndian.Uint64(r.Key) / 7919
			if k >= 256 || !bytes.Equal(keys[k][:], r.Key) {
				return fmt.Errorf("unexpected key %x", r.Key)
			}
			i := (k * 173) % 256
			if seen[i] || r.IndexID != uint32(i%2) || r.TileID != uint32(i%8) || r.Mask != 1<<(i%64) {
				return fmt.Errorf("unexpected or repeated record %d", i)
			}
			seen[i] = true
			return nil
		})
		if err != nil {
			t.Fatalf("plan %d: %v", fan, err)
		}
		for i, ok := range seen {
			if !ok {
				t.Fatalf("plan %d: missing record %d", fan, i)
			}
		}
		t.Logf("fan=%d (0 means RunSet) reads=%d pages staged=%d", fan, result.reads, result.stages)
	}
}

func BenchmarkMergePlans(b *testing.B) {
	keys := fixtureKeys()
	for _, fan := range []int{0, 2, 4, 8} {
		name := fmt.Sprintf("contiguous%d", fan)
		if fan == 0 {
			name = "streamingRunSet"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var reads, stages int64
			for b.Loop() {
				r, err := fixtureSort(&keys, fan)
				if err != nil {
					b.Fatal(err)
				}
				reads += int64(r.reads)
				stages += int64(r.stages)
			}
			b.ReportMetric(float64(reads)/float64(b.N), "reads/op")
			b.ReportMetric(float64(stages)/float64(b.N), "stages/op")
		})
	}
}
