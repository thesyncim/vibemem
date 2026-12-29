package extsort

import (
	"errors"
	"testing"
)

func TestRunSetRetry(t *testing.T) {
	for _, failFinish := range []bool{false, true} {
		sink := newMemSink([16]byte{1}, 1, 4096)
		fail := false
		rejected := errors.New("transient read")
		read := func(r PageRef, d []byte) error {
			if fail && r.LogicalID == 3 {
				return rejected
			}
			return sink.read(r, d)
		}
		set, err := NewRunSet(DefaultCodec(), sink, read, 4096)
		if err != nil {
			t.Fatal(err)
		}
		builder, err := NewStreamingRunBuilder(DefaultCodec(), sink, 4096, 2, 512, set.Add)
		if err != nil {
			t.Fatal(err)
		}
		add := func(i byte) error {
			if err := builder.Add(0, []byte{i}, 0, 1); err != nil {
				return err
			}
			_, err := builder.Finish()
			return err
		}
		for i := byte(1); i <= 3; i++ {
			if err := add(i); err != nil {
				t.Fatal(err)
			}
		}
		original := set.levels
		fail = true
		want := 4
		if failFinish {
			want = 3
			_, err = set.Finish()
		} else {
			err = add(4)
		}
		if !errors.Is(err, rejected) || original != set.levels {
			t.Fatalf("failure lost input, err=%v", err)
		}
		fail = false
		if _, err := builder.Finish(); err != nil {
			t.Fatal(err)
		}
		r, err := set.FinishReuse()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		err = ForEachMerged(DefaultCodec(), sink.read, r, [16]byte{1}, 1, func(rec Record) error {
			n++
			if len(rec.Key) != 1 || int(rec.Key[0]) != n {
				t.Fatalf("record %d: %x", n, rec.Key)
			}
			return nil
		})
		if err != nil || n != want {
			t.Fatalf("retry yielded %d records, want %d: %v", n, want, err)
		}
		if _, err := set.Finish(); err != nil || set.work.scratch != nil {
			t.Fatal("scratch retained")
		}
	}
}

func TestMergePairRejectsZeroPageSize(t *testing.T) {
	sink := newMemSink([16]byte{1}, 1, 4096)
	r := Region{Pages: 1, Runs: 1, First: PageRef{Kind: DefaultCodec().PageKind}}
	if _, err := MergePair(DefaultCodec(), sink, sink.read, r, r, 0); !errors.Is(err, ErrInvalidWrite) {
		t.Fatal(err)
	}
}
func BenchmarkStreamingReuse(b *testing.B) {
	p := &stagedPool{memSink: newMemSink([16]byte{1}, 1, 4096)}
	for i := range p.pagesPool {
		buf := make([]byte, 4096)
		p.pagesPool[i].data = buf
		p.pages[uint64(i)*4096] = buf
	}
	keys := fixtureKeys()

	set, err := NewRunSet(DefaultCodec(), p, p.read, 4096)
	if err != nil {
		b.Fatal(err)
	}
	builder, err := NewStreamingRunBuilder(DefaultCodec(), p, 4096, 32, 4096, set.Add)
	if err != nil {
		b.Fatal(err)
	}
	batch := func() {
		p.used = 0
		for i := range 2048 {
			if err := builder.Add(0, keys[(i*37)%32][:], 0, 1<<uint(i%64)); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := builder.Finish(); err != nil {
			b.Fatal(err)
		}
		result, err := set.FinishReuse()
		if err != nil || result.Pages != 1 || p.used != 127 {
			b.Fatalf("result=%+v staged=%d err=%v", result, p.used, err)
		}
	}
	batch()
	b.ReportAllocs()
	for b.Loop() {
		batch()
	}
}
