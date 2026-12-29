package extsort

import "testing"

// Preallocate staging storage as a database page pool would. This separates
// the cost of the merge ladder from allocations made by the test sink.
type stagedPool struct {
	*memSink
	pagesPool [128]memPage
	used      int
}

func (p *stagedPool) AllocatePage(kind uint16, n uint32, _ uint32) (Page, error) {
	if p.used >= len(p.pagesPool) || n != 4096 {
		return nil, ErrInvalidWrite
	}
	page := &p.pagesPool[p.used]
	page.ref = PageRef{Kind: kind, Length: n, Generation: p.gen, Offset: uint64(p.used) * 4096, LogicalID: uint64(p.used + 1)}
	p.used++
	return page, nil
}

func BenchmarkStreamingPagePool(b *testing.B) {
	p := &stagedPool{memSink: newMemSink([16]byte{1}, 1, 4096)}
	for i := range p.pagesPool {
		buf := make([]byte, 4096)
		p.pagesPool[i].data = buf
		p.pages[uint64(i)*4096] = buf
	}
	keys := fixtureKeys()
	b.ReportAllocs()
	for b.Loop() {
		p.used = 0
		set, err := NewRunSet(DefaultCodec(), p, p.read, 4096)
		if err != nil {
			b.Fatal(err)
		}
		builder, err := NewStreamingRunBuilder(DefaultCodec(), p, 4096, 32, 4096, set.Add)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 2048 {
			if err := builder.Add(0, keys[(i*37)%32][:], 0, 1<<uint(i%64)); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := builder.Finish(); err != nil {
			b.Fatal(err)
		}
		result, err := set.Finish()
		if err != nil || result.Pages != 1 || p.used != 127 {
			b.Fatalf("result=%+v staged=%d err=%v", result, p.used, err)
		}
	}
}
