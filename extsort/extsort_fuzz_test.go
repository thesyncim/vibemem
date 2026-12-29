package extsort

import "testing"

func FuzzOpenRunPage(f *testing.F) {
	codec := DefaultCodec()
	storeID := [16]byte{1, 2, 3, 4}
	seed := make([]byte, 512)
	_, _ = EncodeRunPage(codec, seed, storeID, 1, 1, 1, 0, true, []Record{
		{IndexID: 0, Key: []byte("a"), TileID: 0, Mask: 1},
	})
	f.Add(seed)
	f.Add(make([]byte, 512))
	f.Add([]byte("short"))

	ref := PageRef{Offset: 0, LogicalID: 1, Generation: 1, Length: 512, Kind: codec.PageKind}
	f.Fuzz(func(t *testing.T, data []byte) {
		view, err := OpenRunPage(codec, data, ref, storeID, 1)
		if err != nil {
			return
		}
		it := view.Iterator()
		n := 0
		for {
			rec, ok := it.Next()
			if !ok {
				break
			}
			if rec.Mask == 0 || len(rec.Key) == 0 {
				t.Fatalf("invalid decoded record: %+v", rec)
			}
			n++
		}
		if n != view.Len() {
			t.Fatalf("decoded %d records, header promised %d", n, view.Len())
		}
	})
}
