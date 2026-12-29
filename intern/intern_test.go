package intern

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func TestKeyInternerRoundTripAndReset(t *testing.T) {
	var in KeyInterner
	in.Reserve(16)
	a := in.Intern([]byte("alpha"))
	b := in.InternString("beta")
	if got := in.InternString("alpha"); got != a {
		t.Fatalf("duplicate alpha id = %d, want %d", got, a)
	}
	if a == b || in.Len() != 2 {
		t.Fatalf("ids = (%d, %d), len = %d", a, b, in.Len())
	}
	if !bytes.Equal(in.Key(a), []byte("alpha")) || !bytes.Equal(in.Key(b), []byte("beta")) {
		t.Fatalf("unexpected keys: %q %q", in.Key(a), in.Key(b))
	}
	if id, ok := in.Lookup([]byte("beta")); !ok || id != b {
		t.Fatalf("Lookup(beta) = (%d, %v), want (%d, true)", id, ok, b)
	}
	if _, ok := in.LookupString("missing"); ok {
		t.Fatal("LookupString(missing) unexpectedly succeeded")
	}

	// Mutating caller buffer must not affect interned slice.
	buf := []byte("gamma")
	g := in.Intern(buf)
	buf[0] = 'X'
	if string(in.Key(g)) != "gamma" {
		t.Fatalf("Key mutated to %q", in.Key(g))
	}

	// Large keys allocate a dedicated chunk and reuse it across Reset.
	big := bytes.Repeat([]byte("z"), internMaxChunk+17)
	bigID := in.Intern(big)
	if !bytes.Equal(in.Key(bigID), big) {
		t.Fatal("large key mismatch")
	}

	in.Reset()
	if in.Len() != 0 {
		t.Fatalf("Len after Reset = %d, want 0", in.Len())
	}
	if got := in.InternString("fresh"); got != 0 {
		t.Fatalf("first id after Reset = %d, want 0", got)
	}
	if got := in.Intern(big); got != 1 {
		t.Fatalf("second id after Reset = %d, want 1", got)
	}
	allocs := testing.AllocsPerRun(20, func() {
		in.Reset()
		_ = in.InternString("fresh")
		_ = in.Intern(big)
	})
	if allocs != 0 {
		t.Fatalf("warm Reset+Intern allocs = %v, want 0", allocs)
	}
}

func TestKeyInternerAppendKeyIDsParity(t *testing.T) {
	doc := []byte(`{"a":1,"b\u0031":2,"nested":{"b1":3,"a":4,"deep":{"x":5}},"c":6}`)
	plain, err := vibejson.BuildIndex(doc, make([]vibejson.IndexEntry, 0, 32))
	if err != nil {
		t.Fatalf("BuildIndex: %v", err)
	}
	hashed, err := vibejson.BuildIndexOptions(doc, make([]vibejson.IndexEntry, 0, 32), document.IndexOptions{HashKeys: true})
	if err != nil {
		t.Fatalf("BuildIndexOptions(HashKeys): %v", err)
	}

	var k1, k2 KeyInterner
	gotPlain := k1.AppendKeyIDs(nil, plain)
	gotHashed := k2.AppendKeyIDs(nil, hashed)
	if len(gotPlain) != len(gotHashed) {
		t.Fatalf("len mismatch: plain=%v hashed=%v", gotPlain, gotHashed)
	}
	for i := range gotPlain {
		if gotPlain[i] != gotHashed[i] {
			t.Fatalf("id[%d] mismatch: plain=%v hashed=%v", i, gotPlain, gotHashed)
		}
	}
	// "b\u0031" and "b1" must share one id; "a" must share one id.
	if gotPlain[1] != gotPlain[3] {
		t.Fatalf("escaped/unescaped key mismatch: %v", gotPlain)
	}
	if gotPlain[0] != gotPlain[4] {
		t.Fatalf("repeated key mismatch: %v", gotPlain)
	}
	if string(k1.Key(gotPlain[1])) != "b1" {
		t.Fatalf("decoded key = %q, want b1", k1.Key(gotPlain[1]))
	}
}

func TestKeyInternerGrowth(t *testing.T) {
	var in KeyInterner
	const n = 500
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%04d", i)
		if got := in.InternString(key); got != uint32(i) {
			t.Fatalf("id(%s) = %d, want %d", key, got, i)
		}
	}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%04d", i)
		if got, ok := in.LookupString(key); !ok || got != uint32(i) {
			t.Fatalf("LookupString(%s) = (%d, %v)", key, got, ok)
		}
	}
}

func TestValueInterner(t *testing.T) {
	var v ValueInterner
	id0 := v.Intern([]byte("hello"))
	id1 := v.InternString("world")
	if got := v.InternString("hello"); got != id0 {
		t.Fatalf("duplicate hello = %d, want %d", got, id0)
	}
	if v.Len() != 2 || v.Bytes() != 10 {
		t.Fatalf("Len=%d Bytes=%d, want (2, 10)", v.Len(), v.Bytes())
	}
	if v.Count(id0) != 2 || v.Count(id1) != 1 {
		t.Fatalf("counts = (%d, %d)", v.Count(id0), v.Count(id1))
	}
	if id, ok := v.Lookup([]byte("world")); !ok || id != id1 {
		t.Fatalf("Lookup(world) = (%d, %v)", id, ok)
	}
	if id, ok := v.LookupString("hello"); !ok || id != id0 {
		t.Fatalf("LookupString(hello) = (%d, %v)", id, ok)
	}
	if string(v.Value(id0)) != "hello" {
		t.Fatalf("Value(0) = %q", v.Value(id0))
	}
	v.Reset()
	if v.Len() != 0 || v.Bytes() != 0 {
		t.Fatalf("after Reset: Len=%d Bytes=%d", v.Len(), v.Bytes())
	}
}

func TestSeenSet(t *testing.T) {
	var s SeenSet
	if s.AddOrSeen(0) || !s.AddOrSeen(0) {
		t.Fatal("zero-key tracking failed")
	}
	for i := uint64(1); i <= 300; i++ {
		if s.AddOrSeen(i * 0x9e3779b97f4a7c15) {
			t.Fatalf("first insert %d reported seen", i)
		}
	}
	for i := uint64(1); i <= 300; i++ {
		if !s.AddOrSeen(i * 0x9e3779b97f4a7c15) {
			t.Fatalf("second insert %d reported unseen", i)
		}
	}
	if s.Len() != 301 {
		t.Fatalf("Len = %d, want 301", s.Len())
	}
	s.Reset()
	if s.Len() != 0 || s.AddOrSeen(0) {
		t.Fatal("Reset failed")
	}
}
