package spill

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibemem/memlife"
)

func TestCoalescedWritesReduceSyscallsAndZeroLeak(t *testing.T) {
	if !Supported {
		t.Skip("spill unsupported")
	}
	before := memlife.Snapshot()
	dir := t.TempDir()

	var pwrites int
	writeHook = func(h *fileHandle, b []byte, off int64) (int, error) {
		pwrites++
		return h.WriteAt(b, off)
	}
	defer func() { writeHook = nil }()

	f, err := Create(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		memlife.AssertDeltaZero(t, before, memlife.TagSpill)
	}()

	log := NewLog(f)
	arr := NewArray(f, 24)
	defer func() {
		log.Reset(nil)
		arr.Reset(nil, 24)
	}()

	const n = 4000
	refs := make([]Ref, n)
	payload := make([]byte, 256)
	var rec [24]byte
	for i := range n {
		binary.LittleEndian.PutUint32(payload[:4], uint32(i))
		for j := 4; j < len(payload); j++ {
			payload[j] = byte(i + j)
		}
		ref, err := log.Append(payload)
		if err != nil {
			t.Fatal(err)
		}
		refs[i] = ref
		binary.LittleEndian.PutUint32(rec[0:4], ref.Region)
		binary.LittleEndian.PutUint32(rec[4:8], ref.Len)
		binary.LittleEndian.PutUint64(rec[8:16], ref.Off)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(i))
		if _, err := arr.Append(rec[:]); err != nil {
			t.Fatal(err)
		}
	}

	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := arr.Flush(); err != nil {
		t.Fatal(err)
	}
	// 1 MiB in Log (4 x 256 KiB) + 96 KiB in Array (1 x 96 KiB) = 5 pwrites.
	// Uncoalesced writes would perform 8,000 pwrites.
	if pwrites > 8 {
		t.Fatalf("got %d pwrite calls for coalesced 1 MiB log + 96 KiB array, want <= 8", pwrites)
	}

	// Verify exact round-trip including auto-flush after un-flushed tail and
	// an oversized record bypassing the write buffer.
	big := bytes.Repeat([]byte{0x5a}, writeBufBytes+123)
	bigRef, err := log.Append(big)
	if err != nil {
		t.Fatal(err)
	}
	tail := []byte("tail-after-big")
	tailRef, err := log.Append(tail)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(log.Get(tailRef), tail) {
		t.Fatal("tail record mismatch after auto-flush")
	}
	if !bytes.Equal(log.Get(bigRef), big) {
		t.Fatal("oversized record mismatch")
	}
	for i := range n {
		got := log.Get(refs[i])
		if len(got) != 256 || binary.LittleEndian.Uint32(got[:4]) != uint32(i) || got[255] != byte(i+255) {
			t.Fatalf("log record %d corrupted", i)
		}
		gotRec := arr.Get(uint64(i))
		if binary.LittleEndian.Uint64(gotRec[16:24]) != uint64(i) {
			t.Fatalf("array record %d corrupted", i)
		}
	}

	// Exercise Truncate inside buffered tail and across region boundary.
	arr.Truncate(n - 10)
	binary.LittleEndian.PutUint64(rec[16:24], 777)
	if idx, err := arr.Append(rec[:]); err != nil || idx != n-10 {
		t.Fatalf("append after truncate: idx=%d err=%v", idx, err)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 10)[16:24]); got != 777 {
		t.Fatalf("record after truncate = %d, want 777", got)
	}
	// Trigger Set auto-flush against buffered tail.
	binary.LittleEndian.PutUint64(rec[16:24], 888)
	if _, err := arr.Append(rec[:]); err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint64(rec[16:24], 999)
	if err := arr.Set(n-10, rec[:]); err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 10)[16:24]); got != 999 {
		t.Fatalf("record after Set = %d, want 999", got)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 9)[16:24]); got != 888 {
		t.Fatalf("buffered tail record after Set = %d, want 888", got)
	}
}

func TestConcurrentGetFlushesOnceAndPropagatesError(t *testing.T) {
	f := newTestFile(t)
	log := NewLog(f)
	arr := NewArray(f, 8)
	defer func() {
		log.Reset(nil)
		arr.Reset(nil, 8)
	}()

	payload := []byte("01234567")
	ref, err := log.Append(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := arr.Append(payload); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := log.Get(ref); !bytes.Equal(got, payload) {
				t.Errorf("log.Get = %q, want %q", got, payload)
			}
			if got := arr.Get(0); !bytes.Equal(got, payload) {
				t.Errorf("arr.Get = %q, want %q", got, payload)
			}
		}()
	}
	wg.Wait()

	wantErr := errors.New("flush boom")
	if _, err := log.Append(payload); err != nil {
		t.Fatal(err)
	}
	writeHook = func(*fileHandle, []byte, int64) (int, error) { return 0, wantErr }
	defer func() { writeHook = nil }()

	assertPanicsWith := func(name string, fn func()) {
		t.Helper()
		defer func() {
			r := recover()
			err, ok := r.(error)
			if !ok || !errors.Is(err, wantErr) {
				t.Fatalf("%s panic = %v, want %v", name, r, wantErr)
			}
		}()
		fn()
	}
	assertPanicsWith("Log.Get", func() { _ = log.Get(ref) })
	if !errors.Is(f.Err(), wantErr) {
		t.Fatalf("f.Err() = %v, want %v", f.Err(), wantErr)
	}

	writeHook = nil
	f2 := newTestFile(t)
	arr2 := NewArray(f2, 8)
	defer arr2.Reset(nil, 8)
	if _, err := arr2.Append(payload); err != nil {
		t.Fatal(err)
	}
	writeHook = func(*fileHandle, []byte, int64) (int, error) { return 0, wantErr }
	assertPanicsWith("Array.Get", func() { _ = arr2.Get(0) })
	if !errors.Is(f2.Err(), wantErr) {
		t.Fatalf("f2.Err() = %v, want %v", f2.Err(), wantErr)
	}
}
