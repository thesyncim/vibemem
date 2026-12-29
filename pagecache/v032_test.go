package pagecache

import (
	"bytes"
	"errors"
	"testing"
)

func TestReplaceLeasedDirtyDropsSidecar(t *testing.T) {
	cache, err := New(nil, Options{
		PageSize:      4096,
		ResidentBytes: 4 * 4096,
		TrailerSize:   8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cache.CloseDiscard() }()

	key := Key{Offset: 0, LogicalID: 1, Generation: 1, Length: 4096, Kind: 1}
	page := make([]byte, 4096)
	copy(page[:4], "aaaa")
	if err := cache.AdmitBufferedDirty(key, page, 1); err != nil {
		t.Fatal(err)
	}

	lease, err := cache.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	lease.SetSidecar("pre-edit")
	if got := lease.Sidecar(); got != "pre-edit" {
		t.Fatalf("Sidecar before edit = %v, want pre-edit", got)
	}
	if _, err := cache.ReplaceLeasedCanonicalDirty(&lease, key, key, 0, []byte("aaaa"), []byte("bbbb"), 2); err != nil {
		t.Fatalf("ReplaceLeasedCanonicalDirty: %v", err)
	}
	if got := lease.Sidecar(); got != nil {
		t.Fatalf("Sidecar after in-place edit = %v, want nil", got)
	}
	lease.SetSidecar("post-edit")
	if got := lease.Sidecar(); got != "post-edit" {
		t.Fatalf("Sidecar after re-set = %v, want post-edit", got)
	}
	lease.Release()
}

func TestCanonicalSwapAndRestoreDropSidecar(t *testing.T) {
	cache, err := New(nil, Options{
		PageSize:      4096,
		ResidentBytes: 4 * 4096,
		TrailerSize:   8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cache.CloseDiscard() }()

	key := Key{Offset: 0, LogicalID: 2, Generation: 1, Length: 4096, Kind: 1}
	before := make([]byte, 4096)
	copy(before[:4], "old!")
	after := make([]byte, 4096)
	copy(after[:4], "new!")

	if err := cache.AdmitDirty(key, before, 1, false); err != nil {
		t.Fatal(err)
	}
	cache.MarkDurable(1)

	lease, err := cache.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	lease.SetSidecar("before-meta")
	lease.Release()

	if err := cache.ReplaceCanonicalDirty(key, before, after, 2); err != nil {
		t.Fatalf("ReplaceCanonicalDirty: %v", err)
	}
	lease, err = cache.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Sidecar(); got != nil {
		t.Fatalf("Sidecar after ReplaceCanonicalDirty = %v, want nil", got)
	}
	lease.SetSidecar("after-meta")
	lease.Release()

	if err := cache.RestoreCanonicalDirty(key, before, after, 2); err != nil {
		t.Fatalf("RestoreCanonicalDirty: %v", err)
	}
	lease, err = cache.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Sidecar(); got != nil {
		t.Fatalf("Sidecar after RestoreCanonicalDirty = %v, want nil", got)
	}
	lease.Release()
}

func TestFrameWriteLockAndArenaAccessors(t *testing.T) {
	cache, err := New(nil, Options{
		PageSize:      4096,
		ResidentBytes: 4 * 4096,
		TrailerSize:   8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cache.CloseDiscard() }()

	if cache.FrameCount() != 4 {
		t.Fatalf("FrameCount() = %d, want 4", cache.FrameCount())
	}
	if len(cache.Arena()) != 4*4096 {
		t.Fatalf("len(Arena()) = %d, want %d", len(cache.Arena()), 4*4096)
	}
	if cache.ExtentBytes(-1, 4096) != nil || cache.ExtentBytes(4, 4096) != nil || cache.ExtentBytes(3, 8192) != nil {
		t.Fatal("ExtentBytes accepted out-of-bounds input")
	}

	key := Key{Offset: 4096, LogicalID: 7, Generation: 3, Length: 4096, Kind: 5}
	idx, buf, err := cache.ReserveDirty(key, 3)
	if err != nil {
		t.Fatal(err)
	}
	copy(buf[:4], "wxyz")
	if err := cache.SealDirty(idx, key, 3, 4096-8); err != nil {
		t.Fatal(err)
	}
	ext := cache.ExtentBytes(idx, key.Length)
	if len(ext) != 4096 || cap(ext) != 4096 || !bytes.Equal(ext[:4], []byte("wxyz")) {
		t.Fatalf("ExtentBytes mismatch: len=%d cap=%d head=%q", len(ext), cap(ext), ext[:4])
	}

	// Mismatched metadata fails closed without leaving the lock held.
	if locked, err := cache.LockFrameWrite(idx, key.Offset+4096, key.Length, key.Kind, false, nil); locked || err != nil {
		t.Fatalf("LockFrameWrite(wrong offset) = (%v, %v), want (false, nil)", locked, err)
	}
	// Edit the write-pinned reserved frame in place so needsReseal is set.
	lease, err := cache.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	idx = lease.FrameIndex()
	if _, err := cache.ReplaceLeasedCanonicalDirty(&lease, key, key, 0, []byte("wxyz"), []byte("1234"), 5); err != nil {
		t.Fatal(err)
	}
	lease.Release()

	// requireSealed rejects an unsealed frame.
	if locked, err := cache.LockFrameWrite(idx, key.Offset, key.Length, key.Kind, true, nil); locked || err != nil {
		t.Fatalf("LockFrameWrite(requireSealed) = (%v, %v), want (false, nil)", locked, err)
	}

	// Reseal error unlocks and preserves needsReseal.
	sentinel := errors.New("reseal boom")
	if locked, err := cache.LockFrameWrite(idx, key.Offset, key.Length, key.Kind, false, func([]byte) error {
		return sentinel
	}); locked || !errors.Is(err, sentinel) {
		t.Fatalf("LockFrameWrite(reseal err) = (%v, %v), want (false, %v)", locked, err, sentinel)
	}
	if !cache.NeedsReseal(key) {
		t.Fatal("NeedsReseal cleared after failed reseal")
	}

	// Successful reseal clears needsReseal and holds lock until UnlockFrameWrite.
	var saw []byte
	locked, err := cache.LockFrameWrite(idx, key.Offset, key.Length, key.Kind, false, func(page []byte) error {
		saw = append([]byte(nil), page[:4]...)
		return nil
	})
	if !locked || err != nil {
		t.Fatalf("LockFrameWrite(reseal ok) = (%v, %v), want (true, nil)", locked, err)
	}
	if string(saw) != "1234" {
		t.Fatalf("reseal saw %q, want 1234", saw)
	}
	cache.UnlockFrameWrite(idx)
	if cache.NeedsReseal(key) {
		t.Fatal("NeedsReseal still set after successful reseal")
	}
}

func TestMarkUnreachableReclaimsBufferedDirty(t *testing.T) {
	cache, err := New(nil, Options{
		PageSize:      4096,
		ResidentBytes: 4 * 4096,
		TrailerSize:   8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cache.CloseDiscard() }()

	key := Key{Offset: 0, LogicalID: 11, Generation: 1, Length: 4096, Kind: 1}
	page := make([]byte, 4096)
	copy(page[:4], "buff")
	if err := cache.AdmitBufferedDirty(key, page, UnfencedDirtyGeneration); err != nil {
		t.Fatalf("AdmitBufferedDirty: %v", err)
	}
	if dirty := cache.DirtyReservedBytes(); dirty != 4096 {
		t.Fatalf("DirtyReservedBytes before MarkUnreachable = %d, want 4096", dirty)
	}

	// MarkUnreachable must immediately reclaim an unpinned buffered-owned frame.
	cache.MarkUnreachable([]Key{key})
	if dirty := cache.DirtyReservedBytes(); dirty != 0 {
		t.Fatalf("DirtyReservedBytes after MarkUnreachable = %d, want 0", dirty)
	}
	if got := cache.Stats().ReadyFrames; got != 0 {
		t.Fatalf("ReadyFrames after MarkUnreachable = %d, want 0", got)
	}
}
