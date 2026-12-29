package memlife

import "testing"

func TestBackendLateRelease(t *testing.T) {
	for _, arenaFirst := range []bool{false, true} {
		b := NewVibeMemBackend().(*VibeMemBackend)
		r, err := b.Alloc(4096, TagStoreMem)
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.NewArena(TagStoreMem, 65536)
		if err != nil {
			_ = r.Close()
			_ = b.Close()
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		first, last := r.Close, a.Close
		if arenaFirst {
			first, last = last, first
		}
		if err := first(); err != nil {
			t.Fatal(err)
		}
		if s := b.Stats(); s.LiveObjects != 1 {
			t.Fatalf("expected one outstanding allocation, got %+v", s)
		}
		if err := last(); err != nil {
			t.Fatal(err)
		}
		if s := b.Stats(); s.MappedBytes != 0 || s.LiveObjects != 0 || s.QuarantinedCount != 0 {
			t.Fatalf("backend retained mappings after last release: %+v", s)
		}
	}
}

func TestBackendConcurrentCloseAndRelease(t *testing.T) {
	b := NewVibeMemBackend().(*VibeMemBackend)
	start := make(chan struct{})
	done := make(chan error, 33)
	releases := []func() error{b.Close}
	for i := range 32 {
		r, err := b.Alloc(4096<<(i%5), TagStoreMem)
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, r.Close)
	}
	for _, release := range releases {
		go func() { <-start; done <- release() }()
	}
	close(start)
	for range releases {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if s := b.Stats(); s.MappedBytes != 0 || s.LiveObjects != 0 || s.QuarantinedCount != 0 {
		t.Fatalf("resources retained after concurrent shutdown: %+v", s)
	}
}
