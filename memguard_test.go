//go:build unix && memguard

package vibemem

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
)

func runMemguardHelper(t *testing.T, mode string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMemguardSubprocessHelper$")
	cmd.Env = append(os.Environ(), "VIBEMEM_MEMGUARD_HELPER="+mode)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func assertSIGSEGV(t *testing.T, mode, out string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("mode %q exited 0; expected hardware SIGSEGV crash\noutput:\n%s", mode, out)
	}
	if !strings.Contains(out, "SIGSEGV") && !strings.Contains(out, "segmentation violation") && !strings.Contains(out, "fatal error: fault") {
		t.Fatalf("mode %q did not report SIGSEGV:\nerr=%v\noutput:\n%s", mode, err, out)
	}
	t.Logf("mode %q verified SIGSEGV (err=%v)", mode, err)
}

func memguardHelperAllocSite(a *Allocator, size int) (Handle, []byte) {
	h, b, err := a.Alloc(size)
	if err != nil {
		panic(err)
	}
	return h, b
}

func memguardHelperFirstFreeSite(a *Allocator, h Handle) {
	if err := a.Free(h); err != nil {
		panic(err)
	}
}

func TestMemguardSubprocessHelper(t *testing.T) {
	mode := os.Getenv("VIBEMEM_MEMGUARD_HELPER")
	if mode == "" {
		return
	}

	switch mode {
	case "uaf_read":
		a := New()
		h, b := memguardHelperAllocSite(a, 128)
		b[0] = 0x42
		memguardHelperFirstFreeSite(a, h)
		// Dangling read into PROT_NONE dataPages MUST SIGSEGV immediately.
		v := b[0]
		fmt.Fprintf(os.Stderr, "UNEXPECTED READ VALUE: %d\n", v)

	case "uaf_write":
		a := New()
		h, b := memguardHelperAllocSite(a, 128)
		memguardHelperFirstFreeSite(a, h)
		// Dangling write into PROT_NONE dataPages MUST SIGSEGV immediately.
		b[0] = 0x99
		fmt.Fprintf(os.Stderr, "UNEXPECTED WRITE SUCCEEDED\n")

	case "double_free":
		a := New()
		h, _ := memguardHelperAllocSite(a, 128)
		memguardHelperFirstFreeSite(a, h)
		// Second free MUST panic with both alloc and first-free stack traces.
		_ = a.Free(h)

	case "leak_on_close":
		a := New()
		_, _ = memguardHelperAllocSite(a, 256)
		// Close MUST panic reporting leaked allocation with its creation stack trace.
		_ = a.Close()

	case "oob_right_guard":
		a := New()
		h, _ := memguardHelperAllocSite(a, 128)
		a.guard.mu.Lock()
		e := a.guard.live[h]
		a.guard.mu.Unlock()
		// Byte immediately after last byte of right-aligned user buffer is trailing PROT_NONE guard page.
		v := e.mapping[e.page+len(e.dataPages)]
		fmt.Fprintf(os.Stderr, "UNEXPECTED OOB RIGHT READ: %d\n", v)

	case "oob_left_guard":
		a := New(WithUnderflowGuard(true))
		h, _ := memguardHelperAllocSite(a, 128)
		a.guard.mu.Lock()
		e := a.guard.live[h]
		a.guard.mu.Unlock()
		// Byte immediately before byte 0 of left-aligned user buffer is leading PROT_NONE guard page.
		v := e.mapping[e.page-1]
		fmt.Fprintf(os.Stderr, "UNEXPECTED OOB LEFT READ: %d\n", v)

	case "canary_gap":
		a := New()
		h, _ := memguardHelperAllocSite(a, 128)
		a.guard.mu.Lock()
		e := a.guard.live[h]
		e.dataPages[0] ^= 0xFF
		a.guard.mu.Unlock()
		_ = a.Free(h)

	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

func TestMemguardReadAfterFreeSIGSEGV(t *testing.T) {
	out, err := runMemguardHelper(t, "uaf_read")
	assertSIGSEGV(t, "uaf_read", out, err)
}

func TestMemguardWriteAfterFreeSIGSEGV(t *testing.T) {
	out, err := runMemguardHelper(t, "uaf_write")
	assertSIGSEGV(t, "uaf_write", out, err)
}

func TestMemguardOOBRightGuardSIGSEGV(t *testing.T) {
	out, err := runMemguardHelper(t, "oob_right_guard")
	assertSIGSEGV(t, "oob_right_guard", out, err)
}

func TestMemguardOOBLeftGuardSIGSEGV(t *testing.T) {
	out, err := runMemguardHelper(t, "oob_left_guard")
	assertSIGSEGV(t, "oob_left_guard", out, err)
}

func TestMemguardDoubleFreeStacks(t *testing.T) {
	out, err := runMemguardHelper(t, "double_free")
	if err == nil {
		t.Fatalf("expected double_free subprocess to panic\noutput:\n%s", out)
	}
	for _, want := range []string{
		"double free detected",
		"allocated at:",
		"memguardHelperAllocSite",
		"first freed at:",
		"memguardHelperFirstFreeSite",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("double_free output missing %q:\n%s", want, out)
		}
	}
	t.Log("double_free verified both allocation and first-free stack traces")
}

func TestMemguardLeakOnCloseStacks(t *testing.T) {
	out, err := runMemguardHelper(t, "leak_on_close")
	if err == nil {
		t.Fatalf("expected leak_on_close subprocess to panic\noutput:\n%s", out)
	}
	for _, want := range []string{
		"detected 1 leaked allocation(s) on Close",
		"size=256",
		"memguardHelperAllocSite",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("leak_on_close output missing %q:\n%s", want, out)
		}
	}
	t.Log("leak_on_close verified creation stack trace")
}

func TestMemguardSubpageGapCanaryPanic(t *testing.T) {
	out, err := runMemguardHelper(t, "canary_gap")
	if err == nil {
		t.Fatalf("expected canary_gap subprocess to panic\noutput:\n%s", out)
	}
	for _, want := range []string{
		"canary corruption",
		"leading-gap",
		"memguardHelperAllocSite",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("canary_gap output missing %q:\n%s", want, out)
		}
	}
	t.Log("canary_gap verified gap corruption panic with allocation stack trace")
}

func TestMemguardQuarantineAndConcurrentStorm(t *testing.T) {
	a := New(WithQuarantineLimit(64, 16<<20))
	defer func() {
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				sz := 32 + ((id*17 + i*31) % 4096)
				h, b, err := a.Alloc(sz)
				if err != nil {
					t.Errorf("Alloc(%d): %v", sz, err)
					return
				}
				b[0] = byte(id)
				b[sz-1] = byte(i)
				view, ok := a.Bytes(h)
				if !ok || view[0] != byte(id) || view[sz-1] != byte(i) {
					t.Errorf("Bytes mismatch at g=%d i=%d", id, i)
					return
				}
				if err := a.Free(h); err != nil {
					t.Errorf("Free: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	st := a.Stats()
	if st.LiveObjects != 0 {
		t.Fatalf("LiveObjects = %d, want 0", st.LiveObjects)
	}
	if st.QuarantinedCount > 64 {
		t.Fatalf("QuarantinedCount = %d exceeds cap 64", st.QuarantinedCount)
	}
	reclaimed := a.Purge()
	if reclaimed != int(st.QuarantinedCount) {
		t.Fatalf("Purge() = %d, want %d", reclaimed, st.QuarantinedCount)
	}
	a.AssertNoLeaks(t)
}
