package testkit

// Unit tests for the b.r1z leak fix: StableBuildDir / EnsureStableArtifact /
// WriteFileAtomic.
//
// The load-bearing regression property is "a build helper adds NOTHING new
// under os.TempDir()". The old helpers minted a fresh
// os.MkdirTemp("", "recall-...-") dir per call and leaked it; the new
// mechanism resolves a single deterministic path under the cache dir and
// reuses it. TestStableBuildDir_NoNewTempDir pins exactly that property and
// is the fails-before / passes-after test:
//
//   - AGAINST THE OLD CODE (os.MkdirTemp under $TMPDIR): a call created a
//     new recall-* entry in os.TempDir(), so the after-set would contain a
//     NEW name absent from the before-set and the test would FAIL.
//   - AGAINST THE NEW CODE (StableBuildDir under the cache dir): nothing
//     new appears in os.TempDir(), so the test PASSES.
//
// Verified manually by temporarily swapping the body of StableBuildDir for
// os.MkdirTemp("", "recall-testkit-"): the test failed with a newly created
// recall-testkit-* name reported; reverting made it pass.
//
// HERMETICITY. Both StableBuildDir tests pin XDG_CACHE_HOME to a fresh
// t.TempDir(). os.UserCacheDir() honors XDG_CACHE_HOME, so the stable root
// resolves under the per-test cache dir rather than the real ~/.cache. That
// keeps the tests parallel-safe, leaves zero residue in the real cache, and
// removes the fallback hazard where — if os.UserCacheDir() ever failed —
// StableBuildDir falls back to os.TempDir() and the test could self-trip its
// own no-new-temp assertion. Expected paths are recomputed from the pinned
// cache dir, never hardcoded.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// recallTempNames returns the SET of names directly under os.TempDir() that
// begin with "recall-". READ-ONLY: lists the temp root only, never mutates
// it. A set (not a count) so callers can diff before/after and flag only
// NEW names — a strict count comparison flakes when another bot on this
// shared VM concurrently creates or deletes an unrelated recall-* entry.
func recallTempNames(t *testing.T) map[string]struct{} {
	t.Helper()
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		t.Fatalf("read temp root %q: %v", os.TempDir(), err)
	}
	out := make(map[string]struct{})
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "recall-") {
			out[e.Name()] = struct{}{}
		}
	}
	return out
}

// TestStableBuildDir_NoNewTempDir is the b.r1z fails-before/passes-after
// guard: exercising the stable build mechanism must not add any recall-*
// entry to os.TempDir(). It compares name SETS, not counts, and fails only
// on a NEW name created during the test — concurrent creation/deletion of
// unrelated recall-* entries by other bots on this shared temp root cannot
// flake it (a strict count could flake either direction).
func TestStableBuildDir_NoNewTempDir(t *testing.T) {
	// Hermetic: os.UserCacheDir() honors XDG_CACHE_HOME, so the stable root
	// lands under this fresh cache dir, never the real ~/.cache — and, since
	// the dir never resolves to os.TempDir(), it can never appear in the
	// name-set diff below and self-trip the assertion.
	cache := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", cache)

	before := recallTempNames(t)

	dir, err := StableBuildDir("unit-nonewtemp")
	if err != nil {
		t.Fatalf("StableBuildDir: %v", err)
	}
	if err := EnsureStableArtifact(dir, func(d string) error {
		return os.WriteFile(filepath.Join(d, "artifact"), []byte("x"), 0o600)
	}); err != nil {
		t.Fatalf("EnsureStableArtifact: %v", err)
	}

	after := recallTempNames(t)
	var leaked []string
	for name := range after {
		if _, existed := before[name]; !existed {
			leaked = append(leaked, name)
		}
	}
	if len(leaked) > 0 {
		t.Fatalf("stable build added NEW recall-* entries to os.TempDir() %q: %v (leak regression)", os.TempDir(), leaked)
	}

	// The stable dir must live under the pinned cache dir, proving the build
	// output did not land in os.TempDir() at all.
	wantRoot := filepath.Join(cache, stableRootName, "unit-nonewtemp")
	if dir != wantRoot {
		t.Fatalf("stable dir = %q, want under pinned cache %q", dir, wantRoot)
	}

	// The artifact must actually exist — otherwise the no-new-temp result
	// would be vacuously true (the build never ran).
	if _, err := os.Stat(filepath.Join(dir, "artifact")); err != nil {
		t.Fatalf("artifact not written into stable dir: %v", err)
	}

	// EnsureStableArtifact retains a process-lifetime LOCK_SH on dir+".lock".
	// A FRESH open of the lock file (a distinct open-file-description) trying
	// LOCK_EX|LOCK_NB must fail with EWOULDBLOCK — that is the proof the
	// shared lock is still held and a would-be rebuilder is blocked.
	//
	// Semantics confirmed empirically: flock locks are per-open-file-
	// description. Re-flocking the RETAINED fd would succeed (same
	// description already holds the lock), so the assertion MUST use a fresh
	// os.Open of the same path; that fresh description contends with the held
	// LOCK_SH and a LOCK_EX request on it returns EWOULDBLOCK. (A LOCK_SH
	// request on the fresh fd would instead succeed, since shared locks are
	// mutually compatible — so we deliberately probe with LOCK_EX.)
	probe, err := os.OpenFile(dir+".lock", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open lock file for probe: %v", err)
	}
	defer probe.Close()
	err = unix.Flock(int(probe.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == nil {
		_ = unix.Flock(int(probe.Fd()), unix.LOCK_UN)
		t.Fatalf("LOCK_EX|LOCK_NB on a fresh fd succeeded; the process-lifetime shared lock was NOT retained (a rebuilder could clear the artifact out from under a consumer)")
	}
	if err != unix.EWOULDBLOCK {
		t.Fatalf("LOCK_EX|LOCK_NB failed with %v, want EWOULDBLOCK (shared lock held)", err)
	}
}

// TestStableBuildDir_ReusesSameDir pins the "one dir, not one-per-call"
// property: two sequential StableBuildDir calls for the same name resolve
// to the identical path (so nothing accumulates across invocations).
func TestStableBuildDir_ReusesSameDir(t *testing.T) {
	// Hermetic: pin the cache root so the expected path is recomputed from
	// XDG_CACHE_HOME and no residue lands in the real ~/.cache.
	cache := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", cache)

	a, err := StableBuildDir("unit-reuse")
	if err != nil {
		t.Fatalf("StableBuildDir #1: %v", err)
	}
	b, err := StableBuildDir("unit-reuse")
	if err != nil {
		t.Fatalf("StableBuildDir #2: %v", err)
	}
	if a != b {
		t.Fatalf("StableBuildDir not deterministic: %q != %q", a, b)
	}

	// And it lives under the pinned cache root, NOT as a per-call random
	// dir. The old leaking helpers used os.MkdirTemp, which returns a fresh
	// path per call; a reused path is the fix. Recompute the expected path
	// from XDG_CACHE_HOME (os.UserCacheDir honors it) rather than hardcoding.
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		t.Fatalf("os.UserCacheDir with XDG_CACHE_HOME set: base=%q err=%v", base, err)
	}
	if base != cache {
		t.Fatalf("os.UserCacheDir did not honor pinned XDG_CACHE_HOME: got %q want %q", base, cache)
	}
	want := filepath.Join(base, stableRootName, "unit-reuse")
	if a != want {
		t.Fatalf("StableBuildDir path = %q, want %q", a, want)
	}
}

// TestWriteFileAtomic_ContentModeAndNoTempResidue asserts WriteFileAtomic
// writes the exact bytes at the requested mode and — because it renames a
// temp file into place rather than truncating in place — leaves NO leftover
// temp file in the target directory. The absence of any ".<base>.tmp-*"
// sibling is the on-disk evidence of the rename-based implementation.
//
// A concurrent-reader partial-read check is deliberately omitted: making it
// non-flaky requires a data-size and timing large enough to reliably catch
// a torn read from a hypothetical plain os.WriteFile, which is inherently
// racy and would flake on a loaded shared VM. The rename semantics are
// instead asserted structurally (correct final content + zero temp residue),
// which holds deterministically.
func TestWriteFileAtomic_ContentModeAndNoTempResidue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "artifact.json")

	const perm = os.FileMode(0o640)
	want := []byte(`{"k":"v"}`)
	if err := WriteFileAtomic(path, want, perm); err != nil {
		t.Fatalf("WriteFileAtomic: %v", err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("content = %q, want %q", got, want)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Mode().Perm() != perm {
		t.Fatalf("mode = %v, want %v", info.Mode().Perm(), perm)
	}

	// No leftover temp file: WriteFileAtomic creates its temp as
	// "."+base+".tmp-*" in the same dir and must remove/rename it.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	tmpPrefix := "." + filepath.Base(path) + ".tmp-"
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tmpPrefix) {
			t.Fatalf("leftover temp file after WriteFileAtomic: %q", e.Name())
		}
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("dir should contain only the final file, got %v", names)
	}
}

// TestWriteFileAtomic_OverwriteReplacesContent asserts a second
// WriteFileAtomic to an existing path replaces the content atomically (the
// rename overwrites) and still leaves no temp residue — the common eval
// re-write path.
func TestWriteFileAtomic_OverwriteReplacesContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.bin")

	if err := WriteFileAtomic(path, []byte("first"), 0o600); err != nil {
		t.Fatalf("WriteFileAtomic #1: %v", err)
	}
	if err := WriteFileAtomic(path, []byte("second-longer"), 0o600); err != nil {
		t.Fatalf("WriteFileAtomic #2: %v", err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if string(got) != "second-longer" {
		t.Fatalf("content = %q, want %q", got, "second-longer")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(entries) != 1 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("overwrite left extra files: %v", names)
	}
}
