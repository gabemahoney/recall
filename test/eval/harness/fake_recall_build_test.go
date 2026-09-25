package harness

// Regression guard for b.xnf: building the fake recall fixture
// (compileFakeRecall / compileFakeRecallInto, in force_max_total_test.go)
// must leave nothing behind in os.TempDir() or in the build dir.
//
// Background. compileFakeRecall used to build into a fresh
// os.MkdirTemp("", "fake-recall-") dir per test process and never remove it.
// os.TempDir() on this host is on the home filesystem and nothing reaps it,
// so 78 dirs (~190 MB) piled up, the same class of leak as b.r1z. The fix
// builds into one content-addressed testkit.StableBuildDir and reuses it.
// The force tests pass either way, so this file checks the disk-hygiene
// property directly. That is also why it tests a fixture helper, which the
// review guide normally discourages: the bug lives in the helper.
// Precedents: testkit/tempdirs_test.go and
// test/acceptance/tempdir_leak_guard_test.go.
//
// Two tests, split by what they can observe hermetically:
//   - TestCompileFakeRecall_NoTempDirLeak drives the real entry point with
//     $TMPDIR pointed at an empty t.TempDir(), so "no leak" means "scratch
//     is still empty", immune to other bots using the shared /tmp. testkit
//     resolves its stable cache base eagerly at package init, so the
//     $TMPDIR swap does not move the stable dir. It usually takes the
//     fast path (earlier tests or runs warmed the shared stable dir), so it
//     deliberately asserts nothing about the build path.
//   - TestCompileFakeRecallInto_BuildReuseRepair covers the build path on a
//     private, initially missing dir: a cold build leaves exactly the
//     binary (no .build-* scratch), a second call reuses the same inode,
//     and a zero-length binary (a crash before the unsynced rename landed)
//     is rebuilt rather than reused. The private dir is the only place
//     os.SameFile is meaningful; on the shared ~/.cache dir a concurrent bot
//     could legitimately rename a fresh inode in between calls.
//
// Both call the compile helpers directly, not buildFakeRecall, so the
// process-wide sync.Once cannot hide a call. The leak test is serial by
// construction (t.Setenv panics under t.Parallel).

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// statExecutable stats path and fails unless it is a non-empty, executable
// regular file.
func statExecutable(t *testing.T, path string) os.FileInfo {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat fake recall binary: %v", err)
	}
	if !fi.Mode().IsRegular() || fi.Mode().Perm()&0o111 == 0 || fi.Size() == 0 {
		t.Fatalf("fake recall binary %q: mode %v size %d, want a non-empty executable regular file", path, fi.Mode(), fi.Size())
	}
	return fi
}

// TestCompileFakeRecall_NoTempDirLeak is the b.xnf fails-before/passes-after
// guard. The old code created scratch/fake-recall-<random>/ and the first
// assertion fails, naming that dir. The fixed code leaves scratch empty and
// returns the binary from the content-addressed stable dir.
func TestCompileFakeRecall_NoTempDirLeak(t *testing.T) {
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	if got := os.TempDir(); got != scratch {
		t.Fatalf("os.TempDir() = %q after $TMPDIR redirect, want %q (the empty-scratch assertion below would be vacuous)", got, scratch)
	}

	bin, err := compileFakeRecall()
	if err != nil {
		t.Fatalf("compileFakeRecall: %v", err)
	}

	entries, err := os.ReadDir(scratch)
	if err != nil {
		t.Fatalf("read redirected temp dir %q: %v", scratch, err)
	}
	if len(entries) > 0 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("compileFakeRecall left %v in os.TempDir() %q (b.xnf leak regression: nothing reaps $TMPDIR on this host)", names, scratch)
	}

	stableDir, err := testkit.StableBuildDir(fakeRecallStableName())
	if err != nil {
		t.Fatalf("StableBuildDir: %v", err)
	}
	if want := filepath.Join(stableDir, "fake-recall"); bin != want {
		t.Fatalf("binary path = %q, want %q in the content-addressed stable dir", bin, want)
	}
	statExecutable(t, bin)
}

// TestCompileFakeRecallInto_BuildReuseRepair walks one private dir through
// the three compileFakeRecallInto paths: cold build, fast-path reuse, and
// rebuild over a zero-length binary.
func TestCompileFakeRecallInto_BuildReuseRepair(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "x") // missing: compileFakeRecallInto must create it
	want := filepath.Join(dir, "fake-recall")

	// assertOnlyBinary fails if dir holds anything besides the binary, e.g.
	// a .build-* scratch dir the build failed to remove.
	assertOnlyBinary := func(when string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("%s: read build dir: %v", when, err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		if len(names) != 1 || names[0] != "fake-recall" {
			t.Fatalf("%s: build dir %q holds %v, want exactly [fake-recall] (build scratch must be removed on every return path)", when, dir, names)
		}
	}

	// Cold build.
	bin, err := compileFakeRecallInto(dir)
	if err != nil {
		t.Fatalf("cold build: %v", err)
	}
	if bin != want {
		t.Fatalf("cold build returned %q, want %q", bin, want)
	}
	built := statExecutable(t, bin)
	assertOnlyBinary("cold build")

	// Reuse: a rebuild would rename a NEW inode onto the name, so SameFile
	// proves the fast path was taken.
	again, err := compileFakeRecallInto(dir)
	if err != nil {
		t.Fatalf("reuse call: %v", err)
	}
	if again != want {
		t.Fatalf("reuse call returned %q, want %q", again, want)
	}
	if !os.SameFile(built, statExecutable(t, again)) {
		t.Fatalf("reuse call replaced %q with a new file; want the finished binary reused as-is", again)
	}

	// Repair: a zero-length file under the final name (crash before the
	// data hit disk) must be rebuilt, not reused and left to fail exec.
	if err := os.Truncate(bin, 0); err != nil {
		t.Fatalf("truncate binary: %v", err)
	}
	empty, err := os.Stat(bin)
	if err != nil {
		t.Fatalf("stat truncated binary: %v", err)
	}
	repaired, err := compileFakeRecallInto(dir)
	if err != nil {
		t.Fatalf("repair call: %v", err)
	}
	if repaired != want {
		t.Fatalf("repair call returned %q, want %q", repaired, want)
	}
	if os.SameFile(empty, statExecutable(t, repaired)) {
		t.Fatalf("repair call kept the zero-length %q; want it rebuilt", repaired)
	}
	assertOnlyBinary("repair")
}
