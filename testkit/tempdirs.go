package testkit

// Stable, reused scratch locations for the test suites' build helpers
// (b.r1z). Replaces the per-`go test`-invocation os.MkdirTemp trees that
// leaked 8+ GB into the home filesystem.
//
// # Why this exists
//
// The `sync.Once` build helpers (EnsureRecallBinary here, requireRecallBin
// in the acceptance suite) each minted a FRESH os.MkdirTemp dir per test
// process and never removed it. The old comments claimed "the whole tree
// lives under $TMPDIR and is reaped by the OS" — that premise is FALSE on
// a host whose os.TempDir()/$TMPDIR resolves onto a filesystem with no
// reaper. On such a host nothing deleted the trees; 621 of them (~21 MB each, each holding a compiled
// recall binary) accumulated over three days. See b.r1z.
//
// # The fix: one reused, self-limiting location
//
// StableBuildDir returns a DETERMINISTIC directory under os.UserCacheDir()
// (falling back to proctmp.Base(), the temp dir the process started with),
// reused by every test invocation: one stable dir per named artifact,
// nothing random left under $TMPDIR, and a subsequent run reuses the same
// path.
//
// # One instance per process, never one shared copy (b.514)
//
// os.UserCacheDir() is per-USER, not per-worktree or per-process: every
// worktree and every parallel `go test` process resolves the SAME stable
// dir. A single shared copy of an artifact there would need a lock held for
// each reader's whole lifetime (so nobody rewrites the copy while it is
// still read or exec'd), which makes a process's first use of the artifact
// wait out the WHOLE LIFETIME of every other process holding it: testkit's
// few seconds of real work would end only when the ~8-minute acceptance
// binary exits, and under load both hit go test's 10m timeout (b.514). One
// shared path also cannot hold two worktrees' differing recall binaries at
// the same moment, and two processes taking two artifacts in opposite
// orders could deadlock.
//
// EnsureProcessArtifact therefore gives each process its OWN instance of
// the artifact: <stable dir>/proc-<random>/, owned through LOCK_EX on the
// sibling lock file <stable dir>/proc-<random>.lock, held for the life of
// the process. No process ever writes into another's instance, so nobody
// waits on anybody. Each call also reaps the instances of processes that
// have exited (a lock it can take without blocking has no live owner), so
// the dir holds one instance per live process plus whatever processes that
// exited since the last call left behind: still self-limiting. The
// instance mechanism lives in package proctmp, which uses it to give each
// test process a private, reaped temp dir as well (b.hwb).

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/gabemahoney/recall/testkit/proctmp"
)

// stableRoot is the fixed parent under which every StableBuildDir artifact
// lives. It sits under the user cache dir (home filesystem, but a stable
// single location — NOT a per-run random dir), or under proctmp.Base() (the
// temp dir the process started with) if the cache dir cannot be resolved.
// Distinct from ~/.cache/go-build, which other tooling owns.
const stableRootName = "recall-testkit"

// stableCacheBase is the resolved cache base directory under which the
// stable root lives. It is resolved EAGERLY at package initialization
// (resolveCacheBase, below) — deliberately NOT lazily inside StableBuildDir —
// so that tests which mutate $HOME / $XDG_CACHE_HOME (e.g. cmd/recall's
// isolate() helper, which does t.Setenv("HOME", t.TempDir())) cannot bake a
// per-test, soon-to-be-deleted directory into the shared stable path.
//
// # Why eager, not lazy (b.r1z reopened)
//
// The original b.r1z fix resolved os.UserCacheDir() lazily, the first time
// StableBuildDir ran, behind the caller's process-wide sync.Once. On this
// repo that first call happens from inside cmd/recall's isolate(), AFTER it
// has already done t.Setenv("HOME", t.TempDir()). os.UserCacheDir() reads
// $HOME, so the first test's ephemeral temp HOME got frozen into the cached
// stable path. When that test finished, Go deleted its TempDir, and every
// later test read a fake-concept-table path that no longer existed — 56
// failures in cmd/recall. Package init runs before any test body (Go
// guarantees package-level var/init() initialization completes before
// TestMain and before any Test runs), so resolving here captures the real,
// process-launch $HOME once and is immune to later per-test env swaps.
//
// It is a var (not a const) so the hermetic tests in tempdirs_test.go can
// override it directly for the duration of a test, exercising path resolution
// against a known base without touching process env.
var stableCacheBase = resolveCacheBase()

// resolveCacheBase computes the cache base directory from the current
// environment. Called once at package init to seed stableCacheBase. The
// hermetic tests inject a base by overriding stableCacheBase directly;
// TestResolveCacheBase_FallsBackToTempDir calls this instead, pinning env only
// to force the os.UserCacheDir() error path and verify the temp-dir fallback.
//
// The fallback is proctmp.Base(), the temp dir the process started with,
// NOT os.TempDir(): by the time this runs, proctmp (imported by this
// package, so initialized first) has pointed TMPDIR at the process's
// private instance, which is reaped once the process exits. The stable dir
// must outlive the process.
func resolveCacheBase() string {
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		base = proctmp.Base()
	}
	return base
}

// StableBuildDir returns the absolute path of a deterministic, reused
// scratch directory named `name` under the testkit stable root, creating
// it if absent. Unlike os.MkdirTemp it does NOT mint a fresh random dir per
// call: every process in every `go test` invocation resolves the SAME path,
// so nothing accumulates. Callers build their artifact into a per-process
// instance inside it via EnsureProcessArtifact.
//
// The base directory is resolved EAGERLY at package init (stableCacheBase),
// not on this call, so a test that has swapped $HOME / $XDG_CACHE_HOME before
// the first StableBuildDir cannot poison the shared path — see the
// stableCacheBase doc comment for the b.r1z-reopened failure this prevents.
//
// The directory is intentionally NOT registered for cleanup and that is
// correct here (unlike the old leaking helpers): it is a single fixed,
// reused location, not one-random-dir-per-run, so it is self-limiting at
// exactly one directory regardless of how many test runs occur.
func StableBuildDir(name string) (string, error) {
	dir := filepath.Join(stableCacheBase, stableRootName, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create stable build dir %q: %w", dir, err)
	}
	return dir, nil
}

// EnsureProcessArtifact creates a fresh directory private to this process
// inside the stable dir `dir` (from StableBuildDir), runs build on it, and
// returns its path. Read the artifact only through the returned path.
//
// Contract:
//   - It never waits for another process. The only lock it ever blocks on is
//     its own new instance lock, which a reaper holds at most for the moment
//     it takes to remove one dead instance.
//   - The instance stays this process's for the process's whole life: its
//     lock is held with LOCK_EX until the process exits (never released
//     explicitly), and a reaper removes only instances whose lock it can
//     take without blocking. So no other process removes or rewrites the
//     artifact while this one reads or execs it, and build may write in
//     place (no temp-and-rename needed).
//   - Every call first reaps the instances of exited processes in dir.
//   - If build fails, its instance and lock file are removed and the error
//     is returned.
//
// Instance names, claiming and reaping are proctmp's (proctmp.ClaimInstance,
// proctmp.ReapDeadInstances): <dir>/proc-<random>/ guarded by
// <dir>/proc-<random>.lock. The reaper only ever looks at lock files of
// that shape, so anything else in dir (e.g. the single shared copy an older
// checkout of this repo still builds there) is never touched.
//
// Callers invoke it once per process behind a sync.Once.
func EnsureProcessArtifact(dir string, build func(inst string) error) (string, error) {
	lock, inst, err := proctmp.ClaimInstance(dir)
	if err != nil {
		return "", err
	}
	proctmp.ReapDeadInstances(dir)
	if err := build(inst); err != nil {
		_ = os.RemoveAll(inst)
		_ = os.Remove(lock.Name())
		_ = lock.Close()
		return "", err
	}
	proctmp.Hold(lock)
	return inst, nil
}

// WriteFileAtomic writes data to path via a temp file in the same directory
// followed by an atomic os.Rename, so a concurrent reader never observes a
// truncated or partially written file (the failure mode of a plain
// os.WriteFile, which truncates in place). The temp file is created in
// path's own directory so the rename stays within one filesystem.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp for %q: %w", path, err)
	}
	tmpName := tmp.Name()
	// Best-effort cleanup of the temp file if we bail before the rename.
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp for %q: %w", path, err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp for %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp for %q: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename temp into %q: %w", path, err)
	}
	return nil
}
