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
// the shared VM this repo is developed on: os.TempDir()/$TMPDIR resolves
// onto the home filesystem (~/.horde-tmp), which has no reaper. Nothing
// deleted the trees; 621 of them (~21 MB each, each holding a compiled
// recall binary) accumulated over three days. See b.r1z.
//
// # The fix: one reused, self-limiting location
//
// StableBuildDir returns a DETERMINISTIC directory under os.UserCacheDir()
// (falling back to os.TempDir()), rebuilt in place across every test
// invocation. 621 random dirs collapse to one stable dir per named
// artifact. There is nothing to leak because there is nothing random to
// leave behind — a subsequent run reuses the same path.
//
// # The hazard the reuse introduces, and how the lock is held
//
// os.UserCacheDir() is per-USER, not per-worktree or per-process. All seven
// bots on this VM run as user `horde`, and a single bot fans out many
// parallel `go test` processes. They all resolve the SAME stable path.
// A plain build-time-only lock (LOCK_EX for the duration of build(), then
// released) protects concurrent *builders* but NOT *consumers*: process A
// builds under the lock, releases it, and starts reading the shared SQLite
// state / binary / JSON file; process B then acquires LOCK_EX and clears or
// rewrites that same path out from under A. That is corruption, not flake.
//
// EnsureStableArtifact closes that window. A rebuilder takes LOCK_EX for the
// build, then DOWNGRADES to LOCK_SH and keeps the fd open for the life of
// the process. Every consumer process therefore holds a shared lock on the
// artifact's lock file for as long as it might touch the artifact, and a
// would-be rebuilder's LOCK_EX blocks until all shared holders have exited.
// The winner of the LOCK_EX build actually rebuilds (or, via a
// skip-if-fresh check inside build(), reuses); every process that then
// holds LOCK_SH is guaranteed the artifact cannot be cleared or truncated
// while it reads. Callers wire this through sync.Once, so the fd is acquired
// exactly once per process and lives until the process exits (never
// explicitly closed — process teardown releases it, which is the intended
// lifetime).

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

// stableRoot is the fixed parent under which every StableBuildDir artifact
// lives. It sits under the user cache dir (home filesystem, but a stable
// single location — NOT a per-run random dir), or under os.TempDir() if the
// cache dir cannot be resolved. Distinct from ~/.cache/go-build, which other
// tooling owns.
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
// to force the os.UserCacheDir() error path and verify the os.TempDir()
// fallback.
func resolveCacheBase() string {
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		base = os.TempDir()
	}
	return base
}

// StableBuildDir returns the absolute path of a deterministic, reused
// scratch directory named `name` under the testkit stable root, creating
// it if absent. Unlike os.MkdirTemp it does NOT mint a fresh random dir per
// call: every process in every `go test` invocation resolves the SAME path,
// so nothing accumulates. Callers rebuild their artifact in place.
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

// heldSharedLocks retains the process-lifetime shared-lock fds so the
// garbage collector cannot finalize (and thereby close, releasing the flock)
// a lock file that a consumer is still relying on. Appended to under
// heldSharedLocksMu; never removed — the locks are meant to live until the
// process exits.
var (
	heldSharedLocks   []*os.File
	heldSharedLocksMu sync.Mutex
)

// EnsureStableArtifact builds (or refreshes in place) the artifact under
// `dir` while holding an exclusive cross-process lock, then downgrades to a
// shared lock that is held for the LIFE OF THE PROCESS. It is the safe
// replacement for BuildIntoStableDir: it protects not only concurrent
// builders but concurrent CONSUMERS of the shared artifact.
//
// Contract:
//   - The lock file is a sibling of dir (dir+".lock"), never a child, so a
//     build() that clears dir's contents cannot remove the lock out from
//     under the holder.
//   - LOCK_EX is taken first. Under it, build(dir) runs exactly once for the
//     winning process; a build() that can cheaply detect an already-fresh
//     artifact (e.g. `go build`'s up-to-date check, or a mtime/skip guard)
//     may no-op. Losing processes block here until the winner finishes, then
//     run their own build() against the now-fresh dir — which should no-op.
//   - After build() returns, the lock is DOWNGRADED in place to LOCK_SH
//     (flock on the same fd; the downgrade is atomic on Linux) and the fd is
//     retained process-wide. The shared lock is NOT released on return; it
//     releases only when the process exits. This is what stops another
//     process from acquiring LOCK_EX and clearing/rewriting the artifact
//     while this process is still reading it.
//
// Callers invoke this once per process behind a sync.Once, so exactly one
// long-lived shared lock is held per stable artifact per process.
func EnsureStableArtifact(dir string, build func(dir string) error) error {
	lockPath := dir + ".lock"
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open build lock %q: %w", lockPath, err)
	}
	// From here on the fd's lifetime is the process lifetime on success. On
	// any error path before we register it, close it so we don't leak the fd.
	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_EX); err != nil {
		_ = lockFile.Close()
		return fmt.Errorf("acquire exclusive build lock %q: %w", lockPath, err)
	}
	if err := build(dir); err != nil {
		// Release the exclusive lock and drop the fd; nothing to retain.
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		return err
	}
	// Downgrade EX -> SH atomically and retain the fd for the process
	// lifetime so consumers of the freshly built artifact are protected from
	// a concurrent rebuilder's LOCK_EX (which would block until we exit).
	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_SH); err != nil {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		return fmt.Errorf("downgrade to shared build lock %q: %w", lockPath, err)
	}
	heldSharedLocksMu.Lock()
	heldSharedLocks = append(heldSharedLocks, lockFile)
	heldSharedLocksMu.Unlock()
	return nil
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
