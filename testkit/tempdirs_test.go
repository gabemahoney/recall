package testkit

// Unit tests for the b.r1z leak fix (StableBuildDir / EnsureProcessArtifact /
// WriteFileAtomic) and the b.514 lock-coupling fix (EnsureProcessArtifact
// never waits on, and never evicts, another holder's instance).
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
// HERMETICITY. Both StableBuildDir tests pin the cache base to a fresh
// t.TempDir() by overriding the package var stableCacheBase for the duration
// of the test (restored via t.Cleanup). The base is resolved EAGERLY at
// package init (b.r1z reopened), so setting XDG_CACHE_HOME inside a test no
// longer moves the stable root — the seam is the var, not the env. Overriding
// stableCacheBase leaves zero residue in the real cache and removes the
// fallback hazard where StableBuildDir under os.TempDir() could self-trip its
// own no-new-temp assertion. Expected paths are recomputed from the pinned
// base, never hardcoded.
//
// SERIAL, NOT PARALLEL. The stableCacheBase override is an unsynchronized
// mutation of a package var; it is safe ONLY because these tests run serially.
// The override tests (TestStableBuildDir_NoNewTempDir,
// TestStableBuildDir_ReusesSameDir) MUST NOT call t.Parallel() — two of them
// running concurrently would race on stableCacheBase and clobber each other's
// pinned base. TestStableBuildDir_ImmuneToPostInitEnvSwap reads the REAL
// init-time stableCacheBase (it does not override it), so it must not run in
// parallel with the override tests either — an override running concurrently
// would move the base out from under it. Keep all three serial.

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gabemahoney/recall/testkit/proctmp"
)

// recallTempNames returns the SET of names directly under os.TempDir() that
// begin with "recall-". READ-ONLY: lists the dir only, never mutates it.
// os.TempDir() is this process's private proctmp instance (b.hwb), or, if
// proctmp could not claim one, the temp dir the process started with, which
// other processes share. A set (not a count) so callers can diff
// before/after and flag only NEW names: in the shared fallback, a strict
// count comparison flakes when another process concurrently creates or
// deletes an unrelated recall-* entry.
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
// on a NEW name created during the test — should os.TempDir() be the shared
// temp dir (proctmp could not claim an instance), concurrent
// creation/deletion of unrelated recall-* entries by other processes cannot
// flake it (a strict count could flake either direction).
func TestStableBuildDir_NoNewTempDir(t *testing.T) {
	// Hermetic: override the eagerly-resolved cache base so the stable root
	// lands under this fresh dir, never the real ~/.cache — and, since the dir
	// never resolves to os.TempDir(), it can never appear in the name-set diff
	// below and self-trip the assertion. The base is a package var frozen at
	// init (b.r1z reopened), so this is the seam a test must use; setting
	// XDG_CACHE_HOME here would be a no-op.
	//
	// This test MUST remain serial (no t.Parallel()): the stableCacheBase
	// override is an unsynchronized package-var mutation, safe only because the
	// override tests run serially. See the SERIAL, NOT PARALLEL note in the file
	// header.
	cache := t.TempDir()
	saved := stableCacheBase
	stableCacheBase = cache
	t.Cleanup(func() { stableCacheBase = saved })

	before := recallTempNames(t)

	dir, err := StableBuildDir("unit-nonewtemp")
	if err != nil {
		t.Fatalf("StableBuildDir: %v", err)
	}
	inst, err := EnsureProcessArtifact(dir, func(d string) error {
		return os.WriteFile(filepath.Join(d, "artifact"), []byte("x"), 0o600)
	})
	if err != nil {
		t.Fatalf("EnsureProcessArtifact: %v", err)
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

	// The artifact must actually exist, in an instance directly inside the
	// stable dir — otherwise the no-new-temp result would be vacuously true
	// (the build never ran).
	if filepath.Dir(inst) != dir {
		t.Fatalf("instance %q is not inside the stable dir %q", inst, dir)
	}
	if _, err := os.Stat(filepath.Join(inst, "artifact")); err != nil {
		t.Fatalf("artifact not written into the instance: %v", err)
	}
}

// processArtifactWait bounds one EnsureProcessArtifact call in these tests.
// The call itself is a few file operations; the pre-b.514 shared-copy design
// waited out another holder's whole life, which in these tests is forever
// (the holder is this test process).
const processArtifactWait = 10 * time.Second

// ensureWithin calls EnsureProcessArtifact(dir) with a build that writes
// content to <instance>/artifact, and fails the test if the call errors or
// has not returned within processArtifactWait. Returns the instance.
func ensureWithin(t *testing.T, dir, content string) string {
	t.Helper()
	type result struct {
		inst string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		inst, err := EnsureProcessArtifact(dir, func(d string) error {
			return os.WriteFile(filepath.Join(d, "artifact"), []byte(content), 0o600)
		})
		done <- result{inst, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("EnsureProcessArtifact: %v", r.err)
		}
		return r.inst
	case <-time.After(processArtifactWait):
		t.Fatalf("EnsureProcessArtifact(%q) has not returned after %s: it is waiting on another holder of the artifact (b.514)", dir, processArtifactWait)
		return ""
	}
}

// finalizeUnreachable returns once every object that was unreachable when it
// was called has been finalized. An *os.File nobody references is closed by
// its finalizer, releasing its flock, but only once a garbage collection has
// found it; until then a lock its owner dropped still probes as held. One
// goroutine runs all finalizers (runtime.SetFinalizer), and it finishes the
// batch one collection queued before it takes the next, so once a sentinel
// queued by a second collection has run, everything the first one found has
// run too.
func finalizeUnreachable(t *testing.T) {
	t.Helper()
	for range 2 {
		done := make(chan struct{})
		runtime.SetFinalizer(new([64]byte), func(*[64]byte) { close(done) })
		runtime.GC()
		select {
		case <-done:
		case <-time.After(processArtifactWait):
			t.Fatalf("an unreachable object was not finalized within %s of a garbage collection", processArtifactWait)
		}
	}
}

// requireHeld fails unless inst's lock is still held, the property that keeps
// reapers off a live instance. It first has every unreferenced *os.File
// finalized, so a lock that EnsureProcessArtifact failed to keep (via
// proctmp.Hold) is closed before the probe rather than at some later
// collection. The probe opens the lock file afresh: flock locks belong to an
// open file description, so a fresh one contends with the holder exactly as
// another process would, and LOCK_EX|LOCK_NB on it must get EWOULDBLOCK.
// With proctmp.Hold(lock) removed from EnsureProcessArtifact (go -overlay),
// TestEnsureProcessArtifact_SecondHolderNeitherWaitsNorEvicts fails here on
// every run; without finalizeUnreachable it passed.
func requireHeld(t *testing.T, inst string) {
	t.Helper()
	finalizeUnreachable(t)
	probe, err := os.Open(inst + proctmp.InstanceLockExt)
	if err != nil {
		t.Fatalf("open instance lock: %v", err)
	}
	defer probe.Close()
	if err := unix.Flock(int(probe.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != unix.EWOULDBLOCK {
		t.Fatalf("LOCK_EX|LOCK_NB probe on %s's lock: got %v, want EWOULDBLOCK (the instance must stay locked for the life of the process)", inst, err)
	}
}

// TestEnsureProcessArtifact_SecondHolderNeitherWaitsNorEvicts is the b.514
// fails-before/passes-after test. The old EnsureStableArtifact kept one
// shared copy per stable dir: the first caller kept LOCK_SH on it for the
// rest of its life, so a second caller's LOCK_EX waited until the first
// exited. In the suite, testkit waited out the whole acceptance run; here
// the second call never returns. Now each caller gets its own instance at
// once, and neither build touches the other's artifact.
func TestEnsureProcessArtifact_SecondHolderNeitherWaitsNorEvicts(t *testing.T) {
	dir := t.TempDir()
	first := ensureWithin(t, dir, "first")
	second := ensureWithin(t, dir, "second")

	if first == second {
		t.Fatalf("both callers got instance %q; each must get its own", first)
	}
	for inst, want := range map[string]string{first: "first", second: "second"} {
		if filepath.Dir(inst) != dir {
			t.Fatalf("instance %q is not inside the stable dir %q", inst, dir)
		}
		got, err := os.ReadFile(filepath.Join(inst, "artifact"))
		if err != nil || string(got) != want {
			t.Fatalf("%s/artifact = %q (err %v), want %q: one holder's build must never touch another's artifact", inst, got, err, want)
		}
		requireHeld(t, inst)
	}
}

// TestEnsureProcessArtifact_ReapsOnlyDeadInstances pins the reaping that
// keeps the stable dir self-limiting. A call removes the instance of a
// process that has exited (nobody holds its lock), and leaves alone an
// instance whose lock is held and any file that is not an instance, such as
// the shared copy an older checkout of this repo still builds in the same
// dir.
func TestEnsureProcessArtifact_ReapsOnlyDeadInstances(t *testing.T) {
	dir := t.TempDir()
	plant := func(name string) string {
		t.Helper()
		inst := filepath.Join(dir, name)
		if err := os.Mkdir(inst, 0o755); err != nil {
			t.Fatalf("plant %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(inst, "artifact"), []byte(name), 0o600); err != nil {
			t.Fatalf("plant %s artifact: %v", name, err)
		}
		if err := os.WriteFile(inst+proctmp.InstanceLockExt, nil, 0o600); err != nil {
			t.Fatalf("plant %s lock: %v", name, err)
		}
		return inst
	}
	dead := plant(proctmp.InstancePrefix + "dead")
	live := plant(proctmp.InstancePrefix + "live")
	// Stand-in for another live process: hold live's lock through an open
	// file description of our own.
	holder, err := os.Open(live + proctmp.InstanceLockExt)
	if err != nil {
		t.Fatalf("open live lock: %v", err)
	}
	defer holder.Close()
	if err := unix.Flock(int(holder.Fd()), unix.LOCK_EX); err != nil {
		t.Fatalf("lock live instance: %v", err)
	}
	legacy := filepath.Join(dir, "recall")
	if err := os.WriteFile(legacy, []byte("legacy"), 0o755); err != nil {
		t.Fatalf("plant legacy copy: %v", err)
	}

	ensureWithin(t, dir, "mine")

	for _, gone := range []string{dead, dead + proctmp.InstanceLockExt} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("%s survived (stat err %v); a dead process's instance must be reaped", gone, err)
		}
	}
	for _, kept := range []string{filepath.Join(live, "artifact"), live + proctmp.InstanceLockExt, legacy} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("%s is gone (%v); only instances whose owner has exited may be reaped", kept, err)
		}
	}
}

// TestEnsureProcessArtifact_FailedBuildLeavesNothing pins the error path: the
// build's error comes back and its instance, partial output and lock file are
// all removed.
func TestEnsureProcessArtifact_FailedBuildLeavesNothing(t *testing.T) {
	dir := t.TempDir()
	boom := errors.New("build failed")
	_, err := EnsureProcessArtifact(dir, func(d string) error {
		if err := os.WriteFile(filepath.Join(d, "partial"), []byte("x"), 0o600); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("EnsureProcessArtifact error = %v, want the build's error %v", err, boom)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read stable dir: %v", err)
	}
	if len(entries) != 0 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("failed build left %v in the stable dir, want nothing", names)
	}
}

// TestStableBuildDir_ReusesSameDir pins the "one dir, not one-per-call"
// property: two sequential StableBuildDir calls for the same name resolve
// to the identical path (so nothing accumulates across invocations).
func TestStableBuildDir_ReusesSameDir(t *testing.T) {
	// Hermetic: override the eagerly-resolved cache base so the expected path
	// is recomputed from it and no residue lands in the real ~/.cache. The
	// base is a package var frozen at init (b.r1z reopened); overriding it is
	// the seam a test must use to relocate the stable root.
	//
	// This test MUST remain serial (no t.Parallel()): the stableCacheBase
	// override is an unsynchronized package-var mutation, safe only because the
	// override tests run serially. See the SERIAL, NOT PARALLEL note in the file
	// header.
	cache := t.TempDir()
	saved := stableCacheBase
	stableCacheBase = cache
	t.Cleanup(func() { stableCacheBase = saved })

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

	// And it lives under the pinned cache base via stableCacheBase, NOT as a
	// per-call random dir. The old leaking helpers used os.MkdirTemp, which
	// returns a fresh path per call; a reused path resolved through
	// stableCacheBase is the fix. Recompute the expected path from the
	// overridden base rather than hardcoding.
	want := filepath.Join(stableCacheBase, stableRootName, "unit-reuse")
	if a != want {
		t.Fatalf("StableBuildDir path = %q, want %q (must resolve through stableCacheBase)", a, want)
	}
}

// TestStableBuildDir_ImmuneToPostInitEnvSwap is the b.r1z-REOPENED
// fails-before/passes-after guard. It pins the exact mechanism that broke
// cmd/recall's 56 tests: StableBuildDir must resolve its base ONCE, at
// package init, so a test that mutates $HOME / $XDG_CACHE_HOME AFTER init
// cannot move (or invalidate) the stable path.
//
// The reopened failure: the original fix resolved os.UserCacheDir() LAZILY,
// the first time StableBuildDir ran, behind the caller's process-wide
// sync.Once. cmd/recall's isolate() does t.Setenv("HOME", t.TempDir()) and
// then triggers that first call, so the first test froze its own ephemeral
// temp HOME into the shared path; when Go deleted that TempDir, every later
// test read a path that no longer existed. The eager-at-init fix (package var
// stableCacheBase = resolveCacheBase()) is immune because init runs before
// any test body.
//
// How this test PINS the mechanism (would fail on the lazy version, passes on
// the eager one):
//   - It does NOT override stableCacheBase — it exercises the real, init-time
//     resolved base, exactly as cmd/recall's tests do.
//   - It calls StableBuildDir once, capturing the path (call #1) and asserting
//     the directory exists.
//   - It then swaps $HOME and $XDG_CACHE_HOME to brand-new t.TempDir()s, as
//     isolate() does, and calls StableBuildDir AGAIN (call #2).
//   - It asserts the two paths are identical AND that the path still exists.
//
// On the LAZY implementation this could not hold in the failure shape: the
// base was read from the env whenever StableBuildDir resolved it, so a
// post-call env swap would (once the sync.Once seam is removed as here) move
// the second path off the first, or — in the real cmd/recall isolate flow —
// bake a soon-deleted temp HOME into the path so the file vanished. Pinning
// "same path, still present, across an env swap" is the property that was
// false before the eager fix and is true after it.
func TestStableBuildDir_ImmuneToPostInitEnvSwap(t *testing.T) {
	// Deliberately do NOT override stableCacheBase: this test is about the
	// REAL init-time resolution being immune to later env mutation.
	first, err := StableBuildDir("unit-envswap-immunity")
	if err != nil {
		t.Fatalf("StableBuildDir #1: %v", err)
	}
	// This test deliberately exercises the REAL init-time cache base, so it
	// creates a leaf dir in the real user cache (~/.cache/recall-testkit/). Left
	// behind, that empty dir contradicts this file's hermeticity header. Remove
	// only the leaf on test exit — os.Remove (NOT RemoveAll) so it fails
	// harmlessly if non-empty, and never touches the shared recall-testkit root
	// that concurrent bots rely on. All assertions below run before this
	// cleanup fires (t.Cleanup runs at test end).
	t.Cleanup(func() { _ = os.Remove(first) })
	if _, err := os.Stat(first); err != nil {
		t.Fatalf("stable dir does not exist after first call: %v", err)
	}

	// Mutate the env the same way cmd/recall's isolate() does — a fresh temp
	// HOME plus an XDG_CACHE_HOME that points somewhere else entirely. On the
	// lazy design these would have redirected (or invalidated) the resolved
	// base; on the eager design the base was frozen at init and is unaffected.
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", filepath.Join(t.TempDir(), "elsewhere-cache"))

	second, err := StableBuildDir("unit-envswap-immunity")
	if err != nil {
		t.Fatalf("StableBuildDir #2 (post env swap): %v", err)
	}
	if second != first {
		t.Fatalf("StableBuildDir path moved after $HOME/$XDG_CACHE_HOME swap: #1=%q #2=%q (base was NOT frozen at init — the b.r1z-reopened lazy-resolution regression)", first, second)
	}
	// And, critically, the path must still EXIST — the reopened failure was a
	// vanished file, not merely a moved string. A frozen base under the real
	// user cache dir survives the temp-HOME deletion that killed the old code.
	if _, err := os.Stat(second); err != nil {
		t.Fatalf("stable dir vanished after env swap: %v (a per-test temp HOME was baked into the path — b.r1z-reopened regression)", err)
	}
}

// TestResolveCacheBase_FallsBackToTempDir pins resolveCacheBase's fallback
// contract directly (the init-time resolution logic seeded into
// stableCacheBase). When os.UserCacheDir() cannot resolve a base — which it
// signals by returning an empty string / error when neither $XDG_CACHE_HOME
// nor $HOME is usable — resolveCacheBase must fall back to proctmp.Base(), the
// temp dir the process started with, rather than return an empty base that
// would place the stable root at the filesystem root. Not os.TempDir(): that
// is now the process's proctmp instance (b.hwb), which the next recall test
// process reaps once this one exits, and the stable dir must outlive the
// process.
func TestResolveCacheBase_FallsBackToTempDir(t *testing.T) {
	// Make os.UserCacheDir() fail: on non-darwin unix it needs $XDG_CACHE_HOME
	// or $HOME, and it rejects a relative $XDG_CACHE_HOME. Clear HOME and set a
	// relative XDG_CACHE_HOME so it errors and the fallback path is taken.
	t.Setenv("HOME", "")
	t.Setenv("XDG_CACHE_HOME", "relative-not-absolute")

	// Premise: with an instance claimed, os.TempDir() is that instance, not
	// proctmp.Base(), so the check below tells the right fallback from
	// os.TempDir().
	if proctmp.Dir() == "" {
		t.Fatalf("premise: proctmp claimed no instance, so Base()==TempDir() and the fallback check cannot tell them apart")
	}
	if base := resolveCacheBase(); base != proctmp.Base() {
		t.Fatalf("resolveCacheBase() = %q, want proctmp.Base() %q when os.UserCacheDir fails, not os.TempDir() %q (the process's proctmp instance, reaped once it exits)", base, proctmp.Base(), os.TempDir())
	}
}

// TestResolveCacheBase_HonorsUserCacheDir pins resolveCacheBase's HAPPY path:
// when os.UserCacheDir() resolves successfully, resolveCacheBase must return
// exactly that base (not the proctmp.Base() fallback). This is the branch that
// seeds stableCacheBase in production runs; the fallback test only covers the
// error branch. Pinning XDG_CACHE_HOME to a fresh absolute dir makes
// os.UserCacheDir() succeed deterministically.
func TestResolveCacheBase_HonorsUserCacheDir(t *testing.T) {
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	want, err := os.UserCacheDir()
	if err != nil {
		t.Fatalf("os.UserCacheDir() should succeed under a pinned absolute XDG_CACHE_HOME: %v", err)
	}
	if base := resolveCacheBase(); base != want {
		t.Fatalf("resolveCacheBase() = %q, want os.UserCacheDir() %q (must honor the resolved cache home, not fall back to proctmp.Base())", base, want)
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
