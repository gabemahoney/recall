// Package proctmp gives every recall test process a private temp dir that
// is reaped once the process is gone, however it ended (b.hwb). It also
// holds the per-process instance mechanism that dir is built on, which
// testkit.EnsureProcessArtifact uses for its build artifacts (b.r1z,
// b.514).
//
// # Why this exists
//
// Go removes a t.TempDir() (Test<Name><random>) when its test ends, and
// cmd/recall's TestMain removes its data home after m.Run. Neither runs
// when the process dies first: a `go test -timeout` panic exits without
// running any cleanup, and a reboot, a worker kill or SIGKILL ends the
// process outright. $TMPDIR need not have a reaper (on the shared
// development VM it is on the home filesystem and nothing deletes what
// lands there), so those dirs stayed: one timed-out acceptance run left
// hundreds of MB, and the leftovers of a few aborted runs pushed the home
// filesystem past its disk watchdog (b.hwb).
//
// # The mechanism
//
// When this package initializes, before TestMain and before any test, it
// claims an instance <base>/recall-tmp/proc-<random>/ for the process,
// owned through LOCK_EX on <base>/recall-tmp/proc-<random>.lock until the
// process exits, and points TMPDIR (and GOTMPDIR, when it is set) at it.
// <base> is os.TempDir() as the process found it (Base). t.TempDir,
// os.MkdirTemp("", ...) and every child that inherits the environment (a
// re-executed test binary, a `go build`, a recall subprocess) then write
// inside the instance. It then reaps every instance in <base>/recall-tmp
// whose lock it can take without blocking: their owner has exited (flock
// locks die with the process). A process that dies mid-run therefore
// leaves only its instance, and the next recall test process to start
// removes it. A process that exits normally has already removed its
// t.TempDir()s; its empty instance and lock file stay until the next
// process reaps them.
//
// A process started with TMPDIR already pointing at an instance (a test
// binary that a recall test re-executes with its own environment) claims
// a sibling instance in the same recall-tmp dir rather than nesting one
// inside its parent's.
//
// If the instance cannot be claimed (or TMPDIR cannot be pointed at it),
// the process prints one line to stderr and runs on with TMPDIR
// unchanged: its temp dirs then land in <base> as before and are not
// reaped if it dies.
//
// # Who imports it
//
// testkit imports this package, so every test binary that links testkit
// is covered. A test package that does not link testkit blank-imports it
// from one of its _test.go files. Only test code may import it, directly
// or through testkit: linked into a program that is not a test, it would
// redirect that program's TMPDIR into a dir the next recall test process
// may reap.
//
// # What it leaves alone
//
// The go command's own go-build* work dir: `go test` creates it in the
// original $TMPDIR before any test binary starts and removes it when it
// exits, so it leaks only when the go command itself is killed. It is not
// reaped here: the go commands of other projects on the host keep their
// live work dirs in the same $TMPDIR, and nothing tells a dead go
// command's dir from a live one's. Within <base> the reaper looks only at
// recall-tmp, and within recall-tmp only at proc-*.lock names and the
// instance dirs they guard.
package proctmp

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// RootName is the dir under the base temp dir that holds the instances of
// every recall test process.
const RootName = "recall-tmp"

// Instance names inside a dir that holds instances: <dir>/proc-<random>/
// guarded by <dir>/proc-<random>.lock. The reaper only ever looks at lock
// files of this shape, so anything else in the dir is never touched.
const (
	InstancePrefix  = "proc-"
	InstanceLockExt = ".lock"
)

// claimInstanceAttempts bounds ClaimInstance's retry loop. A retry happens
// only when a reaper removed a just-created lock file before it was locked,
// so a second attempt essentially always succeeds.
const claimInstanceAttempts = 10

var (
	// base is the temp dir the process found at start (see Base).
	base string
	// dir is the process's instance, empty if it could not be claimed.
	dir string
)

func init() {
	base = baseOf(os.TempDir())
	inst, err := claimTempDir(base)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proctmp: %v; this test process's temp dirs are not reaped if it dies\n", err)
		return
	}
	dir = inst
}

// Base returns the temp dir the process found when it started, before
// TMPDIR was pointed at its instance: os.TempDir() as inherited, or, when
// that was another recall test process's instance, the dir that instance's
// recall-tmp is in. Use it for anything that must outlive the process
// (testkit's stable build dir falls back to it); everything under Dir is
// reaped once the process is gone.
func Base() string { return base }

// Dir returns the process's instance, the dir TMPDIR points at, or "" if
// it could not be claimed.
func Dir() string { return dir }

// baseOf returns the dir whose recall-tmp holds the instance of a process
// that found tmp as its temp dir: tmp itself or, when tmp is already an
// instance (the process inherited a recall test process's TMPDIR), the dir
// that instance's recall-tmp is in.
func baseOf(tmp string) string {
	if abs, err := filepath.Abs(tmp); err == nil {
		tmp = abs
	}
	root := filepath.Dir(tmp)
	if filepath.Base(root) == RootName && strings.HasPrefix(filepath.Base(tmp), InstancePrefix) {
		return filepath.Dir(root)
	}
	return tmp
}

// claimTempDir claims an instance in <tmpBase>/recall-tmp for the process,
// holds its lock for the life of the process, reaps the instances of
// exited processes there and points TMPDIR (and GOTMPDIR, if set) at the
// instance. Returns the instance.
//
// TMPDIR steers os.TempDir, so os.MkdirTemp("", ...), os.CreateTemp("",
// ...) and the temp files of children that inherit it. GOTMPDIR, when set,
// is where t.TempDir and a child go command's work dir go instead of
// os.TempDir, so it is redirected too; when unset they follow TMPDIR.
func claimTempDir(tmpBase string) (string, error) {
	root := filepath.Join(tmpBase, RootName)
	// Mkdir, not MkdirAll: the base is the temp dir the process was given,
	// and a missing one is reported, not created.
	if err := os.Mkdir(root, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("create the test temp root: %w", err)
	}
	lock, inst, err := ClaimInstance(root)
	if err != nil {
		return "", err
	}
	Hold(lock)
	ReapDeadInstances(root)
	vars := []string{"TMPDIR"}
	if os.Getenv("GOTMPDIR") != "" {
		vars = append(vars, "GOTMPDIR")
	}
	for _, name := range vars {
		if err := os.Setenv(name, inst); err != nil {
			return "", fmt.Errorf("point %s at %s: %w", name, inst, err)
		}
	}
	return inst, nil
}

// heldLocks retains the process-lifetime instance-lock fds so the garbage
// collector cannot finalize (and thereby close, releasing the flock) a lock
// that keeps reapers off an instance this process still uses. Appended to
// under heldLocksMu; never removed — the locks are meant to live until the
// process exits.
var (
	heldLocks   []*os.File
	heldLocksMu sync.Mutex
)

// Hold keeps lock, an instance lock from ClaimInstance, open until the
// process exits, and with it the process's ownership of the instance.
func Hold(lock *os.File) {
	heldLocksMu.Lock()
	heldLocks = append(heldLocks, lock)
	heldLocksMu.Unlock()
}

// ClaimInstance creates and locks a new instance lock file in dir, then
// creates the empty instance dir it guards. Returns the locked file and the
// instance dir. The caller either passes the lock to Hold, keeping the
// instance for the life of the process, or removes the instance and the
// lock file and closes the lock.
//
// Between creating the lock file and locking it, a reaper can take the
// still-unlocked file for a dead instance's and remove it; the lock this
// process then gets is on an unlinked inode and protects nothing. The
// still-linked check catches that and starts over with a new name.
func ClaimInstance(dir string) (*os.File, string, error) {
	for range claimInstanceAttempts {
		lock, err := os.CreateTemp(dir, InstancePrefix+"*"+InstanceLockExt)
		if err != nil {
			return nil, "", fmt.Errorf("create instance lock in %q: %w", dir, err)
		}
		if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
			_ = lock.Close()
			return nil, "", fmt.Errorf("lock %q: %w", lock.Name(), err)
		}
		if !stillLinked(lock) {
			_ = lock.Close()
			continue
		}
		// The name is ours alone now. A dir of that name can only be debris
		// whose lock file someone deleted by hand; clear it so the instance
		// starts empty.
		inst := strings.TrimSuffix(lock.Name(), InstanceLockExt)
		_ = os.RemoveAll(inst)
		if err := os.Mkdir(inst, 0o755); err != nil {
			_ = os.Remove(lock.Name())
			_ = lock.Close()
			return nil, "", fmt.Errorf("create instance dir %q: %w", inst, err)
		}
		return lock, inst, nil
	}
	return nil, "", fmt.Errorf("claim an instance in %q: the new lock file was removed before it could be locked, %d times", dir, claimInstanceAttempts)
}

// ReapDeadInstances removes every instance in dir whose owner has exited.
// Best effort: an instance it fails to remove is left for a later call.
func ReapDeadInstances(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, InstancePrefix) && strings.HasSuffix(name, InstanceLockExt) {
			reapIfDead(filepath.Join(dir, name))
		}
	}
}

// reapIfDead removes the instance guarded by lockPath if no process holds
// that lock. Its owner is then gone (flock locks die with the process), so
// nothing can still be using the instance. The instance dir goes first and
// the lock file last, both under the lock, so a partial removal leaves the
// lock file for a later reaper to finish.
func reapIfDead(lockPath string) {
	lock, err := os.OpenFile(lockPath, os.O_RDWR, 0)
	if err != nil {
		return // already reaped
	}
	defer lock.Close()
	if unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
		return // live owner, or another reaper on it right now
	}
	if !stillLinked(lock) {
		return // another reaper finished it first
	}
	if os.RemoveAll(strings.TrimSuffix(lockPath, InstanceLockExt)) == nil {
		_ = os.Remove(lockPath)
	}
}

// stillLinked reports whether f is still the file at its path, i.e. no
// reaper has removed it since it was opened.
func stillLinked(f *os.File) bool {
	held, err := f.Stat()
	if err != nil {
		return false
	}
	named, err := os.Stat(f.Name())
	return err == nil && os.SameFile(held, named)
}
