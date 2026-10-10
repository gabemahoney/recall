package proctmp

// Tests: proctmp, the private, reaped temp dir of every recall test process
// (b.hwb).
//
// What is covered:
//
//   - This process's own instance: TMPDIR and os.TempDir() point at it, it
//     sits in <Base>/recall-tmp, t.TempDir and os.MkdirTemp("", ...) land
//     inside it, and its lock is held and kept (requireHeld). With the
//     Hold(lock) call removed from claimTempDir (go -overlay), both tests
//     that call requireHeld fail on its heldLocks check, while a bare lock
//     probe in the first still passed: no garbage collection had yet closed
//     the dropped lock.
//   - The regression (TestProctmp_DeadProcessTempDirsReaped): a test
//     process killed by SIGKILL, or ended by a `-test.timeout` panic, skips
//     every cleanup and leaves its temp dirs behind; the next recall test
//     process started with the same TMPDIR removes them. The reaper leaves
//     everything else in that TMPDIR alone (go-build*, other Test* dirs,
//     non-instance entries in recall-tmp).
//   - A process started with TMPDIR set to another process's instance claims
//     a sibling instance, never a nested one, and leaves the other alone.
//   - GOTMPDIR is pointed at the instance only when it is set and not empty.
//   - Claim failure (TMPDIR missing, read-only or a regular file): one
//     `proctmp:` line on stderr, TMPDIR untouched, nothing created.
//
// Everything but the in-process check runs in child processes: the test
// binary re-executed with -test.run=^TestProctmpHelper$ and helperModeEnv
// set, because proctmp does its work at package init, before any test. The
// helper reports what it saw as one JSON line on stdout.
//
// Fails before / passes after: with proctmp's init made a no-op (TMPDIR left
// as inherited, as before b.hwb), both cases of
// TestProctmp_DeadProcessTempDirsReaped fail: the dead child's Test* dir and
// os.MkdirTemp dir sit directly in the scratch TMPDIR and are still there
// after the second child has run. Verified with a go -overlay that replaced
// proctmp.go by such a copy.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// helperModeEnv selects what TestProctmpHelper does in a child process.
	// Unset, the helper skips.
	helperModeEnv = "PROCTMP_TEST_HELPER_MODE"
	// helperMarker prefixes the helper's one report line on stdout.
	helperMarker = "PROCTMP_HELPER_REPORT "

	modeReport  = "report"  // report what proctmp did, then exit
	modeTempDir = "tempdir" // also make a t.TempDir
	modeBlock   = "block"   // also fill temp dirs, then block until stdin closes

	// childWait bounds every wait on a child: for its report, for its exit.
	// A backstop; a child needs milliseconds.
	childWait = time.Minute
	// childTimeout is the -test.timeout of the child the timeout case lets
	// panic. The child must print its report before it fires, which takes a
	// few file operations; the margin is for a loaded host.
	childTimeout = 5 * time.Second
)

// helperReport is what TestProctmpHelper saw in its process.
type helperReport struct {
	Base, Dir   string
	TMPDIR      string
	TMPDIRSet   bool
	GOTMPDIR    string
	GOTMPDIRSet bool
	TempDir     string // a t.TempDir (modeTempDir, modeBlock)
	MkdirTemp   string // an os.MkdirTemp("", ...) dir (modeBlock)
}

// TestProctmpHelper is the child process of the tests below (b.hwb); it
// runs only when they set helperModeEnv.
func TestProctmpHelper(t *testing.T) {
	mode := os.Getenv(helperModeEnv)
	if mode == "" {
		t.Skip("child process of the b.hwb proctmp tests; runs only with " + helperModeEnv + " set")
	}
	r := helperReport{Base: Base(), Dir: Dir()}
	r.TMPDIR, r.TMPDIRSet = os.LookupEnv("TMPDIR")
	r.GOTMPDIR, r.GOTMPDIRSet = os.LookupEnv("GOTMPDIR")
	if mode == modeTempDir || mode == modeBlock {
		r.TempDir = t.TempDir()
	}
	if mode == modeBlock {
		if err := os.WriteFile(filepath.Join(r.TempDir, "payload"), make([]byte, 1<<20), 0o600); err != nil {
			t.Fatalf("fill t.TempDir: %v", err)
		}
		d, err := os.MkdirTemp("", "recall-proctmp-helper-")
		if err != nil {
			t.Fatalf("os.MkdirTemp: %v", err)
		}
		// Removed only by a normal exit, as a test's own cleanup would.
		t.Cleanup(func() { _ = os.RemoveAll(d) })
		if err := os.WriteFile(filepath.Join(d, "payload"), []byte("x"), 0o600); err != nil {
			t.Fatalf("fill os.MkdirTemp dir: %v", err)
		}
		r.MkdirTemp = d
	}
	line, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("encode report: %v", err)
	}
	fmt.Printf("%s%s\n", helperMarker, line)
	if mode == modeBlock {
		// The parent decides how this process ends: SIGKILL, or the
		// -test.timeout panic it passed. Closing stdin ends it normally.
		eof := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(eof)
		}()
		select {
		case <-eof:
		case <-time.After(childWait):
		}
	}
}

// lockedBuffer is an io.Writer safe to read while a child writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// child is a running TestProctmpHelper process.
type child struct {
	cmd            *exec.Cmd
	report         chan helperReport // the report line, once read
	stdout, stderr lockedBuffer
	exited         chan struct{} // closed once Wait has returned
	err            error         // Wait's result, set before exited closes
}

// startHelper starts TestProctmpHelper in mode, in this process's
// environment minus TMPDIR, GOTMPDIR and helperModeEnv, plus env, with the
// extra test flags args. The child dies with this process (Pdeathsig) and
// is killed at the end of the test if still running.
func startHelper(t *testing.T, mode string, env []string, args ...string) *child {
	t.Helper()
	var base []string
	for _, kv := range os.Environ() {
		switch k, _, _ := strings.Cut(kv, "="); k {
		case "TMPDIR", "GOTMPDIR", helperModeEnv:
		default:
			base = append(base, kv)
		}
	}
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestProctmpHelper$", "-test.count=1"}, args...)...)
	cmd.Env = append(append(base, helperModeEnv+"="+mode), env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("child stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("child stdout: %v", err)
	}
	c := &child{cmd: cmd, report: make(chan helperReport, 1), exited: make(chan struct{})}
	cmd.Stderr = &c.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			_, _ = c.stdout.Write([]byte(line + "\n"))
			if rest, ok := strings.CutPrefix(line, helperMarker); ok {
				var r helperReport
				if json.Unmarshal([]byte(rest), &r) == nil {
					select {
					case c.report <- r:
					default:
					}
				}
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
		// Every read from the pipe is done; only now may Wait close it.
		c.err = cmd.Wait()
		close(c.exited)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		select {
		case <-c.exited:
		case <-time.After(childWait):
			t.Errorf("child %d still running %s after SIGKILL", cmd.Process.Pid, childWait)
		}
	})
	return c
}

// awaitReport returns the child's report, failing the test if the child
// exits without one or has not reported within childWait.
func (c *child) awaitReport(t *testing.T) helperReport {
	t.Helper()
	select {
	case r := <-c.report:
		return r
	case <-c.exited:
		select {
		case r := <-c.report: // sent before the exit was seen
			return r
		default:
		}
		t.Fatalf("child exited (%v) without a report\nstdout:\n%s\nstderr:\n%s", c.err, c.stdout.String(), c.stderr.String())
	case <-time.After(childWait):
		t.Fatalf("child has not reported after %s\nstdout:\n%s\nstderr:\n%s", childWait, c.stdout.String(), c.stderr.String())
	}
	return helperReport{}
}

// awaitExit returns Wait's error for the child, failing the test if it has
// not exited within childWait.
func (c *child) awaitExit(t *testing.T) error {
	t.Helper()
	select {
	case <-c.exited:
		return c.err
	case <-time.After(childWait):
		t.Fatalf("child has not exited after %s\nstdout:\n%s\nstderr:\n%s", childWait, c.stdout.String(), c.stderr.String())
		return nil
	}
}

// runHelper runs TestProctmpHelper in mode to a clean exit and returns its
// report and stderr.
func runHelper(t *testing.T, mode string, env ...string) (helperReport, string) {
	t.Helper()
	c := startHelper(t, mode, env)
	r := c.awaitReport(t)
	if err := c.awaitExit(t); err != nil {
		t.Fatalf("child exited with %v\nstdout:\n%s\nstderr:\n%s", err, c.stdout.String(), c.stderr.String())
	}
	return r, c.stderr.String()
}

// within reports whether path is strictly inside dir.
func within(dir, path string) bool {
	return dir != "" && strings.HasPrefix(path, dir+string(filepath.Separator))
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// lockErr probes inst's lock with LOCK_EX|LOCK_NB through a fresh open file
// description, which contends with the holder as another process would,
// and releases it at once. nil means nobody holds it; EWOULDBLOCK, that a
// live process does.
func lockErr(t *testing.T, inst string) error {
	t.Helper()
	probe, err := os.Open(inst + InstanceLockExt)
	if err != nil {
		t.Fatalf("open instance lock: %v", err)
	}
	defer probe.Close()
	return unix.Flock(int(probe.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}

// requireHeld fails unless this process holds inst's lock for the rest of
// its life. The probe alone cannot show that: an *os.File nobody references
// keeps its fd, and with it the flock, until a garbage collection finalizes
// it, so a claim that never passed its lock to Hold would still probe as
// held for a while. So it also requires the lock in heldLocks, which is what
// keeps it open; the probe then shows it is open and locked.
func requireHeld(t *testing.T, inst string) {
	t.Helper()
	held := false
	heldLocksMu.Lock()
	for _, f := range heldLocks {
		held = held || f.Name() == inst+InstanceLockExt
	}
	heldLocksMu.Unlock()
	if !held {
		t.Errorf("the lock of %s is not in heldLocks: nothing keeps it open, so a garbage collection closes it and a reaper may take the live instance (Hold was not called on it)", inst)
	}
	if err := lockErr(t, inst); err != unix.EWOULDBLOCK {
		t.Errorf("LOCK_EX|LOCK_NB probe on %s's lock: got %v, want EWOULDBLOCK (the lock must be held for the life of the process, or a reaper takes the instance)", inst, err)
	}
}

func TestProctmp_ClaimsALockedInstanceAndPointsTMPDIRAtIt(t *testing.T) {
	dir := Dir()
	if dir == "" {
		t.Fatalf("this test process claimed no instance (proctmp said why on stderr at start)")
	}
	if got := os.Getenv("TMPDIR"); got != dir {
		t.Fatalf("TMPDIR = %q, want the instance %q", got, dir)
	}
	if got := os.TempDir(); got != dir {
		t.Fatalf("os.TempDir() = %q, want the instance %q", got, dir)
	}
	if filepath.Dir(dir) != filepath.Join(Base(), RootName) || !strings.HasPrefix(filepath.Base(dir), InstancePrefix) {
		t.Fatalf("instance %q is not a %s* dir in %q", dir, InstancePrefix, filepath.Join(Base(), RootName))
	}
	mk, err := os.MkdirTemp("", "proctmp-own-")
	if err != nil {
		t.Fatalf("os.MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(mk) })
	for what, p := range map[string]string{"t.TempDir()": t.TempDir(), `os.MkdirTemp("", ...)`: mk} {
		if !within(dir, p) {
			t.Errorf("%s = %q, want it inside the instance %q", what, p, dir)
		}
	}
	requireHeld(t, dir)
}

// plantForeign creates, in the TMPDIR scratch, entries the reaper must
// never touch: another go command's work dir, another test's t.TempDir,
// and entries in recall-tmp that are not instance locks. Returns them.
func plantForeign(t *testing.T, scratch string) []string {
	t.Helper()
	root := filepath.Join(scratch, RootName)
	dirs := []string{
		filepath.Join(scratch, "go-build1234"),
		filepath.Join(scratch, "TestSomethingElse1234"),
		filepath.Join(root, InstancePrefix+"nolock"), // no lock file guards it
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("plant %s: %v", d, err)
		}
	}
	file := filepath.Join(root, "notes"+InstanceLockExt) // not proc-*
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("plant %s: %v", file, err)
	}
	return append(dirs, file)
}

// TestProctmp_DeadProcessTempDirsReaped is the b.hwb regression test. A
// test process that dies without running its cleanups (SIGKILL; the panic of
// a `go test -timeout`) leaves its t.TempDir and os.MkdirTemp dirs on disk.
// The next recall test process with the same TMPDIR must remove them.
func TestProctmp_DeadProcessTempDirsReaped(t *testing.T) {
	cases := []struct {
		name string
		args []string // child 1's extra test flags
		kill bool     // the parent SIGKILLs child 1
		// diedRight returns "" if child 1's exit is the death the case
		// needs, else what happened instead.
		diedRight func(err error, stderr string) string
	}{
		{
			name: "SIGKILL",
			kill: true,
			diedRight: func(err error, _ string) string {
				var ee *exec.ExitError
				if errors.As(err, &ee) {
					if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
						return ""
					}
				}
				return fmt.Sprintf("exit %v, want killed by SIGKILL", err)
			},
		},
		{
			name: "test timeout panic",
			args: []string{"-test.timeout=" + childTimeout.String()},
			diedRight: func(err error, stderr string) string {
				if err != nil && strings.Contains(stderr, "test timed out after") {
					return ""
				}
				return fmt.Sprintf("exit %v without the test timeout panic", err)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scratch := t.TempDir()
			foreign := plantForeign(t, scratch)

			c := startHelper(t, modeBlock, []string{"TMPDIR=" + scratch}, tc.args...)
			dead := c.awaitReport(t)
			if tc.kill {
				if err := c.cmd.Process.Kill(); err != nil {
					t.Fatalf("SIGKILL child 1: %v", err)
				}
			}
			if why := tc.diedRight(c.awaitExit(t), c.stderr.String()); why != "" {
				t.Fatalf("child 1 did not die as the case needs: %s\nstderr:\n%s", why, c.stderr.String())
			}

			// Premise: the dead process's temp dirs are still on disk;
			// nothing ran to remove them.
			leftovers := []string{dead.TempDir, dead.MkdirTemp}
			for _, p := range leftovers {
				if !within(scratch, p) || !exists(filepath.Join(p, "payload")) {
					t.Fatalf("premise: child 1's temp dir %q should still hold its payload inside the scratch TMPDIR %q", p, scratch)
				}
			}
			// The instance layout: they sit in child 1's instance in
			// <scratch>/recall-tmp, whose lock its death released.
			if dead.Dir == "" {
				t.Errorf("child 1 claimed no instance; its temp dirs went straight into the scratch TMPDIR %q", scratch)
			} else {
				if dead.Base != scratch || filepath.Dir(dead.Dir) != filepath.Join(scratch, RootName) || dead.TMPDIR != dead.Dir {
					t.Errorf("child 1: Base %q, instance %q, TMPDIR %q; want Base %q and TMPDIR the instance, in %q", dead.Base, dead.Dir, dead.TMPDIR, scratch, filepath.Join(scratch, RootName))
				}
				for _, p := range leftovers {
					if !within(dead.Dir, p) {
						t.Errorf("child 1's temp dir %q is not inside its instance %q", p, dead.Dir)
					}
				}
				if err := lockErr(t, dead.Dir); err != nil {
					t.Errorf("LOCK_EX|LOCK_NB probe on dead child 1's instance lock: %v, want it free", err)
				}
				leftovers = append(leftovers, dead.Dir, dead.Dir+InstanceLockExt)
			}

			runHelper(t, modeReport, "TMPDIR="+scratch)

			for _, p := range leftovers {
				if exists(p) {
					t.Errorf("%s survived the next recall test process; a dead test process's temp dirs must be reaped (b.hwb)", p)
				}
			}
			for _, p := range foreign {
				if !exists(p) {
					t.Errorf("%s was removed; the reaper may remove only dead instances in %s", p, RootName)
				}
			}
		})
	}
}

// TestProctmp_InheritedInstanceClaimsASibling: a child started with TMPDIR
// set to this process's instance (as a re-executed test binary is) claims
// its own instance next to it in the same recall-tmp, keeps this process's
// Base, and leaves this process's instance and lock alone.
func TestProctmp_InheritedInstanceClaimsASibling(t *testing.T) {
	dir := Dir()
	if dir == "" {
		t.Fatalf("this test process claimed no instance (proctmp said why on stderr at start)")
	}
	r, _ := runHelper(t, modeReport, "TMPDIR="+dir)
	if r.Dir != "" {
		// Dead now and empty; reap it rather than leave it to the next process.
		t.Cleanup(func() { reapIfDead(r.Dir + InstanceLockExt) })
	}
	if r.Base != Base() {
		t.Errorf("child Base() = %q, want the parent's %q", r.Base, Base())
	}
	if r.Dir == "" || r.Dir == dir || filepath.Dir(r.Dir) != filepath.Dir(dir) {
		t.Errorf("child instance = %q, want a sibling of the parent's %q in %q (not nested inside it)", r.Dir, dir, filepath.Dir(dir))
	}
	if r.TMPDIR != r.Dir {
		t.Errorf("child TMPDIR = %q, want its own instance %q", r.TMPDIR, r.Dir)
	}
	if !exists(dir) {
		t.Fatalf("the parent's instance %q is gone after the child ran", dir)
	}
	requireHeld(t, dir)
}

// TestProctmp_GOTMPDIR: GOTMPDIR, where t.TempDir and a child go command's
// work dir go when it is set, is pointed at the instance only when it is
// set and not empty; t.TempDir lands in the instance in every case.
func TestProctmp_GOTMPDIR(t *testing.T) {
	cases := []struct {
		name    string
		env     func(elsewhere string) []string
		wantSet bool
		wantDir bool // GOTMPDIR is the instance (else empty)
	}{
		{"set", func(e string) []string { return []string{"GOTMPDIR=" + e} }, true, true},
		{"set empty", func(string) []string { return []string{"GOTMPDIR="} }, true, false},
		{"unset", func(string) []string { return nil }, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scratch, elsewhere := t.TempDir(), t.TempDir()
			r, _ := runHelper(t, modeTempDir, append([]string{"TMPDIR=" + scratch}, tc.env(elsewhere)...)...)
			if r.Dir == "" {
				t.Fatalf("child claimed no instance in the scratch TMPDIR %q", scratch)
			}
			want := ""
			if tc.wantDir {
				want = r.Dir
			}
			if r.GOTMPDIRSet != tc.wantSet || r.GOTMPDIR != want {
				t.Errorf("child GOTMPDIR = %q (set %v), want %q (set %v)", r.GOTMPDIR, r.GOTMPDIRSet, want, tc.wantSet)
			}
			if !within(r.Dir, r.TempDir) {
				t.Errorf("child t.TempDir() = %q, want it inside its instance %q", r.TempDir, r.Dir)
			}
			if entries, err := os.ReadDir(elsewhere); err != nil || len(entries) != 0 {
				t.Errorf("the dir GOTMPDIR first named holds %d entries (err %v), want none", len(entries), err)
			}
		})
	}
}

// TestProctmp_ClaimFailureLeavesTMPDIR: when no instance can be claimed,
// the process says so in one stderr line, keeps TMPDIR as it found it and
// creates nothing.
func TestProctmp_ClaimFailureLeavesTMPDIR(t *testing.T) {
	cases := []struct {
		name string
		// tmpdir makes the unusable TMPDIR under parent and returns it with
		// a check that it is as it was made.
		tmpdir func(t *testing.T, parent string) (string, func() error)
	}{
		{"missing", func(t *testing.T, parent string) (string, func() error) {
			p := filepath.Join(parent, "missing")
			return p, func() error {
				if exists(p) {
					return errors.New("it was created")
				}
				return nil
			}
		}},
		{"read-only", func(t *testing.T, parent string) (string, func() error) {
			if os.Geteuid() == 0 {
				t.Skip("root writes into a read-only dir; this b.hwb case needs a non-root user")
			}
			p := filepath.Join(parent, "read-only")
			if err := os.Mkdir(p, 0o555); err != nil {
				t.Fatalf("make read-only dir: %v", err)
			}
			return p, func() error {
				entries, err := os.ReadDir(p)
				if err != nil || len(entries) != 0 {
					return fmt.Errorf("it holds %d entries (err %v)", len(entries), err)
				}
				return nil
			}
		}},
		{"regular file", func(t *testing.T, parent string) (string, func() error) {
			p := filepath.Join(parent, "file")
			if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
				t.Fatalf("make file: %v", err)
			}
			return p, func() error {
				if b, err := os.ReadFile(p); err != nil || string(b) != "x" {
					return fmt.Errorf("it changed (content %q, err %v)", b, err)
				}
				return nil
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp, unchanged := tc.tmpdir(t, t.TempDir())
			r, stderr := runHelper(t, modeReport, "TMPDIR="+tmp)
			var lines []string
			for _, l := range strings.Split(stderr, "\n") {
				if strings.HasPrefix(l, "proctmp: ") {
					lines = append(lines, l)
				}
			}
			if len(lines) != 1 {
				t.Errorf("child printed %d proctmp: lines on stderr, want 1:\n%s", len(lines), stderr)
			}
			if r.Dir != "" {
				t.Errorf("child Dir() = %q, want empty", r.Dir)
			}
			if r.Base != tmp || !r.TMPDIRSet || r.TMPDIR != tmp {
				t.Errorf("child Base() %q, TMPDIR %q (set %v); want both %q, as the process found it", r.Base, r.TMPDIR, r.TMPDIRSet, tmp)
			}
			if err := unchanged(); err != nil {
				t.Errorf("the unusable TMPDIR %q: %v; a failed claim must create nothing", tmp, err)
			}
		})
	}
}
