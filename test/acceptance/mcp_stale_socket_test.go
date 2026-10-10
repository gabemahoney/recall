package acceptance

// New acceptance test (SR-3.2 / SR-8.3, E10 P5 Task 3 subtask vu):
// a stale legacy <state-dir>/mcp.sock left behind by a PRE-RETIREMENT
// `recall serve` must never block the new binary's startup, and the
// new binary must never create, listen on, or delete it.
//
// GREP CARVE-OUT (PM-required, documented on both sides): the modern
// production code no longer names the legacy Unix-socket path at all —
// Task 1 of this Epic deleted mcp.SocketPath / mcp.SocketFileName, so
// there is no production symbol to reference here. This test therefore
// constructs the legacy filename itself as a documented LOCAL constant
// (legacySocketFileName below). That literal is the SINGLE sanctioned
// exemption from the SR-3.3 / Epic "zero-hit grep for mcp.sock" gate:
// the string is an ARTIFACT NAME under test (a stale on-disk file the
// new binary must ignore), not a live production fixture. Never "fix"
// the grep gate by deleting this mandated test — the swap Task's audit
// subtask records the mirror exemption from its side.
//
// Note on the testkit SR-10.1 corpus-literal meta-lint
// (testkit/lint_test.go): that linter's deny-set is built from corpus
// channel names / authors / external IDs / text fragments only, so the
// non-corpus literal "mcp.sock" here does not trip it. If that lint is
// ever broadened to a generic literal-corpus scan, the documented
// fallback is a small exported legacy-name constant in testkit that
// this file references instead — see the ticket.
//
// The test drives the REAL recall binary through the same subprocess
// harness the lifecycle suite uses (requireRecallBin / prepareStateDir
// / startReadyServe) plus the MCP dial
// helper (dialMCPHTTP / callRecallQuery). No fakes on the code path
// under test.

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
)

// legacySocketFileName is the documented legacy artifact name (see the
// grep carve-out in the file docstring). It is the filename a
// pre-retirement `recall serve` used to bind its MCP Unix socket to,
// relative to the state dir. This is an artifact name the new binary
// must IGNORE, not a live production path — no production symbol names
// it any longer.
const legacySocketFileName = "mcp.sock"

// staleFingerprint captures the attributes we assert are untouched
// across the serve lifecycle: inode, mode bits, size, and mtime. If
// the new binary ever unlinked-and-recreated (or opened O_TRUNC, or
// chmod'd) the stale file, at least one of these would change.
type staleFingerprint struct {
	Ino   uint64
	Mode  os.FileMode
	Size  int64
	MTime time.Time
}

// fingerprintFile stats path and records the attributes that would
// change if any actor touched the file. Uses Lstat so a stale socket
// inode is fingerprinted as itself, never followed.
func fingerprintFile(t *testing.T, path string) staleFingerprint {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat stale file %q: %v", path, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat_t unavailable for %q on this platform", path)
	}
	return staleFingerprint{
		Ino:   st.Ino,
		Mode:  fi.Mode(),
		Size:  fi.Size(),
		MTime: fi.ModTime(),
	}
}

// assertSame fails the test with a precise diff if any fingerprint
// attribute changed between before and after. label names the moment
// of the after-snapshot ("while serving", "after shutdown").
func assertSame(t *testing.T, label string, before, after staleFingerprint) {
	t.Helper()
	if before.Ino != after.Ino {
		t.Errorf("%s: stale file inode changed %d -> %d (file was unlinked/recreated)",
			label, before.Ino, after.Ino)
	}
	if before.Mode != after.Mode {
		t.Errorf("%s: stale file mode changed %v -> %v", label, before.Mode, after.Mode)
	}
	if before.Size != after.Size {
		t.Errorf("%s: stale file size changed %d -> %d", label, before.Size, after.Size)
	}
	if !before.MTime.Equal(after.MTime) {
		t.Errorf("%s: stale file mtime changed %s -> %s (file was rewritten/touched)",
			label, before.MTime, after.MTime)
	}
}

// placeStaleUnixSocket binds a Unix listener at path then closes it,
// leaving a real socket inode on disk — the realistic residue a
// bound-then-closed pre-retirement listener leaves behind (closing a
// Unix listener does NOT unlink its socket file). Returns nothing; the
// caller fingerprints the resulting inode.
func placeStaleUnixSocket(t *testing.T, path string) {
	t.Helper()
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("bind stale unix socket %q: %v", path, err)
	}
	// Go's UnixListener unlinks its socket file on Close by default;
	// disable that so the inode survives — a crashed pre-retirement
	// serve would NOT have unlinked it. This reproduces the real stale
	// residue (an orphaned socket inode on disk).
	if ul, ok := l.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	} else {
		t.Fatalf("expected *net.UnixListener, got %T", l)
	}
	// Close (not removed): leave the socket inode behind on disk. This
	// is exactly the "stale mcp.sock" a crashed/old serve would leave.
	if err := l.Close(); err != nil {
		t.Fatalf("close stale unix listener %q: %v", path, err)
	}
	if fi, err := os.Lstat(path); err != nil {
		t.Fatalf("stale unix socket %q not present after close: %v", path, err)
	} else if fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("stale file %q is not a socket inode (mode=%v); fixture wrong", path, fi.Mode())
	}
}

// assertUnixDialFails asserts that no process accepts connections on
// the stale socket path — the new binary must never bind or listen on
// it. A successful dial would mean the legacy socket is live, which is
// precisely the retired behavior this test forbids.
func assertUnixDialFails(t *testing.T, label, path string) {
	t.Helper()
	c, err := net.DialTimeout("unix", path, 200*time.Millisecond)
	if err == nil {
		_ = c.Close()
		t.Errorf("%s: unix dial to stale socket %q SUCCEEDED; expected no listener there", label, path)
	}
}

// TestMCPStaleSocket_UnixInode is the primary scenario: the realistic
// stale residue — an actual Unix socket inode left by a bound-then-
// closed listener. Serve must reach full two-surface readiness, serve
// an MCP tool call, leave the stale inode attribute-untouched during
// the run AND after graceful shutdown, and never accept a unix dial to
// it.
//
// Serial on purpose: the pre-start dial runs right after this process
// closes the listener, and a parallel test's fork can still hold the
// closed listener's descriptor until its child execs, so the dial
// would connect.
func TestMCPStaleSocket_UnixInode(t *testing.T) {
	stateDir := prepareShortStateDir(t)
	stalePath := filepath.Join(stateDir, legacySocketFileName)

	placeStaleUnixSocket(t, stalePath)
	before := fingerprintFile(t, stalePath)

	// The stale socket must not accept connections even before serve
	// starts (the listener that made it is already closed).
	assertUnixDialFails(t, "pre-start", stalePath)

	runStaleSocketScenario(t, stateDir, stalePath, before)
}

// prepareShortStateDir is prepareStateDir in a dir with a short path, for
// a test that binds a unix socket in the state dir. A socket path holds at
// most 107 bytes, and t.TempDir's
// <$TMPDIR>/recall-tmp/proc-<n>/TestMCPStaleSocket_UnixInode<n>/001
// (testkit/proctmp, b.hwb) leaves only a few to spare under a long
// $TMPDIR; this path is about 30 bytes shorter. The dir is in the
// process's proctmp instance like any other temp dir and is removed when
// the test ends.
func prepareShortStateDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "s")
	if err != nil {
		t.Fatalf("make state dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h := testkit.Load(t, testkit.Options{StateDir: dir})
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	return h.StateDir
}

// TestMCPStaleSocket_PlainFile is the hostile-case variant: instead of
// a socket inode, a plain regular file squats on the legacy name. A
// binary that naively assumed the path is either absent or a bindable
// socket could trip here; the new binary must ignore it just the same.
func TestMCPStaleSocket_PlainFile(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	stalePath := filepath.Join(stateDir, legacySocketFileName)

	// Non-empty, non-socket content so a size/mtime change would be
	// unambiguous evidence of tampering.
	if err := os.WriteFile(stalePath, []byte("stale legacy mcp socket placeholder\n"), 0o600); err != nil {
		t.Fatalf("write stale plain file %q: %v", stalePath, err)
	}
	before := fingerprintFile(t, stalePath)

	// A plain file is not a socket; a unix dial to it must fail
	// (ECONNREFUSED / not-a-socket) throughout.
	assertUnixDialFails(t, "pre-start", stalePath)

	runStaleSocketScenario(t, stateDir, stalePath, before)
}

// runStaleSocketScenario is the shared body for both fixtures. It
// starts the real serve binary against stateDir (which already carries
// the stale file), proves full two-surface readiness plus a live MCP
// tool call, fingerprints the stale file mid-run and asserts it is
// untouched and undialable, then drives graceful shutdown and asserts
// the stale file STILL EXISTS (never deleted) and is still untouched.
func runStaleSocketScenario(t *testing.T, stateDir, stalePath string, before staleFingerprint) {
	t.Helper()

	// Detached ctx: shutdown is driven by an explicit SIGTERM below so
	// the readiness / MCP-call / fingerprint sequence is not raced by a
	// parent-ctx cancel.
	//
	// (1) Startup genuinely unimpeded: the MCP surface is up within budget
	// (startReadyServe fails the test otherwise).
	cmd, buf, mcpPort, mcpURL := startReadyServe(t, context.Background(), stateDir)
	killed := false
	defer func() {
		if !killed && cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	// (2) An MCP HTTP client completes a real tool call — the MCP
	// surface is not merely bound, it serves.
	session, err := dialMCPHTTP(t, mcpURL)
	if err != nil {
		t.Fatalf("dial MCP HTTP %q: %v\n--- subprocess output ---\n%s", mcpURL, err, buf.String())
	}
	mt := &mcpTest{
		StateDir: stateDir,
		MCPPort:  mcpPort,
		MCPURL:   mcpURL,
		Session:  session,
		Cmd:      cmd,
		Output:   buf,
	}
	res := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	})
	if res.IsError {
		t.Fatalf("recall_query returned IsError=true with stale socket present: %s\n--- subprocess output ---\n%s",
			textOf(res), buf.String())
	}

	// (3) While serve runs: stale file untouched and undialable.
	assertSame(t, "while serving", before, fingerprintFile(t, stalePath))
	assertUnixDialFails(t, "while serving", stalePath)

	// Close the SDK session before shutdown so the transport teardown
	// doesn't race the SIGTERM handling.
	_ = session.Close()

	// (4) Graceful shutdown, then assert the stale file STILL EXISTS
	// (never deleted — the distinguishing new behavior) and is still
	// attribute-untouched.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	waitErr := waitWithTimeout(t, cmd, serveShutdownTimeout)
	killed = true
	if code := exitCode(waitErr); code != 0 {
		t.Errorf("exit code = %d, want 0 (graceful SIGTERM)\n--- subprocess output ---\n%s", code, buf.String())
	}

	if _, err := os.Lstat(stalePath); err != nil {
		t.Fatalf("stale file %q missing after graceful shutdown; the new binary must NEVER delete it: %v",
			stalePath, err)
	}
	assertSame(t, "after shutdown", before, fingerprintFile(t, stalePath))
	assertUnixDialFails(t, "after shutdown", stalePath)
}
