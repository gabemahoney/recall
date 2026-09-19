package acceptance

// End-to-end lifecycle tests for `recall serve` (SR-7.2, E10 Task 1
// subtask ou). Drives the real recall binary as a subprocess against
// a testkit-prepared state directory, and pins the four PM-required
// scenarios:
//
//  1. Startup readiness — both surfaces (REST loopback port + MCP
//     Streamable HTTP listener) are reachable within a bounded
//     readiness timeout. MCP readiness is proven by an HTTP-level
//     probe the SDK handler itself answers, not a bare TCP dial.
//  2. Graceful shutdown — SIGTERM yields exit 0, the REST port stops
//     accepting connections, and the MCP HTTP listener stops
//     answering (dial refused, or a clean transport error). No
//     listener is leaked.
//  3. Forced exit — RECALL_SHUTDOWN_GRACE test seam compresses the
//     Phase 2 drain timer to a near-zero window so a single SIGTERM
//     deterministically trips the timeout branch and forces a non-
//     zero exit. PM-required coverage; asserted without a skip.
//  4. Startup failure — pre-occupying the chosen REST port makes the
//     REST server's bind fail, the coordinator aborts startup, the
//     process exits non-zero, and the MCP HTTP port is not left
//     accepting connections.
//
// The suite deliberately uses testkit.Load to prepare the state dir
// (h.Close closes the store handle before the subprocess opens it so
// SQLite is not double-opened) but exercises the real binary — the
// production code path from cmd/recall/serve.go through
// internal/serve/host.go through internal/rest and internal/mcp is
// under test, no fakes.
//
// The MCP transport is Streamable HTTP on a loopback --mcp-port (the
// SDK handler is mounted at the root path, so the MCP base URL is
// http://127.0.0.1:<mcp-port> with no path suffix). Lifecycle
// assertions watch the HTTP listener: bound-and-answering while up,
// dial-refused (or a clean transport error) once down.
//
// No corpus literals appear anywhere; item identity is unused by the
// lifecycle assertions but the testkit-prepared state dir carries the
// realistic on-disk shape a live serve process must open.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
)

// serveReadinessTimeout is the outer budget for "both surfaces are
// reachable after subprocess start". Generous so CI under -race and a
// cold `go build` never wedges the suite, tight enough to catch a
// genuinely wedged Start.
const serveReadinessTimeout = 15 * time.Second

// serveShutdownTimeout bounds how long we wait for the subprocess to
// exit after a signal. The production DefaultShutdownGrace is 30s;
// with no in-flight requests and no configured workers we expect
// exit within a few hundred ms.
const serveShutdownTimeout = 20 * time.Second

// binOnce guards a single `go build` per test invocation so the four
// scenarios share one binary. Placed at package scope because Go's
// -run filter may skip earlier tests; the first to call requireRecallBin
// pays the build cost.
var (
	binOnce sync.Once
	binPath string
	binErr  error
)

// requireRecallBin builds the recall binary once per `go test`
// invocation and returns the absolute path. Errors are fatal — no
// subprocess test can proceed without a binary. The binary is placed
// in an os.MkdirTemp directory that is intentionally NOT cleaned up
// per test (sync.Once means we don't know which test to attach the
// cleanup to); the whole tree lives under $TMPDIR and is reaped by
// the OS.
func requireRecallBin(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "recall-serve-lifecycle-")
		if err != nil {
			binErr = fmt.Errorf("mkdir: %w", err)
			return
		}
		binPath = filepath.Join(dir, "recall")
		// Test working directory is test/acceptance/; module root is
		// two levels up. Building the ./cmd/recall main package
		// yields the same binary an operator's `go install` would.
		cmd := exec.Command("go", "build", "-o", binPath, "./cmd/recall")
		cmd.Dir = "../.."
		out, err := cmd.CombinedOutput()
		if err != nil {
			binErr = fmt.Errorf("go build recall: %v\n%s", err, out)
			return
		}
	})
	if binErr != nil {
		t.Fatalf("build recall: %v", binErr)
	}
	return binPath
}

// pickFreePort binds :0 on loopback, reads the resolved port, closes
// the listener, and returns the port. Racy in principle (the port
// might be re-taken between close and re-bind) but stable enough for
// a serial subprocess suite; the recovery path if the port is stolen
// is a startup-failure log line, which the test does surface.
func pickFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen :0: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return port
}

// mcpBaseURL formats the loopback MCP Streamable HTTP base URL for a
// port. The SDK handler is mounted at the root path, so there is no
// path suffix — this matches testkit.ServeHarness.MCPURL.
func mcpBaseURL(mcpPort int) string {
	return fmt.Sprintf("http://127.0.0.1:%d", mcpPort)
}

// prepareStateDir loads the testkit corpus into a fresh state dir and
// closes the store handle so the subprocess can open the SQLite file
// exclusively. Returns the resolved state directory path.
func prepareStateDir(t *testing.T) string {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	return h.StateDir
}

// serveEnv returns a sanitised env for the subprocess: parent env
// with the recall-specific backend selectors stripped, then a
// fake-tier default appended (RECALL_EMBEDDER=fake +
// RECALL_FAKE_CONCEPT_TABLE=<process-wide testkit path>).
//
// Stripping keeps a stray value on the developer's shell from
// steering the subprocess into an unreachable backend. Priming the
// fake tier by default satisfies the SR-8 status wiring (E14
// t2.o7w.kh.33 Task 1): the tier-aware embedder health probe now
// requires SOMETHING resolvable, and every acceptance harness that
// used to be happy with the "resolver returns error" degradation
// now runs the query-refusal gate that turns embedder-down into a
// full-query refusal. Priming to the self-contained fake tier keeps
// the fleet of MCP / REST / cursor equivalence tests network-free
// and green. A caller that WANTS a different tier appends its own
// RECALL_EMBEDDER=... via extraEnv on startServe — the child
// process's KEY=VALUE last-wins rule applies.
func serveEnv() []string {
	filtered := os.Environ()[:0:0]
	strip := map[string]struct{}{
		"RECALL_EMBEDDER":           {},
		"RECALL_TEI_ENDPOINT":       {},
		"RECALL_LLM_ENDPOINT":       {},
		"RECALL_FAKE_CONCEPT_TABLE": {},
	}
	for _, kv := range os.Environ() {
		for k := range strip {
			if len(kv) >= len(k)+1 && kv[:len(k)] == k && kv[len(k)] == '=' {
				goto skip
			}
		}
		filtered = append(filtered, kv)
	skip:
	}
	if path, err := testkit.EnsureFakeConceptTablePath(); err == nil && path != "" {
		filtered = append(filtered,
			"RECALL_EMBEDDER=fake",
			"RECALL_FAKE_CONCEPT_TABLE="+path,
		)
	}
	return filtered
}

// startServe launches `recall serve` and returns the *exec.Cmd, the
// buffered stderr for post-mortem, and the MCP loopback port plus its
// Streamable HTTP base URL. The MCP port is picked from the free-port
// helper and passed to the subprocess via --mcp-port; callers use the
// returned port/URL for HTTP-level readiness probing and for the
// bound-then-refused shutdown assertions. The subprocess inherits the
// sanitised serveEnv() with any extra KEY=VALUE strings appended so
// the test seams (RECALL_SHUTDOWN_GRACE) can be set per scenario
// without leaking into the other tests.
func startServe(t *testing.T, ctx context.Context, stateDir string, restPort int, extraEnv ...string) (*exec.Cmd, *safeBuffer, int, string) {
	t.Helper()
	mcpPort := pickFreePort(t)
	mcpURL := mcpBaseURL(mcpPort)
	buf := &safeBuffer{}
	cmd := exec.CommandContext(ctx, requireRecallBin(t),
		"--state-dir", stateDir,
		"serve",
		"--rest-port", fmt.Sprintf("%d", restPort),
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = append(serveEnv(), extraEnv...)
	cmd.Stdout = buf
	cmd.Stderr = buf
	// Give SIGTERM (not SIGKILL) on ctx cancel so a hung test still
	// triggers the coordinator's graceful path rather than yanking
	// the process — makes diagnostic output on failure useful.
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall serve: %v", err)
	}
	return cmd, buf, mcpPort, mcpURL
}

// safeBuffer is a race-safe io.Writer used to capture the
// subprocess's combined output. Even though we only read after Wait
// returns, exec's fd goroutines can still write concurrently while
// the process is winding down.
type safeBuffer struct {
	mu  sync.Mutex
	buf []byte
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

// waitForReadiness polls the REST port (a bare TCP accept) and the
// MCP Streamable HTTP surface (an HTTP-level probe the SDK handler
// itself answers) until both are ready or the timeout elapses.
// Returns nil once both are reachable, or an error naming which
// surface never came up.
//
// The MCP check is deliberately NOT a bare TCP dial: the SDK
// Streamable HTTP handler is only meaningfully up once it answers an
// HTTP request. mcpHandlerAnswers POSTs an MCP-shaped body and treats
// ANY handler-originated HTTP response (any status code) as ready;
// only a transport-level failure (dial refused, no response) is "not
// yet ready". This mirrors testkit.waitForServeReadiness.
func waitForReadiness(restPort int, mcpURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	restAddr := fmt.Sprintf("127.0.0.1:%d", restPort)
	restReady, mcpReady := false, false
	probeClient := &http.Client{Timeout: 200 * time.Millisecond}
	for time.Now().Before(deadline) {
		if !restReady {
			if c, err := net.DialTimeout("tcp", restAddr, 200*time.Millisecond); err == nil {
				_ = c.Close()
				restReady = true
			}
		}
		if !mcpReady {
			if mcpHandlerAnswers(probeClient, mcpURL) {
				mcpReady = true
			}
		}
		if restReady && mcpReady {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("readiness timeout: rest=%v mcp=%v", restReady, mcpReady)
}

// mcpHandlerAnswers issues one MCP-shaped POST at the Streamable HTTP
// endpoint and reports whether the SDK handler produced ANY HTTP
// response. A returned response (regardless of status code — the
// handler answers 200/400/405/406 depending on headers, all of which
// prove the handler is mounted and serving) counts as answering; a
// transport error (connection refused, timeout before headers) means
// the surface is not up (or has been torn down). Mirrors the testkit
// probe rule so subprocess readiness and shutdown checks agree.
func mcpHandlerAnswers(client *http.Client, baseURL string) bool {
	body := strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}`)
	req, err := http.NewRequest(http.MethodPost, baseURL, body)
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// mcpPortAccepting reports whether a bare TCP dial to the MCP
// loopback port succeeds. Used only by the shutdown / startup-failure
// assertions to prove the listener is fully gone: a dial-refused (or
// clean transport error) means no listener remains. It is the
// negative of "bound"; while the server is up the port is bound and
// answering (waitForReadiness proves that at the HTTP level).
func mcpPortAccepting(mcpPort int) bool {
	c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", mcpPort), 200*time.Millisecond)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// exitCode extracts a portable exit code from a Cmd.Wait error. -1
// means the process was terminated by a signal we didn't decode; any
// non-nil non-ExitError also returns -1.
func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

// TestServeLifecycle_Startup pins scenario 1: subprocess launch,
// bounded readiness wait, then graceful termination via ctx cancel
// (which our startServe wires to SIGTERM). This is the smoke test —
// if it fails, none of the other scenarios are meaningful.
func TestServeLifecycle_Startup(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd, buf, mcpPort, mcpURL := startServe(t, ctx, stateDir, restPort)

	if err := waitForReadiness(restPort, mcpURL, serveReadinessTimeout); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("%v\n--- subprocess output ---\n%s", err, buf.String())
	}

	// Graceful shutdown via SIGTERM; cmd.Cancel does the send.
	cancel()
	waitErr := waitWithTimeout(t, cmd, serveShutdownTimeout)
	// Exit code may be zero (clean graceful) or 143 (128+SIGTERM);
	// under our cmd.Cancel path Go's exec reports the ExitError with
	// the underlying process's exit status. The important assertion
	// is that the process exited within the timeout and neither
	// listener is left accepting.
	_ = waitErr

	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after shutdown; expected the listener to be gone", mcpPort)
	}
	if c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", restPort), 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Errorf("REST port %d still accepting connections after shutdown", restPort)
	}
}

// TestServeLifecycle_GracefulSIGTERM pins scenario 2: first SIGTERM
// yields exit 0 and no listener leak on either surface.
func TestServeLifecycle_GracefulSIGTERM(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	// Detached ctx: we want to drive shutdown via an explicit signal,
	// not via the parent ctx cancel (which would race with our
	// assertion sequence).
	cmd, buf, mcpPort, mcpURL := startServe(t, context.Background(), stateDir, restPort)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	if err := waitForReadiness(restPort, mcpURL, serveReadinessTimeout); err != nil {
		t.Fatalf("%v\n--- subprocess output ---\n%s", err, buf.String())
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	err := waitWithTimeout(t, cmd, serveShutdownTimeout)
	if code := exitCode(err); code != 0 {
		t.Errorf("exit code = %d, want 0 (graceful SIGTERM)\n--- subprocess output ---\n%s", code, buf.String())
	}
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after graceful shutdown; expected the listener to be gone", mcpPort)
	}
	if c, dialErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", restPort), 200*time.Millisecond); dialErr == nil {
		_ = c.Close()
		t.Errorf("REST port %d still accepting connections after graceful shutdown", restPort)
	}
}

// TestServeLifecycle_ForcedExit pins scenario 3: the drain-timeout
// branch of the Phase 2 force-exit select. Compressing
// RECALL_SHUTDOWN_GRACE to a near-zero window guarantees the timer
// fires before the coordinator's shutdown fan returns, so a single
// SIGTERM deterministically hits the timeout branch and cobra
// propagates a non-zero exit. No skip; no signal-delivery race.
//
// This scenario also carries the shutdown-with-in-flight-sessions PRD
// criterion: the compressed grace window models the case where drain
// cannot complete before the deadline, so the coordinator must force
// the exit rather than block indefinitely. The "graceful shutdown
// exceeded" substring pin below is the observable proof that the
// force-exit path (not a clean drain) ran.
//
// The env var is a documented test seam in cmd/recall/serve.go —
// absent or unparseable values fall back to DefaultShutdownGrace so
// a mis-set operator environment cannot silently compress the
// production drain budget.
func TestServeLifecycle_ForcedExit(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	// 1ns forces the Phase 2 timer to be already-expired by the time
	// the select is entered; time.NewTimer panics on d<=0 so 1ns is
	// the smallest legal value that still asserts the branch.
	cmd, buf, mcpPort, mcpURL := startServe(t, context.Background(), stateDir, restPort,
		"RECALL_SHUTDOWN_GRACE=1ns",
	)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	if err := waitForReadiness(restPort, mcpURL, serveReadinessTimeout); err != nil {
		t.Fatalf("%v\n--- subprocess output ---\n%s", err, buf.String())
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	err := waitWithTimeout(t, cmd, serveShutdownTimeout)
	code := exitCode(err)
	if code == 0 {
		t.Fatalf("exit code = 0; want non-zero from timeout-forced exit\n--- subprocess output ---\n%s", buf.String())
	}
	// The timeout branch's error message is the specific pin. If
	// output ever loses the phrase, the test still catches the
	// non-zero exit, but this substring assertion narrows the
	// failure to the intended branch rather than the sibling
	// second-signal branch (or any future force path).
	if out := buf.String(); !strings.Contains(out, "graceful shutdown exceeded") {
		t.Errorf("expected substring %q in subprocess output; got:\n%s",
			"graceful shutdown exceeded", out)
	}
	// Even on a forced exit the process is gone, so the MCP HTTP
	// listener must not remain bound.
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after forced exit; expected the listener to be gone", mcpPort)
	}
}

// TestServeLifecycle_StartupFailure pins scenario 4: pre-occupying
// the chosen REST port makes the REST server's bind fail. The
// coordinator returns a startup error, cobra propagates non-zero,
// and the MCP HTTP port must not remain accepting connections after
// the coordinator aborts.
func TestServeLifecycle_StartupFailure(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	// Occupy the chosen REST port for the duration of the test so
	// the subprocess's bind is guaranteed to fail.
	blocker, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", restPort))
	if err != nil {
		t.Fatalf("occupy REST port %d: %v", restPort, err)
	}
	defer blocker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), serveShutdownTimeout)
	defer cancel()
	cmd, buf, mcpPort, _ := startServe(t, ctx, stateDir, restPort)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	err = waitWithTimeout(t, cmd, serveShutdownTimeout)
	code := exitCode(err)
	if code == 0 {
		t.Fatalf("expected non-zero exit on startup failure; got 0\n--- subprocess output ---\n%s", buf.String())
	}

	// The MCP HTTP listener must not be left accepting connections
	// after the coordinator aborts startup: the process is gone, so a
	// dial to the MCP port must be refused.
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after startup failure", mcpPort)
	}
}

// waitWithTimeout runs cmd.Wait in a goroutine and t.Fatals if it
// doesn't return within timeout. Returns the Wait error verbatim (nil
// for a clean exit-zero, *exec.ExitError otherwise) so the caller can
// decode exit codes.
func waitWithTimeout(t *testing.T, cmd *exec.Cmd, timeout time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("subprocess did not exit within %s", timeout)
		return nil
	}
}
