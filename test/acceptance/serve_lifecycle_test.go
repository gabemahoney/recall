package acceptance

// End-to-end lifecycle tests for `recall serve` (SR-7.2, E10 Task 1
// subtask ou; MCP-single-surface negative proof SR-6.2/SR-10.4,
// subtask oz). Drives the real recall binary as a subprocess against
// a testkit-prepared state directory. The REST surface is removed
// (idea b.256); serve binds only the MCP Streamable HTTP listener, so
// this file pins the MCP-only lifecycle: every scenario watches the
// single MCP listener, never a REST surface.
//
// Scenarios:
//
//  1. Startup readiness — the MCP Streamable HTTP listener is
//     reachable within a bounded readiness timeout. MCP readiness is
//     proven by an HTTP-level probe the SDK handler itself answers,
//     sent only once serve holds the port (startReadyServe), not a
//     bare TCP dial.
//  2. Graceful shutdown — SIGTERM yields exit 0 and the MCP HTTP
//     listener stops answering (dial refused, or a clean transport
//     error). No listener is leaked.
//  3. Forced exit — RECALL_SHUTDOWN_GRACE test seam compresses the
//     Phase 2 drain timer to a near-zero window so a single SIGTERM
//     deterministically trips the timeout branch and forces a non-
//     zero exit. PM-required coverage; asserted without a skip.
//  4. Startup failure — pre-occupying the chosen MCP port makes the
//     MCP server's bind fail, the coordinator aborts startup, the
//     process exits non-zero, and the MCP HTTP port is not left
//     accepting connections.
//  5. No-REST-surface negative proof (SR-6.2/SR-10.4) — once serve is
//     ready, the subprocess must own exactly ONE listening TCP socket,
//     bound to loopback on the chosen --mcp-port, and must serve none
//     of the retired REST routes. Listener count is proven by
//     enumerating the subprocess's own LISTEN-state sockets from /proc
//     (not by scanning for a hardcoded port), which is strictly
//     stronger than "nothing listens on the old REST port": it fails
//     if serve bound ANY second listener anywhere. Route absence is
//     proven by issuing the three retired /v1/ requests at the sole
//     listener and asserting no REST-shaped response comes back.
//
// The suite deliberately uses testkit.Load to prepare the state dir
// (h.Close closes the store handle before the subprocess opens it so
// SQLite is not double-opened) but exercises the real binary — the
// production code path from cmd/recall/serve.go through
// internal/serve/host.go through internal/mcp is under test, no
// fakes.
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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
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

// requireRecallBin returns the absolute path of the recall binary,
// building it once per `go test` invocation. Errors are fatal — no
// subprocess test can proceed without a binary.
//
// This delegates to testkit.EnsureRecallBinary rather than building its
// own copy: both compile the identical ./cmd/recall main package, so the
// old private sync.Once + `go build` here was a duplicate of the testkit
// helper. Deduping also inherits the b.r1z leak fix: the binary now lives
// in testkit's STABLE, reused build dir (StableBuildDir) instead of a
// fresh os.MkdirTemp tree per test process. The old code minted a random
// "recall-serve-lifecycle-" dir per invocation and never removed it, on
// the false premise that "$TMPDIR is reaped by the OS" — untrue on the
// shared VM this repo is developed on, where os.TempDir() lands on the
// home filesystem with no reaper (b.r1z; 227 leaked dirs, 4.72 GB). A
// single reused location is self-limiting at one directory.
func requireRecallBin(t *testing.T) string {
	t.Helper()
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("build recall: %v", err)
	}
	return bin
}

// pickFreePort binds :0 on loopback, reads the resolved port, closes
// the listener, and returns the port: one nothing listens on at that
// moment, for a test that dials a port nothing must answer on. Tests
// that assert a port is NOT accepting stay serial, so no parallel test
// of this package can bind it meanwhile; another test process, a :0
// listener or an outgoing connection still can (b.zjo). Serve's port
// never comes from here: startServe picks it with testkit.PickServePort.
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
// with the recall-specific backend selectors stripped, the sidecar
// endpoints pinned to testkit.ClosedSidecarEndpoint, the config,
// secrets and default-state-dir locations pinned (RECALL_STATE_DIR
// stripped, XDG_DATA_HOME on testkit.HarnessDataHome()), then a
// fake-tier default appended (RECALL_EMBEDDER=fake +
// RECALL_FAKE_CONCEPT_TABLE=<process-wide testkit path>).
//
// Stripping keeps a stray value on the developer's shell from
// steering the subprocess into an unreachable backend. Pinning the
// endpoints (testkit.ClosedSidecarEnv) keeps the subprocess off the
// production defaults, the host's live sidecars on 127.0.0.1:8080 and
// :8081; a scenario that wants a sidecar appends a fake's URL via
// extraEnv. Mirrors testkit.sanitisedServeEnv. Priming the
// fake tier by default satisfies the SR-8 status wiring (E14
// t2.o7w.kh.33 Task 1): the tier-aware embedder health probe now
// requires SOMETHING resolvable, and every acceptance harness that
// used to be happy with the "resolver returns error" degradation
// now runs the query-refusal gate that turns embedder-down into a
// full-query refusal. Priming to the self-contained fake tier keeps
// the fleet of MCP / cursor equivalence tests network-free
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
		// A stray RECALL_QUERY_LOG (config.QueryLogEnvVar) on the developer's
		// shell would flip the SR-3 capture posture — and by extension the
		// SR-7 invocation-log recorder, which rides the same gate — out from
		// under a subprocess, or hard-fail serve startup on an invalid value.
		// Strip it so the child env is neutral; a scenario that WANTS a
		// posture appends config.QueryLogEnvVar=... via startServe's extraEnv
		// (os/exec KEY=VALUE last-wins). Mirrors testkit.sanitisedServeEnv.
		config.QueryLogEnvVar: {},
		// Likewise strip RECALL_INVOCATION_LOG_CAP (config.InvocationLogCapEnvVar):
		// a bogus shell value would hard-fail serve startup (SR-6.1 resolver),
		// and even a valid one would reshape the retention bound out from under
		// a test. The malformed-cap startup case appends its own value via
		// extraEnv.
		config.InvocationLogCapEnvVar: {},
		// XDG_CONFIG_HOME is re-pinned below to testkit.HarnessConfigHome()
		// so no child resolves the developer's real supervisor config
		// (SR-18.3). Mirrors testkit.sanitisedServeEnv.
		config.ConfigHomeEnvVar: {},
		// RECALL_SECRETS_FILE is re-pinned below to empty, so the secrets
		// file resolves inside that harness config home, where none
		// exists: no child reads a developer's secrets file. Mirrors
		// testkit.sanitisedServeEnv.
		config.SecretsFileEnvVar: {},
		// RECALL_STATE_DIR is stripped and XDG_DATA_HOME re-pinned below to
		// the read-only testkit.HarnessDataHome(), so a child that resolves
		// the default state directory (one run without --state-dir, whose
		// rejection row goes to the default) can never land on the
		// developer's real ~/.local/share/recall. Mirrors
		// testkit.sanitisedServeEnv.
		config.StateDirEnvVar: {},
		"XDG_DATA_HOME":       {},
		// The connectors' base-URL override (config.ConnectorBaseURLEnvVar)
		// is stripped so a developer's shell never points a test's serve at
		// another source; a test that wants it appends it via extraEnv.
		// Mirrors testkit.sanitisedServeEnv.
		config.ConnectorBaseURLEnvVar: {},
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
	filtered = append(filtered, testkit.ClosedSidecarEnv()...)
	filtered = append(filtered,
		config.ConfigHomeEnvVar+"="+testkit.HarnessConfigHome(),
		config.SecretsFileEnvVar+"=",
		"XDG_DATA_HOME="+testkit.HarnessDataHome(),
	)
	if path, err := testkit.EnsureFakeConceptTablePath(); err == nil && path != "" {
		filtered = append(filtered,
			"RECALL_EMBEDDER=fake",
			"RECALL_FAKE_CONCEPT_TABLE="+path,
		)
	}
	return filtered
}

// hermeticCLIEnv returns serveEnv() with every default location recall can
// resolve pinned into a fresh t.TempDir() tree: RECALL_STATE_DIR and the
// XDG_DATA_HOME / HOME fallbacks behind it, XDG_STATE_HOME (the supervisor
// control directory) and XDG_CACHE_HOME. XDG_CONFIG_HOME stays on serveEnv's
// read-only harness config home. Use it for any recall child launched without
// --state-dir: its CLI invocation-log write (an unknown command's, say)
// resolves the state dir from the environment and, under the inherited env,
// would land a row in the developer's real $HOME/.local/share/recall/recall.db.
func hermeticCLIEnv(t *testing.T) []string {
	t.Helper()
	return hermeticCLIEnvIn(t.TempDir())
}

// hermeticCLIEnvIn is hermeticCLIEnv over a caller-owned root, for a test
// that inspects the tree afterwards: nothing is created under root until a
// child writes there, so an empty root proves the child wrote to none of the
// pinned default locations.
func hermeticCLIEnvIn(root string) []string {
	return append(serveEnv(),
		"HOME="+filepath.Join(root, "home"),
		"XDG_DATA_HOME="+filepath.Join(root, "data"),
		config.StateHomeEnvVar+"="+filepath.Join(root, "state"),
		"XDG_CACHE_HOME="+filepath.Join(root, "cache"),
		config.StateDirEnvVar+"="+filepath.Join(root, "recall-state"),
	)
}

// startServe launches `recall serve` and returns the *exec.Cmd, the
// buffered stderr for post-mortem, and the MCP loopback port plus its
// Streamable HTTP base URL. The MCP port comes from
// testkit.PickServePort (below the kernel's ephemeral range, and never
// picked before in this process, so neither a relaunch nor a later test
// reuses it) and is passed to the subprocess via --mcp-port; callers use
// the returned port/URL for the bound-then-refused shutdown assertions. The
// subprocess inherits the sanitised serveEnv() with any extra
// KEY=VALUE strings appended so the test seams (RECALL_SHUTDOWN_GRACE)
// can be set per scenario without leaking into the other tests. An
// extraEnv that leaves a sidecar endpoint unset, empty or on a production
// sidecar port fails the test before serve starts
// (testkit.RequireSidecarEnv).
//
// startServe does not wait for serve: a caller that needs the MCP
// surface up uses startReadyServe, never startServe plus its own probe
// of the port.
func startServe(t *testing.T, ctx context.Context, stateDir string, extraEnv ...string) (*exec.Cmd, *safeBuffer, int, string) {
	t.Helper()
	mcpPort, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("pick serve's MCP port: %v", err)
	}
	mcpURL := mcpBaseURL(mcpPort)
	buf := &safeBuffer{}
	cmd := exec.CommandContext(ctx, requireRecallBin(t),
		"--state-dir", stateDir,
		"serve",
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = append(serveEnv(), extraEnv...)
	// Refused when extraEnv undoes serveEnv's closed-sidecar pin.
	testkit.RequireSidecarEnv(t, cmd.Env)
	cmd.Stdout = buf
	cmd.Stderr = buf
	// Give SIGTERM (not SIGKILL) on ctx cancel so a hung test still
	// triggers the coordinator's graceful path rather than yanking
	// the process — makes diagnostic output on failure useful.
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	// Die with the test process: a go test timeout exits without running
	// any cleanup, which would otherwise orphan this serve (b.514).
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall serve: %v", err)
	}
	return cmd, buf, mcpPort, mcpURL
}

// startReadyServe is startServe followed by waitForReadiness: it
// returns only once the launched serve holds its MCP port and answers
// there, so the returned port and URL reach this test's serve and no
// other process. A serve whose readiness fails is stopped (stopServe)
// before its output is read. One that lost its picked port to another
// process (testkit.ServePortLost) is launched again on a fresh port, up
// to testkit.ServeStartAttempts launches; any other readiness failure,
// or a lost port on every launch, fails the test. Mirrors
// testkit.StartServe.
func startReadyServe(t *testing.T, ctx context.Context, stateDir string, extraEnv ...string) (*exec.Cmd, *safeBuffer, int, string) {
	t.Helper()
	var lost []int
	for {
		cmd, buf, mcpPort, mcpURL := startServe(t, ctx, stateDir, extraEnv...)
		err := waitForReadiness(cmd, mcpPort, serveReadinessTimeout)
		if err == nil {
			return cmd, buf, mcpPort, mcpURL
		}
		// Gone before another launch runs on its state directory, and
		// before its output is read. The full serveShutdownTimeout, as
		// testkit's ServeHarness.Close allows: a serve whose bind was
		// refused prints the refusal only as it exits, after tearing
		// down its runtime, which a loaded host can stretch past the
		// readiness deadline; killing it first would lose that line.
		stopServe(cmd, serveShutdownTimeout)
		if !testkit.ServePortLost(err, buf.String(), mcpPort) {
			t.Fatalf("readiness on MCP port %d: %v\n--- subprocess output ---\n%s", mcpPort, err, buf.String())
		}
		lost = append(lost, mcpPort)
		if len(lost) == testkit.ServeStartAttempts {
			t.Fatalf("serve lost its MCP port on all %d launches (ports %v): %v\n--- last subprocess output ---\n%s",
				testkit.ServeStartAttempts, lost, err, buf.String())
		}
		t.Logf("serve lost MCP port %d to another process; launching again on a fresh port", mcpPort)
	}
}

// stopServe stops a started serve and waits for it to exit: SIGTERM,
// then up to timeout before SIGKILL (waitOrKill). Reports whether the
// SIGKILL was needed.
func stopServe(cmd *exec.Cmd, timeout time.Duration) (killed bool) {
	_ = cmd.Process.Signal(syscall.SIGTERM)
	killed, _ = waitOrKill(cmd, timeout)
	return killed
}

// waitOrKill waits up to timeout for cmd to exit; if it has not, it
// SIGKILLs cmd and waits for that exit. Reports whether the SIGKILL was
// needed, and returns the Wait error verbatim (nil for a clean
// exit-zero, *exec.ExitError otherwise).
func waitOrKill(cmd *exec.Cmd, timeout time.Duration) (killed bool, err error) {
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
		return false, err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		return true, <-done
	}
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

// waitForReadiness waits until serve (cmd) holds the listener on its
// MCP port and the MCP Streamable HTTP surface there answers an
// HTTP-level probe the SDK handler itself answers, or serve exits, or
// the timeout elapses (testkit.WaitPortOwned). Returns nil once the
// surface is up; otherwise the error wraps testkit.ErrProcessExited
// when serve exited first, and testkit.ErrPortLost only while serve is
// still running at the deadline, holding no listener on the port while
// another process holds one. Whether serve lost its port otherwise is
// read from its output once it has been stopped (testkit.ServePortLost):
// serve reports its bind refused as it exits, which on a loaded host can
// be after the deadline, and a socket bound to the port without
// listening shows as no listener in the socket-table read.
//
// The MCP check is deliberately NOT a bare TCP dial: the SDK
// Streamable HTTP handler is only meaningfully up once it answers an
// HTTP request. mcpHandlerAnswers POSTs an MCP-shaped body and treats
// ANY handler-originated HTTP response (any status code) as ready;
// only a transport-level failure (dial refused, no response) is "not
// yet ready". Any answer counts only because the probe is sent while
// serve holds the port, never before: another process that took the
// port answers too (b.wi1). This mirrors testkit's waitServeReadiness.
func waitForReadiness(cmd *exec.Cmd, mcpPort int, timeout time.Duration) error {
	probeClient := &http.Client{Timeout: 200 * time.Millisecond}
	mcpURL := mcpBaseURL(mcpPort)
	return testkit.WaitPortOwned(cmd.Process.Pid, mcpPort, timeout, func() bool {
		return mcpHandlerAnswers(probeClient, mcpURL)
	})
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
//
// Serial: a parallel test could bind the freed port before the
// not-accepting check.
func TestServeLifecycle_Startup(t *testing.T) {
	stateDir := prepareStateDir(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd, _, mcpPort, _ := startReadyServe(t, ctx, stateDir)

	// Graceful shutdown via SIGTERM; cmd.Cancel does the send.
	cancel()
	waitErr := waitWithTimeout(t, cmd, serveShutdownTimeout)
	// Exit code may be zero (clean graceful) or 143 (128+SIGTERM);
	// under our cmd.Cancel path Go's exec reports the ExitError with
	// the underlying process's exit status. The important assertion
	// is that the process exited within the timeout and the MCP
	// listener is not left accepting.
	_ = waitErr

	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after shutdown; expected the listener to be gone", mcpPort)
	}
}

// TestServeLifecycle_GracefulSIGTERM pins scenario 2: first SIGTERM
// yields exit 0 and no listener leak on either surface.
//
// Serial: a parallel test could bind the freed port before the
// not-accepting check.
func TestServeLifecycle_GracefulSIGTERM(t *testing.T) {
	stateDir := prepareStateDir(t)

	// Detached ctx: we want to drive shutdown via an explicit signal,
	// not via the parent ctx cancel (which would race with our
	// assertion sequence).
	cmd, buf, mcpPort, _ := startReadyServe(t, context.Background(), stateDir)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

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
//
// Serial: a parallel test could bind the freed port before the
// not-accepting check.
func TestServeLifecycle_ForcedExit(t *testing.T) {
	stateDir := prepareStateDir(t)

	// 1ns forces the Phase 2 timer to be already-expired by the time
	// the select is entered; time.NewTimer panics on d<=0 so 1ns is
	// the smallest legal value that still asserts the branch.
	cmd, buf, mcpPort, _ := startReadyServe(t, context.Background(), stateDir,
		"RECALL_SHUTDOWN_GRACE=1ns",
	)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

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
// the chosen MCP port makes the MCP server's bind fail. The
// coordinator returns a startup error, cobra propagates non-zero,
// and the MCP HTTP port must not remain accepting connections after
// the coordinator aborts.
//
// This scenario launches serve directly rather than through
// startServe: it must pre-occupy the SAME port serve is told to bind,
// so the blocker's listener (not the aborted subprocess) is what
// answers on that port. The blocker is closed at the end; the
// property under test is that the subprocess exits non-zero and
// leaves no serve-owned listener behind — the same never-wedge
// guarantee, re-pointed to the MCP surface.
//
// Serial: a parallel test could bind the freed port before the
// not-accepting check.
func TestServeLifecycle_StartupFailure(t *testing.T) {
	stateDir := prepareStateDir(t)

	// Occupy an MCP port for the duration of the test so the
	// subprocess's MCP bind is guaranteed to fail. The port comes from
	// the serve band (testkit.PickServePort), not :0: once the blocker
	// closes, the kernel hands it to no :0 listener or outgoing
	// connection, and no picker in this process returns it again, so
	// nothing else answers there at the not-accepting check.
	mcpPort, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("pick an MCP port to occupy: %v", err)
	}
	blocker, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", mcpPort))
	if err != nil {
		t.Fatalf("occupy MCP port %d: %v", mcpPort, err)
	}
	defer blocker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), serveShutdownTimeout)
	defer cancel()

	buf := &safeBuffer{}
	cmd := exec.CommandContext(ctx, requireRecallBin(t),
		"--state-dir", stateDir,
		"serve",
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = serveEnv()
	cmd.Stdout = buf
	cmd.Stderr = buf
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall serve: %v", err)
	}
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

	// After the subprocess aborts, the only thing that may answer on
	// the MCP port is the test's own blocker. Close it and confirm the
	// port is no longer accepting: no serve-owned listener survived the
	// aborted startup.
	if err := blocker.Close(); err != nil {
		t.Fatalf("close blocker: %v", err)
	}
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after startup failure", mcpPort)
	}
}

// TestServeLifecycle_NoRESTSurface pins scenario 5: the MCP-single-
// surface negative proof (SR-6.2/SR-10.4). After REST wiring removal
// serve must bind exactly one HTTP listener — the MCP Streamable HTTP
// surface on --mcp-port — and must serve none of the retired REST
// routes. The proof has two independent halves:
//
//  1. Listener absence. Rather than probing for the old REST port
//     literal (which would be flaky against parallel free-port picks
//     and would reintroduce a swept token), we enumerate the
//     subprocess's OWN listening TCP sockets from /proc and assert
//     there is exactly one, bound to loopback on the chosen
//     --mcp-port. This is strictly stronger than asserting nothing
//     listens on the former REST default port: it fails if serve bound
//     ANY second listener, on any port.
//  2. Route absence. We issue the three retired REST requests
//     (POST /v1/query, POST /v1/annotate, GET /v1/status) at the sole
//     listener's base URL and assert none is answered as a REST
//     endpoint: no 2xx carrying a REST response envelope. The MCP SDK
//     handler is mounted at root and answers unknown paths/methods with
//     a 4xx/5xx (no REST body), which passes.
//
// Sweep exemption: the "/v1/query", "/v1/annotate", "/v1/status"
// literals below are the DESIGNATED SR-8.1 sweep exemption recorded in
// epic t1.kjb.96's body — this test IS the guard proving those routes
// are dead, so they must not be "fixed" by the stale-reference sweep.
//
// The listener enumeration is Linux-specific (/proc/<pid>/fd and
// /proc/net/tcp*). The suite is already unix-only (syscall.SIGTERM),
// so the helper stays local to this file rather than growing a
// cross-platform testkit dependency.
func TestServeLifecycle_NoRESTSurface(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)

	cmd, buf, mcpPort, mcpURL := startReadyServe(t, context.Background(), stateDir)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	// Half 1: exactly one listening socket, on loopback:mcpPort.
	listeners, err := listeningSockets(cmd.Process.Pid)
	if err != nil {
		t.Fatalf("enumerate listening sockets for pid %d: %v\n--- subprocess output ---\n%s",
			cmd.Process.Pid, err, buf.String())
	}
	if len(listeners) != 1 {
		t.Fatalf("serve owns %d listening TCP sockets, want exactly 1 (the MCP listener); sockets=%v\n--- subprocess output ---\n%s",
			len(listeners), listeners, buf.String())
	}
	sole := listeners[0]
	if !sole.loopback {
		t.Errorf("sole listening socket %v is not bound to loopback; MCP must be loopback-only", sole)
	}
	if sole.port != mcpPort {
		t.Errorf("sole listening socket is on port %d, want the MCP port %d", sole.port, mcpPort)
	}

	// Half 2: none of the retired REST routes is served. Each request
	// goes to the sole listener's base URL; a REST endpoint would answer
	// 2xx with a REST envelope, an MCP-at-root handler answers 4xx/5xx
	// with no REST body. Either a transport error or a non-REST response
	// passes.
	client := &http.Client{Timeout: 2 * time.Second}
	restProbes := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/query"},
		{http.MethodPost, "/v1/annotate"},
		{http.MethodGet, "/v1/status"},
	}
	for _, p := range restProbes {
		if served, detail := restRouteServed(client, mcpURL, p.method, p.path); served {
			t.Errorf("retired REST route %s %s appears to be served: %s", p.method, p.path, detail)
		}
	}
}

// listenSocket is a decoded LISTEN-state TCP socket owned by the serve
// subprocess: its bound port and whether the bound address is loopback.
type listenSocket struct {
	port     int
	loopback bool
}

func (s listenSocket) String() string {
	return fmt.Sprintf("{port:%d loopback:%t}", s.port, s.loopback)
}

// listeningSockets enumerates the LISTEN-state TCP sockets owned by
// pid by joining the socket inodes referenced from /proc/<pid>/fd
// against the LISTEN rows of /proc/net/tcp and /proc/net/tcp6. Only
// state 0A (LISTEN) rows are considered BEFORE the inode join — an
// established or TIME_WAIT socket left by the readiness probe carries a
// live inode under the pid's fds too, and counting it would fabricate a
// second "listener". Returns one entry per distinct listening socket
// the process owns.
func listeningSockets(pid int) ([]listenSocket, error) {
	inodes, err := socketInodes(pid)
	if err != nil {
		return nil, err
	}
	byInode := map[uint64]listenSocket{}
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		rows, err := parseListenRows(path)
		if err != nil {
			return nil, err
		}
		for ino, sock := range rows {
			if _, owned := inodes[ino]; owned {
				byInode[ino] = sock
			}
		}
	}
	out := make([]listenSocket, 0, len(byInode))
	for _, s := range byInode {
		out = append(out, s)
	}
	return out, nil
}

// socketInodes returns the set of socket inodes referenced by the
// process's open file descriptors. Each /proc/<pid>/fd entry that is a
// socket resolves to a "socket:[<inode>]" symlink target; non-socket
// fds are skipped.
func socketInodes(pid int) (map[uint64]struct{}, error) {
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", fdDir, err)
	}
	inodes := map[uint64]struct{}{}
	for _, e := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, e.Name()))
		if err != nil {
			// Fd churned closed between ReadDir and Readlink; skip it.
			continue
		}
		const prefix = "socket:["
		if !strings.HasPrefix(target, prefix) || !strings.HasSuffix(target, "]") {
			continue
		}
		inoStr := target[len(prefix) : len(target)-1]
		ino, err := strconv.ParseUint(inoStr, 10, 64)
		if err != nil {
			continue
		}
		inodes[ino] = struct{}{}
	}
	return inodes, nil
}

// parseListenRows reads a /proc/net/tcp{,6} table and returns the
// LISTEN-state (st == 0A) rows keyed by socket inode. Each value
// records the decoded local port and whether the local address is
// loopback (127.0.0.0/8 for v4, ::1 for v6). Non-LISTEN rows are
// filtered out here so callers never join against them.
func parseListenRows(path string) (map[uint64]listenSocket, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	out := map[uint64]listenSocket{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	first := true
	for sc.Scan() {
		if first { // header row
			first = false
			continue
		}
		fields := strings.Fields(sc.Text())
		// sl local_address rem_address st ... inode ...
		if len(fields) < 10 {
			continue
		}
		if fields[3] != "0A" { // 0A == TCP_LISTEN
			continue
		}
		addr, port, err := parseHexAddrPort(fields[1])
		if err != nil {
			continue
		}
		ino, err := strconv.ParseUint(fields[9], 10, 64)
		if err != nil {
			continue
		}
		out[ino] = listenSocket{port: port, loopback: addrIsLoopback(addr)}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan %s: %w", path, err)
	}
	return out, nil
}

// parseHexAddrPort splits a /proc/net/tcp local_address token
// ("HEXADDR:HEXPORT") into the raw address bytes and the decoded port.
// The address half is 8 hex chars for IPv4 and 32 for IPv6; the byte
// order is the kernel's native little-endian per 32-bit word, but
// loopback detection below does not depend on re-ordering, only on the
// exact well-known encodings.
func parseHexAddrPort(tok string) (addrHex string, port int, err error) {
	i := strings.IndexByte(tok, ':')
	if i < 0 {
		return "", 0, fmt.Errorf("no port separator in %q", tok)
	}
	addrHex = tok[:i]
	p, err := strconv.ParseUint(tok[i+1:], 16, 32)
	if err != nil {
		return "", 0, fmt.Errorf("parse port in %q: %w", tok, err)
	}
	return addrHex, int(p), nil
}

// addrIsLoopback reports whether a /proc/net/tcp local address (the hex
// string half of local_address) is a loopback bind. IPv4 loopback
// 127.0.0.1 is stored little-endian as "0100007F"; the whole 127.0.0.0/8
// range shares the "7F" high byte in the last two hex chars. IPv6
// loopback ::1 is "00000000000000000000000000000001".
func addrIsLoopback(addrHex string) bool {
	switch len(addrHex) {
	case 8: // IPv4: last octet (high byte, little-endian) is 127 == 0x7F
		return strings.EqualFold(addrHex[6:8], "7F")
	case 32: // IPv6
		return strings.EqualFold(addrHex, "00000000000000000000000000000001")
	default:
		return false
	}
}

// restRouteServed reports whether a request to method+path at baseURL
// is answered as a live REST endpoint. A retired route is NOT served
// when the request either errors at the transport level or comes back
// as a non-2xx (or a 2xx that is not a JSON object). It IS served (test
// failure) when the response is a 2xx AND its body is a JSON object —
// either matching the retired REST envelope keys or simply being a JSON
// object at all. The MCP SDK handler mounted at root answers unknown
// /v1/ paths with a 4xx/5xx and no JSON-object body, so a 2xx JSON
// object is itself the resurrection signal regardless of key names.
// Returns a human-readable detail for the failure message when served.
func restRouteServed(client *http.Client, baseURL, method, path string) (served bool, detail string) {
	req, err := http.NewRequest(method, baseURL+path, strings.NewReader("{}"))
	if err != nil {
		return false, ""
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		// Transport error — nothing answered as REST.
		return false, ""
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Any 4xx/5xx (e.g. MCP handler rejecting the unknown route) is
		// the expected "route is dead" outcome.
		return false, ""
	}
	// A 2xx is already a resurrection signal on a retired path: the
	// MCP-at-root handler answers unknown /v1/ requests with a 4xx/5xx,
	// so reaching 2xx means SOMETHING accepted the route. A JSON-object
	// body (whether or not its keys match the old REST envelope) confirms
	// an application-layer handler rather than a transport artifact, so
	// treat any 2xx JSON object as served; the envelope-key match is a
	// second, redundant signal retained for the failure detail.
	if isJSONObject(body) || looksLikeRESTEnvelope(body) {
		return true, fmt.Sprintf("status=%d body=%q", resp.StatusCode, truncate(body, 200))
	}
	return false, ""
}

// isJSONObject reports whether body parses as a JSON object ({...}). A
// 2xx object body on a retired /v1/ path is a resurrection signal on its
// own: the MCP handler at root rejects unknown routes with 4xx/5xx, so
// any 2xx object means an application handler answered.
func isJSONObject(body []byte) bool {
	var m map[string]json.RawMessage
	return json.Unmarshal(body, &m) == nil
}

// looksLikeRESTEnvelope reports whether a response body carries the
// retired REST response shape. The removed REST surface wrapped results
// and errors in JSON bodies with these top-level keys; an MCP JSON-RPC
// or transport-layer body does not. The set spans all three retired
// routes: /v1/query and /v1/annotate returned "results"/"annotated"/
// "page"/"total", and the retired GET /v1/status returned an
// availability.Status object keyed "query"/"ingest" (see the JSON tags
// in internal/availability/types.go), so those are included here — the
// original list omitted them, which left the /v1/status half of the
// route-absence proof unable to recognize a resurrected status handler.
// Matching any key is enough to flag a route as still REST-served — the
// assertion wants to catch a resurrected REST handler, not to validate
// a specific schema. Note restRouteServed already treats any 2xx JSON
// object as served via isJSONObject; this key match is the redundant
// second signal and drives the failure detail.
func looksLikeRESTEnvelope(body []byte) bool {
	s := string(body)
	if !strings.HasPrefix(strings.TrimSpace(s), "{") {
		return false
	}
	for _, key := range []string{`"results"`, `"annotated"`, `"status"`, `"page"`, `"total"`, `"query"`, `"ingest"`, `"state"`} {
		if strings.Contains(s, key) {
			return true
		}
	}
	return false
}

// truncate bounds a byte slice for inclusion in a failure message.
func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// waitWithTimeout waits for cmd to exit (waitOrKill) and t.Fatals if it
// had to be killed after timeout. Returns the Wait error verbatim (nil
// for a clean exit-zero, *exec.ExitError otherwise) so the caller can
// decode exit codes.
func waitWithTimeout(t *testing.T, cmd *exec.Cmd, timeout time.Duration) error {
	t.Helper()
	killed, err := waitOrKill(cmd, timeout)
	if killed {
		t.Fatalf("subprocess did not exit within %s", timeout)
	}
	return err
}
