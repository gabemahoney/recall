package acceptance

// mcp_stdio_failure_test.go — the `recall mcp-stdio` bridge's
// AVAILABILITY and EXIT posture against the real binary (E2 Task 7
// subtask t3.8ym.ak.7e.zt; bug b.5ja). Scope: a bridge outlives every
// outage of the resident `recall serve` on its port, never needs its
// stdio client to reconnect, and exits 0 when that client disconnects:
//
//   - Boot order and restart (the b.5ja regression): a bridge started
//     while nothing serves its port answers initialize and tools/list at
//     once, with the very tool list serve advertises once it is up; a tool
//     call is the "recall serve unavailable, retrying" tool error naming
//     the endpoint, the bridge stays up, and stderr's "cannot reach" line
//     names the endpoint and says how to fix that. serve then starts on
//     that port and the next call on the same stdio session succeeds;
//     serve restarts (SIGTERM, then a new serve on the same port) and the
//     next call succeeds again. Closing stdin exits 0.
//   - Mid-session loss: serve is killed (SIGKILL) under an attached
//     session; the next call is the unavailable tool error and the stdio
//     session stays up; serve starts again on the same port and the next
//     call succeeds on the same session; stderr reports the lost session
//     and then the reattachment. Closing stdin exits 0.
//
// "The next call succeeds" means serve answers it on the same stdio
// session: callTool calls again while the bridge answers unavailable,
// because a call waits only a few seconds for the bridge's dial, which a
// loaded host can outlast. A call that must see the outage is made once
// (assertServeUnavailable).
//
// Deliberately NOT asserted: retry counts, backoff timing, how long a
// call waits, or SDK session internals; cmd/recall/mcpstdio_test.go pins
// the bridge's state machine in process. Cross-transport parity and the
// caller declaration live in mcp_stdio_test.go, which owns the spawn seam
// this file reuses (spawnBridgeCapturingStderr / bridgeSession, the
// bridge* flag constants and callTool), and in
// mcp_stdio_transparency_test.go.
//
// # Exit status and staying up
//
// go-sdk's mcp.CommandTransport owns the bridge's Cmd: Connect starts it,
// and closing the session closes its stdin and waits for its exit
// (Cmd.Wait), sending SIGTERM only after bridgeTerminateDuration. So a
// test reads the exit status from Cmd.ProcessState once the session's
// Close has returned (closeBridgeExpectExit0), never by calling Cmd.Wait
// itself, which would race the transport's own Wait. Until the test
// closes the session, a background session.Wait() that returns
// (watchBridgeExit) means the bridge closed its stdio side by itself —
// the exit b.5ja was about — and assertBridgeUp fails on it.

import (
	"context"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// Fragments of what the bridge says while serve is unreachable: the tool
// error a call gets (it begins with bridgeUnavailableText and names the
// endpoint) and the stderr line of a failed dial.
const (
	bridgeUnavailableText = "recall serve unavailable, retrying"
	bridgeCannotReachText = "cannot reach the recall MCP surface"
)

// Fragments of the bridge's stderr lines for a session attached (the
// first, or one after a lost one: "reattached" holds it too), an attached
// session lost, and a fresh one attached after it.
const (
	bridgeAttachedText    = "attached to recall serve"
	bridgeLostSessionText = "lost the recall serve session"
	bridgeReattachedText  = "reattached to recall serve"
)

// bridgeOutageDeadline bounds each wait in the bridge tests for an
// observable state — a stderr line, serve's answer to a call made through
// a bridge (callToolRaw), the bridge's exit after its stdin closes — and
// is also the bridge transport's bridgeTerminateDuration. A backstop far
// beyond what the bridge needs.
const bridgeOutageDeadline = time.Minute

// bridgePoll is how often a bridge wait re-reads stderr or calls again.
const bridgePoll = 20 * time.Millisecond

// TestMCPStdioFailure_BootOrderAndRestart is the b.5ja regression test:
// the bots' bridges started at boot before serve was up exited at once,
// and their host never restarted them. Here the bridge starts on a port
// nothing serves yet, and its one stdio session lives through serve's
// start and a restart (see the file comment).
func TestMCPStdioFailure_BootOrderAndRestart(t *testing.T) {
	t.Parallel()
	port, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("testkit.PickServePort: %v", err)
	}
	stateDir := prepareStateDir(t)
	var stderr safeBuffer
	bridge := spawnBridgeCapturingStderr(t, stateDir, port, bridgeDeclaration{}, &stderr)
	exited := watchBridgeExit(bridge)

	// serve down: initialize has been answered (spawn), and so is
	// tools/list.
	downTools := mustMarshal(t, "bridge tools/list (serve down)", listTools(t, "stdio bridge", bridge.Session))
	assertServeUnavailable(t, bridge.Session, port)
	line := stderrLine(waitBridgeStderr(t, &stderr, bridgeCannotReachText), bridgeCannotReachText)
	endpoint := mcp.LoopbackHost + ":" + strconv.Itoa(port)
	if !strings.Contains(line, endpoint) || !strings.Contains(line, "`recall serve`") || !strings.Contains(line, bridgeMCPPortFlag) {
		t.Errorf("stderr's %q line should name %s and suggest starting `recall serve` with the same %s; got:\n%s", bridgeCannotReachText, endpoint, bridgeMCPPortFlag, line)
	}
	assertBridgeUp(t, exited, "while serve was down")

	// serve starts on the bridge's port.
	first, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, MCPPort: port})
	if err != nil {
		t.Fatalf("testkit.StartServe on the bridge's port %d: %v", port, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	httpSession, err := testkit.DialMCPHTTP(ctx, first.MCPURL)
	if err != nil {
		t.Fatalf("testkit.DialMCPHTTP %q: %v", first.MCPURL, err)
	}
	serveTools := mustMarshal(t, "serve tools/list", listTools(t, "HTTP", httpSession))
	_ = httpSession.Close()
	if downTools != serveTools {
		t.Errorf("tools/list the bridge answered with serve down differs from serve's own\n--- bridge (serve down) ---\n%s\n--- serve ---\n%s", downTools, serveTools)
	}
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))
	assertBridgeUp(t, exited, "once serve was up")

	// serve restarts on the same port.
	if err := first.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}
	if _, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, MCPPort: port}); err != nil {
		t.Fatalf("testkit.StartServe again on port %d: %v", port, err)
	}
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))
	assertBridgeUp(t, exited, "after serve restarted")

	closeBridgeExpectExit0(t, bridge, &stderr)
}

// TestMCPStdioFailure_MidSessionUpstreamLoss pins that a bridge outlives
// the loss of its attached session (see the file comment): serve is
// killed with SIGKILL, so nothing closes the session first.
func TestMCPStdioFailure_MidSessionUpstreamLoss(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	port := harness.MCPPort
	if port <= 0 {
		t.Fatalf("harness MCPPort = %d; expected a resolved non-zero port before spawning bridge", port)
	}
	var stderr safeBuffer
	bridge := spawnBridgeCapturingStderr(t, harness.StateDir, port, bridgeDeclaration{}, &stderr)
	exited := watchBridgeExit(bridge)
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))

	// Kill serve under the session, and reap it so its port is free.
	if err := harness.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill resident serve: %v", err)
	}
	_ = harness.Close()
	assertServeUnavailable(t, bridge.Session, port)
	assertBridgeUp(t, exited, "after serve was killed")

	// serve starts again on the same port.
	if _, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, MCPPort: port}); err != nil {
		t.Fatalf("testkit.StartServe again on port %d: %v", port, err)
	}
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))
	assertBridgeUp(t, exited, "after serve started again")

	log := waitBridgeStderr(t, &stderr, bridgeReattachedText)
	lost := strings.Index(log, bridgeLostSessionText)
	if lost < 0 || lost > strings.Index(log, bridgeReattachedText) {
		t.Errorf("stderr should report the lost session (%q) and then the reattachment (%q); got:\n%s", bridgeLostSessionText, bridgeReattachedText, log)
	}
	closeBridgeExpectExit0(t, bridge, &stderr)
}

// assertServeUnavailable makes one recall_status call through the bridge
// (callToolOnce: callTool would call again until serve answered) and
// fails unless it is the bridge's tool error for an unreachable serve:
// IsError, text beginning bridgeUnavailableText and naming
// 127.0.0.1:port.
func assertServeUnavailable(t *testing.T, session *sdk.ClientSession, port int) {
	t.Helper()
	res, err := callToolOnce(session, toolStatus, map[string]any{})
	if err != nil {
		t.Fatalf("%s through the bridge with serve down: %v; want the unavailable tool error", toolStatus, err)
	}
	text := textOf(res)
	endpoint := mcp.LoopbackHost + ":" + strconv.Itoa(port)
	if !res.IsError || !strings.HasPrefix(text, bridgeUnavailableText) || !strings.Contains(text, endpoint) {
		t.Fatalf("result (is_error %v) = %q; want the %q tool error naming %s", res.IsError, text, bridgeUnavailableText, endpoint)
	}
}

// watchBridgeExit returns a channel closed once the bridge's stdio
// session ends (its Wait returns): until the test closes the session,
// that is the bridge closing its stdio side by itself.
func watchBridgeExit(bridge *bridgeSession) <-chan struct{} {
	exited := make(chan struct{})
	go func() {
		_ = bridge.Session.Wait()
		close(exited)
	}()
	return exited
}

// assertBridgeUp fails if the bridge has closed its stdio session by
// itself.
func assertBridgeUp(t *testing.T, exited <-chan struct{}, when string) {
	t.Helper()
	select {
	case <-exited:
		t.Fatalf("the bridge closed its stdio session %s; it must stay up until its client disconnects", when)
	default:
	}
}

// waitBridgeStderr waits until the bridge's stderr holds want, and
// returns it. Stderr is written by the bridge's dial loop, which can
// report a state just after a call has seen it, so it is waited for.
func waitBridgeStderr(t *testing.T, stderr *safeBuffer, want string) string {
	t.Helper()
	deadline := time.Now().Add(bridgeOutageDeadline)
	for {
		log := stderr.String()
		if strings.Contains(log, want) {
			return log
		}
		if time.Now().After(deadline) {
			t.Fatalf("bridge stderr did not hold %q within %s; got:\n%s", want, bridgeOutageDeadline, log)
		}
		time.Sleep(bridgePoll)
	}
}

// stderrLine returns the first line of log that holds fragment, or "".
func stderrLine(log, fragment string) string {
	for line := range strings.Lines(log) {
		if strings.Contains(line, fragment) {
			return line
		}
	}
	return ""
}

// closeBridgeExpectExit0 closes the stdio session — the bridge's stdin —
// and fails unless the bridge then exits 0 (see the file comment).
// stderr is shown on failure; pass nil when it may hold a secret.
func closeBridgeExpectExit0(t *testing.T, bridge *bridgeSession, stderr *safeBuffer) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		_ = bridge.Session.Close() // the exit status is read below
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * bridgeOutageDeadline):
		t.Fatalf("closing the stdio session did not return within %s", 2*bridgeOutageDeadline)
	}
	state := bridge.Cmd.ProcessState
	if state == nil {
		t.Fatalf("the bridge's process state is unknown after its session closed")
	}
	if code := state.ExitCode(); code != 0 {
		log := "(not shown)"
		if stderr != nil {
			log = stderr.String()
		}
		t.Fatalf("bridge exit code %d (%s) after its stdin closed; want 0\n--- bridge stderr ---\n%s", code, state, log)
	}
}

// ownedWait runs cmd.Wait() in a goroutine and returns its error, or
// fatals if it does not return within timeout (killing the process so the
// goroutine unblocks). For a test that owns its Cmd, with no SDK
// transport in the picture.
func ownedWait(t *testing.T, cmd *exec.Cmd, timeout time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("recall %s did not exit within %s", bridgeSubcommand, timeout)
		return nil // unreachable
	}
}

// bridgeExitCode extracts a portable exit code from a Cmd.Wait error. A
// nil error is exit 0; an *exec.ExitError carries the process's code; any
// other non-nil error (including signal termination we didn't decode)
// yields -1, which the callers treat as non-zero.
func bridgeExitCode(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}
