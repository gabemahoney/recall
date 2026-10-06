package acceptance

// mcp_stdio_failure_test.go — the `recall mcp-stdio` bridge's FAILURE and
// EXIT posture (E2 Task 7 subtask t3.8ym.ak.7e.zt; SR-2.3 / SR-2.4).
// Scope: the two observable-outcome failure contracts the bridge must
// honour, exercised against the real recall binary as a subprocess:
//
//   - Unreachable target: with nothing listening on the target port, the
//     bridge exits non-zero with a clear, actionable stderr error and
//     emits NOTHING MCP-shaped on stdout (no initialize, no empty/partial
//     session). The dial is bounded (DefaultUpstreamConnectTimeout is
//     10s), so a hang is a regression — a generous named deadline caps it.
//   - Mid-session upstream loss: with a live resident `recall serve` and a
//     stdio client attached through the bridge (one successful tool call
//     proves the session live), killing the resident tears the upstream
//     session out from under the bridge. Once the SDK's default retry
//     budget is spent the bridge closes its stdio session (the attached
//     client surfaces session-closed / connection-error, never a hang or a
//     malformed partial result) and the bridge process exits non-zero,
//     attributable to the upstream drop rather than test teardown.
//
// Deliberately NOT asserted here (outcomes only, per the ticket): retry
// counts, backoff timing, or any SDK session internals. Cross-transport
// PARITY (that decoded tool results match across HTTP and stdio) lives in
// mcp_stdio_test.go, which also owns the shared spawn seam this file
// reuses (spawnBridge / bridgeSession, the bridge* flag/tool constants,
// and callTool).
//
// # Exit-status attribution (the care point, PM-approved)
//
// go-sdk's mcp.CommandTransport.Connect calls Cmd.Start(), and a client
// Session.Close() drives Cmd.Wait() via the transport's stdin-close
// teardown (pipeRWC.Close). To attribute the bridge's non-zero exit to the
// upstream drop — not to our own teardown — each test OWNS its Cmd.Wait():
//
//   - Unreachable test: no SDK at all. A plain exec.Cmd of the real binary
//     with byte buffers on stdout/stderr, run to completion under our own
//     bounded Wait. The exit status is unambiguously the bridge's.
//   - Mid-session test: the SDK owns the Cmd. go-sdk's CommandTransport
//     drives the ONE Cmd.Wait() through its stdin-close teardown
//     (pipeRWC.Close), and — importantly — its background readIncoming
//     goroutine ALSO triggers that same teardown asynchronously the moment
//     the bridge's stdout closes. So a second, hand-rolled Cmd.Wait() in
//     the test races the SDK's (confirmed by -race). We therefore do NOT
//     call Cmd.Wait() ourselves. Instead we drive exit attribution through
//     the transport: the exit error from the bridge's Cmd.Wait() is cached
//     inside the SDK connection (inFlightState.closeErr) and surfaced as
//     the error returned by session.Close(). That returned error IS the
//     *exec.ExitError, so the bridge's non-zero exit is attributable to the
//     upstream drop without a second Wait. The Once in the transport means
//     spawnBridge's t.Cleanup Session.Close() is a harmless idempotent
//     re-call.

import (
	"bytes"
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

// unreachableExitDeadline caps the unreachable-target scenario end to end.
// The bridge's upstream connect is bounded by DefaultUpstreamConnectTimeout
// (10s); against a port with nothing listening the dial refuses in
// milliseconds, so this budget is a hang-detector, not a value we wait out.
// Generous relative to the 10s connect bound so a cold binary build plus
// -race scheduling never wedges the assertion, hard-capped so a regressed
// hang fails loud instead of stalling the suite.
const unreachableExitDeadline = 30 * time.Second

// midSessionExitDeadline caps how long we wait for the bridge to exit
// AFTER the resident is killed. The SDK's default reconnect budget (a
// small number of attempts with seconds-scale backoff) must be spent
// before the bridge tears down its stdio session and exits, so this is
// generous — but hard-capped so a bridge that never notices the upstream
// drop (and hangs its stdio serving forever) fails the test rather than
// hanging the suite. Outcome only: we never assert the retry count.
const midSessionExitDeadline = 60 * time.Second

// midSessionCallTimeout bounds one post-kill client CallTool. After the
// resident dies the call must surface a transport/session error (or the
// bridge's stdio session must already be closed) within this window — a
// call that neither returns a result nor an error inside it is the "hang"
// regression the test guards against. Comfortably longer than a healthy
// loopback round-trip.
const midSessionCallTimeout = 20 * time.Second

// TestMCPStdioFailure_UnreachableTarget pins SR-2.3 against the REAL
// binary end to end (the in-process cmd/recall test covers the same
// contract through Execute; this proves it survives a real spawn). With
// nothing listening on a freshly-picked free port, `recall mcp-stdio
// --mcp-port <port>` must:
//
//   - exit non-zero within unreachableExitDeadline (no hang),
//   - write an actionable error to stderr that names the unreachable
//     endpoint AND points at the fix (`recall serve` + --mcp-port),
//   - leave stdout completely empty (stdout is the MCP transport; a
//     partial/empty MCP session must never leak on the failure path).
//
// We own the exec.Cmd and its Wait directly (no SDK), so the non-zero exit
// is unambiguously the bridge's own — see the file docstring's attribution
// note.
//
// Serial: a parallel test could bind the picked port before the bridge dials
// it.
func TestMCPStdioFailure_UnreachableTarget(t *testing.T) {
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}

	// A free port with nothing bound: PickFreePort closes its probe
	// listener before returning, so the dial refuses fast.
	port, err := testkit.PickFreePort()
	if err != nil {
		t.Fatalf("testkit.PickFreePort: %v", err)
	}

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(bin,
		bridgeSubcommand,
		bridgeMCPPortFlag, strconv.Itoa(port),
	)
	// No --state-dir here, so the environment is the child's only state-dir
	// source; keep it off the developer's real default (hermeticCLIEnv).
	cmd.Env = hermeticCLIEnv(t)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall %s: %v", bridgeSubcommand, err)
	}

	waitErr := ownedWait(t, cmd, unreachableExitDeadline)

	// Non-zero exit: the bridge failed the dial and propagated it.
	if code := bridgeExitCode(waitErr); code == 0 {
		t.Fatalf("unreachable target: exit code = 0, want non-zero\n--- stderr ---\n%s", stderr.String())
	}

	// stdout is reserved for the MCP transport; the fail-fast path must
	// leave it empty (no initialize, no partial/empty session).
	if out := stdout.String(); out != "" {
		t.Errorf("unreachable target: stdout must be empty (it is the MCP transport), got %q", out)
	}

	// Actionable stderr substance (assert substance, not full prose): it
	// names the unreachable endpoint (host:port) and points at the fix.
	errText := stderr.String()
	target := mcp.LoopbackHost + ":" + strconv.Itoa(port)
	if !strings.Contains(errText, target) {
		t.Errorf("stderr should name the unreachable endpoint %q; got:\n%s", target, errText)
	}
	if !strings.Contains(errText, "cannot reach the recall MCP surface") {
		t.Errorf("stderr should explain the surface is unreachable; got:\n%s", errText)
	}
	if !strings.Contains(errText, "recall serve") || !strings.Contains(errText, bridgeMCPPortFlag) {
		t.Errorf("stderr should suggest starting `recall serve` with a matching %s; got:\n%s", bridgeMCPPortFlag, errText)
	}
}

// TestMCPStdioFailure_MidSessionUpstreamLoss pins SR-2.4. A live resident
// `recall serve` is started via the StartServe harness; a stdio client is
// attached through the bridge (spawnBridge, using the resident's RESOLVED
// MCPPort). One successful tool call proves the session live. We then kill
// the resident serve subprocess — the harness seam — and assert the two
// observable outcomes:
//
//   - the attached client's next interaction surfaces a session-closed /
//     connection error (or the session's Wait returns), never a hang and
//     never a malformed partial result; AND
//   - the bridge process exits non-zero within midSessionExitDeadline,
//     attributable to the upstream drop (we captured its exit via our own
//     Wait before any teardown could touch it).
//
// Outcomes only: no retry-count or backoff assertions.
func TestMCPStdioFailure_MidSessionUpstreamLoss(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	if harness.MCPPort <= 0 {
		t.Fatalf("harness MCPPort = %d; expected a resolved non-zero port before spawning bridge", harness.MCPPort)
	}

	bridge := spawnBridge(t, harness.StateDir, harness.MCPPort)

	// Prove the session is live: one successful tool call through the
	// bridge to the resident. recall_status needs no arguments and
	// succeeds against a healthy resident.
	live := callTool(t, bridge.Session, toolStatus, map[string]any{})
	if live == nil {
		t.Fatalf("pre-kill %s returned nil result; expected a live session", toolStatus)
	}
	if live.IsError {
		t.Fatalf("pre-kill %s reported IsError=true; expected a healthy resident: %s", toolStatus, textOf(live))
	}

	// A background reader for the session's Wait: it returns when the
	// bridge closes its stdio session (its upstream retry budget spent) —
	// our single, non-teardown-triggering signal that the loss propagated
	// to the client AND that the transport has reaped the bridge process.
	// Crucially we do NOT call session.Close() and do NOT call Cmd.Wait()
	// ourselves: session.Close() would close stdin and drive the bridge
	// down the CLEAN stdio-client-disconnect path (exit 0), masking the
	// upstream-loss exit; a hand-rolled Cmd.Wait() races the transport's
	// own Wait (confirmed by -race). session.Wait() only observes the
	// natural close and, when it returns, the transport's readIncoming
	// teardown has already run the one Cmd.Wait() — so ProcessState holds
	// the bridge's OWN exit code.
	sessionWait := make(chan error, 1)
	go func() { sessionWait <- bridge.Session.Wait() }()

	// Kill the resident out from under the bridge (harness seam).
	if err := harness.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill resident serve: %v", err)
	}

	// Observable outcome #1: the attached client surfaces the loss — a
	// subsequent CallTool returns a session/connection error (or a tool
	// error), never a hang and never a malformed partial success result.
	assertClientObservesLoss(t, bridge.Session)

	// Observable outcome #2: the bridge closes its stdio session and the
	// process exits non-zero within the bounded deadline, attributable to
	// the upstream drop. session.Wait() returning is the close signal;
	// ProcessState then carries the bridge's own exit status.
	select {
	case <-sessionWait:
		state := bridge.Cmd.ProcessState
		if state == nil {
			t.Fatalf("mid-session loss: session closed but bridge ProcessState nil; cannot attribute exit")
		}
		if state.ExitCode() == 0 {
			t.Fatalf("mid-session loss: bridge exit code = 0, want non-zero (upstream drop)\n--- resident output ---\n%s", harness.Output.String())
		}
	case <-time.After(midSessionExitDeadline):
		_ = bridge.Cmd.Process.Kill()
		<-sessionWait
		t.Fatalf("mid-session loss: bridge did not close its stdio session / exit within %s after the resident was killed; upstream-loss teardown regressed into a hang", midSessionExitDeadline)
	}
}

// assertClientObservesLoss drives the attached stdio client after the
// resident has been killed and fails the test unless the loss is surfaced
// to the client without a hang and without a malformed partial result. A
// fresh CallTool must resolve to one of:
//
//   - a transport/session error (the stdio session closed under it), or
//   - a tool-error result (the bridge surfaced the loss as IsError),
//
// both of which mean "surfaced". A CallTool that returns a SUCCESS result
// after the resident is gone is a malformed partial result and fails; a
// call that neither returns nor errors within the bound is the hang the
// test guards against.
//
// This intentionally does NOT call session.Close() (which would drive the
// bridge down its clean stdio-disconnect path and mask the upstream-loss
// exit — see the caller) and does NOT call Cmd.Wait() (which races the
// transport's own Wait).
func assertClientObservesLoss(t *testing.T, session *sdk.ClientSession) {
	t.Helper()

	callCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), midSessionCallTimeout)
		defer cancel()
		res, err := session.CallTool(ctx, &sdk.CallToolParams{
			Name:      toolStatus,
			Arguments: map[string]any{},
		})
		if err != nil {
			callCh <- err // transport/session error: surfaced.
			return
		}
		if res == nil {
			callCh <- errors.New("CallTool returned nil result and nil error")
			return
		}
		if res.IsError {
			callCh <- nil // tool-error result: surfaced.
			return
		}
		callCh <- errUnexpectedSuccess
	}()

	select {
	case err := <-callCh:
		if errors.Is(err, errUnexpectedSuccess) {
			t.Fatalf("post-kill %s returned a SUCCESS result; expected a session-closed/connection error, not a malformed partial result", toolStatus)
		}
		// A tool-error result (nil here) or a transport error both mean the
		// loss was surfaced without a hang.
		return
	case <-time.After(midSessionCallTimeout + 5*time.Second):
		t.Fatalf("post-kill client interaction neither returned nor errored within bound; upstream loss was not surfaced (hang)")
	}
}

// errUnexpectedSuccess marks a post-kill CallTool that returned a
// non-error result — a malformed partial result the test must reject.
var errUnexpectedSuccess = errors.New("post-kill CallTool returned a success result")

// ownedWait runs cmd.Wait() in a goroutine and returns its error, or
// fatals if it does not return within timeout (killing the process so the
// goroutine unblocks). Used by the unreachable test, which owns its Cmd
// with no SDK in the picture.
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
		t.Fatalf("recall %s did not exit within %s; fail-fast dial regressed into a hang", bridgeSubcommand, timeout)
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
