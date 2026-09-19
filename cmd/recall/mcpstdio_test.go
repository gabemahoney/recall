package main

// Command-level tests for the `recall mcp-stdio` bridge (E1 Task gy,
// subtask t3.8ym.ak.gy.39). Scope: the bridge's flag surface and its
// fail-fast dial posture, exercised in-process through Execute — the
// same seam main_test.go / status_test.go drive.
//
// What this file deliberately does NOT cover: parity (that the
// bridged tool set/results match the resident surface byte-for-byte)
// and live-attach behavior against a real `recall serve`. Those need
// a running resident process and live upstream MCP session; they are
// the acceptance suite's job (Epic 2 Task 2 parity/live-attach
// suites) and are intentionally absent here so test review does not
// read the missing live coverage as a gap. Everything below stays
// dependency-free, network-free, and bounded in time: the only socket
// touched is a loopback port we have proven is closed, so the dial
// fails fast rather than waiting out a timeout.

import (
	"bytes"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/rest"
)

// pickClosedLoopbackPort binds a loopback TCP port, records it, then
// closes the listener — returning a port number that is (as of the
// close) free on 127.0.0.1. Dialing it therefore fails fast with a
// connection-refused rather than hanging, which is what lets the
// unreachable-target test assert the fail-fast path without waiting
// out any connect timeout.
func pickClosedLoopbackPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(rest.LoopbackHost, "0"))
	if err != nil {
		t.Fatalf("pick loopback port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return port
}

// TestMCPStdio_SubcommandRegistered proves the bridge is wired into
// the root command: its own --help resolves (exit 0) and the usage
// text is the bridge's, mentioning the --mcp-port flag. A registration
// regression (dropped AddCommand) surfaces here as a non-zero exit /
// unknown-command error before any dial logic is reached.
func TestMCPStdio_SubcommandRegistered(t *testing.T) {
	isolate(t)

	code, stdout, stderr := run(t, "mcp-stdio", "--help")
	if code != 0 {
		t.Fatalf("mcp-stdio --help exit: got %d, want 0. stderr=%q", code, stderr)
	}
	combined := stdout + stderr
	if !strings.Contains(combined, "mcp-stdio") {
		t.Fatalf("mcp-stdio --help should name the subcommand, got %q", combined)
	}
	if !strings.Contains(combined, "--mcp-port") {
		t.Fatalf("mcp-stdio --help should document --mcp-port, got %q", combined)
	}
}

// TestMCPStdio_MCPPortRejectsGarbage proves --mcp-port goes through the
// normal pflag integer path: a non-integer value is rejected at parse
// time with a non-zero exit, before any dial is attempted. We assert
// on behavior (exit code + an error naming the flag) rather than the
// exact pflag wording so a pflag upgrade does not spuriously break it.
func TestMCPStdio_MCPPortRejectsGarbage(t *testing.T) {
	isolate(t)

	code, stdout, stderr := run(t, "mcp-stdio", "--mcp-port", "not-a-number")
	if code == 0 {
		t.Fatalf("garbage --mcp-port should exit non-zero, got 0. stdout=%q stderr=%q", stdout, stderr)
	}
	if !strings.Contains(stderr, "mcp-port") {
		t.Fatalf("parse error should name the mcp-port flag, got stderr=%q", stderr)
	}
}

// TestMCPStdio_DefaultPortInEndpoint proves the flag defaults to
// DefaultMCPPort (7318) and that the default flows into the composed
// dial target: with no --mcp-port given, the unreachable-surface error
// names the loopback host and the default port. This pins the 7318
// default through observable behavior rather than reading the flag's
// internal value.
//
// The dial is made fast-failing by pointing the resident process's
// expected port at nothing: the default 7318 has no `recall serve`
// bound in a unit run, so Connect fails and we assert on the error
// text. Bounded via the shared deadline helper so a hang fails loud.
func TestMCPStdio_DefaultPortInEndpoint(t *testing.T) {
	isolate(t)

	// Environmental guard: this test assumes NOTHING is listening on the
	// default MCP port, so the bridge's dial refuses and we can assert on
	// the unreachable-surface error text. If a developer happens to have a
	// `recall serve` (or anything) bound to LoopbackHost:DefaultMCPPort,
	// the dial would SUCCEED and the assertions below would read as a fake
	// regression. A fast pre-dial detects that and skips with an
	// explanatory message rather than emitting a misleading failure.
	target := net.JoinHostPort(rest.LoopbackHost, strconv.Itoa(DefaultMCPPort))
	if c, err := net.DialTimeout("tcp", target, 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Skipf("environmental: something is listening on %s (e.g. a local `recall serve`); "+
			"this test needs the default MCP port free to observe the fail-fast dial", target)
	}

	want := fmt.Sprintf("%s:%d", rest.LoopbackHost, DefaultMCPPort)
	code, stdout, stderr := runBounded(t, "mcp-stdio")

	if code == 0 {
		t.Fatalf("mcp-stdio against no resident surface should exit non-zero, got 0. stderr=%q", stderr)
	}
	if stdout != "" {
		t.Fatalf("fail-fast dial must leave stdout empty (stdout is the MCP transport), got %q", stdout)
	}
	if !strings.Contains(stderr, want) {
		t.Fatalf("error should name the default dial target %q, got stderr=%q", want, stderr)
	}
}

// TestMCPStdio_UnreachableTarget is the core fail-fast contract
// (SR-2.3). Against a port we have proven closed on 127.0.0.1, the
// bridge must: exit non-zero, write an actionable error to stderr that
// names the exact dial target AND suggests the fix, and emit NOTHING on
// stdout (stdout is reserved for the stdio MCP transport, so a partial
// MCP session must never leak on the failure path). The composed dial
// target is loopback-host + resolved --mcp-port value, observable here
// purely through the error text — no internal inspection.
//
// Bounded: because the port is closed the dial refuses immediately, so
// runBounded's deadline is a hang-detector, not a value we wait out.
func TestMCPStdio_UnreachableTarget(t *testing.T) {
	isolate(t)

	port := pickClosedLoopbackPort(t)
	want := fmt.Sprintf("%s:%d", rest.LoopbackHost, port)

	code, stdout, stderr := runBounded(t, "mcp-stdio", "--mcp-port", fmt.Sprintf("%d", port))

	if code == 0 {
		t.Fatalf("unreachable target should exit non-zero, got 0. stderr=%q", stderr)
	}
	if stdout != "" {
		t.Fatalf("unreachable target must leave stdout empty, got %q", stdout)
	}
	// Names the exact dial target (loopback host + resolved flag value).
	if !strings.Contains(stderr, want) {
		t.Fatalf("error should name the dial target %q, got stderr=%q", want, stderr)
	}
	// Actionable: points the operator at the fix.
	if !strings.Contains(stderr, "recall serve") || !strings.Contains(stderr, "--mcp-port") {
		t.Fatalf("error should suggest starting `recall serve` with a matching --mcp-port, got stderr=%q", stderr)
	}
}

// runBounded drives Execute in a goroutine and fails the test if it
// does not return within a generous deadline. The bridge's dial paths
// here all target proven-closed loopback ports, so a real run returns
// in milliseconds; the deadline exists only so a regression that hangs
// stdio serving (e.g. touching stdout before the upstream Connect
// resolves) fails loudly instead of stalling the suite.
func runBounded(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	type result struct {
		code           int
		stdout, stderr string
	}
	done := make(chan result, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		code := Execute(args, &stdout, &stderr)
		done <- result{code, stdout.String(), stderr.String()}
	}()
	select {
	case r := <-done:
		return r.code, r.stdout, r.stderr
	case <-time.After(30 * time.Second):
		t.Fatalf("mcp-stdio %v did not return within bound; fail-fast dial regressed into a hang", args)
		return 0, "", "" // unreachable
	}
}
