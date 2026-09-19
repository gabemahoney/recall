package acceptance

// Loopback-only enforcement tests for the MCP Streamable HTTP binding
// surface (SR-1.2 / SR-8.3, E10 Task 3 subtask bp). Mirrors the
// discipline in rest_loopback_test.go for the MCP HTTP listener wired
// inside the resident `recall serve` process: the transport binds a
// single TCP listener at a hard-coded 127.0.0.1:<--mcp-port> and no
// configuration path can move it off loopback. This file lands BOTH a
// behavioral and a structural half, reusing the package-scope helpers
// (nonLoopbackUnicastIPs, assertProcNetTCPLoopbackOnly,
// readGoNonTestSources, pickFreePort, startServe, waitForReadiness)
// so the two loopback suites stay in lockstep.
//
// # Behavioral (TestMCPLoopback_Behavioral)
//
// With serve running on a picked free MCP port P:
//
//  1. Loopback probe: an MCP-level HTTP request at
//     http://127.0.0.1:P (mcpHandlerAnswers) must succeed — we prove
//     the surface is actually SPEAKING MCP on loopback, not merely
//     that a socket accepts a bare TCP dial. waitForReadiness already
//     gates on this, and we re-assert it as the positive baseline
//     before probing the negative half.
//  2. Enumerate the host's non-loopback, non-link-local unicast IPs.
//     For each, dial <ip>:P with a short deadline → must fail (a
//     "connection refused" RST is the intended outcome; a timeout on
//     an exotic net stack also satisfies the pin — what we never allow
//     is success against the MCP listener off loopback).
//  3. Positive self-bind probe: for each non-loopback IP, attempt
//     net.Listen("tcp", "<ip>:P") ourselves → must succeed. This
//     proves serve is NOT holding the MCP port on that interface.
//
// If the host exposes NO usable non-loopback IP (bare container /
// network namespace), we fall back to the strongest local probe:
// assertProcNetTCPLoopbackOnly reads /proc/net/tcp{,6} and asserts the
// MCP port is bound only against a loopback local-address. We do NOT
// silently skip — the ticket forbids it.
//
// # Structural (TestMCPLoopback_Structural)
//
// The guarantee is that no configurable bind path exists for MCP:
//
//   - Compile-time proof of mcp.New's signature. It takes exactly
//     (int, mcp.Deps) and returns *mcp.Server — port + Deps, no
//     host / bind / addr parameter. If a future edit adds one, the
//     var assignment below stops compiling and this file fails at
//     `go build`, earlier than any runtime probe.
//   - Source-grep proof over internal/mcp/*.go non-test files:
//     exactly one net.Listen("tcp", ...) call site in the whole
//     package, fed by the hard-coded loopback host constant
//     (loopbackHost / the literal "127.0.0.1"), and ZERO
//     net.Listen("unix", ...) sites (no local listener file that
//     would sidestep the loopback pin).
//
// # cmd/recall bind-flag ban lives in rest_loopback_test.go (dedupe)
//
// PM required exactly ONE cmd/recall bind-flag ban in this package.
// rest_loopback_test.go's TestRESTLoopback_Structural already scans
// ALL of cmd/recall non-test sources banning bind/host/addr/address/
// interface flag names across every command (serve registers both
// --rest-port and --mcp-port there, so that scan already covers the
// MCP command surface). We deliberately do NOT land a second divergent
// copy of that regex here. This file keeps only the internal/mcp-
// specific pins, so deleting the REST test never silently drops the
// MCP structural enforcement.

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strings"
	"syscall"
	"testing"

	"github.com/gabemahoney/recall/internal/mcp"
)

// Compile-time proof that mcp.New still takes (int, mcp.Deps) and
// returns *mcp.Server — port + Deps only. If a future change grows a
// bind-host parameter (or reorders/renames the return type), the
// assignment below stops compiling and this file fails at `go build`,
// earlier than any runtime probe could.
var _ func(int, mcp.Deps) *mcp.Server = mcp.New

// TestMCPLoopback_Behavioral pins the runtime half of the guarantee:
// serve holds 127.0.0.1:<mcp-port> and only 127.0.0.1:<mcp-port>.
func TestMCPLoopback_Behavioral(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	// Detached ctx; teardown is driven via SIGTERM in a deferred
	// cleanup so the assertion path doesn't race the parent-ctx cancel
	// wiring startServe registers.
	cmd, buf, mcpPort, mcpURL := startServe(t, context.Background(), stateDir, restPort)
	defer func() {
		if cmd.ProcessState != nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = waitWithTimeout(t, cmd, serveShutdownTimeout)
	}()

	if err := waitForReadiness(restPort, mcpURL, serveReadinessTimeout); err != nil {
		t.Fatalf("readiness: %v\n--- subprocess output ---\n%s", err, buf.String())
	}

	// (a) Positive baseline: an MCP-level probe on loopback answers.
	// This is stronger than a bare TCP dial — it proves the SDK
	// Streamable HTTP handler is mounted and speaking on 127.0.0.1.
	probeClient := &http.Client{Timeout: nonLoopbackDialTimeout}
	if !mcpHandlerAnswers(probeClient, mcpURL) {
		t.Fatalf("MCP loopback probe at %s did not answer; expected the handler to be up\n--- subprocess output ---\n%s",
			mcpURL, buf.String())
	}

	// (b) Enumerate non-loopback, non-link-local unicast IPs and assert
	// each refuses the connection to the MCP port.
	ips := nonLoopbackUnicastIPs(t)
	if len(ips) == 0 {
		// Fallback: /proc/net/tcp assertion. The MCP port must appear
		// bound only against a loopback local-address. No skip.
		assertProcNetTCPLoopbackOnly(t, mcpPort)
		return
	}

	for _, ip := range ips {
		addr := net.JoinHostPort(ip.String(), fmt.Sprintf("%d", mcpPort))

		// Negative dial: expect refused / unreachable / timeout.
		nc, derr := net.DialTimeout("tcp", addr, nonLoopbackDialTimeout)
		if derr == nil {
			_ = nc.Close()
			t.Errorf("dial %s succeeded; expected refused/timeout — MCP surface is bound off-loopback",
				addr)
			continue
		}

		// Positive self-bind probe: we should be able to bind the MCP
		// port ourselves on this interface precisely because serve does
		// not hold it off loopback. A failure here means either
		// something else grabbed the port on that interface (unlikely —
		// it came from net.Listen(:0) on 127.0.0.1 and is otherwise
		// idle) or serve is in fact bound wildcard/off-loopback, in
		// which case the negative dial above already fired.
		ln, lerr := net.Listen("tcp", addr)
		if lerr != nil {
			t.Errorf("net.Listen(%s) while serve runs failed: %v; expected success (proves serve did not bind that MCP address)",
				addr, lerr)
			continue
		}
		_ = ln.Close()
	}
}

// TestMCPLoopback_Structural pins the compile-time / source-grep half
// of the guarantee for internal/mcp: exactly one loopback-fed
// net.Listen("tcp") and zero unix listens. The cmd/recall bind-flag
// ban is NOT repeated here — see the file docstring; it lives in
// rest_loopback_test.go's TestRESTLoopback_Structural.
func TestMCPLoopback_Structural(t *testing.T) {
	mcpSources := readGoNonTestSources(t, "../../internal/mcp")

	tcpListenRe := regexp.MustCompile(`\bnet\.Listen\s*\(\s*"tcp"`)
	unixListenRe := regexp.MustCompile(`\bnet\.Listen\s*\(\s*"unix"`)

	tcpCalls := 0
	unixCalls := 0
	sawLoopbackNear := false
	for _, src := range mcpSources {
		unixCalls += len(unixListenRe.FindAllStringIndex(src, -1))

		matches := tcpListenRe.FindAllStringIndex(src, -1)
		tcpCalls += len(matches)
		for _, m := range matches {
			// Window around each match: the addr is built by
			// net.JoinHostPort(loopbackHost, ...) on the line above the
			// net.Listen call, so the loopback token sits within a few
			// hundred bytes. Generous bounds keep a gofmt reflow safe.
			start := m[0] - 400
			if start < 0 {
				start = 0
			}
			end := m[1] + 200
			if end > len(src) {
				end = len(src)
			}
			window := src[start:end]
			if strings.Contains(window, "loopbackHost") ||
				strings.Contains(window, `"127.0.0.1"`) {
				sawLoopbackNear = true
			}
		}
	}

	if tcpCalls != 1 {
		t.Errorf("internal/mcp: expected exactly one net.Listen(\"tcp\", ...) call, found %d", tcpCalls)
	}
	if !sawLoopbackNear {
		t.Errorf("internal/mcp: net.Listen(\"tcp\", ...) call is not fed by loopbackHost / \"127.0.0.1\"; loopback pin has drifted")
	}
	if unixCalls != 0 {
		t.Errorf("internal/mcp: found %d net.Listen(\"unix\", ...) call(s); expected zero — a unix listener would sidestep the loopback pin", unixCalls)
	}
}
