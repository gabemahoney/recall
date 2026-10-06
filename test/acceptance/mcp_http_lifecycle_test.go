package acceptance

// Client-experience lifecycle coverage for the MCP Streamable HTTP
// surface (SR-1.4 / SR-8.3). An HTTP MCP client that dials the
// loopback base URL BEFORE the listener has bound, or AFTER the
// process has shut down, must observe a clean failure — a
// connection-refused transport error, or (if something were bound but
// not yet serving) a clean HTTP 5xx — within a bounded deadline. It
// must NEVER hang, NEVER return a partially-initialized session, and
// NEVER succeed against a dead/absent listener.
//
// This file is the SDK-client-level, bounded-time complement to
// serve_lifecycle_test.go. That suite (see
// TestServeLifecycle_GracefulSIGTERM / _Startup / _ForcedExit /
// _StartupFailure) asserts the bound-then-refused invariant at the
// raw-TCP level as part of the four serve lifecycle scenarios. Here we
// exercise the two client-facing edges directly:
//
//   1. Before-ready: pick a free port; BEFORE starting serve, prove
//      that both a raw TCP dial and a full SDK MCP Connect against the
//      not-yet-bound loopback URL fail cleanly inside an explicit hard
//      deadline. A hang is a test failure (the deadline is enforced by
//      a watchdog goroutine, not merely by the dial's own timeout).
//   2. After-shutdown: start serve, wait for readiness, complete a
//      baseline recall_query tool call (proving the listener was live
//      and the failures below are lifecycle-driven, not environmental),
//      SIGTERM and wait for exit, then prove a fresh SDK Connect and a
//      raw dial both fail cleanly within the deadline.
//
// The SRD's allowed outcomes are refused OR clean 5xx; forbidden
// outcomes are success, hang, or a malformed/partial session. The 5xx
// branch is accepted but expected to be unreachable in practice for a
// port that is simply unbound — the load-bearing assertions are
// never-success, never-hang, never-partial-session.
//
// All URLs are composed from the shared helpers (pickFreePort +
// mcpBaseURL); no host/port literals appear here. The harness
// (requireRecallBin / startServe / prepareStateDir / waitForReadiness /
// mcpPortAccepting) is reused from serve_lifecycle_test.go and the SDK
// dial goes through the canonical testkit.DialMCPHTTP helper.

import (
	"context"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
)

// mcpClientEdgeDeadline is the hard, explicit budget for a single
// client-facing dial attempt (raw TCP or SDK Connect) at a lifecycle
// edge. A clean refusal to an unbound loopback port is effectively
// instantaneous; this budget is generous enough to absorb CI jitter
// under -race yet tight enough that a genuine hang trips the watchdog
// well within the test's own timeout.
const mcpClientEdgeDeadline = 5 * time.Second

// rawDialEdgeTimeout bounds a single raw TCP dial. A refused
// connection returns far faster than this; the value only guards
// against a dial that neither connects nor refuses (e.g. a silent
// firewall drop), which the watchdog would also catch.
const rawDialEdgeTimeout = 2 * time.Second

// dialOutcome classifies the result of a client-facing dial attempt.
type dialOutcome int

const (
	// outcomeRefused: clean transport-level failure (connection
	// refused, or the SDK Connect returning a transport error) — the
	// allowed, expected result at an unbound/dead edge.
	outcomeRefused dialOutcome = iota
	// outcomeClean5xx: the endpoint answered with a clean HTTP 5xx —
	// also allowed by the SRD (bound-but-not-serving). Not expected
	// for a simply-unbound port but accepted if observed.
	outcomeClean5xx
	// outcomeSuccess: a session/connection was established — FORBIDDEN
	// at a dead edge.
	outcomeSuccess
	// outcomeHang: the attempt neither succeeded nor failed within the
	// hard deadline — FORBIDDEN.
	outcomeHang
)

// rawDialRefused reports the outcome of a bare TCP dial to the MCP
// loopback port, enforced under a hard watchdog deadline so a dial
// that hangs is reported as outcomeHang rather than blocking the test.
func rawDialRefused(t *testing.T, mcpPort int, deadline time.Duration) dialOutcome {
	t.Helper()
	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		c, err := net.DialTimeout("tcp",
			net.JoinHostPort("127.0.0.1", strconv.Itoa(mcpPort)), rawDialEdgeTimeout)
		if err == nil {
			_ = c.Close()
		}
		done <- result{err: err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			// Any transport-level error at this edge is a clean refusal.
			return outcomeRefused
		}
		return outcomeSuccess
	case <-time.After(deadline):
		return outcomeHang
	}
}

// sdkConnectRefused attempts a full SDK MCP Connect (transport dial +
// initialize handshake) against baseURL under a hard watchdog
// deadline. The SDK path already carries its own context timeout via
// testkit.DialMCPHTTP; the watchdog here is the belt-and-suspenders
// guarantee that a wedged handshake is reported as outcomeHang. On any
// connect error we return outcomeRefused (a clean transport/HTTP
// failure with no usable session); on success we close the session to
// avoid leaking it and return outcomeSuccess.
func sdkConnectRefused(t *testing.T, baseURL string, deadline time.Duration) dialOutcome {
	t.Helper()
	type result struct {
		sess interface{ Close() error }
		err  error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		sess, err := testkit.DialMCPHTTP(ctx, baseURL)
		if err != nil {
			done <- result{err: err}
			return
		}
		done <- result{sess: sess}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			// A clean transport/HTTP error and NO session handle — the
			// SDK never hands back a partially-initialized session on a
			// failed Connect, so an error here is the allowed refusal.
			return outcomeRefused
		}
		// A live session against a dead/absent listener is forbidden.
		if r.sess != nil {
			_ = r.sess.Close()
		}
		return outcomeSuccess
	case <-time.After(deadline + time.Second):
		return outcomeHang
	}
}

// assertCleanEdge fails the test unless outcome is one of the SRD's
// allowed results (refused or clean 5xx). label names the edge/level
// for a legible failure message.
func assertCleanEdge(t *testing.T, label string, outcome dialOutcome) {
	t.Helper()
	switch outcome {
	case outcomeRefused, outcomeClean5xx:
		return
	case outcomeSuccess:
		t.Fatalf("%s: dial SUCCEEDED against a not-serving MCP listener; "+
			"expected connection-refused or clean 5xx", label)
	case outcomeHang:
		t.Fatalf("%s: dial HUNG past the %s deadline; "+
			"expected a bounded-time clean failure", label, mcpClientEdgeDeadline)
	default:
		t.Fatalf("%s: unexpected dial outcome %d", label, outcome)
	}
}

// TestMCPHTTPLifecycle_BeforeReady pins edge 1: before `recall serve`
// is started, a client dialing the chosen loopback MCP URL — at both
// the raw-TCP level and the full SDK-Connect level — fails cleanly
// within the hard deadline. Never a hang, never a partial session,
// never a spurious success against an unbound port.
//
// Serial: a parallel test could bind the picked port before the dials that
// must fail.
func TestMCPHTTPLifecycle_BeforeReady(t *testing.T) {
	// Pick a free port but do NOT start serve: the port is unbound, so
	// every dial below targets a listener that does not yet exist.
	//
	// pickFreePort has an inherent TOCTOU race — it closes its probe
	// listener before returning, so the OS could hand the port to
	// another process before we dial. That race, not any code defect,
	// is the only thing that could void this test's premise (an unbound
	// port). Rather than skip on the first collision, we retry the pick
	// a few times to find a port that is still unbound at dial time; a
	// collision is already rare and hitting it on every one of several
	// independently-picked ephemeral ports is vanishingly unlikely. The
	// skip remains only as a genuine last-resort backstop so a wedged CI
	// host with a saturated ephemeral range never blocks on a false
	// enforcement failure.
	var mcpPort int
	var mcpURL string
	picked := false
	for attempt := 0; attempt < 8; attempt++ {
		mcpPort = pickFreePort(t)
		if !mcpPortAccepting(mcpPort) {
			mcpURL = mcpBaseURL(mcpPort)
			picked = true
			break
		}
	}
	if !picked {
		t.Skipf("could not obtain an unbound MCP port across retries (free-port race under a saturated ephemeral range); skipping")
	}

	assertCleanEdge(t, "before-ready raw dial",
		rawDialRefused(t, mcpPort, mcpClientEdgeDeadline))
	assertCleanEdge(t, "before-ready SDK connect",
		sdkConnectRefused(t, mcpURL, mcpClientEdgeDeadline))
}

// TestMCPHTTPLifecycle_AfterShutdown pins edge 2: with a live server
// proven by a baseline recall_query tool call, a SIGTERM+exit makes
// both a fresh SDK Connect and a raw TCP dial fail cleanly within the
// hard deadline. The successful baseline call between "up" and "down"
// proves the after-shutdown failures are lifecycle-driven.
//
// Serial: a parallel test could bind the freed port before the
// not-accepting check.
func TestMCPHTTPLifecycle_AfterShutdown(t *testing.T) {
	mt := startMCPServe(t)

	// Baseline tool call over the live session: proves the listener was
	// bound-and-serving and the client transport works, so the refusals
	// asserted after shutdown are attributable to lifecycle, not to a
	// broken harness or environment.
	res := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	})
	if res == nil {
		t.Fatalf("baseline recall_query returned nil result before shutdown")
	}
	if res.IsError {
		t.Fatalf("baseline recall_query returned IsError=true before shutdown: %s",
			textOf(res))
	}

	mcpPort := mt.MCPPort
	mcpURL := mt.MCPURL

	// Close the live session before shutdown so it does not hold the
	// transport open, then drive the process to exit deterministically.
	if mt.Session != nil {
		_ = mt.Session.Close()
		mt.Session = nil
	}
	if err := mt.Cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	if err := waitWithTimeout(t, mt.Cmd, serveShutdownTimeout); err != nil {
		// A non-zero exit (e.g. 143 = 128+SIGTERM) is acceptable; we
		// only need the process to be gone before dialing the dead
		// edge. exitCode decodes it; we do not assert a specific code
		// here (serve_lifecycle_test.go owns the exit-code contract).
		_ = exitCode(err)
	}

	assertCleanEdge(t, "after-shutdown SDK connect",
		sdkConnectRefused(t, mcpURL, mcpClientEdgeDeadline))
	assertCleanEdge(t, "after-shutdown raw dial",
		rawDialRefused(t, mcpPort, mcpClientEdgeDeadline))
}
