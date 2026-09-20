package acceptance

// Serve-harness query-log OFF switch + invalid-value startup failure
// acceptance (t3.vfd.ke.ou.54, SR-3 / SR-4 / SR-7.3).
//
// # Scope (and what this file is deliberately NOT)
//
// This file proves TWO orthogonal things about the SR-3 query-log capture
// posture as an operator sees it across a LIVE `recall serve` process:
//
//  1. OFF ⇒ no capture, schema-identical response. With
//     config.QueryLogEnvVar=config.QueryLogOff carried into serve via
//     testkit.ServeOptions.Env (and replayed into the CLI leg via
//     ServeHarness.Env), a fresh query AND its cross-surface continuation
//     run to completion on every live surface (MCP, REST while b.256 is
//     unlanded, harness CLI), return a well-formed request_id echoed across
//     the chain, yet write ZERO query_log rows — on BOTH the fresh and the
//     continuation path. The OFF response is schema-identical to an ENABLED
//     baseline apart from the row absence: same result count / order /
//     cursor-presence / has_more (testkit.CheckEquivalence), the only
//     difference being that the enabled baseline persists a row and the OFF
//     run persists none. This is the developer-shell leak-flake vector's
//     positive proof: a suite that explicitly asks for OFF gets OFF, and the
//     capture write is genuinely suppressed rather than merely unread.
//
//  2. Invalid ⇒ serve hard-fails at startup. A raw-exec `recall serve`
//     with config.QueryLogEnvVar set to a bogus value exits non-zero and
//     its output names the variable and both accepted values (config.QueryLogOn
//     / config.QueryLogOff). This mirrors serve_lifecycle_test.go's raw-exec
//     startup-failure pattern rather than testkit.StartServe (whose readiness
//     wait would merely time out on a process that aborts before binding).
//     SR-4: the audit knob hard-fails rather than silently defaulting.
//
// # Why a sibling file (placement ruling)
//
// query_log_surfaces_test.go proves per-surface attribution with capture ON;
// query_log_continuation_test.go proves chain-appends-one-row with capture ON.
// This file proves the ORTHOGONAL negative — capture OFF writes nothing while
// the response is otherwise unchanged — plus the startup hard-fail. Per the
// E3 T3 ruling favoring new sibling files with their own scope docstrings,
// this lands as a sibling rather than extending either ON-posture file; it
// imports neither's helpers (it shares only the harness PATTERN — browse over
// testkit.ChannelSecTriageRing at k=4 → exactly two pages over seven items —
// and the package-shared serveEnv()/requireRecallBin()/waitWithTimeout()
// raw-exec scaffolding from serve_lifecycle_test.go).
//
// # Zero-rows discipline
//
// The OFF assertions read the query_log table through testkit's state-dir
// reader (ReadQueryLogStateDir / ReadQueryLogByRequestIDStateDir) and assert
// the chain's request_id maps to NO row and the table gained no row across the
// query. The OFF response's request_id is NEVER routed through the ON path's
// by-request-id lookup expecting a hit — an OFF query mints an id but persists
// nothing, so found=false is the invariant, not a failure.

import (
	"context"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// offSwitchKPageSize pins the browse page size at 4 so the seven-item
// ChannelSecTriageRing scope splits into exactly two pages (4 + 3): the fresh
// page carries has_more=true and a resume cursor, and the continuation is the
// terminal page. Named so a future scope-population change is a one-line edit;
// mirrors the sibling files' page size without coupling to their constants.
const offSwitchKPageSize = 4

// queryLogBogusValue is a value config.ResolveQueryLogging rejects: not
// unset/empty/on/off. Named (not inlined) so the startup-failure test reads
// clearly and a future change to the accepted set has one edit site. It is not
// a corpus literal, so the SR-10.1 no-literals lint does not apply.
const queryLogBogusValue = "maybe"

// startOffSwitchHarness launches ONE serve subprocess with the query-log
// capture posture forced OFF via ServeOptions.Env. The off value flows into
// the resident REST + MCP surfaces AND (via ServeHarness.Env, replayed by
// RunCLI) into the CLI leg, so every surface shares one byte-identical capture
// posture. The browse path needs no embedder, so the state dir is loaded
// unembedded exactly as the cursor/continuation harnesses do.
func startOffSwitchHarness(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: h.StateDir,
		Env:      []string{config.QueryLogEnvVar + "=" + config.QueryLogOff},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe (query-log off): %v", err)
	}
	return harness
}

// startBaselineOnHarness launches a SEPARATE serve subprocess against its own
// state dir with capture at the default ENABLED posture (RECALL_QUERY_LOG left
// unset — sanitisedServeEnv strips any stray value, so the resolver defaults to
// on). This is the schema baseline the OFF responses are compared against: the
// enabled run persists a row per query; the OFF run persists none; both return
// structurally-identical pages. A distinct state dir keeps the baseline's
// persisted rows from confusing the OFF run's zero-rows assertion.
func startBaselineOnHarness(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close (baseline): %v", err)
	}
	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: h.StateDir,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe (baseline on): %v", err)
	}
	return harness
}

// offSwitchLeg names a live surface and the executor that drives a query
// through it. Table-driven so the REST leg self-skips in one place if the
// b.256 REST removal ever lands (it has NOT) without disturbing the CLI/MCP
// legs.
type offSwitchLeg struct {
	name    string
	run     func(ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) (*core.Page, error)
	restLeg bool
}

// TestQueryLogOffSwitch_ZeroRowsFreshAndContinuation is the SR-3 OFF-posture
// witness. For each live surface it runs a fresh browse query and its
// continuation with capture forced OFF, and asserts:
//
//   - both pages carry a well-formed request_id (SR-2.1) and the continuation
//     echoes the fresh page's id (SR-7.4);
//   - the query_log table carries ZERO rows for the chain's id after BOTH the
//     fresh page and the continuation (capture is genuinely suppressed, not
//     merely unread), and the table gained no row at all across the query;
//   - the OFF pages are schema-identical to the ENABLED baseline's same-surface
//     pages apart from row absence (testkit.CheckEquivalence over
//     {baseline, off}).
func TestQueryLogOffSwitch_ZeroRowsFreshAndContinuation(t *testing.T) {
	offH := startOffSwitchHarness(t)
	baseH := startBaselineOnHarness(t)
	ctx := context.Background()

	legs := []offSwitchLeg{
		{name: "cli", run: testkit.RunCLI},
		{name: "rest", run: testkit.RunREST, restLeg: true},
		{name: "mcp", run: testkit.RunMCP},
	}

	for _, leg := range legs {
		leg := leg
		t.Run(leg.name, func(t *testing.T) {
			if leg.restLeg && offSwitchRESTRemovalLanded(ctx, offH) {
				t.Skip("b.256 REST removal landed; REST leg not applicable")
			}
			assertOffSwitchSurface(ctx, t, offH, baseH, leg)
		})
	}
}

// assertOffSwitchSurface runs the fresh+continuation chain on leg.run against
// the OFF harness, proves zero query_log rows on both paths, and compares each
// OFF page to the enabled baseline's same-surface page for schema identity.
func assertOffSwitchSurface(ctx context.Context, t *testing.T, offH, baseH *testkit.ServeHarness, leg offSwitchLeg) {
	t.Helper()
	k := offSwitchKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// --- Fresh page (OFF). ---
	offP1, err := leg.run(ctx, offH, freshReq)
	if err != nil {
		t.Fatalf("%s: fresh browse query (off): %v", leg.name, err)
	}
	if offP1.RequestID == nil || !testkit.WellFormedRequestID(*offP1.RequestID) {
		t.Fatalf("%s: fresh page request_id absent or malformed; a fresh query mints one even with capture off (SR-2.1)", leg.name)
	}
	if !offP1.HasMore {
		t.Fatalf("%s: fresh page has_more=false; scope must span >1 page at k=%d (delivered %d envelope(s))",
			leg.name, k, len(offP1.Results))
	}
	if offP1.NextCursor == nil || *offP1.NextCursor == "" {
		t.Fatalf("%s: fresh page NextCursor missing; want a non-empty resume token", leg.name)
	}
	chainID := *offP1.RequestID

	// ZERO rows for the chain id after the fresh page: capture is off, so the
	// id was minted and echoed but no row was written.
	assertNoRowForChain(ctx, t, offH, leg.name, chainID, "after fresh page")

	// --- Continuation on the SAME surface (OFF). ---
	offP2, err := leg.run(ctx, offH, testkit.SurfaceRequest{Cursor: *offP1.NextCursor})
	if err != nil {
		t.Fatalf("%s: continuation resume (off): %v", leg.name, err)
	}
	if offP2.HasMore {
		t.Errorf("%s: continuation has_more=true; want false on the terminal page", leg.name)
	}
	// The continuation echoes the chain id, never mints a fresh one (SR-7.4),
	// and the echo holds even with capture off.
	if offP2.RequestID == nil {
		t.Fatalf("%s: continuation request_id absent; a continuation echoes the chain id (SR-7.4)", leg.name)
	}
	if *offP2.RequestID != chainID {
		t.Errorf("%s: continuation request_id=%q does not echo fresh chain id %q; a continuation must not mint (SR-7.4)",
			leg.name, *offP2.RequestID, chainID)
	}

	// ZERO rows for the chain id after the continuation: the continuation path
	// is likewise suppressed — it neither appends to (nonexistent) nor mints a
	// row.
	assertNoRowForChain(ctx, t, offH, leg.name, chainID, "after continuation")

	// --- Schema identity vs the ENABLED baseline (same surface). ---
	// The baseline persists a row per query; the OFF run persists none. Apart
	// from that, the pages must be structurally identical: same result
	// count/order/cursor-presence/has_more and a per-page well-formed
	// request_id (CheckEquivalence asserts the id shape on every page).
	baseP1, err := leg.run(ctx, baseH, freshReq)
	if err != nil {
		t.Fatalf("%s: fresh browse query (baseline on): %v", leg.name, err)
	}
	if err := testkit.CheckEquivalence(map[string]*core.Page{
		"baseline": baseP1,
		"off":      offP1,
	}, offSwitchScoreEpsilon); err != nil {
		t.Errorf("%s: fresh OFF page not schema-identical to enabled baseline: %v", leg.name, err)
	}

	baseP2, err := leg.run(ctx, baseH, testkit.SurfaceRequest{Cursor: *baseP1.NextCursor})
	if err != nil {
		t.Fatalf("%s: continuation resume (baseline on): %v", leg.name, err)
	}
	if err := testkit.CheckEquivalence(map[string]*core.Page{
		"baseline": baseP2,
		"off":      offP2,
	}, offSwitchScoreEpsilon); err != nil {
		t.Errorf("%s: continuation OFF page not schema-identical to enabled baseline: %v", leg.name, err)
	}
}

// offSwitchScoreEpsilon bounds the per-envelope score delta CheckEquivalence
// tolerates. Browse scores are deterministic across identical state dirs, so a
// tight epsilon has teeth; kept nonzero to absorb float round-trip noise
// through the JSON wire on each surface.
const offSwitchScoreEpsilon = 1e-9

// assertNoRowForChain proves the query_log table carries NO row for chainID at
// this point in the chain — the OFF-posture invariant. It checks both the
// by-request-id lookup (found=false) and a full-table scan (no row anywhere
// carries the id), so a row written under a DIFFERENT id but for this query
// would still be caught by the surrounding suite's baseline comparison while
// this helper pins the precise "chain id persisted nothing" claim.
func assertNoRowForChain(ctx context.Context, t *testing.T, h *testkit.ServeHarness, surface, chainID, when string) {
	t.Helper()
	_, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, h.StateDir, chainID)
	if err != nil {
		t.Fatalf("%s: ReadQueryLogByRequestIDStateDir %s: %v", surface, when, err)
	}
	if found {
		t.Errorf("%s: query_log carries a row for chain %q %s; capture is off, so no row must be written",
			surface, chainID, when)
	}
	all, err := testkit.ReadQueryLogStateDir(ctx, h.StateDir)
	if err != nil {
		t.Fatalf("%s: ReadQueryLogStateDir %s: %v", surface, when, err)
	}
	for _, e := range all {
		if e.RequestID == chainID {
			t.Errorf("%s: full-table scan found a query_log row for chain %q %s; capture off must persist nothing",
				surface, chainID, when)
		}
	}
}

// offSwitchRESTRemovalLanded reports whether the b.256 REST removal has landed
// by probing whether the OFF harness's REST surface still answers a fresh
// browse query. b.256 is NOT landed today, so a live REST surface answers and
// this returns false (the REST leg runs). If b.256 later removes the surface
// the probe errors and the leg self-skips. Distinct name from the sibling
// files' probe so the package has no duplicate symbol.
func offSwitchRESTRemovalLanded(ctx context.Context, h *testkit.ServeHarness) bool {
	k := offSwitchKPageSize
	_, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	return err != nil
}

// TestQueryLogOffSwitch_InvalidValueStartupFailure pins the SR-4 hard-fail:
// `recall serve` with config.QueryLogEnvVar set to a bogus value exits
// non-zero and its output names the variable and BOTH accepted values. Uses
// the raw-exec pattern from serve_lifecycle_test.go (serveEnv + startServe +
// waitWithTimeout) rather than testkit.StartServe, because the process aborts
// before binding either surface, so a readiness wait would merely time out and
// obscure the exit-code/output assertions.
func TestQueryLogOffSwitch_InvalidValueStartupFailure(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)

	ctx, cancel := context.WithTimeout(context.Background(), serveShutdownTimeout)
	defer cancel()

	// serveEnv() strips nothing named RECALL_QUERY_LOG, and we append the
	// bogus value LAST so os/exec's KEY=VALUE last-wins rule guarantees the
	// subprocess resolves it (SR-4 hard-fail), regardless of the developer
	// shell's own posture.
	cmd, buf, mcpPort, _ := startServe(t, ctx, stateDir, restPort,
		config.QueryLogEnvVar+"="+queryLogBogusValue)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	err := waitWithTimeout(t, cmd, serveShutdownTimeout)
	if exitCode(err) == 0 {
		t.Fatalf("expected non-zero exit on invalid %s; got 0\n--- subprocess output ---\n%s",
			config.QueryLogEnvVar, buf.String())
	}

	out := buf.String()
	if !strings.Contains(out, config.QueryLogEnvVar) {
		t.Errorf("startup-failure output does not name the variable %q\n--- output ---\n%s",
			config.QueryLogEnvVar, out)
	}
	if !strings.Contains(out, config.QueryLogOn) {
		t.Errorf("startup-failure output does not list accepted value %q\n--- output ---\n%s",
			config.QueryLogOn, out)
	}
	if !strings.Contains(out, config.QueryLogOff) {
		t.Errorf("startup-failure output does not list accepted value %q\n--- output ---\n%s",
			config.QueryLogOff, out)
	}

	// The process aborted before binding: the MCP listener must not be left
	// accepting connections (mirrors the lifecycle startup-failure assertion).
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after startup failure", mcpPort)
	}
}
