package acceptance

// failure-matrix row: embedder down,
// in its two rules: the open-mode rule (every mode fails together) and
// the connector-deployment rule (browse and lexical are still served,
// lexical and browse remain available).
//
// # The open-mode rule: TestStatus_EmbedderDown_Row
//
// Contract (no-partial-degradation rule, which
// the availability contract keeps for open mode):
//
//   - BOTH paths report not_operational with availability.ReasonEmbedderDown
//     on every surface (CLI, MCP), byte-identical reason across surfaces.
//   - EVERY query mode — semantic, hybrid, lexical, browse — refuses with
//     the embedder reason, bare or in its timeout form on each surface. Lexical and
//     browse do NOT need the embedder, but the gate sits before mode
//     dispatch so a partial query surface would silently drop the semantic
//     half of a hybrid intent. This file pins the identity property with
//     dedicated per-mode assertions by design.
//
// The scenario drives a real `recall serve` subprocess (testkit.StartServe)
// on an open install, wired to a FakeTEIServer with SetHealthy(false) so
// the TEI tier probe genuinely fails end-to-end (net/http round-trip →
// tei.Client.Probe → availability.ProbeEmbedder). The chunker fake stays
// healthy so the down signal is unambiguously the embedder.
//
// # The connector-deployment rule
//
// TestStatus_EmbedderDown_ConnectorDeployment runs the same outage on a
// hermetic JSONL connector deployment, enforced, from the testkit
// degraded serve helper (testkit.StartDegradedDeployment: the real
// `recall serve` on the TEI tier with the FakeTEIServer's health switch
// off), its embed outage on too for the while-down reads
// (SetEmbedOutage, so /embed fails as well), reading as its accepted
// bot (testkit.DegradedAcceptedBot). One subtest per acceptance case
// criterion and per further property:
//
//   - AC3: status is equivalent on both surfaces (CheckStatusEquivalence,
//     the connector block's cycle stamp and the conversation rows'
//     snapshot and sync stamps aside, which serve's 1s cycle moves
//     between two reads); query and ingest are not_operational with
//     the embedder reason; the served-modes element is exactly browse
//     and lexical, and the CLI table prints its line.
//   - AC1: fresh browse and lexical are served on both surfaces with
//     equivalent, non-empty pages; lexical finds a visible conversation's
//     token, another conversation's token returns nothing, and browse
//     reaches exactly the bot's visible conversations: visibility still
//     applies while degraded. The reads make no embed request
//     (FakeTEIServer.EmbedRequests unchanged across them).
//   - AC2: semantic, hybrid and text with no mode are refused on both
//     surfaces with the embedder reason, bare or in its timeout form,
//     with no page, and with the request_id
//     placement refusal_request_id_placement_test.go pins (its assertions
//     reused unchanged).
//   - A small-page lexical chain and a browse chain are walked by cursor
//     to the end while down, each page on the other surface from the
//     last: every page served, no item twice, the union equal to the
//     one-page read, no cursor on the last page.
//   - Poster list and get by the bot, and annotate of a visible item by
//     admin, succeed on both surfaces; the bot's annotate of it is
//     refused with "admin caller required" (admin only), as it
//     is when the embedder is up.
//   - A lexical chain spanning the outage: page 1 with the health switch
//     on, the continuation served after it is turned off.
//
// TestStatus_EmbedderDown_ConnectorDeploymentDisabled repeats the core of
// the rule once per surface pair in disabled mode (enforce: false), which
// is still a connector deployment: status lists browse and lexical as
// served, lexical is served, semantic is refused with the embedder reason.
//
// Not covered here: gate-level decisions (refused continuations,
// precedence, chunk legs, chunker down, embedder calls) are
// internal/core/query_refusal_test.go's; the element's presence per caller
// class and its rendering are the status scoping, serialization and
// CLI/MCP render tests'; ingest during the outage and the catch-up after
// it are embedder_outage_catchup_test.go's.

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// embedderDownQueryText is the text payload for the ranked modes. Its
// content is irrelevant — every query is refused BEFORE mode dispatch —
// but keeping the constant here makes the mode table self-describing.
const embedderDownQueryText = "hello"

// TestStatus_EmbedderDown_Row exercises the whole row in one file:
// status parity and per-mode refusal on every surface (CLI, MCP).
func TestStatus_EmbedderDown_Row(t *testing.T) {
	t.Parallel()
	// Fake TEI: SetHealthy(false) makes /info return 503, so
	// tei.Client.Probe (wired through availability.ProbeEmbedder) reports
	// down with ReasonEmbedderDown across every surface.
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)

	// Fake llama-server stays healthy so the ingest-side chunker probe
	// agrees across surfaces and the failure is unambiguously the embedder.
	llama := testkit.StartFakeLlamaServer(t)

	// Force the TEI tier by clearing the sanitisedServeEnv fake-tier
	// default (RECALL_EMBEDDER=fake), then point RECALL_TEI_ENDPOINT at
	// the down fake so the subprocess-side embedder probe genuinely
	// fails to health-check. RECALL_LLM_ENDPOINT pins the healthy
	// llama-server so ingest-only signals stay clean.
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=", // clear fake-tier default
		config.TEIEndpointEnvVar + "=" + tei.URL,
		config.LLMEndpointEnvVar + "=" + llama.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// (1) Cross-surface status parity — both paths not_operational with
	// ReasonEmbedderDown on every surface, byte-identical reason. The
	// real serve and CLI keep serve's probe deadline, so status is read
	// again while a probe shows its timeout result (a database timeout
	// would hide the embedder), and the embedder reason may be bare or
	// in its timeout form (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}
	surfaces := []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceMCP,
	}
	for _, surface := range surfaces {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing from Status runner output", surface)
		}
		if s.Query.State != availability.StateNotOperational {
			t.Errorf("surface %q: query state = %q; want %q",
				surface, s.Query.State, availability.StateNotOperational)
		}
		if !reasonOrItsTimeout(s.Query.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("surface %q: query reason = %q; want %q, bare or in its timeout form",
				surface, s.Query.Reason, availability.ReasonEmbedderDown)
		}
		if s.Ingest.State != availability.StateNotOperational {
			t.Errorf("surface %q: ingest state = %q; want %q",
				surface, s.Ingest.State, availability.StateNotOperational)
		}
		if !reasonOrItsTimeout(s.Ingest.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("surface %q: ingest reason = %q; want %q, bare or in its timeout form",
				surface, s.Ingest.Reason, availability.ReasonEmbedderDown)
		}
	}

	// (2) Per-mode refusal on every surface. The identity property is
	// asserted by walking a shared mode table and matching the SAME
	// reason constant across CLI and MCP for every mode.
	//
	// Mode table is intentionally explicit — the contract calls out
	// "EXPLICIT dedicated assertions that lexical and browse also fail
	// with the embedder reason", so per-mode subtests carry those
	// names in the failure output.
	modes := []struct {
		name string // subtest label; also the wire mode string
		req  testkit.SurfaceRequest
	}{
		{
			name: "semantic",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "semantic"},
		},
		{
			name: "hybrid",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "hybrid"},
		},
		{
			// Lexical does NOT touch the embedder, but the gate
			// sits BEFORE mode dispatch — the whole query path is
			// refused when the embedder is down. This subtest pins
			// that no-partial-degradation rule.
			name: "lexical",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "lexical"},
		},
		{
			// Browse does NOT touch the embedder either. Same
			// no-partial-degradation rule as lexical.
			name: "browse",
			req:  testkit.SurfaceRequest{Mode: "browse"},
		},
	}

	// Subtests run sequentially: each takes ~1-3s (CLI subprocess is
	// the long tail), 8 subtests total. Parallel subtests would race
	// the outer function's ctx cancel (fired by t.Cleanup on return);
	// the acceptance gate's 600s timeout comfortably covers a serial pass
	// and the failure output stays readable.
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	for _, m := range modes {
		m := m
		t.Run("cli_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			out := queryUntilProbesAnswer(t, runCtx, availability.ReasonEmbedderDown, func() testkit.MatrixOutcome {
				return d.QueryCLI(t, runCtx, m.req)
			})
			assertRefusedWithEmbedderReason(t, m.name, out)
		})
		t.Run("mcp_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			out := queryUntilProbesAnswer(t, runCtx, availability.ReasonEmbedderDown, func() testkit.MatrixOutcome {
				return d.QueryMCP(t, runCtx, m.req)
			})
			assertRefusedWithEmbedderReason(t, m.name, out)
		})
	}
}

// assertRefusedWithEmbedderReason checks the actual surface's reason and ID.
// An embedder timeout is the same refusal, with its documented suffix.
func assertRefusedWithEmbedderReason(t *testing.T, mode string, out testkit.MatrixOutcome) {
	t.Helper()
	if !out.Refused || out.Page != nil {
		t.Fatalf("surface %q mode %q: expected refusal, got success (no-partial-degradation)",
			out.Surface, mode)
	}
	reason := queryRefusalReason(out)
	if !reasonOrItsTimeout(reason, availability.ReasonEmbedderDown) {
		t.Errorf("surface %q mode %q: reason %q; want %q, bare or in its timeout form",
			out.Surface, mode, reason, availability.ReasonEmbedderDown)
	}
	if out.Surface == testkit.StatusSurfaceCLI {
		assertCLIRefusalReasonBytes(t, []byte(out.CLI.Stderr), reason)
		assertCLIRequestIDLinePresent(t, []byte(out.CLI.Stderr), reason)
	} else {
		assertMCPRefusalReasonAndAdjacentID(t, out.MCP, reason)
	}
}

// ---------------------------------------------------------------------
// The connector-deployment rule
// ---------------------------------------------------------------------

const (
	// degradedStepTimeout bounds one step: a read or status on both
	// surfaces, a chain walk, a wait. Each step owns its context.
	degradedStepTimeout = 2 * time.Minute

	// degradedFlipDeadline bounds the wait for status to show a flip of
	// the health switch. The probe runs on every status and query, so the
	// first read after the flip normally shows it; the margin is for a
	// loaded host under -race.
	degradedFlipDeadline = 30 * time.Second

	// degradedPollInterval is the pause between two polls.
	degradedPollInterval = 200 * time.Millisecond

	// degradedChainK is a chain's page size: one envelope a page, so the
	// accepted bot's lexical chain (one chunk envelope per visible
	// conversation, each conversation's matching messages folded into
	// it) and its browse chain (one envelope per message) span several
	// pages.
	degradedChainK = 1

	// degradedSinglePageK holds every result of the fixture in one page.
	degradedSinglePageK = 100

	// degradedMaxPages caps a chain walk.
	degradedMaxPages = 32

	// degradedEpsilon is the cross-surface score tolerance.
	degradedEpsilon = 1e-9
)

// startDegraded starts a degraded connector deployment over tei (the
// caller's, so it can set the embed outage first) and a fresh healthy
// chunker fake, enforced unless disabled.
func startDegraded(t *testing.T, tei *testkit.FakeTEIServer, disabled bool) *testkit.DegradedDeployment {
	t.Helper()
	return testkit.StartDegradedDeployment(t, testkit.DegradedDeploymentOptions{
		TEI:      tei,
		Llama:    testkit.StartFakeLlamaServer(t),
		Disabled: disabled,
	})
}

// stepContext is one step's context, cancelled when t ends.
func stepContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), degradedStepTimeout)
	t.Cleanup(cancel)
	return ctx
}

// degradedChainText is the lexical chains' text: every token the
// accepted bot may reach, so the chunk leg matches each visible
// conversation's chunk.
func degradedChainText() string {
	return strings.Join(testkit.DegradedAcceptedBot.VisibleTokens(), " ")
}

// degradedRequest is a read of mode by c at page size k: browse with no
// text, any other mode (the unspecified one included) with text.
func degradedRequest(mode coretype.RetrievalMode, text string, k int, c testkit.SurfaceCaller) testkit.SurfaceRequest {
	req := testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = text
	}
	return req
}

// withoutCycleStamps returns st with the stamps serve's 1s cycle moves
// between the CLI and the MCP read cleared: each connector's last
// successful cycle and, on each conversation row, the membership
// snapshot's last attempt and last success and the last sync (every
// cycle snapshots and syncs every conversation, embedder down or not).
// Nothing else in those blocks moves; the snapshot age compares within
// StatusAgeTolerance as CheckStatusEquivalence applies it.
func withoutCycleStamps(st availability.Status) availability.Status {
	st.Connectors = slices.Clone(st.Connectors)
	for i := range st.Connectors {
		st.Connectors[i].LastSuccessfulCycleAt = nil
	}
	st.Conversations = slices.Clone(st.Conversations)
	for i := range st.Conversations {
		row := &st.Conversations[i]
		row.Snapshot.LastAttemptAt = nil
		row.Snapshot.LastSuccessfulAt = nil
		row.LastSyncAt = nil
	}
	return st
}

// degradedStatus reads status declaring c on both surfaces and requires
// them equivalent (CheckStatusEquivalence, the cycle's stamps aside).
// The real serve and CLI keep serve's probe deadline, so status is read
// again while either surface shows a probe's timeout result, the
// connector block left out by a connector health read past it included
// (the deployment's one enabled instance is always in the block); see
// status_probe_deadline_test.go.
func degradedStatus(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, c testkit.SurfaceCaller) map[string]availability.Status {
	t.Helper()
	sts, _ := untilProbesAnswer(t, ctx, func() (map[string]availability.Status, error) {
		return d.Status(t, ctx, c), nil
	}, func(sts map[string]availability.Status, _ error) string {
		return statusesSign(sts, connectorBlockMissing)
	})
	if len(sts) != len(matrixSurfaces) {
		t.Fatalf("status came back on %d surfaces; want %d", len(sts), len(matrixSurfaces))
	}
	for s, st := range sts {
		sts[s] = withoutCycleStamps(st)
	}
	if err := testkit.CheckStatusEquivalence(sts); err != nil {
		t.Errorf("status: %v", err)
	}
	return sts
}

// assertDegradedStatus checks the degraded rule's status on every
// surface (from degradedStatus): query and ingest not_operational with
// the embedder reason, bare or in its timeout form, and browse and
// lexical listed as served.
func assertDegradedStatus(t *testing.T, sts map[string]availability.Status) {
	t.Helper()
	for s, st := range sts {
		if st.Query.State != availability.StateNotOperational || !reasonOrItsTimeout(st.Query.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("%s: query %+v; want %q with reason %q, bare or in its timeout form", s, st.Query, availability.StateNotOperational, availability.ReasonEmbedderDown)
		}
		if st.Ingest.State != availability.StateNotOperational || !reasonOrItsTimeout(st.Ingest.Reason, availability.ReasonEmbedderDown) {
			t.Errorf("%s: ingest %+v; want %q with reason %q, bare or in its timeout form", s, st.Ingest, availability.StateNotOperational, availability.ReasonEmbedderDown)
		}
		if !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedDegraded) {
			t.Errorf("%s: %s %q; want %q", s, testkit.StatusFieldQueryModesServed, st.QueryModesServed, testkit.StatusQueryModesServedDegraded)
		}
	}
}

// waitQueryState polls status declaring c until the query path is in
// state on both surfaces, up to degradedFlipDeadline.
func waitQueryState(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, c testkit.SurfaceCaller, state availability.PathState) {
	t.Helper()
	deadline := time.Now().Add(degradedFlipDeadline)
	for {
		sts := d.Status(t, ctx, c)
		reached := len(sts) == len(matrixSurfaces)
		for _, st := range sts {
			reached = reached && st.Query.State == state
		}
		if reached {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("query path not %q on both surfaces within %s; last %+v", state, degradedFlipDeadline, sts)
		}
		time.Sleep(degradedPollInterval)
	}
}

// servedPages runs req on both surfaces and requires a served page from
// each, the two equivalent (CheckEquivalence).
func servedPages(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, what string, req testkit.SurfaceRequest) map[string]*core.Page {
	t.Helper()
	return servedPagesBySurface(t, ctx, what, func(surface string) testkit.MatrixOutcome {
		return matrixQuery(t, ctx, d.MatrixDeployment, surface, req)
	})
}

// servedPagesBySurface retries only a surface whose query gate reports a
// probe timeout. Successful pages and their IDs are retained. Callers must
// either have no log-count assertion or account for every callback attempt.
func servedPagesBySurface(t testing.TB, ctx context.Context, what string, query func(string) testkit.MatrixOutcome) map[string]*core.Page {
	t.Helper()
	outs := map[string]testkit.MatrixOutcome{}
	for _, surface := range matrixSurfaces {
		outs[surface] = queryUntilProbesAnswer(t, ctx, "", func() testkit.MatrixOutcome { return query(surface) })
	}
	pages := map[string]*core.Page{}
	for s, o := range outs {
		pages[s] = requirePage(t, what, o)
	}
	if len(pages) != len(matrixSurfaces) {
		t.Fatalf("%s came back on %d surfaces; want %d", what, len(pages), len(matrixSurfaces))
	}
	if err := testkit.CheckEquivalence(pages, degradedEpsilon); err != nil {
		t.Errorf("%s: %v", what, err)
	}
	return pages
}

// queryUntilProbesAnswer is an explicit opt-in for these functional query
// assertions, never a testkit runner policy. A retry is another real query:
// its ID and log row remain intact. Transport errors fail in the callback;
// bare faults, invalid responses and unrecognized timeout texts are returned
// immediately. When a refusal is wanted, its own timeout form already proves
// it, so only an outranking database timeout needs another attempt.
func queryUntilProbesAnswer(t testing.TB, ctx context.Context, wantReason string, query func() testkit.MatrixOutcome) testkit.MatrixOutcome {
	t.Helper()
	out, _ := untilProbesAnswer(t, ctx, func() (testkit.MatrixOutcome, error) {
		return query(), nil
	}, func(o testkit.MatrixOutcome, _ error) string {
		if !o.Refused || o.Page != nil || o.CLI.Stdout != "" || (o.MCP != nil && o.MCP.StructuredContent != nil) {
			return ""
		}
		reason := queryRefusalReason(o)
		if wantReason != "" && reasonOrItsTimeout(reason, wantReason) {
			return ""
		}
		if reason == availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, availability.DefaultProbeTimeout) ||
			(wantReason == "" && reason == availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout)) {
			return o.Surface + ": " + reason
		}
		return ""
	})
	return out
}

func queryRefusalReason(o testkit.MatrixOutcome) string {
	if o.Surface == testkit.StatusSurfaceMCP {
		reason, _, _ := strings.Cut(o.Text, mcpRequestIDLineSep)
		return reason
	}
	return o.Text
}

// servedSurfacePage explicitly opts a functional page assertion into timeout
// recovery. It must not replace runners used by exact query-log witnesses.
func servedSurfacePage(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, req testkit.SurfaceRequest) *core.Page {
	t.Helper()
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	out := queryUntilProbesAnswer(t, ctx, "", func() testkit.MatrixOutcome {
		return matrixQuery(t, ctx, d, surface, req)
	})
	return requirePage(t, surface+" query", out)
}

// degradedQuery makes each attempt visible at the surface call site. These
// functional scenarios do not assert query-log cardinality.
func degradedQuery(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, surface string, req testkit.SurfaceRequest, wantReason string) testkit.MatrixOutcome {
	t.Helper()
	return queryUntilProbesAnswer(t, ctx, wantReason, func() testkit.MatrixOutcome {
		return matrixQuery(t, ctx, d.MatrixDeployment, surface, req)
	})
}

func embedderRefusals(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, req testkit.SurfaceRequest) map[string]testkit.MatrixOutcome {
	t.Helper()
	outs := map[string]testkit.MatrixOutcome{}
	for _, surface := range matrixSurfaces {
		outs[surface] = degradedQuery(t, ctx, d, surface, req, availability.ReasonEmbedderDown)
	}
	return outs
}

// assertEmbedderRefusal checks that outs (both surfaces) are the
// availability refusal: refused with no page or payload, the reason
// bare or in its own timeout form on each surface, and the
// request_id placed as refusal_request_id_placement_test.go pins.
func assertEmbedderRefusal(t testing.TB, what string, outs map[string]testkit.MatrixOutcome) {
	t.Helper()
	want := availability.ReasonEmbedderDown
	cli, okCLI := outs[testkit.StatusSurfaceCLI]
	mcp, okMCP := outs[testkit.StatusSurfaceMCP]
	if !okCLI || !okMCP {
		t.Fatalf("%s came back on %d surfaces; want both", what, len(outs))
	}
	for _, o := range []testkit.MatrixOutcome{cli, mcp} {
		if !o.Refused || o.Page != nil {
			t.Fatalf("%s on %s: refused %v with page %v; want a refusal and no page", what, o.Surface, o.Refused, o.Page != nil)
		}
	}
	if cli.CLI.Stdout != "" {
		t.Errorf("%s on cli: stdout %q; want nothing beside the refusal", what, cli.CLI.Stdout)
	}
	if mcp.MCP.StructuredContent != nil {
		t.Errorf("%s on mcp: structured content beside the refusal", what)
	}
	for _, o := range []testkit.MatrixOutcome{cli, mcp} {
		if reason := queryRefusalReason(o); !reasonOrItsTimeout(reason, want) {
			t.Errorf("%s on %s: refusal %q; want %q, bare or in its timeout form", what, o.Surface, reason, want)
		}
	}
	stderr := []byte(cli.CLI.Stderr)
	assertCLIRefusalReasonBytes(t, stderr, cli.Text)
	assertCLIRequestIDLinePresent(t, stderr, cli.Text)
	assertMCPRefusalReasonAndAdjacentID(t, mcp.MCP, queryRefusalReason(mcp))
}

// TestProbeDeadline_QueryRefusalLogging keeps one actual attempt per surface,
// whether load produces the expected refusal or an outranking DB timeout.
// Exact bare/mixed-timeout assertion coverage is scripted below.
func TestProbeDeadline_QueryRefusalLogging(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=",
		config.TEIEndpointEnvVar + "=" + tei.URL,
		config.QueryLogEnvVar + "=" + config.QueryLogOn,
	})
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	req := testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "semantic"}
	for _, tc := range []struct {
		name string
		hang bool
	}{
		{"fast failing probe", false},
		{"hung probe", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
			defer cancel()
			defer tei.SetHang(false)
			tei.SetHang(tc.hang)
			var outs map[string]testkit.MatrixOutcome
			rows := addedQueryLogRows(t, ctx, h.StateDir, func() {
				cli := d.QueryCLI(t, ctx, req)
				mcp := d.QueryMCP(t, ctx, req)
				outs = map[string]testkit.MatrixOutcome{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}
			})
			attempts := []testkit.MatrixOutcome{outs[testkit.StatusSurfaceCLI], outs[testkit.StatusSurfaceMCP]}
			assertProbeQueryRows(t, ctx, h.StateDir, req, rows, attempts)
			for _, o := range attempts {
				if !o.Refused || o.Page != nil || o.CLI.Stdout != "" || (o.MCP != nil && o.MCP.StructuredContent != nil) {
					t.Fatalf("%s: want refusal without a page or payload", o.Surface)
				}
				reason := assertPlacementProbeReason(t, queryRefusalReason(o))
				if tc.hang && reason == availability.ReasonEmbedderDown {
					t.Errorf("%s: hung probe returned the bare reason", o.Surface)
				}
			}
		})
	}
}

// Script the reason combinations so load cannot erase the bare/timeout
// distinction. Logging/placement accepts a DB timeout without another query;
// the embedder-specific functional assertion must still reject it.
func TestProbeDeadline_QueryRefusalControls(t *testing.T) {
	t.Parallel()
	bare := availability.ReasonEmbedderDown
	for _, tc := range []struct {
		name, cli, mcp              string
		failEmbedder, failPlacement bool
	}{
		{"bare reasons", bare, bare, false, false},
		{"both timeout reasons", probeTimeoutReasons[1], probeTimeoutReasons[1], false, false},
		{"CLI timeout MCP bare", probeTimeoutReasons[1], bare, false, false},
		{"CLI bare MCP timeout", bare, probeTimeoutReasons[1], false, false},
		{"outranking DB timeout", probeTimeoutReasons[0], probeTimeoutReasons[0], true, false},
		{"genuine DB failure", availability.ReasonDatabaseUnavailable, availability.ReasonDatabaseUnavailable, true, true},
		{"unrelated failure", availability.ReasonChunkerDown, availability.ReasonChunkerDown, true, true},
		{"wrong timeout duration", availability.FormatTimeoutReason(bare, time.Second), bare, true, true},
		{"malformed reason suffix", bare, bare + ": unexpected", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			outs := map[string]testkit.MatrixOutcome{
				testkit.StatusSurfaceCLI: scriptedProbeRefusal(t, testkit.StatusSurfaceCLI, tc.cli),
				testkit.StatusSurfaceMCP: scriptedProbeRefusal(t, testkit.StatusSurfaceMCP, tc.mcp),
			}
			failures := captureProbeAssertions(t, func(tb testing.TB) { assertEmbedderRefusal(tb, tc.name, outs) })
			if (len(failures) != 0) != tc.failEmbedder {
				t.Errorf("embedder assertion failures = %v; want failure %v", failures, tc.failEmbedder)
			}
			failures = captureProbeAssertions(t, func(tb testing.TB) {
				cli, mcp := outs[testkit.StatusSurfaceCLI], outs[testkit.StatusSurfaceMCP]
				cliReason := placementCLIProbeReason(tb, []byte(cli.CLI.Stderr))
				mcpReason := placementMCPProbeReason(tb, mcp.MCP)
				if cliReason != tc.cli || mcpReason != tc.mcp {
					t.Error("placement helper changed the actual refusal reason")
				}
				assertCLIRequestIDLinePresent(tb, []byte(cli.CLI.Stderr), cliReason)
				assertMCPRefusalReasonAndAdjacentID(tb, mcp.MCP, mcpReason)
			})
			if (len(failures) != 0) != tc.failPlacement {
				t.Errorf("single-call placement failures = %v; want failure %v", failures, tc.failPlacement)
			}
		})
	}
}

func scriptedProbeRefusal(t *testing.T, surface, reason string) testkit.MatrixOutcome {
	t.Helper()
	id := newPlacementRequestID(t)
	o := testkit.MatrixOutcome{Surface: surface, Refused: true, Text: reason}
	if surface == testkit.StatusSurfaceCLI {
		o.CLI = testkit.CLIOutcome{ExitCode: 1, Stderr: cliRequestIDLinePrefix + id + "\n" + testkit.CLIRefusalPrefix + reason + "\n"}
	} else {
		o.Text += mcpRequestIDLineSep + id
		o.MCP = &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: o.Text}}}
	}
	return o
}

// TestProbeDeadline_ServedPagesRecovery counts actual queries and persisted
// rows through the same seam servedPages uses. Keep CLI's probe hung until
// its timeout is observed, even if DB timeouts outrank it first, then recover.
// Every successful surface must retain its page and request ID without replay.
func TestProbeDeadline_ServedPagesRecovery(t *testing.T) {
	t.Parallel()
	h, tei := startProbeQueryHarness(t, true)
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
	defer cancel()
	defer tei.SetHang(false)
	req := testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "semantic"}
	calls := map[string]int{}
	succeeded := map[string]bool{}
	sawEmbedderTimeout := false
	var attempts []testkit.MatrixOutcome
	var pages map[string]*core.Page
	var failures []string
	rows := addedQueryLogRows(t, ctx, h.StateDir, func() {
		failures = captureProbeAssertions(t, func(tb testing.TB) {
			pages = servedPagesBySurface(tb, ctx, "recovering semantic query", func(surface string) testkit.MatrixOutcome {
				calls[surface]++
				if succeeded[surface] {
					t.Fatalf("successful %s query was replayed: %v", surface, calls)
				}
				hung := surface == testkit.StatusSurfaceCLI && !sawEmbedderTimeout
				tei.SetHang(hung)
				o := matrixQuery(t, ctx, d, surface, req)
				attempts = append(attempts, o)
				if o.Refused {
					reason := queryRefusalReason(o)
					if reason != probeTimeoutReasons[0] && reason != probeTimeoutReasons[1] {
						t.Errorf("%s: unexpected query refusal %q", surface, reason)
					}
					if hung && reason == probeTimeoutReasons[1] {
						sawEmbedderTimeout = true
					}
				} else if o.Page != nil {
					succeeded[surface] = true
					if len(o.Page.Results) == 0 {
						t.Errorf("%s recovered query returned no fixture results", surface)
					}
					if hung {
						t.Error("query succeeded while the embedder probe was hung")
					}
				}
				return o
			})
		})
	})
	assertProbeQueryRows(t, ctx, h.StateDir, req, rows, attempts)
	if !sawEmbedderTimeout {
		t.Error("never observed the induced real embedder probe timeout")
	}
	if len(failures) != 0 || len(pages) != 2 {
		t.Errorf("recovering query failed: %v; pages = %d, want 2", failures, len(pages))
	}
	for _, o := range attempts {
		if o.Page != nil && pages[o.Surface] != o.Page {
			t.Errorf("%s successful page was discarded/replayed", o.Surface)
		}
	}
	for _, surface := range matrixSurfaces {
		if !succeeded[surface] {
			t.Errorf("%s never returned a successful page", surface)
		}
	}
	t.Logf("actual query attempts = %v; exactly %d query_log rows; induced timeout observed = %v", calls, len(rows), sawEmbedderTimeout)
}

// Force actual timeouts on both legs of a cross-surface cursor chain. Fresh
// captures count every attempt; refused continuations preserve the whole row
// and result prefix. Capture OFF checks the entire tables after every request.
func TestProbeDeadline_LoggedQueryRecovery(t *testing.T) {
	t.Parallel()
	for _, capture := range []bool{true, false} {
		t.Run(fmt.Sprintf("capture=%v", capture), func(t *testing.T) {
			t.Parallel()
			h, tei := startProbeQueryHarness(t, capture)
			defer tei.SetHang(false)
			ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
			defer cancel()
			d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
			k := continuationKPageSize
			req := testkit.SurfaceRequest{Mode: "browse", Source: testkit.SourceSlackfake, Scope: testkit.ChannelSecTriageRing, K: &k}
			var freshAttempts []testkit.MatrixOutcome
			recoverQuery := func(surface string, req testkit.SurfaceRequest, chainID string) *core.Page {
				var success *core.Page
				sawTimeout, attempts := false, 0
				out := loggedQueryUntilProbesAnswer(t, ctx, h.StateDir, capture, chainID, func() testkit.MatrixOutcome {
					if success != nil {
						t.Fatal("logged helper replayed a successful query")
					}
					before := readQueryAttemptLog(t, ctx, h.StateDir)
					tei.SetHang(!sawTimeout)
					o := matrixQuery(t, ctx, d, surface, req)
					attempts++
					if chainID == "" {
						freshAttempts = append(freshAttempts, o)
					} else if queryAttemptID(t, o) != chainID {
						t.Fatal("continuation changed its original request ID")
					}
					after := readQueryAttemptLog(t, ctx, h.StateDir)
					if !capture && (len(after.rows) != 0 || after.totalResults != 0) {
						t.Fatal("capture OFF persisted an attempted query")
					}
					if o.Refused {
						if chainID != "" && !reflect.DeepEqual(before, after) {
							t.Fatal("refused continuation changed its row, latency or result prefix")
						}
						reason := queryRefusalReason(o)
						if reason != probeTimeoutReasons[0] && reason != probeTimeoutReasons[1] {
							t.Fatalf("unexpected recovery refusal: %q", reason)
						}
						sawTimeout = sawTimeout || reason == probeTimeoutReasons[1]
					} else {
						if !sawTimeout {
							t.Fatal("query succeeded before the induced embedder timeout")
						}
						success = requirePage(t, "recovered attempt", o)
					}
					return o
				})
				page := requirePage(t, "logged recovery", out)
				if !sawTimeout || page != success || len(page.Results) == 0 {
					t.Fatal("recovery lost its first successful page or never observed the induced timeout")
				}
				t.Logf("capture=%v %s chain=%q: retained success %s after %d actual attempts", capture, surface, chainID, *page.RequestID, attempts)
				return page
			}
			p1 := recoverQuery(testkit.StatusSurfaceMCP, req, "")
			if len(p1.Results) != k || !p1.HasMore || p1.NextCursor == nil || *p1.NextCursor == "" {
				t.Fatal("fixture must provide the first four results and a continuation")
			}
			before := readQueryAttemptLog(t, ctx, h.StateDir)
			if capture {
				assertProbeQueryRows(t, ctx, h.StateDir, req, before.rows, freshAttempts)
			}
			chainID := *p1.RequestID
			continuation := testkit.SurfaceRequest{Cursor: *p1.NextCursor}

			// A genuine outage is terminal, even with a good cursor waiting.
			// Load may first report probe timeouts; every such attempt is kept.
			tei.SetHang(false)
			tei.SetHealthy(false)
			terminal := false
			var last testkit.MatrixOutcome
			out := loggedQueryUntilProbesAnswer(t, ctx, h.StateDir, capture, chainID, func() testkit.MatrixOutcome {
				if terminal {
					t.Fatal("genuine embedder failure was retried")
				}
				last = matrixQuery(t, ctx, d, testkit.StatusSurfaceCLI, continuation)
				if !last.Refused || queryAttemptID(t, last) != chainID {
					t.Fatal("outage must refuse with the original chain ID")
				}
				reason := queryRefusalReason(last)
				terminal = reason == availability.ReasonEmbedderDown
				if !terminal && reason != probeTimeoutReasons[0] && reason != probeTimeoutReasons[1] {
					t.Fatalf("unexpected outage refusal: %q", reason)
				}
				if !reflect.DeepEqual(before, readQueryAttemptLog(t, ctx, h.StateDir)) {
					t.Fatal("genuine refusal changed the chain log")
				}
				return last
			})
			if !terminal || !reflect.DeepEqual(out, last) {
				t.Fatal("genuine fault was not returned unchanged")
			}
			if failures := captureProbeAssertions(t, func(tb testing.TB) { requirePage(tb, "genuine outage", out) }); len(failures) == 0 {
				t.Fatal("result assertion accepted a genuine outage")
			}
			tei.SetHealthy(true)
			p2 := recoverQuery(testkit.StatusSurfaceCLI, continuation, chainID)
			if p2.HasMore || len(p2.Results) != 3 || *p2.RequestID != chainID {
				t.Fatal("recovered continuation must retain the chain ID and its terminal three results")
			}
			after := readQueryAttemptLog(t, ctx, h.StateDir)
			if capture {
				if len(after.rows) != len(freshAttempts) {
					t.Fatalf("query_log rows=%d; want %d fresh attempts only", len(after.rows), len(freshAttempts))
				}
				for _, old := range before.rows {
					want := old
					if old.RequestID == chainID {
						want.ResultCount.Int64 += int64(len(p2.Results))
						want.HasMore.Bool = false
						results := after.results[old.ID]
						delivered := append(slices.Clone(p1.Results), p2.Results...)
						if len(results) != len(delivered) || !slices.Equal(results[:len(p1.Results)], before.results[old.ID]) {
							t.Fatal("continuation failed to append to the original result prefix")
						}
						for i, env := range delivered {
							if results[i] != (testkit.QueryResultEntry{QueryLogID: old.ID, Rank: int64(i + 1), ItemID: testkit.SmallestConstituentID(env), Score: env.Score}) {
								t.Fatalf("chain result %d differs from the delivered envelope", i)
							}
						}
					}
					if !slices.Contains(after.rows, want) {
						t.Fatal("continuation changed row identity, original surface, latency or unrelated metadata")
					}
				}
			}
		})
	}
}

// startProbeQueryHarness shares the settled TEI corpus for probe recovery tests.
func startProbeQueryHarness(t *testing.T, capture bool) (*testkit.ServeHarness, *testkit.FakeTEIServer) {
	t.Helper()
	captureSetting := config.QueryLogOn
	if !capture {
		captureSetting = config.QueryLogOff
	}
	tei := testkit.StartFakeTEIServer(t)
	stateDir := t.TempDir()
	testkit.WithConfigModel(t, stateDir, tei.ModelID())
	loaded := testkit.Load(t, testkit.Options{
		StateDir: stateDir,
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderTEI, TEIBaseURL: tei.URL},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker:  &testkit.ChunkerOptions{Kind: testkit.LLMFake},
	})
	testkit.DrainChunkQueue(t, loaded)
	testkit.DrainSummaryQueue(t, loaded)
	requireNoServeWork(t, loaded.Store)
	if err := loaded.Close(); err != nil {
		t.Fatal(err)
	}
	h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: []string{
		config.EmbedderEnvVar + "=",
		config.TEIEndpointEnvVar + "=" + tei.URL,
		config.QueryLogEnvVar + "=" + captureSetting,
	}})
	if err != nil {
		t.Fatal(err)
	}
	return h, tei
}

// assertProbeQueryRows matches every actual attempt to exactly one persisted
// row by the displayed ID, including refused attempts, and checks result and
// invocation logs independently. It never derives an expected row count from
// the log itself.
func assertProbeQueryRows(t *testing.T, ctx context.Context, stateDir string, req testkit.SurfaceRequest, rows []testkit.QueryLogEntry, attempts []testkit.MatrixOutcome) {
	t.Helper()
	if len(rows) != len(attempts) {
		t.Fatalf("query_log rows = %d; want exactly %d actual attempts", len(rows), len(attempts))
	}
	seen := map[string]bool{}
	for _, o := range attempts {
		var id, reason string
		if o.Refused {
			reason, _, _ = strings.Cut(o.Text, mcpRequestIDLineSep)
			if o.Surface == testkit.StatusSurfaceCLI {
				assertCLIRequestIDLinePresent(t, []byte(o.CLI.Stderr), reason)
				id, _ = cliRequestIDLineValue([]byte(o.CLI.Stderr))
			} else {
				assertMCPRefusalReasonAndAdjacentID(t, o.MCP, reason)
				_, id, _ = strings.Cut(o.Text, mcpRequestIDLineSep)
			}
		} else if o.Page != nil && o.Page.RequestID != nil {
			id = *o.Page.RequestID
		}
		if !testkit.WellFormedRequestID(id) || seen[id] {
			t.Fatalf("attempt %s request_id %q is absent, malformed or reused", o.Surface, id)
		}
		seen[id] = true
		matches := 0
		for _, row := range rows {
			if row.RequestID != id {
				continue
			}
			matches++
			if row.Surface != core.Surface(o.Surface) || row.Refused != o.Refused || !row.Text.Valid || row.Text.String != req.Text {
				t.Errorf("query_log row does not match %s attempt: %+v", o.Surface, row)
			}
			if row.RefusalReason.Valid != o.Refused || row.RefusalReason.String != reason {
				t.Errorf("logged refusal = %+v; want exact wire reason %q", row.RefusalReason, reason)
			}
			results, err := testkit.ReadQueryResultsStateDir(ctx, stateDir, row.ID)
			if err != nil {
				t.Fatal(err)
			}
			wantResults := 0
			if o.Page != nil {
				wantResults = len(o.Page.Results)
				if !row.ResultCount.Valid || row.ResultCount.Int64 != int64(wantResults) {
					t.Errorf("logged result_count = %+v; want %d", row.ResultCount, wantResults)
				}
				if !row.HasMore.Valid || row.HasMore.Bool != o.Page.HasMore {
					t.Errorf("logged has_more = %+v; want %v", row.HasMore, o.Page.HasMore)
				}
			} else if !row.ResultCount.Valid || row.ResultCount.Int64 != 0 || !row.HasMore.Valid || row.HasMore.Bool {
				t.Errorf("refused row result metadata = count:%+v has_more:%+v; want 0/false", row.ResultCount, row.HasMore)
			}
			if len(results) != wantResults {
				t.Fatalf("query_results rows = %d; want %d for %s", len(results), wantResults, id)
			}
			for i, result := range results {
				envelope := o.Page.Results[i]
				if result.QueryLogID != row.ID || result.Rank != int64(i+1) || result.ItemID != testkit.SmallestConstituentID(envelope) || result.Score != envelope.Score {
					t.Errorf("query_results[%d] = %+v; does not match delivered envelope for %s", i, result, id)
				}
			}
			t.Logf("%s request_id=%s refused=%v reason=%q: one query_log row, %d exact result rows", o.Surface, id, o.Refused, reason, len(results))
		}
		if matches != 1 {
			t.Errorf("request_id %s matched %d rows; want exactly 1", id, matches)
		}
	}
	invocations, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(invocations) != 0 {
		t.Errorf("invocation_log rows = %d; want 0 for core query outcomes", len(invocations))
	}
}

// TestProbeDeadline_ServedPagesControls injects the higher-precedence DB
// timeout that a fake sidecar cannot produce. It also rejects persistent
// timeout, bare faults, malformed reasons and a missing result page.
func TestProbeDeadline_ServedPagesControls(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		surface     string
		reasons     []string
		payload     bool
		cancelled   bool
		wantFailure bool
		wantCalls   int
	}{
		{"database timeout then recovery", testkit.StatusSurfaceCLI, []string{probeTimeoutReasons[0]}, false, false, false, 2},
		{"embedder timeout then recovery", testkit.StatusSurfaceMCP, []string{probeTimeoutReasons[1]}, false, false, false, 2},
		{"multiple timeouts then recovery", testkit.StatusSurfaceCLI, []string{probeTimeoutReasons[0], probeTimeoutReasons[1]}, false, false, false, 3},
		{"persistent timeout at bound", testkit.StatusSurfaceCLI, []string{probeTimeoutReasons[0]}, false, true, true, 1},
		{"genuine database failure", testkit.StatusSurfaceCLI, []string{availability.ReasonDatabaseUnavailable}, false, false, true, 1},
		{"genuine embedder failure", testkit.StatusSurfaceMCP, []string{availability.ReasonEmbedderDown}, false, false, true, 1},
		{"wrong timeout duration", testkit.StatusSurfaceCLI, []string{availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, time.Second)}, false, false, true, 1},
		{"missing page is not a timeout", testkit.StatusSurfaceCLI, []string{""}, false, false, true, 1},
		{"CLI timeout with payload", testkit.StatusSurfaceCLI, []string{probeTimeoutReasons[0]}, true, false, true, 1},
		{"MCP timeout with payload", testkit.StatusSurfaceMCP, []string{probeTimeoutReasons[0]}, true, false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelled {
				cancel()
			}
			calls := map[string]int{}
			successes := map[string]*core.Page{}
			var pages map[string]*core.Page
			failures := captureProbeAssertions(t, func(tb testing.TB) {
				pages = servedPagesBySurface(tb, ctx, tc.name, func(surface string) testkit.MatrixOutcome {
					calls[surface]++
					if successes[surface] != nil {
						t.Fatal("successful query was replayed")
					}
					if surface == tc.surface && calls[surface] <= len(tc.reasons) {
						reason := tc.reasons[calls[surface]-1]
						if reason == "" {
							return testkit.MatrixOutcome{Surface: surface}
						}
						o := scriptedProbeRefusal(t, surface, reason)
						if tc.payload {
							if surface == testkit.StatusSurfaceCLI {
								o.CLI.Stdout = "unexpected payload"
							} else {
								o.MCP.StructuredContent = map[string]any{"unexpected": true}
							}
						}
						return o
					}
					id := newPlacementRequestID(t)
					successes[surface] = &core.Page{RequestID: &id}
					return testkit.MatrixOutcome{Surface: surface, Page: successes[surface]}
				})
			})
			if (len(failures) != 0) != tc.wantFailure {
				t.Errorf("assertion failures = %v; want failure %v", failures, tc.wantFailure)
			}
			if calls[tc.surface] != tc.wantCalls || calls[other(tc.surface)] != 1 {
				t.Errorf("query calls = %v; want %s %d, other surface 1", calls, tc.surface, tc.wantCalls)
			}
			if !tc.wantFailure {
				for surface, page := range successes {
					if pages[surface] != page {
						t.Errorf("%s successful page/ID was replaced", surface)
					}
				}
			}
		})
	}
}

// walkAcross runs req on surface first and replays each page's cursor
// on the other surface from the page before, until a page reports no
// more. Every page must be served.
func walkAcross(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment, first string, req testkit.SurfaceRequest) []*core.Page {
	t.Helper()
	surface := first
	var pages []*core.Page
	for len(pages) < degradedMaxPages {
		p := requirePage(t, fmt.Sprintf("chain page %d", len(pages)+1), degradedQuery(t, ctx, d, surface, req, ""))
		pages = append(pages, p)
		if !p.HasMore || p.NextCursor == nil {
			return pages
		}
		req = testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: req.Caller}
		surface = other(surface)
	}
	t.Fatalf("chain longer than %d pages", degradedMaxPages)
	return nil
}

// assertChain checks a walked chain against the one-page read whole:
// more than one page, no item twice, no empty page, has_more and a
// cursor on every page but the last and on neither there, and the union
// of the pages' items equal to whole's.
func assertChain(t *testing.T, what string, pages []*core.Page, whole *core.Page) {
	t.Helper()
	if len(pages) < 2 {
		t.Fatalf("%s: %d page(s); want a chain of several (premise)", what, len(pages))
	}
	seen := map[int64]bool{}
	for i, p := range pages {
		last := i == len(pages)-1
		if len(p.Results) == 0 {
			t.Errorf("%s page %d is empty", what, i+1)
		}
		if p.HasMore == last || (p.NextCursor == nil) != last {
			t.Errorf("%s page %d of %d: has_more %v, cursor present %v; want both on every page but the last", what, i+1, len(pages), p.HasMore, p.NextCursor != nil)
		}
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				if seen[c.ItemID] {
					t.Errorf("%s: item %d delivered twice", what, c.ItemID)
				}
				seen[c.ItemID] = true
			}
		}
	}
	if want := constituentIDs(whole); !maps.Equal(seen, want) {
		t.Errorf("%s: chain reached items %v; want the one-page read's %v", what, slices.Sorted(maps.Keys(seen)), slices.Sorted(maps.Keys(want)))
	}
}

// TestStatus_EmbedderDown_ConnectorDeployment is the connector-deployment
// row (see the file comment): an enforced JSONL connector deployment with
// the embedder down, read by its accepted bot.
func TestStatus_EmbedderDown_ConnectorDeployment(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetEmbedOutage(true)
	d := startDegraded(t, tei, false)
	bot := d.AcceptedBot
	visibleToken, hiddenToken := testkit.JSONLTokenChannelOne, testkit.JSONLTokenChannelTwo
	if !slices.Contains(testkit.DegradedAcceptedBot.VisibleTokens(), visibleToken) || slices.Contains(testkit.DegradedAcceptedBot.VisibleTokens(), hiddenToken) {
		t.Fatalf("premise: the accepted bot sees %q; want %q and not %q", testkit.DegradedAcceptedBot.VisibleTokens(), visibleToken, hiddenToken)
	}

	t.Run("while_down", func(t *testing.T) {
		t.Run("AC3_status_lists_browse_and_lexical_as_served", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			assertDegradedStatus(t, degradedStatus(t, ctx, d, bot))
			// A database timeout would replace the embedder-only outage
			// and with it the served-modes line: read the table again
			// while it shows a probe's timeout result.
			table, err := cliStatusOutputUntilProbesAnswer(t, ctx, d.CLI, false, bot)
			if err != nil {
				t.Fatalf("recall status: %v", err)
			}
			if !slices.Contains(strings.Split(string(table), "\n"), testkit.StatusTableQueryModesServedDegradedLine) {
				t.Errorf("recall status table has no line %q:\n%s", testkit.StatusTableQueryModesServedDegradedLine, table)
			}
		})

		// AC1's reads run alone on d: its subtests are parallel only
		// among themselves, and every sibling that is parallel waits
		// for while_down's body to return.
		embedBefore := d.TEI.EmbedRequests()
		t.Run("AC1_browse_and_lexical_are_served", func(t *testing.T) {
			t.Run("browse_reaches_the_visible_conversations", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "browse", degradedRequest(coretype.RetrievalModeBrowse, "", degradedSinglePageK, bot)) {
					if p.HasMore {
						t.Errorf("%s: browse at k=%d reports has_more", s, degradedSinglePageK)
					}
					if got, want := d.Tokens(t, p), testkit.DegradedAcceptedBot.VisibleTokens(); !slices.Equal(got, want) {
						t.Errorf("%s: browse reached %q; want the visible %q", s, got, want)
					}
				}
			})
			t.Run("lexical_finds_a_visible_token", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, visibleToken, degradedSinglePageK, bot)) {
					if got, want := d.Tokens(t, p), []string{visibleToken}; !slices.Equal(got, want) {
						t.Errorf("%s: lexical reached %q; want %q", s, got, want)
					}
					if got, want := constituentIDs(p), itemIDs(d.ConversationItems(testkit.JSONLChannelOne)...); !maps.Equal(got, want) {
						t.Errorf("%s: lexical reached items %v; want the conversation's %v", s, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
					}
				}
			})
			t.Run("lexical_does_not_return_another_conversations_token", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for s, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, hiddenToken, degradedSinglePageK, bot)) {
					if len(p.Results) != 0 || p.HasMore {
						t.Errorf("%s: lexical for a conversation the bot is not in returned %d results, has_more %v; want an empty page", s, len(p.Results), p.HasMore)
					}
				}
			})
		})

		t.Run("AC1_browse_and_lexical_make_no_embedder_call", func(t *testing.T) {
			if got := d.TEI.EmbedRequests(); got != embedBefore {
				t.Errorf("the embedder got %d embed request(s) across the browse and lexical reads; want none", got-embedBefore)
			}
		})

		t.Run("AC2_semantic_hybrid_and_unspecified_mode_are_refused", func(t *testing.T) {
			for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid, coretype.RetrievalModeUnspecified} {
				name := string(mode)
				if mode == coretype.RetrievalModeUnspecified {
					name = "text_with_no_mode"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					ctx := stepContext(t)
					assertEmbedderRefusal(t, name, embedderRefusals(t, ctx, d, degradedRequest(mode, visibleToken, degradedChainK, bot)))
				})
			}
		})

		t.Run("lexical_chain_by_cursor_across_surfaces", func(t *testing.T) {
			for _, first := range matrixSurfaces {
				t.Run("issued_on_"+first, func(t *testing.T) {
					t.Parallel()
					ctx := stepContext(t)
					whole := requirePage(t, "one-page lexical", degradedQuery(t, ctx, d, first, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedSinglePageK, bot), ""))
					pages := walkAcross(t, ctx, d, first, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedChainK, bot))
					assertChain(t, "lexical chain", pages, whole)
				})
			}
		})

		t.Run("browse_chain_by_cursor_across_surfaces", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			whole := requirePage(t, "one-page browse", degradedQuery(t, ctx, d, testkit.StatusSurfaceMCP, degradedRequest(coretype.RetrievalModeBrowse, "", degradedSinglePageK, bot), ""))
			pages := walkAcross(t, ctx, d, testkit.StatusSurfaceMCP, degradedRequest(coretype.RetrievalModeBrowse, "", degradedChainK, bot))
			assertChain(t, "browse chain", pages, whole)
		})

		t.Run("other_operations_keep_working", func(t *testing.T) {
			t.Run("poster_list_and_get", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				for _, req := range []testkit.PosterRequest{
					{Op: testkit.PosterOpList},
					{Op: testkit.PosterOpGet, PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne)},
				} {
					results := d.Posters(t, ctx, req, bot)
					for s, r := range results {
						if r.Rejected() || (r.Page == nil && r.Record == nil) || (r.Page != nil && len(r.Page.Results) == 0) {
							t.Errorf("%s poster %s: rejected %v, %s%s; want a non-empty result", s, req.Op, r.Rejected(), r.Output, r.ErrText)
						}
					}
					if err := testkit.CheckPosterEquivalence(results); err != nil {
						t.Errorf("poster %s: %v", req.Op, err)
					}
				}
			})
			t.Run("annotate_a_visible_item", func(t *testing.T) {
				t.Parallel()
				ctx := stepContext(t)
				items := d.ConversationItems(testkit.JSONLChannelOne)
				if len(items) == 0 {
					t.Fatalf("premise: no prepared item in the bot's member conversation")
				}
				ref := testkit.AnnotateByID(items[0])
				for s, o := range d.Annotate(t, ctx, ref, bot) {
					assertMatrixRefusal(t, "bot annotate on "+s, o, core.RefusalAdminCallerRequired, testkit.DegradedAcceptedBot.Poster, d.Secrets.AdminSecret)
				}
				outs := d.Annotate(t, ctx, ref, d.Admin())
				if len(outs) != len(matrixSurfaces) {
					t.Fatalf("admin annotate came back on %d surfaces; want %d", len(outs), len(matrixSurfaces))
				}
				for s, o := range outs {
					if o.Refused {
						t.Errorf("%s: admin annotate refused %q; want it accepted", s, o.Text)
					}
				}
			})
		})
	})

	// End the embed outage after the while-down reads, so the spanning
	// chain below changes only /info availability. Runtime health checks
	// do not submit embedding requests.
	d.TEI.SetEmbedOutage(false)

	// Last, alone: it flips the health switch the reads above rely on.
	t.Run("lexical_chain_spanning_the_outage", func(t *testing.T) {
		ctx := stepContext(t)
		req := degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedChainK, bot)
		d.TEI.SetHealthy(true)
		waitQueryState(t, ctx, d, bot, availability.StateOperational)
		first := requirePage(t, "page 1 with the embedder up", degradedQuery(t, ctx, d, testkit.StatusSurfaceMCP, req, ""))
		if !first.HasMore || first.NextCursor == nil {
			t.Fatalf("premise: page 1 at k=%d ends the chain", degradedChainK)
		}
		d.TEI.SetHealthy(false)
		waitQueryState(t, ctx, d, bot, availability.StateNotOperational)
		rest := walkAcross(t, ctx, d, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Cursor: *first.NextCursor, Caller: bot})
		whole := requirePage(t, "one-page lexical while down", degradedQuery(t, ctx, d, testkit.StatusSurfaceCLI, degradedRequest(coretype.RetrievalModeLexical, degradedChainText(), degradedSinglePageK, bot), ""))
		assertChain(t, "lexical chain spanning the outage", append([]*core.Page{first}, rest...), whole)
	})
}

// TestStatus_EmbedderDown_ConnectorDeploymentDisabled is the rule in
// disabled mode (enforce: false), still a connector deployment: one
// surface pair per property.
func TestStatus_EmbedderDown_ConnectorDeploymentDisabled(t *testing.T) {
	t.Parallel()
	d := startDegraded(t, testkit.StartFakeTEIServer(t), true)
	bot := d.AcceptedBot

	t.Run("status_lists_browse_and_lexical_as_served", func(t *testing.T) {
		t.Parallel()
		assertDegradedStatus(t, degradedStatus(t, stepContext(t), d, bot))
	})
	t.Run("lexical_is_served", func(t *testing.T) {
		t.Parallel()
		for s, p := range servedPages(t, stepContext(t), d, "lexical", degradedRequest(coretype.RetrievalModeLexical, testkit.JSONLTokenChannelOne, degradedSinglePageK, bot)) {
			if len(p.Results) == 0 {
				t.Errorf("%s: lexical returned an empty page; want the token's items", s)
			}
		}
	})
	t.Run("semantic_is_refused_with_the_embedder_reason", func(t *testing.T) {
		t.Parallel()
		assertEmbedderRefusal(t, "semantic", embedderRefusals(t, stepContext(t), d, degradedRequest(coretype.RetrievalModeSemantic, testkit.JSONLTokenChannelOne, degradedChainK, bot)))
	})
}
