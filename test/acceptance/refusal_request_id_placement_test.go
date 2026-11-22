package acceptance

// acceptance: refusal request-id PLACEMENT across both
// surfaces.
//
// # Contract under test
//
// When a query is refused, every surface echoes the refusal request-id
// ADJACENT to — never inside — the byte-identical reason string, and
// omits the id entirely when it is empty:
//
//   - CLI: the exact reason constant reaches stderr byte-identical
//     (cobra renders "Error: <reason>"), PLUS a SEPARATE stderr line
//     `request_id: <uuid>`. The id is NOT embedded in the reason line.
//     Empty id → no request_id line at all.
//   - MCP: a single IsError=true TextContent whose text is the bare
//     reason followed by a newline-separated `request_id: <uuid>` line
//     in the SAME content block. Empty id → payload byte-identical to
//     the bare reason.
//
// # How the refusal is induced
//
// This file reuses the established refusal harness: a real `recall
// serve` subprocess (startStatusHarness) wired to a FakeTEIServer.
// SetHealthy(false) makes the embedder tier probe genuinely fail, so
// the pre-dispatch gate refuses every query with
// availability.ReasonEmbedderDown across both surfaces. Reason
// bytes are pinned exactly against the availability constant; the id is
// asserted for placement (adjacency) and shape (testkit UUID helper),
// never for a specific value.
//
// # The empty-id omission case (Required)
//
// A pre-feature cursor carries no request-id: CursorPayload.RequestID is
// an additive, omitempty v1 field, so a token built by the internal/core
// codec with an empty RequestID is byte-shaped exactly like one minted
// before the feature and decodes to the empty id on continuation. We
// build such a browse-mode cursor directly via core.EncodeCursor (the
// "pre-feature cursor built via internal/core codec" seam), then continue
// it against the down embedder. The gate refuses the continuation
// BEFORE any retrieval runs, and the refusal echoes the cursor's id —
// empty — so every surface must OMIT the id: CLI emits no request_id
// stderr line, MCP's payload is byte-identical to the bare reason.
// Absence is asserted explicitly.
//
// # Caller refusals in a connector deployment
//
// The second half of this file runs `recall serve` on a connector
// deployment (the connector fixture, fake sidecars only) with a
// secrets file holding a run-time admin secret (ServeOptions.Secrets).
// The admin secret, and the wrong secret, are declared only through the
// named-variable form (testkit.CallerEnv), never on argv. Pinned:
//
//   - "caller identity missing", "caller not recognized" (a poster ID)
//     and a wrong secret on both surfaces: no CLI request_id line, and
//     the MCP text is the bare reason;
//   - logging on: each refused fresh query writes exactly one refused
//     query_log row per surface, with a well-formed request_id (never
//     shown on the surface) and the refusal text as reason, and no
//     query_results rows; a refused continuation writes none;
//   - logging off on serve: an MCP caller refusal writes no row;
//   - embedder down: undeclared is refused "caller identity missing"
//     (the caller check runs before the availability gate), while admin
//     gets the availability refusal with the placement pinned above;
//   - a config-error refusal (CLI only: serve refuses to start) writes
//     no row while logging is on, for undeclared, unknown and admin
//     callers alike: nothing is written under an invalid config.
//
// Refusal bytes, modes, sessions and the invocation log are the
// caller-refusal acceptance test's; this file pins placement and rows.

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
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

const (
	// refusalIDPlacementQueryText is the ranked-mode text payload. Its
	// content is irrelevant — the gate refuses BEFORE mode
	// dispatch — but a non-empty value keeps the semantic request valid
	// up to the gate.
	refusalIDPlacementQueryText = "hello"

	// refusalIDPlacementMCPTimeout bounds a single MCP round-trip.
	refusalIDPlacementMCPTimeout = 10 * time.Second

	// refusalIDPlacementCLITimeout bounds a single CLI subprocess.
	refusalIDPlacementCLITimeout = 20 * time.Second

	// cliRequestIDLinePrefix is the CLI's dedicated stderr line prefix
	// (cmd/recall/query.go). Named so the assertion never carries a bare
	// literal and a rename is a one-line change.
	cliRequestIDLinePrefix = "request_id: "

	// mcpRequestIDLineSep is the MCP adjacency separator: the reason and
	// the request_id line share one TextContent, newline-joined
	// (internal/mcp/server.go).
	mcpRequestIDLineSep = "\nrequest_id: "
)

// TestRefusalRequestID_Placement_AllSurfaces drives a genuine
// embedder-down refusal on both surfaces and pins the id
// placement contract, then the empty-id omission case.
func TestRefusalRequestID_Placement_AllSurfaces(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	// Down from the start: startup routes to embedder-down (the model
	// check never runs against a 503 /info), and every query — fresh or
	// a pre-feature-cursor continuation — trips the gate.
	tei.SetHealthy(false)
	llama := testkit.StartFakeLlamaServer(t)

	// Force the real TEI tier so the subprocess-side probe genuinely
	// health-checks against the down fake.
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=", // clear the fake-tier default
		config.TEIEndpointEnvVar + "=" + tei.URL,
		config.LLMEndpointEnvVar + "=" + llama.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// -----------------------------------------------------------------
	// Part 1: fresh-query refusal — id present and ADJACENT on every
	// surface. A fresh query always mints an id.
	// -----------------------------------------------------------------
	t.Run("id_present_adjacent", func(t *testing.T) {
		t.Run("cli", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementCLITimeout)
			defer runCancel()
			stderr := rawCLIQueryStderr(t, runCtx, h, refusalIDPlacementQueryText)
			wantReason := placementCLIProbeReason(t, stderr)
			assertCLIRefusalReasonBytes(t, stderr, wantReason)
			assertCLIRequestIDLinePresent(t, stderr, wantReason)
		})

		t.Run("mcp", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementMCPTimeout)
			defer runCancel()
			res := callRefusalMCPQuery(t, runCtx, h, refusalIDPlacementQueryText)
			wantReason := placementMCPProbeReason(t, res)
			assertMCPRefusalReasonAndAdjacentID(t, res, wantReason)
		})
	})

	// -----------------------------------------------------------------
	// Part 2: empty-id omission — a refused pre-feature-cursor
	// continuation carries NO id on any surface.
	// -----------------------------------------------------------------
	t.Run("empty_id_omitted_on_prefeature_cursor", func(t *testing.T) {
		// A browse-mode pre-feature cursor built directly via the codec.
		// Continuing it trips the gate (embedder down); the refusal
		// echoes the cursor's id — empty — so every surface must omit it.
		preFeatureCursor := mintPreFeatureCursor(t)

		t.Run("cli", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementCLITimeout)
			defer runCancel()
			stderr := rawCLIQueryCursorStderr(t, runCtx, h, preFeatureCursor)
			wantReason := placementCLIProbeReason(t, stderr)
			assertCLIRefusalReasonBytes(t, stderr, wantReason)
			assertCLINoRequestIDLine(t, stderr)
		})

		t.Run("mcp", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementMCPTimeout)
			defer runCancel()
			res := callRefusalMCPQueryCursor(t, runCtx, h, preFeatureCursor)
			wantReason := placementMCPProbeReason(t, res)
			assertMCPRefusalBareReasonNoID(t, res, wantReason)
		})
	})
}

// Placement and logging witnesses make exactly one attempt. Either the
// embedder's bare/timeout refusal or an outranking database timeout is a valid
// availability refusal; a bare database failure is not. Validate placement
// against that attempt's actual reason, without replaying or normalizing it.
func assertPlacementProbeReason(t testing.TB, reason string) string {
	t.Helper()
	if !reasonOrItsTimeout(reason, availability.ReasonEmbedderDown) &&
		reason != availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, availability.DefaultProbeTimeout) {
		t.Errorf("availability refusal %q; want embedder refusal or outranking database timeout", reason)
	}
	return reason
}

func placementCLIProbeReason(t testing.TB, stderr []byte) string {
	t.Helper()
	lines := strings.Split(strings.TrimRight(string(stderr), "\n"), "\n")
	return assertPlacementProbeReason(t, strings.TrimPrefix(lines[len(lines)-1], testkit.CLIRefusalPrefix))
}

func placementMCPProbeReason(t testing.TB, res *sdk.CallToolResult) string {
	t.Helper()
	reason, _, _ := strings.Cut(mcpText(res), mcpRequestIDLineSep)
	return assertPlacementProbeReason(t, reason)
}

// -----------------------------------------------------------------------
// Pre-feature cursor minting
// -----------------------------------------------------------------------

// mintPreFeatureCursor builds a browse-mode continuation cursor with NO
// request-id, exactly as a token minted before the feature would
// decode. CursorPayload.RequestID is an additive, omitempty v1 field, so
// encoding a payload whose RequestID is "" produces the pre-feature wire
// shape — and DecodeCursor yields the empty id. The payload carries a
// browse NormalizedQuery with MaxTotal well above Delivered so the
// continuation is NOT a quota-exhausted early return (which would emit an
// empty page WITHOUT reaching the gate); the gate refuses the
// continuation before any retrieval touches the (empty) keyset position.
func mintPreFeatureCursor(t *testing.T) string {
	t.Helper()
	return mintBrowseCursor(t, "")
}

// mintBrowseCursor builds the browse-mode continuation cursor described
// on mintPreFeatureCursor, carrying requestID ("" for the pre-feature
// shape), and checks that it decodes back to that id.
func mintBrowseCursor(t *testing.T, requestID string) string {
	return mintPlacementCursor(t, requestID, coretype.RetrievalModeBrowse)
}

func mintPlacementCursor(t *testing.T, requestID string, mode coretype.RetrievalMode) string {
	t.Helper()
	payload := &core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     mode,
			K:        1,
			MaxTotal: core.DefaultMaxTotal,
		},
		ReferenceTime: time.Now().UTC(),
		Delivered:     0, // quota = MaxTotal - 0 > 0 → reaches the gate
		// Position zero value: the keyset anchor is never consulted
		// because the gate refuses before retrieval runs.
		// An empty RequestID is the pre-feature shape.
		RequestID: requestID,
	}
	if mode != coretype.RetrievalModeBrowse {
		payload.Query.Text = refusalIDPlacementQueryText
	}
	token, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("encode browse cursor: %v", err)
	}
	// Guard the seam: the token MUST decode back to the given id (empty
	// for the pre-feature cursor), else the omission assertions would be
	// vacuous.
	rt, err := core.DecodeCursor(token)
	if err != nil {
		t.Fatalf("decode browse cursor: %v", err)
	}
	if rt.RequestID != requestID {
		t.Fatalf("browse cursor decodes to request-id %q, want %q; the omission cases would be vacuous", rt.RequestID, requestID)
	}
	return token
}

// Reuse exact per-attempt logging/placement checks for fresh off refusals and
// real on-state chains continued after restart. No successful payload is legal.
func assertSemanticOffRefusal(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, req testkit.SurfaceRequest, capture bool, chainID string) {
	t.Helper()
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	o := loggedQueryUntilProbesAnswer(t, ctx, h.StateDir, capture, chainID, func() testkit.MatrixOutcome { return matrixQuery(t, ctx, d, surface, req) })
	if !o.Refused || queryRefusalReason(o) != availability.ReasonSemanticSearchOff || o.Page != nil {
		t.Fatalf("%s wanted semantic-off refusal, got refused=%v reason=%q page=%+v", surface, o.Refused, queryRefusalReason(o), o.Page)
	}
}

func TestRefusalRequestID_SemanticOff(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
	testkit.WithSemanticSearchConfig(t, d.StateDir, "off", "")
	d.Start(t)
	ctx := t.Context()
	// Caller refusal still comes first and logs without exposing the ID.
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		var o testkit.MatrixOutcome
		rows := addedQueryLogRows(t, ctx, d.StateDir, func() {
			o = matrixQuery(t, ctx, d, surface, testkit.SurfaceRequest{Text: refusalIDPlacementQueryText})
		})
		if queryRefusalReason(o) != core.RefusalCallerIdentityMissing {
			t.Fatalf("%s caller precedence: %q", surface, queryRefusalReason(o))
		}
		shown := o.Text
		if surface == testkit.StatusSurfaceCLI {
			assertCLICallerRefusal(t, o.CLI, core.RefusalCallerIdentityMissing)
			shown = o.CLI.Stderr
		} else {
			assertMCPRefusalBareReasonNoID(t, o.MCP, core.RefusalCallerIdentityMissing)
		}
		assertOneRefusedRow(t, ctx, d.StateDir, rows, core.Surface(surface), core.RefusalCallerIdentityMissing, shown)
		// Input errors must not be replaced by the off reason or acquire an ID.
		for _, req := range []testkit.SurfaceRequest{
			{Text: refusalIDPlacementQueryText, K: ptr(0), Caller: d.Admin()},
			{Cursor: "invalid-cursor", Caller: d.Admin()},
		} {
			o := matrixQuery(t, ctx, d, surface, req)
			if !o.Refused || queryRefusalReason(o) == availability.ReasonSemanticSearchOff {
				t.Fatalf("%s validation precedence: %+v", surface, o)
			}
			want := "must be >= 1 (got 0)"
			if req.Cursor != "" {
				want = "cursor:"
			}
			if !strings.Contains(queryRefusalReason(o), want) {
				t.Fatalf("%s validation reason=%q; want %q", surface, queryRefusalReason(o), want)
			}
			if surface == testkit.StatusSurfaceCLI {
				assertCLINoRequestIDLine(t, []byte(o.CLI.Stderr))
			} else if strings.Contains(o.Text, mcpRequestIDLineSep) {
				t.Fatalf("validation returned request ID: %q", o.Text)
			}
		}
		// Old cursors did not carry an ID. The new off refusal must omit it.
		req := testkit.SurfaceRequest{Cursor: mintPlacementCursor(t, "", coretype.RetrievalModeSemantic), Caller: d.Admin()}
		if surface == testkit.StatusSurfaceCLI {
			out := runRefusedCLIOutcome(t, ctx, d.Serve, req, d.Secrets.AdminSecret)
			if out.Stdout != "" || out.Stderr != testkit.CLIRefusalPrefix+availability.ReasonSemanticSearchOff+"\n" {
				t.Fatalf("legacy off CLI: %+v", out)
			}
			assertCLINoRequestIDLine(t, []byte(out.Stderr))
		} else {
			assertMCPRefusalBareReasonNoID(t, runRefusedMCPResult(t, ctx, d.Serve, req, d.Secrets.AdminSecret), availability.ReasonSemanticSearchOff)
		}
	}
}

func TestRefusalRequestID_SemanticOffLoggingDisabled(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	testkit.WithSemanticSearchConfig(t, d.StateDir, "off", "")
	d.Start(t)
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		assertSemanticOffRefusal(t, t.Context(), d.Serve, surface, testkit.SurfaceRequest{Text: refusalIDPlacementQueryText, Caller: d.Admin()}, false, "")
	}
}

// No filesystem damage or lock race: the established DBFault controls the
// availability probe while a real MCP query goes through the shared gate.
func TestRefusalRequestID_DatabaseBeforeSemanticOff(t *testing.T) {
	t.Parallel()
	h := startInProcessStatusHarness(t, true)
	h.dbFault.SetDown(true)
	res := callRefusalMCPQuery(t, t.Context(), &testkit.ServeHarness{MCPURL: h.mcpURL}, refusalIDPlacementQueryText)
	assertMCPRefusalReasonAndAdjacentID(t, res, availability.ReasonDatabaseUnavailable)
	st, err := h.timeStatusMCP(t.Context(), testkit.ProbeBackstopTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if st.Query.Reason != availability.ReasonDatabaseUnavailable || st.SemanticSearch == nil || st.SemanticSearch.Reason != availability.ReasonSemanticSearchOff {
		t.Fatalf("off DB status: %+v", st)
	}
}

// -----------------------------------------------------------------------
// CLI raw runners + assertions
// -----------------------------------------------------------------------

// cliStderrMarker is the boundary testkit.RunCLI writes before the
// captured stderr in its error string
// ("recall query: <err>\n--- stderr ---\n<stderr>"). We split on it to
// recover the raw stderr bytes — RunCLI folds stderr into the error so
// the placement assertions can inspect the dedicated request_id line
// separately from cobra's "Error: <reason>" line, WITHOUT launching the
// CLI by hand: RunCLI builds the child's environment
// (testkit.HermeticRecallEnv plus the harness's entries) and checks it.
const cliStderrMarker = "--- stderr ---\n"

// rawCLIQueryStderr runs `recall query <text>` through testkit.RunCLI and
// returns raw stderr, asserting the run refused (non-nil error).
func rawCLIQueryStderr(t *testing.T, ctx context.Context, h *testkit.ServeHarness, text string) []byte {
	t.Helper()
	return runRefusedCLI(t, ctx, h, testkit.SurfaceRequest{Text: text})
}

// rawCLIQueryCursorStderr runs `recall query --cursor <token>`.
func rawCLIQueryCursorStderr(t *testing.T, ctx context.Context, h *testkit.ServeHarness, cursor string) []byte {
	t.Helper()
	return runRefusedCLI(t, ctx, h, testkit.SurfaceRequest{Cursor: cursor})
}

// runRefusedCLI runs the CLI query, asserts it refused, and returns the
// raw stderr bytes recovered from RunCLI's error string.
func runRefusedCLI(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) []byte {
	t.Helper()
	_, err := testkit.RunCLI(ctx, h, req)
	if err == nil {
		t.Fatal("CLI query: expected a refusal, got success")
	}
	msg := err.Error()
	idx := strings.Index(msg, cliStderrMarker)
	if idx < 0 {
		t.Fatalf("CLI query error missing stderr marker; cannot recover stderr: %v", err)
	}
	return []byte(msg[idx+len(cliStderrMarker):])
}

// assertCLIRefusalReasonBytes pins the reason bytes verbatim on stderr.
// cobra renders "Error: <reason>"; a substring check on the exact
// availability constant proves the reason reached stderr byte-identical.
func assertCLIRefusalReasonBytes(t testing.TB, stderr []byte, wantReason string) {
	t.Helper()
	if !bytes.Contains(stderr, []byte(wantReason)) {
		t.Errorf("CLI stderr does not carry reason %q byte-identical\n--- stderr ---\n%s", wantReason, stderr)
	}
}

// assertCLIRequestIDLinePresent pins the CLI placement: a
// dedicated `request_id: <uuid>` stderr line whose id is well-formed and
// is NOT embedded inside the reason line.
func assertCLIRequestIDLinePresent(t testing.TB, stderr []byte, wantReason string) {
	t.Helper()
	id, ok := cliRequestIDLineValue(stderr)
	if !ok {
		t.Fatalf("CLI stderr missing a %q line (adjacent id)\n--- stderr ---\n%s", cliRequestIDLinePrefix, stderr)
	}
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("CLI request_id %q is not a well-formed v4 UUID", id)
	}
	// Adjacency, not embedding: the id must not appear inside the reason
	// text. Assert the reason line (the one carrying wantReason) does not
	// also carry the id.
	for _, line := range strings.Split(string(stderr), "\n") {
		if strings.Contains(line, wantReason) && strings.Contains(line, id) {
			t.Errorf("CLI id %q is embedded in the reason line %q; the contract requires adjacency", id, line)
		}
	}
}

// assertCLINoRequestIDLine pins the empty-id omission: NO request_id
// stderr line at all.
func assertCLINoRequestIDLine(t *testing.T, stderr []byte) {
	t.Helper()
	if _, ok := cliRequestIDLineValue(stderr); ok {
		t.Errorf("CLI emitted a request_id line for an empty-id refusal; the contract requires omission\n--- stderr ---\n%s", stderr)
	}
}

// cliRequestIDLineValue extracts the id from a dedicated
// `request_id: <uuid>` stderr line, if one exists. The line is the WHOLE
// line (prefix + value) so a reason that merely mentions the substring
// "request_id:" inside cobra's Error line is not mistaken for it.
func cliRequestIDLineValue(stderr []byte) (string, bool) {
	for _, line := range strings.Split(string(stderr), "\n") {
		if strings.HasPrefix(line, cliRequestIDLinePrefix) {
			return strings.TrimPrefix(line, cliRequestIDLinePrefix), true
		}
	}
	return "", false
}

// -----------------------------------------------------------------------
// MCP runners + assertions
// -----------------------------------------------------------------------

// callRefusalMCPQuery calls recall_query with a fresh-query text.
func callRefusalMCPQuery(t *testing.T, ctx context.Context, h *testkit.ServeHarness, text string) *sdk.CallToolResult {
	t.Helper()
	return callRefusalMCP(t, ctx, h, withDefaultMCPIntent(map[string]any{"text": text}))
}

// callRefusalMCPQueryCursor calls recall_query resuming a cursor.
func callRefusalMCPQueryCursor(t *testing.T, ctx context.Context, h *testkit.ServeHarness, cursor string) *sdk.CallToolResult {
	t.Helper()
	return callRefusalMCP(t, ctx, h, map[string]any{"cursor": cursor})
}

// callRefusalMCP dials the MCP HTTP endpoint and calls recall_query with
// the given args, returning the raw result. Reuses the file-shared
// callMCPTool from upgrade_offline_window_refusal_test.go would couple
// timeouts; this file keeps its own dial for an independent budget.
func callRefusalMCP(t *testing.T, ctx context.Context, h *testkit.ServeHarness, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	session, err := testkit.DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		t.Fatalf("DialMCPHTTP: %v", err)
	}
	defer func() { _ = session.Close() }()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      "recall_query",
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("MCP recall_query CallTool: %v", err)
	}
	return res
}

// assertMCPRefusalReasonAndAdjacentID pins the MCP placement: a
// single IsError=true TextContent whose text is exactly
// `<reason>\nrequest_id: <uuid>` — the reason bytes verbatim, then a
// newline-separated request_id line in the SAME block, with a well-formed
// id NOT embedded in the reason.
func assertMCPRefusalReasonAndAdjacentID(t testing.TB, res *sdk.CallToolResult, wantReason string) {
	t.Helper()
	if !res.IsError {
		t.Fatalf("MCP recall_query: IsError=false; want a refusal (text=%q)", mcpText(res))
	}
	got := mcpText(res)
	if !strings.HasPrefix(got, wantReason) {
		t.Fatalf("MCP refusal text %q does not START with the reason %q byte-identical", got, wantReason)
	}
	rest := strings.TrimPrefix(got, wantReason)
	if !strings.HasPrefix(rest, mcpRequestIDLineSep) {
		t.Fatalf("MCP refusal text %q: reason is not followed by %q (adjacency)", got, mcpRequestIDLineSep)
	}
	id := strings.TrimPrefix(rest, mcpRequestIDLineSep)
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("MCP request_id %q is not a well-formed v4 UUID", id)
	}
	// The id must live AFTER the reason bytes, never inside them.
	if strings.Contains(wantReason, id) {
		t.Errorf("MCP id %q appears inside the reason %q; the contract requires adjacency", id, wantReason)
	}
}

// assertMCPRefusalBareReasonNoID pins the empty-id omission: the payload
// is BYTE-IDENTICAL to the bare reason — no newline, no request_id line.
func assertMCPRefusalBareReasonNoID(t *testing.T, res *sdk.CallToolResult, wantReason string) {
	t.Helper()
	if !res.IsError {
		t.Fatalf("MCP recall_query (empty-id): IsError=false; want a refusal (text=%q)", mcpText(res))
	}
	if got := mcpText(res); got != wantReason {
		t.Errorf("MCP empty-id refusal text = %q; want bare reason %q byte-identical (no id line)", got, wantReason)
	}
}

// -----------------------------------------------------------------------
// Caller refusals in a connector deployment
// -----------------------------------------------------------------------

const (
	// placementCallerVar is the variable a named-variable declaration
	// (testkit.CallerEnv) sets in the one CLI child; over MCP its value
	// is sent as the caller header. The admin secret and the wrong
	// secret travel only this way, never on argv.
	placementCallerVar = "RECALL_PLACEMENT_TEST_CALLER"

	// connectorPlacementTimeout bounds one connector-deployment test.
	connectorPlacementTimeout = 2 * time.Minute
)

// callerRefusalCase is one refused declaration and its fixed refusal
// text.
type callerRefusalCase struct {
	name   string
	caller testkit.SurfaceCaller
	want   string
}

// connectorCallerRefusalCases are the three refused declarations in a
// connector deployment with admin enabled: nothing declared, a poster ID
// and a run-time wrong secret (refused like the poster ID).
func connectorCallerRefusalCases(t *testing.T, h *testkit.ServeHarness) []callerRefusalCase {
	t.Helper()
	wrong := testkit.NewWrongSecret(t, h.Secrets.AdminSecret)
	return []callerRefusalCase{
		{"caller identity missing", testkit.SurfaceCaller{}, core.RefusalCallerIdentityMissing},
		{"poster id not recognized", testkit.CallerLiteral(testkit.ContractPosterID), core.RefusalCallerNotRecognized},
		{"wrong secret not recognized", testkit.CallerEnv(placementCallerVar, wrong.Reveal()), core.RefusalCallerNotRecognized},
	}
}

// placementAdmin declares secrets' admin secret through the named
// variable.
func placementAdmin(secrets *testkit.WrittenSecrets) testkit.SurfaceCaller {
	return testkit.CallerEnv(placementCallerVar, secrets.AdminSecret.Reveal())
}

// startConnectorPlacementServe starts serve on a fresh connector
// deployment (one JSONL instance whose source need not exist: no
// assertion reads its cycles) with a valid secrets file holding a fresh
// strong admin secret, and requires the database serve created.
func startConnectorPlacementServe(t *testing.T, env []string) *testkit.ServeHarness {
	t.Helper()
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   t.TempDir(),
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Visibility: ptr(testkit.VisibilityEmpty()),
		Secrets:    &testkit.SecretsFixture{},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	requirePlacementDatabase(t, h.StateDir)
	return h
}

// requirePlacementDatabase fails unless stateDir already holds a
// database file. A refusal logs only into an existing database, and the
// row readers would otherwise create one, so a "no row" assertion over
// a missing database would be vacuous.
func requirePlacementDatabase(t *testing.T, stateDir string) {
	t.Helper()
	info, err := os.Stat(config.DBPath(stateDir))
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("test invariant: %s holds no database file (err %v)", stateDir, err)
	}
}

// newPlacementRequestID returns a fresh well-formed v4 request id.
func newPlacementRequestID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	id := fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
	if !testkit.WellFormedRequestID(id) {
		t.Fatalf("generated request id %q is not well-formed", id)
	}
	return id
}

// addedQueryLogRows runs op and returns the query_log rows of stateDir
// it added (ids above the largest one before).
func addedQueryLogRows(t *testing.T, ctx context.Context, stateDir string, op func()) []testkit.QueryLogEntry {
	t.Helper()
	before, err := testkit.ReadQueryLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read query_log before: %v", err)
	}
	var last int64
	for _, r := range before {
		last = max(last, r.ID)
	}
	op()
	after, err := testkit.ReadQueryLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read query_log after: %v", err)
	}
	var added []testkit.QueryLogEntry
	for _, r := range after {
		if r.ID > last {
			added = append(added, r)
		}
	}
	return added
}

// assertOneRefusedRow pins the one refused query_log row a refused
// fresh query writes while logging is on: surface, refused, the refusal
// text as reason, the query text, a well-formed request_id that the
// surface's output (shown) never carries, and no query_results rows.
func assertOneRefusedRow(t *testing.T, ctx context.Context, stateDir string, added []testkit.QueryLogEntry, surface core.Surface, wantReason, shown string) {
	t.Helper()
	if len(added) != 1 {
		t.Fatalf("refused fresh %s query added %d query_log rows; want exactly 1", surface, len(added))
	}
	r := added[0]
	if r.Surface != surface {
		t.Errorf("row surface = %q; want %q", r.Surface, surface)
	}
	if !r.Refused {
		t.Errorf("row refused = false; want true")
	}
	if !r.RefusalReason.Valid || r.RefusalReason.String != wantReason {
		t.Errorf("row refusal_reason = %+v; want %q", r.RefusalReason, wantReason)
	}
	if !r.Text.Valid || r.Text.String != refusalIDPlacementQueryText {
		t.Errorf("row text = %+v; want %q", r.Text, refusalIDPlacementQueryText)
	}
	if !testkit.WellFormedRequestID(r.RequestID) {
		t.Errorf("row request_id %q is not a well-formed v4 UUID", r.RequestID)
	} else if strings.Contains(shown, r.RequestID) {
		t.Errorf("the %s refusal shows the logged request_id; a caller refusal shows none", surface)
	}
	results, err := testkit.ReadQueryResultsStateDir(ctx, stateDir, r.ID)
	if err != nil {
		t.Fatalf("read query_results: %v", err)
	}
	if len(results) != 0 {
		t.Errorf("refused row has %d query_results rows; want 0", len(results))
	}
}

// runRefusedCLIOutcome runs `recall query` for req through the raw
// outcome runner and requires a non-zero exit. Generated secrets are
// replaced by testkit.TestSecretMarker in the returned outcome, so no
// failure message can print one (the never-exposed test owns proving
// they are absent).
func runRefusedCLIOutcome(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest, secrets ...testkit.TestSecret) testkit.CLIOutcome {
	t.Helper()
	runCtx, cancel := context.WithTimeout(ctx, refusalIDPlacementCLITimeout)
	defer cancel()
	out, err := testkit.RunCLIQueryOutcome(runCtx, h, req)
	if err != nil {
		t.Fatalf("CLI query (%v): %v", req.Caller, err)
	}
	out.Stdout = scrubPlacementSecrets(out.Stdout, secrets)
	out.Stderr = scrubPlacementSecrets(out.Stderr, secrets)
	if out.ExitCode == 0 {
		t.Fatalf("CLI query (%v): exit 0; want a refusal\n--- stderr ---\n%s", req.Caller, out.Stderr)
	}
	return out
}

// runRefusedMCPResult calls recall_query for req through the raw result
// runner, with generated secrets scrubbed from its text as above.
func runRefusedMCPResult(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest, secrets ...testkit.TestSecret) *sdk.CallToolResult {
	t.Helper()
	runCtx, cancel := context.WithTimeout(ctx, refusalIDPlacementMCPTimeout)
	defer cancel()
	res, err := testkit.RunMCPQueryResult(runCtx, h, req)
	if err != nil {
		t.Fatalf("MCP recall_query (%v): %v", req.Caller, err)
	}
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			tc.Text = scrubPlacementSecrets(tc.Text, secrets)
		}
	}
	return res
}

// scrubPlacementSecrets replaces every generated secret value in s by
// testkit.TestSecretMarker.
func scrubPlacementSecrets(s string, secrets []testkit.TestSecret) string {
	for _, sec := range secrets {
		if !sec.IsZero() {
			s = strings.ReplaceAll(s, sec.Reveal(), testkit.TestSecretMarker)
		}
	}
	return s
}

// assertCLICallerRefusal pins a caller refusal's CLI placement: the
// reason on stderr and no request_id line.
func assertCLICallerRefusal(t *testing.T, out testkit.CLIOutcome, wantReason string) {
	t.Helper()
	assertCLIRefusalReasonBytes(t, []byte(out.Stderr), wantReason)
	assertCLINoRequestIDLine(t, []byte(out.Stderr))
}

// TestRefusalRequestID_CallerRefusals_ConnectorDeployment: with the
// query log on, each caller refusal shows no request_id on either
// surface, a refused fresh query writes exactly one refused row per
// surface, and a refused continuation (of a cursor that carries an id)
// writes none and shows no id.
func TestRefusalRequestID_CallerRefusals_ConnectorDeployment(t *testing.T) {
	t.Parallel()
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	h := startConnectorPlacementServe(t, env)
	ctx, cancel := context.WithTimeout(context.Background(), connectorPlacementTimeout)
	defer cancel()

	cursorID := newPlacementRequestID(t)
	cursor := mintBrowseCursor(t, cursorID)
	secrets := []testkit.TestSecret{h.Secrets.AdminSecret}

	for _, tc := range connectorCallerRefusalCases(t, h) {
		t.Run(tc.name, func(t *testing.T) {
			fresh := testkit.SurfaceRequest{Text: refusalIDPlacementQueryText, Caller: tc.caller}
			cont := testkit.SurfaceRequest{Cursor: cursor, Caller: tc.caller}

			t.Run("cli fresh", func(t *testing.T) {
				var out testkit.CLIOutcome
				added := addedQueryLogRows(t, ctx, h.StateDir, func() {
					out = runRefusedCLIOutcome(t, ctx, h, fresh, secrets...)
				})
				assertCLICallerRefusal(t, out, tc.want)
				assertOneRefusedRow(t, ctx, h.StateDir, added, core.SurfaceCLI, tc.want, out.Stdout+out.Stderr)
			})

			t.Run("mcp fresh", func(t *testing.T) {
				var res *sdk.CallToolResult
				added := addedQueryLogRows(t, ctx, h.StateDir, func() {
					res = runRefusedMCPResult(t, ctx, h, fresh, secrets...)
				})
				assertMCPRefusalBareReasonNoID(t, res, tc.want)
				assertOneRefusedRow(t, ctx, h.StateDir, added, core.SurfaceMCP, tc.want, mcpText(res))
			})

			t.Run("cli continuation", func(t *testing.T) {
				var out testkit.CLIOutcome
				added := addedQueryLogRows(t, ctx, h.StateDir, func() {
					out = runRefusedCLIOutcome(t, ctx, h, cont, secrets...)
				})
				assertCLICallerRefusal(t, out, tc.want)
				if strings.Contains(out.Stderr, cursorID) {
					t.Errorf("CLI continuation refusal shows the cursor's request_id\n--- stderr ---\n%s", out.Stderr)
				}
				if len(added) != 0 {
					t.Errorf("refused CLI continuation added %d query_log rows; want 0", len(added))
				}
			})

			t.Run("mcp continuation", func(t *testing.T) {
				var res *sdk.CallToolResult
				added := addedQueryLogRows(t, ctx, h.StateDir, func() {
					res = runRefusedMCPResult(t, ctx, h, cont, secrets...)
				})
				assertMCPRefusalBareReasonNoID(t, res, tc.want)
				if len(added) != 0 {
					t.Errorf("refused MCP continuation added %d query_log rows; want 0", len(added))
				}
			})
		})
	}
}

// TestRefusalRequestID_CallerRefusals_LoggingOffServe: with the query
// log off on serve, an MCP caller refusal of a fresh query writes no
// row. (The CLI's off case is cmd/recall's query-log switch test.)
func TestRefusalRequestID_CallerRefusals_LoggingOffServe(t *testing.T) {
	t.Parallel()
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOff)
	h := startConnectorPlacementServe(t, env)
	ctx, cancel := context.WithTimeout(context.Background(), connectorPlacementTimeout)
	defer cancel()
	secrets := []testkit.TestSecret{h.Secrets.AdminSecret}

	for _, tc := range connectorCallerRefusalCases(t, h) {
		t.Run(tc.name, func(t *testing.T) {
			var res *sdk.CallToolResult
			added := addedQueryLogRows(t, ctx, h.StateDir, func() {
				res = runRefusedMCPResult(t, ctx, h,
					testkit.SurfaceRequest{Text: refusalIDPlacementQueryText, Caller: tc.caller}, secrets...)
			})
			assertMCPRefusalBareReasonNoID(t, res, tc.want)
			if len(added) != 0 {
				t.Errorf("MCP refusal with the query log off added %d query_log rows; want 0", len(added))
			}
		})
	}
}

// TestRefusalRequestID_CallerCheckBeforeAvailability: with the embedder
// down in a connector deployment, an undeclared query is refused
// "caller identity missing" (and logged with that reason), not with the
// availability refusal, because the caller check runs first; an admin
// query passes the caller check and gets the availability refusal with
// the placement TestRefusalRequestID_Placement_AllSurfaces pins.
func TestRefusalRequestID_CallerCheckBeforeAvailability(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	env := append(connectorServeEnv(t),
		config.EmbedderEnvVar+"=", // clear the fake-tier default
		config.TEIEndpointEnvVar+"="+tei.URL,
		config.QueryLogEnvVar+"="+config.QueryLogOn,
	)
	h := startConnectorPlacementServe(t, env)
	ctx, cancel := context.WithTimeout(context.Background(), connectorPlacementTimeout)
	defer cancel()
	secrets := []testkit.TestSecret{h.Secrets.AdminSecret}

	undeclared := testkit.SurfaceRequest{Text: refusalIDPlacementQueryText}
	admin := testkit.SurfaceRequest{Text: refusalIDPlacementQueryText, Caller: placementAdmin(h.Secrets)}

	t.Run("undeclared", func(t *testing.T) {
		t.Run("cli", func(t *testing.T) {
			var out testkit.CLIOutcome
			added := addedQueryLogRows(t, ctx, h.StateDir, func() {
				out = runRefusedCLIOutcome(t, ctx, h, undeclared)
			})
			assertCLICallerRefusal(t, out, core.RefusalCallerIdentityMissing)
			if strings.Contains(out.Stderr, availability.ReasonEmbedderDown) {
				t.Errorf("CLI stderr carries the availability refusal; the caller check must run first\n--- stderr ---\n%s", out.Stderr)
			}
			assertOneRefusedRow(t, ctx, h.StateDir, added, core.SurfaceCLI, core.RefusalCallerIdentityMissing, out.Stdout+out.Stderr)
		})
		t.Run("mcp", func(t *testing.T) {
			var res *sdk.CallToolResult
			added := addedQueryLogRows(t, ctx, h.StateDir, func() {
				res = runRefusedMCPResult(t, ctx, h, undeclared)
			})
			assertMCPRefusalBareReasonNoID(t, res, core.RefusalCallerIdentityMissing)
			assertOneRefusedRow(t, ctx, h.StateDir, added, core.SurfaceMCP, core.RefusalCallerIdentityMissing, mcpText(res))
		})
	})

	t.Run("admin", func(t *testing.T) {
		t.Run("cli", func(t *testing.T) {
			out := runRefusedCLIOutcome(t, ctx, h, admin, secrets...)
			stderr := []byte(out.Stderr)
			reason := placementCLIProbeReason(t, stderr)
			assertCLIRefusalReasonBytes(t, stderr, reason)
			assertCLIRequestIDLinePresent(t, stderr, reason)
		})
		t.Run("mcp", func(t *testing.T) {
			res := runRefusedMCPResult(t, ctx, h, admin, secrets...)
			assertMCPRefusalReasonAndAdjacentID(t, res, placementMCPProbeReason(t, res))
		})
	})
}

// TestRefusalRequestID_ConfigErrorRefusalWritesNoRow pins the scope of
// refused-query logging: a config-error refusal (gate step 1, for every
// caller, admin included) writes no query_log row even with the query
// log on, over a database that exists, and shows no request_id line.
// CLI only: serve refuses to start under a config error.
func TestRefusalRequestID_ConfigErrorRefusalWritesNoRow(t *testing.T) {
	t.Parallel()
	st := testkit.PrepareConnectorInstanceData(t)
	invalid := testkit.ConnectorsInvalidUnknownKey()
	invalid.Write(t, st.StateDir)
	requirePlacementDatabase(t, st.StateDir)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	cli, err := testkit.NewCLIOnlyHarness(st.StateDir, append(env, w.Env...))
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), connectorPlacementTimeout)
	defer cancel()
	secrets := []testkit.TestSecret{w.AdminSecret}

	callers := []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"undeclared", testkit.SurfaceCaller{}},
		{"poster id", testkit.CallerLiteral(testkit.ContractPosterID)},
		{"admin", placementAdmin(w)},
	}
	for _, tc := range callers {
		t.Run(tc.name, func(t *testing.T) {
			var out testkit.CLIOutcome
			added := addedQueryLogRows(t, ctx, st.StateDir, func() {
				out = runRefusedCLIOutcome(t, ctx, cli,
					testkit.SurfaceRequest{Text: refusalIDPlacementQueryText, Caller: tc.caller}, secrets...)
			})
			assertConfigRefusalLine(t, "CLI query", out.Stderr, st.StateDir, invalid.Problem, invalid.Planted)
			assertCLINoRequestIDLine(t, []byte(out.Stderr))
			if len(added) != 0 {
				t.Errorf("config-error refusal added %d query_log rows with the query log on; want 0", len(added))
			}
		})
	}
}
