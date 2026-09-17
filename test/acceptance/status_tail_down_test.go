package acceptance

// SR-8 failure-matrix row: tail down + two-step recovery
// (E14 Task 3, t3.o7w.kh.hh.35).
//
// Contract (from the ticket / E13 two-step composite):
//
//   - Query path OPERATIONAL and all four query modes succeed
//     throughout the tail outage — the tail is an ingest-only signal
//     (D5).
//   - Ingest NOT_OPERATIONAL with availability.ReasonTailDown while the
//     tail is disconnected.
//   - After SetConnected(true) alone, ingest remains NOT_OPERATIONAL —
//     the E13 composite requires BOTH TailConnected AND
//     GapRepairComplete to be true.
//   - After SetGapRepairComplete(true), ingest transitions to
//     OPERATIONAL.
//
// # Tri-surface observation
//
// The epic acceptance criterion pins that each dependency's SR-8
// matrix outcome is observable on all three surfaces. This file uses
// the shared startInProcessStatusHarness (defined in
// status_sqlite_down_and_hang_test.go) which wires ONE statusFn into
// rest.New, mcp.New, and a direct-render "CLI-equivalent" path — every
// transition is asserted against all three surfaces at the same
// moment, closing the epic-level gap a probes.Status-only observation
// would leave.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// tailDownQueryText is the ranked-mode text payload. Content is
// irrelevant to the row under test — the query path is operational,
// and the assertion is only that the mode dispatch returned a page.
const tailDownQueryText = "hello"

// TestStatus_TailDown_TwoStepRecovery exercises the SR-8 tail row plus
// the two-step recovery transition, observed via all three surfaces
// (REST + MCP + direct statusFn) at each phase.
func TestStatus_TailDown_TwoStepRecovery(t *testing.T) {
	h := startInProcessStatusHarness(t)

	// startInProcessStatusHarness primes the tail HEALTHY (both signals
	// true) so the sqlite-down/hang scenarios can isolate their own
	// fault. For the tail row, start the tail DISCONNECTED — the
	// two-step recovery walk drives the composite back up in stages.
	h.fakeTail.SetConnected(false)
	h.fakeTail.SetGapRepairComplete(false)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// (1) Disconnected: query operational, ingest down w/ ReasonTailDown.
	assertTailPhaseAcrossSurfaces(t, ctx, h, "disconnected",
		availability.StateOperational, availability.StateNotOperational,
		availability.ReasonTailDown)

	// (2) All four modes succeed while the tail is disconnected.
	// core.QueryPage runs with WithAvailability(probes) so the SR-4.2
	// gate consults the SAME probe fan-out the surface tests do.
	tailDownAssertAllModesSucceed(t, ctx, h, "disconnected")

	// (3) Connected-only: SR-8 still reports ingest down. E13's composite
	// requires GapRepairComplete too.
	h.fakeTail.SetConnected(true)
	assertTailPhaseAcrossSurfaces(t, ctx, h, "connected-only",
		availability.StateOperational, availability.StateNotOperational,
		availability.ReasonTailDown)
	tailDownAssertAllModesSucceed(t, ctx, h, "connected-only")

	// (4) Fully recovered: gap repair completes → ingest operational.
	h.fakeTail.SetGapRepairComplete(true)
	assertTailPhaseAcrossSurfaces(t, ctx, h, "recovered",
		availability.StateOperational, availability.StateOperational,
		"")
	tailDownAssertAllModesSucceed(t, ctx, h, "recovered")

	// (5) Drop connection again — ingest returns to not_operational
	// with the tail reason. Proves the composite is monitored on every
	// fan-out (no sticky "was up once, stays up" caching).
	h.fakeTail.SetConnected(false)
	assertTailPhaseAcrossSurfaces(t, ctx, h, "post-drop",
		availability.StateOperational, availability.StateNotOperational,
		availability.ReasonTailDown)
}

// assertTailPhaseAcrossSurfaces fetches the SR-8 status through all
// three surfaces (direct statusFn = CLI-equivalent JSON, REST
// /v1/status, MCP recall_status) and asserts each returns the same
// (query state, ingest state, ingest reason) triple. Query.Reason is
// implicitly empty on operational and unconstrained on non-operational
// (tail row never touches the query path per D5).
func assertTailPhaseAcrossSurfaces(t *testing.T, ctx context.Context, h *inProcessStatusHarness, phase string, wantQueryState, wantIngestState availability.PathState, wantIngestReason string) {
	t.Helper()

	// Direct = CLI-equivalent (renderStatusJSON on the same struct).
	h.probes.DB = h.dbFault.DB()
	direct := h.probes.Status(ctx)

	// REST — must be HTTP 200 per D2; decode the body.
	restStatus, restBody, err := getRESTStatus(ctx, h)
	if err != nil {
		t.Fatalf("phase %q: REST /v1/status: %v", phase, err)
	}
	if restStatus != http.StatusOK {
		t.Fatalf("phase %q: REST /v1/status returned %d; D2 requires 200\nbody=%s",
			phase, restStatus, string(restBody))
	}
	var restDecoded availability.Status
	if err := json.Unmarshal(restBody, &restDecoded); err != nil {
		t.Fatalf("phase %q: decode REST body: %v", phase, err)
	}

	// MCP — must return a decoded body without IsError.
	mcpDecoded, err := getMCPStatus(ctx, h)
	if err != nil {
		t.Fatalf("phase %q: MCP recall_status: %v", phase, err)
	}

	for _, tuple := range []struct {
		surface string
		got     availability.Status
	}{
		{"cli(direct)", direct},
		{"rest", restDecoded},
		{"mcp", mcpDecoded},
	} {
		if tuple.got.Query.State != wantQueryState {
			t.Errorf("phase %q surface %q: query.state = %q; want %q",
				phase, tuple.surface, tuple.got.Query.State, wantQueryState)
		}
		if tuple.got.Ingest.State != wantIngestState {
			t.Errorf("phase %q surface %q: ingest.state = %q; want %q",
				phase, tuple.surface, tuple.got.Ingest.State, wantIngestState)
		}
		if tuple.got.Ingest.Reason != wantIngestReason {
			t.Errorf("phase %q surface %q: ingest.reason = %q; want %q",
				phase, tuple.surface, tuple.got.Ingest.Reason, wantIngestReason)
		}
	}
}

// getRESTStatus issues an ad-hoc GET /v1/status against the harness's
// in-process REST server and returns (status, body, err). Unbounded
// on the harness side; the caller passes a bounded ctx.
func getRESTStatus(ctx context.Context, h *inProcessStatusHarness) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.restURL+rest.StatusPath, nil)
	if err != nil {
		return 0, nil, err
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

// getMCPStatus opens a fresh MCP session against the harness's unix
// socket, calls recall_status, decodes the TextContent JSON into an
// availability.Status. Session/conn are closed on return.
func getMCPStatus(ctx context.Context, h *inProcessStatusHarness) (availability.Status, error) {
	var zero availability.Status
	session, conn, err := testkit.DialMCPSocket(ctx, h.mcpSocket)
	if err != nil {
		return zero, err
	}
	defer func() {
		_ = session.Close()
		_ = conn.Close()
	}()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      "recall_status",
		Arguments: map[string]any{},
	})
	if err != nil {
		return zero, err
	}
	if res.IsError {
		return zero, errMCPStatusToolError(res)
	}
	var body string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			body += tc.Text
		}
	}
	if body == "" {
		return zero, errEmptyMCPStatus
	}
	var s availability.Status
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		return zero, err
	}
	return s, nil
}

// errMCPStatusToolError renders an error message referencing the tool
// result's text content for post-mortem visibility.
func errMCPStatusToolError(res *sdk.CallToolResult) error {
	var body string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			body += tc.Text
		}
	}
	return &mcpToolError{body: body}
}

// mcpToolError signals that recall_status responded with IsError=true.
// Kept as its own error type so a caller can errors.As without leaning
// on string content — the diagnostic body is exposed via Error().
type mcpToolError struct{ body string }

func (e *mcpToolError) Error() string { return "recall_status tool error: " + e.body }

// errEmptyMCPStatus is the sentinel returned when the MCP server
// answered success but the TextContent was empty. Structurally a
// wiring bug; kept here so getMCPStatus keeps a single-purpose return.
var errEmptyMCPStatus = &mcpToolError{body: "empty TextContent"}

// tailDownAssertAllModesSucceed drives all four retrieval modes through
// core.QueryPage in-process with the SAME availability.Probes wired as
// the query-refusal gate. A refusal here would indicate the gate saw
// query.state=not_operational — which under the tail-down row would be
// an SR-8 aggregator bug (D5: tail affects ingest only).
func tailDownAssertAllModesSucceed(t *testing.T, ctx context.Context, h *inProcessStatusHarness, phase string) {
	t.Helper()
	modes := []struct {
		name coretype.RetrievalMode
		text string
	}{
		{coretype.RetrievalModeBrowse, ""},
		{coretype.RetrievalModeLexical, tailDownQueryText},
		{coretype.RetrievalModeSemantic, tailDownQueryText},
		{coretype.RetrievalModeHybrid, tailDownQueryText},
	}
	for _, m := range modes {
		if _, err := core.QueryPage(ctx, h.handle.Store, core.PageRequest{
			Text: m.text,
			Mode: m.name,
		},
			core.WithEmbedder(h.handle.Embedder),
			core.WithAvailability(h.probes),
		); err != nil {
			t.Errorf("phase %q mode %q: QueryPage returned error under operational query path: %v",
				phase, m.name, err)
		}
	}
}
