package acceptance

// SR-2.3 acceptance: refusal request-id PLACEMENT across all three
// surfaces (Task t2.vfd.1g.fw, subtask t3.vfd.1g.fw.eo).
//
// # Contract under test
//
// When a query is refused, every surface echoes the refusal request-id
// ADJACENT to — never inside — the byte-identical reason string, and
// omits the id entirely when it is empty (SR-2.3):
//
//   - CLI: the exact reason constant reaches stderr byte-identical
//     (cobra renders "Error: <reason>"), PLUS a SEPARATE stderr line
//     `request_id: <uuid>`. The id is NOT embedded in the reason line.
//     Empty id → no request_id line at all.
//   - REST (live shape; b.256 removal not landed): HTTP 503 with a JSON
//     body carrying the reason verbatim under "error" and a SIBLING
//     "request_id" key. Empty id → the key is omitted entirely.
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
// the SR-8 pre-dispatch gate refuses every query with
// availability.ReasonEmbedderDown across all three surfaces. Reason
// bytes are pinned exactly against the availability constant; the id is
// asserted for placement (adjacency) and shape (testkit UUID helper),
// never for a specific value.
//
// # The empty-id omission case (PM-required)
//
// A pre-feature cursor carries no request-id: CursorPayload.RequestID is
// an additive, omitempty v1 field, so a token built by the internal/core
// codec with an empty RequestID is byte-shaped exactly like one minted
// before the feature and decodes to the empty id on continuation. We
// build such a browse-mode cursor directly via core.EncodeCursor (the
// "pre-feature cursor built via internal/core codec" seam), then continue
// it against the down embedder. The SR-8 gate refuses the continuation
// BEFORE any retrieval runs, and the refusal echoes the cursor's id —
// empty — so every surface must OMIT the id: CLI emits no request_id
// stderr line, MCP's payload is byte-identical to the bare reason, REST
// omits the request_id key. Absence is asserted explicitly.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// refusalIDPlacementQueryText is the ranked-mode text payload. Its
	// content is irrelevant — the SR-8 gate refuses BEFORE mode
	// dispatch — but a non-empty value keeps the semantic request valid
	// up to the gate.
	refusalIDPlacementQueryText = "hello"

	// refusalIDPlacementMCPTimeout bounds a single MCP round-trip.
	refusalIDPlacementMCPTimeout = 10 * time.Second

	// refusalIDPlacementRESTTimeout bounds a single REST round-trip.
	refusalIDPlacementRESTTimeout = 10 * time.Second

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
// embedder-down refusal on every surface and pins the SR-2.3 id
// placement contract, then the empty-id omission case.
func TestRefusalRequestID_Placement_AllSurfaces(t *testing.T) {
	tei := testkit.StartFakeTEIServer(t)
	// Down from the start: startup routes to embedder-down (the model
	// check never runs against a 503 /info), and every query — fresh or
	// a pre-feature-cursor continuation — trips the SR-8 gate.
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

	wantReason := availability.ReasonEmbedderDown

	// -----------------------------------------------------------------
	// Part 1: fresh-query refusal — id present and ADJACENT on every
	// surface. A fresh query always mints an id.
	// -----------------------------------------------------------------
	t.Run("id_present_adjacent", func(t *testing.T) {
		t.Run("cli", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementCLITimeout)
			defer runCancel()
			stderr := rawCLIQueryStderr(t, runCtx, h, refusalIDPlacementQueryText)
			assertCLIRefusalReasonBytes(t, stderr, wantReason)
			assertCLIRequestIDLinePresent(t, stderr, wantReason)
		})

		t.Run("mcp", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementMCPTimeout)
			defer runCancel()
			res := callRefusalMCPQuery(t, runCtx, h, refusalIDPlacementQueryText)
			assertMCPRefusalReasonAndAdjacentID(t, res, wantReason)
		})

		t.Run("rest", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementRESTTimeout)
			defer runCancel()
			status, body := rawRESTQuery(t, runCtx, h, map[string]any{"text": refusalIDPlacementQueryText})
			assertREST503RefusalReasonAndSiblingID(t, status, body, wantReason)
		})
	})

	// -----------------------------------------------------------------
	// Part 2: empty-id omission — a refused pre-feature-cursor
	// continuation carries NO id on any surface.
	// -----------------------------------------------------------------
	t.Run("empty_id_omitted_on_prefeature_cursor", func(t *testing.T) {
		// A browse-mode pre-feature cursor built directly via the codec.
		// Continuing it trips the SR-8 gate (embedder down); the refusal
		// echoes the cursor's id — empty — so every surface must omit it.
		preFeatureCursor := mintPreFeatureCursor(t)

		t.Run("cli", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementCLITimeout)
			defer runCancel()
			stderr := rawCLIQueryCursorStderr(t, runCtx, h, preFeatureCursor)
			assertCLIRefusalReasonBytes(t, stderr, wantReason)
			assertCLINoRequestIDLine(t, stderr)
		})

		t.Run("mcp", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementMCPTimeout)
			defer runCancel()
			res := callRefusalMCPQueryCursor(t, runCtx, h, preFeatureCursor)
			assertMCPRefusalBareReasonNoID(t, res, wantReason)
		})

		t.Run("rest", func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(ctx, refusalIDPlacementRESTTimeout)
			defer runCancel()
			status, body := rawRESTQuery(t, runCtx, h, map[string]any{"cursor": preFeatureCursor})
			assertREST503RefusalReasonNoIDKey(t, status, body, wantReason)
		})
	})
}

// -----------------------------------------------------------------------
// Pre-feature cursor minting
// -----------------------------------------------------------------------

// mintPreFeatureCursor builds a browse-mode continuation cursor with NO
// request-id, exactly as a token minted before the SR-2.3 feature would
// decode. CursorPayload.RequestID is an additive, omitempty v1 field, so
// encoding a payload whose RequestID is "" produces the pre-feature wire
// shape — and DecodeCursor yields the empty id. The payload carries a
// browse NormalizedQuery with MaxTotal well above Delivered so the
// continuation is NOT a quota-exhausted early return (which would emit an
// empty page WITHOUT reaching the SR-8 gate); the gate refuses the
// continuation before any retrieval touches the (empty) keyset position.
func mintPreFeatureCursor(t *testing.T) string {
	t.Helper()
	payload := &core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     coretype.RetrievalModeBrowse,
			K:        1,
			MaxTotal: core.DefaultMaxTotal,
		},
		ReferenceTime: time.Now().UTC(),
		Delivered:     0, // quota = MaxTotal - 0 > 0 → reaches the gate
		// Position zero value: the keyset anchor is never consulted
		// because the SR-8 gate refuses before retrieval runs.
		// RequestID intentionally empty → pre-feature shape.
	}
	token, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("encode pre-feature cursor: %v", err)
	}
	// Guard the seam: the token MUST decode back to an empty id, else the
	// omission assertions would be vacuous.
	rt, err := core.DecodeCursor(token)
	if err != nil {
		t.Fatalf("decode pre-feature cursor: %v", err)
	}
	if rt.RequestID != "" {
		t.Fatalf("pre-feature cursor carries a request-id %q; omission case would be vacuous", rt.RequestID)
	}
	return token
}

// -----------------------------------------------------------------------
// CLI raw runners + assertions
// -----------------------------------------------------------------------

// cliStderrMarker is the boundary testkit.RunCLI writes before the
// captured stderr in its error string
// ("recall query: <err>\n--- stderr ---\n<stderr>"). We split on it to
// recover the raw stderr bytes — RunCLI folds stderr into the error so
// the placement assertions can inspect the dedicated request_id line
// separately from cobra's "Error: <reason>" line, WITHOUT re-implementing
// the (unexported) sanitisedServeEnv env-sanitisation RunCLI applies.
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
func assertCLIRefusalReasonBytes(t *testing.T, stderr []byte, wantReason string) {
	t.Helper()
	if !bytes.Contains(stderr, []byte(wantReason)) {
		t.Errorf("CLI stderr does not carry reason %q byte-identical\n--- stderr ---\n%s", wantReason, stderr)
	}
}

// assertCLIRequestIDLinePresent pins the SR-2.3 CLI placement: a
// dedicated `request_id: <uuid>` stderr line whose id is well-formed and
// is NOT embedded inside the reason line.
func assertCLIRequestIDLinePresent(t *testing.T, stderr []byte, wantReason string) {
	t.Helper()
	id, ok := cliRequestIDLineValue(stderr)
	if !ok {
		t.Fatalf("CLI stderr missing a %q line (SR-2.3 adjacent id)\n--- stderr ---\n%s", cliRequestIDLinePrefix, stderr)
	}
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("CLI request_id %q is not a well-formed v4 UUID", id)
	}
	// Adjacency, not embedding: the id must not appear inside the reason
	// text. Assert the reason line (the one carrying wantReason) does not
	// also carry the id.
	for _, line := range strings.Split(string(stderr), "\n") {
		if strings.Contains(line, wantReason) && strings.Contains(line, id) {
			t.Errorf("CLI id %q is embedded in the reason line %q; SR-2.3 requires adjacency", id, line)
		}
	}
}

// assertCLINoRequestIDLine pins the empty-id omission: NO request_id
// stderr line at all.
func assertCLINoRequestIDLine(t *testing.T, stderr []byte) {
	t.Helper()
	if _, ok := cliRequestIDLineValue(stderr); ok {
		t.Errorf("CLI emitted a request_id line for an empty-id refusal; SR-2.3 requires omission\n--- stderr ---\n%s", stderr)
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

// assertMCPRefusalReasonAndAdjacentID pins the SR-2.3 MCP placement: a
// single IsError=true TextContent whose text is exactly
// `<reason>\nrequest_id: <uuid>` — the reason bytes verbatim, then a
// newline-separated request_id line in the SAME block, with a well-formed
// id NOT embedded in the reason.
func assertMCPRefusalReasonAndAdjacentID(t *testing.T, res *sdk.CallToolResult, wantReason string) {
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
		t.Fatalf("MCP refusal text %q: reason is not followed by %q (SR-2.3 adjacency)", got, mcpRequestIDLineSep)
	}
	id := strings.TrimPrefix(rest, mcpRequestIDLineSep)
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("MCP request_id %q is not a well-formed v4 UUID", id)
	}
	// The id must live AFTER the reason bytes, never inside them.
	if strings.Contains(wantReason, id) {
		t.Errorf("MCP id %q appears inside the reason %q; SR-2.3 requires adjacency", id, wantReason)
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
// REST runners + assertions
// -----------------------------------------------------------------------

// rawRESTQuery posts a JSON body to /v1/query and returns the raw status
// and body — the two signals the REST placement contract pins.
func rawRESTQuery(t *testing.T, ctx context.Context, h *testkit.ServeHarness, body map[string]any) (int, []byte) {
	t.Helper()
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal REST body: %v", err)
	}
	reqCtx, cancel := context.WithTimeout(ctx, refusalIDPlacementRESTTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(buf))
	if err != nil {
		t.Fatalf("build REST request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: refusalIDPlacementRESTTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", rest.QueryPath, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read REST body: %v", err)
	}
	return resp.StatusCode, respBody
}

// restRefusalBody is the JSON shape of a REST refusal
// (writeJSONRefusal): reason under "error", id under the SIBLING
// "request_id" key (omitempty). A pointer distinguishes an ABSENT key
// (nil) from a present-empty one.
type restRefusalBody struct {
	Error     string  `json:"error"`
	RequestID *string `json:"request_id"`
}

// assertREST503RefusalReasonAndSiblingID pins the SR-2.3 REST placement:
// HTTP 503, reason verbatim under "error", a well-formed sibling
// request_id key, and the id NOT embedded in the reason string.
func assertREST503RefusalReasonAndSiblingID(t *testing.T, status int, body []byte, wantReason string) {
	t.Helper()
	if status != http.StatusServiceUnavailable {
		t.Errorf("REST refusal status = %d; want 503\n--- body ---\n%s", status, body)
	}
	var parsed restRefusalBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("decode REST refusal body: %v\n--- body ---\n%s", err, body)
	}
	if parsed.Error != wantReason {
		t.Errorf("REST refusal error = %q; want reason %q byte-identical", parsed.Error, wantReason)
	}
	if parsed.RequestID == nil {
		t.Fatalf("REST refusal missing sibling request_id key (SR-2.3)\n--- body ---\n%s", body)
	}
	if !testkit.WellFormedRequestID(*parsed.RequestID) {
		t.Errorf("REST request_id %q is not a well-formed v4 UUID", *parsed.RequestID)
	}
	if strings.Contains(parsed.Error, *parsed.RequestID) {
		t.Errorf("REST id %q embedded in the error reason %q; SR-2.3 requires a sibling key", *parsed.RequestID, parsed.Error)
	}
}

// assertREST503RefusalReasonNoIDKey pins the empty-id omission: HTTP 503,
// reason under "error", and NO request_id key at all (omitempty).
func assertREST503RefusalReasonNoIDKey(t *testing.T, status int, body []byte, wantReason string) {
	t.Helper()
	if status != http.StatusServiceUnavailable {
		t.Errorf("REST empty-id refusal status = %d; want 503\n--- body ---\n%s", status, body)
	}
	var parsed restRefusalBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("decode REST refusal body: %v\n--- body ---\n%s", err, body)
	}
	if parsed.Error != wantReason {
		t.Errorf("REST empty-id refusal error = %q; want reason %q byte-identical", parsed.Error, wantReason)
	}
	if parsed.RequestID != nil {
		t.Errorf("REST empty-id refusal carries request_id %q; SR-2.3 requires the key be omitted", *parsed.RequestID)
	}
	// Belt-and-braces: the raw bytes must not contain the key either.
	if bytes.Contains(body, []byte(`"request_id"`)) {
		t.Errorf("REST empty-id refusal raw body carries a request_id key; want it omitted\n--- body ---\n%s", body)
	}
}
