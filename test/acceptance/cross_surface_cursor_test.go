package acceptance

// Cross-surface cursor handoff acceptance (E10 Task 4 subtask x5 —
// t3.o7w.w7.5k.x5). Proves the pagination cursor is BINDING-NEUTRAL:
// a resume token issued by one surface must be accepted by any other
// surface, and the resumed page must equal the surface-native next
// page byte-for-byte (IDs / order / scores / cursor-presence).
//
// Two directions are covered:
//
//   1. REST page 1 → CLI resume: the cursor emitted by RunREST is fed
//      to RunCLI, which must return the same envelopes the native
//      RunREST page 2 would have delivered.
//   2. CLI page 1 → REST resume: symmetric — the cursor emitted by
//      RunCLI is fed to RunREST, which must match native RunCLI page 2.
//
// Browse mode over ChannelSecTriageRing at k=4 is used for both. The
// scope carries 7 items, so k=4 yields exactly two pages and the final
// page's NextCursor is nil (SR-5.4 "cursor field ABSENT on the final
// page"). Browse is deterministic across surfaces with no embedder
// involvement — the cleanest mode in which to exercise cursor
// portability across bindings.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// startCursorHarness prepares an unembedded state dir (the browse path
// does not need vectors) and launches ONE serve subprocess. Kept
// separate from startEquivalenceHarness in the sibling file so a suite
// runner sees "cursor test needs no embedder"; the sanitisedServeEnv
// path in testkit.StartServe still handles env correctly.
func startCursorHarness(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness
}

// cursorKPageSize pins the browse page size at 4 so the seven-item
// ChannelSecTriageRing scope splits into exactly two pages. Pinned as
// a named constant so a future scope-population change is a one-line
// edit here.
const cursorKPageSize = 4

// TestCrossSurfaceCursor_RESTtoCLI issues REST page 1, then resumes via
// CLI using page 1's cursor, and asserts the CLI's resumed page equals
// REST-native page 2 (IDs / order / scores / cursor-presence). The
// baseline REST page 2 is fetched directly through RunREST so the
// comparison is against a known-good same-surface baseline, ruling out
// a shared codec bug affecting both surfaces symmetrically.
func TestCrossSurfaceCursor_RESTtoCLI(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := cursorKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// REST page 1 — must carry a resume cursor.
	restP1, err := testkit.RunREST(ctx, h, freshReq)
	if err != nil {
		t.Fatalf("REST page 1: %v", err)
	}
	if !restP1.HasMore {
		t.Fatalf("REST page 1 has_more=false; scope must span >1 page at k=%d "+
			"(page delivered %d envelope(s))", k, len(restP1.Results))
	}
	if restP1.NextCursor == nil || *restP1.NextCursor == "" {
		t.Fatalf("REST page 1 NextCursor missing; want a non-empty resume token")
	}

	// REST-native page 2 (baseline).
	restP2Native, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Cursor: *restP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("REST page 2 (native): %v", err)
	}

	// CLI resume with REST's cursor.
	cliP2, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{
		Cursor: *restP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("CLI resume from REST cursor: %v", err)
	}

	// CheckEquivalence enforces the substantive invariants across the
	// two pages (IDs, order, scores within epsilon, has_more, cursor
	// presence). A divergence here is a real cross-surface bug: the
	// cursor was accepted by one binding but decoded differently by the
	// other.
	pages := map[string]*core.Page{
		"aaa_rest_native": restP2Native,
		"bbb_cli_resumed": cliP2,
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Errorf("REST cursor -> CLI resume diverges from REST-native page 2:\n%v", err)
	}
	// Continuation attribution (SR-2.1/SR-7.4): the resumed page must
	// ECHO page 1's request_id VERBATIM — a continuation never mints. We
	// compare the CLI-resumed page's id against the REST page-1 id across
	// the surface boundary; this is the load-bearing cross-surface echo
	// assertion. (The REST-native page 2 baseline necessarily shares the
	// id too, since it resumes the same chain; CheckEquivalence already
	// pins baseline-vs-resumed id agreement, so we assert the page-1 →
	// resumed link directly here rather than re-deriving it.)
	assertEchoesRequestID(t, restP1, cliP2, "REST page 1", "CLI resume")
	// Belt-and-braces on the final-page cursor invariant: both sides
	// must have has_more=false and a nil NextCursor. CheckEquivalence
	// enforces the equality; we pin the absolute value here so a
	// same-surface baseline regression (REST-native page 2 growing an
	// unexpected cursor) does not slip past a passing equivalence.
	if restP2Native.HasMore {
		t.Errorf("REST-native page 2 has_more=true; want false on the terminal page")
	}
	if restP2Native.NextCursor != nil {
		t.Errorf("REST-native page 2 NextCursor=%q; final page must omit cursor entirely",
			*restP2Native.NextCursor)
	}
}

// TestCrossSurfaceCursor_CLItoREST is the symmetric case: CLI issues
// page 1, REST resumes via the CLI's cursor, and the resumed REST page
// must equal CLI-native page 2. Together with the REST→CLI test above,
// this pins bidirectional cursor portability — a codec that silently
// carries binding-specific state (e.g., an on-disk pointer that only
// one surface can decode) would fail one direction while passing the
// other.
func TestCrossSurfaceCursor_CLItoREST(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := cursorKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// CLI page 1 — must carry a resume cursor.
	cliP1, err := testkit.RunCLI(ctx, h, freshReq)
	if err != nil {
		t.Fatalf("CLI page 1: %v", err)
	}
	if !cliP1.HasMore {
		t.Fatalf("CLI page 1 has_more=false; scope must span >1 page at k=%d "+
			"(page delivered %d envelope(s))", k, len(cliP1.Results))
	}
	if cliP1.NextCursor == nil || *cliP1.NextCursor == "" {
		t.Fatalf("CLI page 1 NextCursor missing; want a non-empty resume token")
	}

	// CLI-native page 2 (baseline).
	cliP2Native, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{
		Cursor: *cliP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("CLI page 2 (native): %v", err)
	}

	// REST resume with the CLI's cursor.
	restP2, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Cursor: *cliP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("REST resume from CLI cursor: %v", err)
	}

	pages := map[string]*core.Page{
		"aaa_cli_native":   cliP2Native,
		"bbb_rest_resumed": restP2,
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Errorf("CLI cursor -> REST resume diverges from CLI-native page 2:\n%v", err)
	}
	// Continuation attribution, reverse direction: the REST-resumed page
	// must echo CLI page 1's request_id verbatim across the boundary.
	assertEchoesRequestID(t, cliP1, restP2, "CLI page 1", "REST resume")
	if cliP2Native.HasMore {
		t.Errorf("CLI-native page 2 has_more=true; want false on the terminal page")
	}
	if cliP2Native.NextCursor != nil {
		t.Errorf("CLI-native page 2 NextCursor=%q; final page must omit cursor entirely",
			*cliP2Native.NextCursor)
	}
}

// assertEchoesRequestID pins the SR-2.1/SR-7.4 continuation invariant: a
// continuation NEVER mints — the resumed page carries the SAME request_id
// the fresh query (page 1) minted, byte-for-byte. p1 is the fresh page
// whose minted id is authoritative; resumed is the cross-surface
// continuation that must echo it. Both ids are first checked present +
// well-formed (a nil id here would be a pre-feature-cursor regression on
// a chain that DID mint one) so a mismatch reports concrete values.
func assertEchoesRequestID(t *testing.T, p1, resumed *core.Page, p1What, resumedWhat string) {
	t.Helper()
	if p1.RequestID == nil {
		t.Fatalf("%s: request_id absent; a fresh query mints one (SR-2.1)", p1What)
	}
	if !testkit.WellFormedRequestID(*p1.RequestID) {
		t.Fatalf("%s: request_id %q is not a canonical lowercase v4 UUID", p1What, *p1.RequestID)
	}
	if resumed.RequestID == nil {
		t.Fatalf("%s: request_id absent; a continuation echoes the chain id, never drops it (SR-7.4)", resumedWhat)
	}
	if *resumed.RequestID != *p1.RequestID {
		t.Errorf("%s request_id=%q does not echo %s request_id=%q; a continuation must NOT mint (SR-2.1/SR-7.4)",
			resumedWhat, *resumed.RequestID, p1What, *p1.RequestID)
	}
}

// cursorCarriedKPageSize pins a page size that splits the seven-item
// ChannelSecTriageRing scope into >2 pages so a CONTINUATION (page 2)
// itself still emits a NextCursor. At k=2 the pages are 2/2/2/1, so page
// 2 is non-terminal and carries a resume token — the object under test
// in TestCrossSurfaceCursor_ContinuationCursorCarriesID.
const cursorCarriedKPageSize = 2

// TestCrossSurfaceCursor_ContinuationCursorCarriesID proves the SECOND
// half of the attribution invariant: not only does a continuation ECHO
// the chain id on its page body, the cursor IT emits carries the SAME id
// so the NEXT continuation echoes it too. We resume page 1 cross-surface
// (REST page 1 -> CLI page 2), then decode the CLI page-2 cursor through
// the core codec (NO raw-token byte comparison, per this file's
// discipline) and assert its RequestID matches page 1's minted id.
func TestCrossSurfaceCursor_ContinuationCursorCarriesID(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := cursorCarriedKPageSize
	restP1, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	if err != nil {
		t.Fatalf("REST page 1: %v", err)
	}
	if restP1.RequestID == nil || !testkit.WellFormedRequestID(*restP1.RequestID) {
		t.Fatalf("REST page 1 request_id absent or malformed; SR-2.1 mints one per fresh query")
	}
	if restP1.NextCursor == nil || *restP1.NextCursor == "" {
		t.Fatalf("REST page 1 NextCursor missing; scope must span >1 page at k=%d", k)
	}

	// CLI resumes page 2 with REST's cursor; page 2 is non-terminal at
	// k=2 so it MUST itself emit a resume cursor.
	cliP2, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{Cursor: *restP1.NextCursor})
	if err != nil {
		t.Fatalf("CLI resume from REST cursor: %v", err)
	}
	// The page body echoes the id (the same assertion the handoff tests
	// pin) — proven again here so a failure localizes to body-vs-cursor.
	assertEchoesRequestID(t, restP1, cliP2, "REST page 1", "CLI page 2")
	if cliP2.NextCursor == nil || *cliP2.NextCursor == "" {
		t.Fatalf("CLI page 2 NextCursor missing; want a non-terminal page at k=%d", k)
	}

	// Decode the continuation's emitted cursor through the core codec and
	// assert it CARRIES the chain id — this is what makes the id survive
	// the next hop without minting.
	payload, err := core.DecodeCursor(*cliP2.NextCursor)
	if err != nil {
		t.Fatalf("decode CLI page-2 cursor via core codec: %v", err)
	}
	if payload.RequestID != *restP1.RequestID {
		t.Errorf("continuation cursor RequestID=%q does not carry chain id %q; the next hop would mint (SR-7.4)",
			payload.RequestID, *restP1.RequestID)
	}
}

// preFeatureCursor builds a "pre-feature" resume token: a valid, decodable
// cursor whose payload OMITS RequestID — exactly the shape a cursor minted
// before SR-2.1 landed would carry (the field is an additive, omitempty v1
// extension; see internal/core/pagination.go CursorPayload). We derive it
// from a REAL page-1 cursor so every OTHER field (Query / ReferenceTime /
// Position / Delivered) stays valid and the server resumes normally; only
// RequestID is cleared before re-encoding through the core codec. This is
// the codec-level fixture the PM ruling calls for — no hand-rolled bytes.
func preFeatureCursor(t *testing.T, freshCursor string) string {
	t.Helper()
	payload, err := core.DecodeCursor(freshCursor)
	if err != nil {
		t.Fatalf("decode fresh cursor for pre-feature fixture: %v", err)
	}
	payload.RequestID = ""
	token, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("re-encode pre-feature cursor: %v", err)
	}
	// Sanity: the re-encoded token must round-trip to an empty id, else
	// the fixture is not actually exercising the null-attribution path.
	rt, err := core.DecodeCursor(token)
	if err != nil {
		t.Fatalf("round-trip decode pre-feature cursor: %v", err)
	}
	if rt.RequestID != "" {
		t.Fatalf("pre-feature fixture still carries request_id %q; want empty", rt.RequestID)
	}
	return token
}

// requestIDKeyPresent reports whether the top-level "request_id" key is
// present in a raw page JSON body. Decoding into core.Page collapses
// "absent" and "present-but-null" to a nil *string; the PM ruling demands
// KEY ABSENCE (absent, not empty), so we inspect the raw object. Returns
// (present, ok) where ok is false if body is not a JSON object.
func requestIDKeyPresent(t *testing.T, body []byte) (present bool) {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("decode raw page body as JSON object: %v\n--- body ---\n%s", err, string(body))
	}
	_, present = m["request_id"]
	return present
}

// TestCrossSurfaceCursor_PreFeatureNullAttribution submits a pre-feature
// cursor (payload without RequestID) on each surface and asserts the
// continuation SUCCEEDS and its response OMITS the request_id key entirely
// (key-absence, not an empty/null value). Per the PM ruling these pages
// are NOT routed through CheckEquivalence — each surface is asserted
// directly. A pre-feature chain has no id, so distinctness assertions do
// not apply; every resumed page of the chain shares the same (absent) id.
func TestCrossSurfaceCursor_PreFeatureNullAttribution(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	// A real fresh page 1 gives us a VALID, resumable cursor to strip the
	// id from — its own request_id is discarded; only the wire shape of
	// the payload's other fields matters for a normal resume.
	k := cursorKPageSize
	restP1, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	if err != nil {
		t.Fatalf("REST page 1 (fixture source): %v", err)
	}
	if restP1.NextCursor == nil || *restP1.NextCursor == "" {
		t.Fatalf("REST page 1 NextCursor missing; scope must span >1 page at k=%d", k)
	}
	preCursor := preFeatureCursor(t, *restP1.NextCursor)

	t.Run("CLI", func(t *testing.T) {
		body, err := rawCLIPageJSON(ctx, t, h, preCursor)
		if err != nil {
			t.Fatalf("CLI resume of pre-feature cursor failed: %v", err)
		}
		if requestIDKeyPresent(t, body) {
			t.Errorf("CLI --json body carries request_id key on a pre-feature-cursor page; want key ENTIRELY ABSENT\n--- body ---\n%s", string(body))
		}
	})

	t.Run("REST", func(t *testing.T) {
		body, err := rawRESTPageJSON(ctx, t, h, preCursor)
		if err != nil {
			t.Fatalf("REST resume of pre-feature cursor failed: %v", err)
		}
		if requestIDKeyPresent(t, body) {
			t.Errorf("REST body carries request_id key on a pre-feature-cursor page; want key ENTIRELY ABSENT\n--- body ---\n%s", string(body))
		}
	})

	t.Run("MCP", func(t *testing.T) {
		body, err := rawMCPPageJSON(ctx, t, h, preCursor)
		if err != nil {
			t.Fatalf("MCP resume of pre-feature cursor failed: %v", err)
		}
		if requestIDKeyPresent(t, body) {
			t.Errorf("MCP result carries request_id key on a pre-feature-cursor page; want key ENTIRELY ABSENT\n--- body ---\n%s", string(body))
		}
	})
}

// rawCLIPageJSON runs `recall query --json --cursor <token>` and returns
// the RAW stdout bytes (not decoded into core.Page) so the caller can
// inspect key presence. The subprocess env MIRRORS what testkit.RunCLI
// hands its child — the parent env with the RECALL_* backend selectors
// stripped and the fake embedder tier primed — so the CLI's embedder
// init succeeds identically to the resident serve process (an inherited
// RECALL_EMBEDDER pointing at an unavailable backend would otherwise
// fail init even though browse resume needs no vectors).
func rawCLIPageJSON(ctx context.Context, t *testing.T, h *testkit.ServeHarness, cursor string) ([]byte, error) {
	t.Helper()
	args := []string{"--state-dir", h.StateDir, "query", "--json", "--cursor", cursor}
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = append(sanitisedCLIEnv(t), h.Env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("recall query --cursor: %w\n--- stderr ---\n%s", err, stderr.String())
	}
	return stdout.Bytes(), nil
}

// rawRESTPageJSON POSTs {"cursor": token} to the harness REST endpoint and
// returns the raw response body bytes for key-presence inspection.
func rawRESTPageJSON(ctx context.Context, t *testing.T, h *testkit.ServeHarness, cursor string) ([]byte, error) {
	t.Helper()
	buf, err := json.Marshal(map[string]any{"cursor": cursor})
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{}).Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("REST status %d: %s", resp.StatusCode, string(respBody))
	}
	return respBody, nil
}

// rawMCPPageJSON calls recall_query with {"cursor": token} over the
// harness Streamable HTTP transport and returns the raw TextContent bytes
// (the server renders TextContent and StructuredContent from the same
// marshal, so key presence is identical on either). Uses the canonical
// testkit.DialMCPHTTP dialer.
func rawMCPPageJSON(ctx context.Context, t *testing.T, h *testkit.ServeHarness, cursor string) ([]byte, error) {
	t.Helper()
	session, err := testkit.DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close() }()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      "recall_query",
		Arguments: map[string]any{"cursor": cursor},
	})
	if err != nil {
		return nil, err
	}
	if res.IsError {
		return nil, fmt.Errorf("recall_query tool error: %s", mcpTextContent(res))
	}
	body := mcpTextContent(res)
	if body == "" {
		return nil, fmt.Errorf("recall_query: empty TextContent")
	}
	return []byte(body), nil
}

// sanitisedCLIEnv mirrors testkit's unexported sanitisedServeEnv: the
// parent env minus the RECALL_* backend selectors, with the fake embedder
// tier primed. Re-derived here (rather than exported from testkit, which
// this lane must not touch) so the raw CLI subprocess sees the same env
// RunCLI would hand it — browse resume needs no embedder, but the CLI
// still initializes one, so a stray inherited selector must be scrubbed.
func sanitisedCLIEnv(t *testing.T) []string {
	t.Helper()
	strip := map[string]struct{}{
		"RECALL_EMBEDDER":           {},
		"RECALL_TEI_ENDPOINT":       {},
		"RECALL_LLM_ENDPOINT":       {},
		"RECALL_FAKE_CONCEPT_TABLE": {},
	}
	out := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		eq := strings.IndexByte(kv, '=')
		if eq >= 0 {
			if _, drop := strip[kv[:eq]]; drop {
				continue
			}
		}
		out = append(out, kv)
	}
	if path, err := testkit.EnsureFakeConceptTablePath(); err == nil && path != "" {
		out = append(out, "RECALL_EMBEDDER=fake", "RECALL_FAKE_CONCEPT_TABLE="+path)
	}
	return out
}

// mcpTextContent concatenates the TextContent blocks of a CallToolResult.
// Local copy so this file does not couple to a sibling test helper that
// other writers are concurrently editing.
func mcpTextContent(res *sdk.CallToolResult) string {
	var out bytes.Buffer
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out.WriteString(tc.Text)
		}
	}
	return out.String()
}
