package acceptance

// SR-8 failure-matrix row: embedder down (E14 Task 3, t3.o7w.kh.hh.jc).
//
// Contract (from the ticket / SR-8 no-partial-degradation rule):
//
//   - BOTH paths report not_operational with availability.ReasonEmbedderDown
//     on every surface (CLI, REST, MCP), byte-identical reason across
//     surfaces.
//   - EVERY query mode — semantic, hybrid, lexical, browse — refuses with
//     the exact same embedder reason string on every surface. Lexical and
//     browse do NOT need the embedder, but the SR-8 gate sits before mode
//     dispatch so a partial query surface would silently drop the semantic
//     half of a hybrid intent. This file pins the identity property with
//     dedicated per-mode assertions per the ticket.
//   - REST POST /v1/query returns HTTP 503 with the reason in the JSON
//     error body (design decision D2).
//
// The scenario drives a real `recall serve` subprocess (testkit.StartServe)
// wired to a FakeTEIServer with SetHealthy(false) so the TEI tier probe
// genuinely fails end-to-end (net/http round-trip → tei.Client.Probe →
// availability.ProbeEmbedder). The chunker fake stays healthy so the
// down signal is unambiguously the embedder.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// embedderDownQueryText is the text payload for the ranked modes. Its
// content is irrelevant — every query is refused BEFORE mode dispatch —
// but keeping the constant here makes the mode table self-describing.
const embedderDownQueryText = "hello"

// TestStatus_EmbedderDown_Row exercises the whole SR-8 row in one file:
// status parity, per-mode refusal on every surface, and the REST 503 shape.
func TestStatus_EmbedderDown_Row(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// (1) Cross-surface status parity — both paths not_operational with
	// ReasonEmbedderDown on every surface, byte-identical reason.
	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}
	surfaces := []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceREST,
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
		if s.Query.Reason != availability.ReasonEmbedderDown {
			t.Errorf("surface %q: query reason = %q; want %q",
				surface, s.Query.Reason, availability.ReasonEmbedderDown)
		}
		if s.Ingest.State != availability.StateNotOperational {
			t.Errorf("surface %q: ingest state = %q; want %q",
				surface, s.Ingest.State, availability.StateNotOperational)
		}
		if s.Ingest.Reason != availability.ReasonEmbedderDown {
			t.Errorf("surface %q: ingest reason = %q; want %q",
				surface, s.Ingest.Reason, availability.ReasonEmbedderDown)
		}
	}

	// (2) Per-mode refusal on every surface. The identity property is
	// asserted by walking a shared mode table and matching the SAME
	// reason constant across CLI, REST, and MCP for every mode.
	//
	// Mode table is intentionally explicit — the ticket calls out
	// "EXPLICIT dedicated assertions that lexical and browse also fail
	// with the embedder reason", so per-mode subtests carry those
	// names in the failure output.
	modes := []struct {
		name string          // subtest label; also the wire mode string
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
			// Lexical does NOT touch the embedder, but the SR-8 gate
			// sits BEFORE mode dispatch — the whole query path is
			// refused when the embedder is down. This subtest pins
			// that no-partial-degradation rule.
			name: "lexical",
			req:  testkit.SurfaceRequest{Text: embedderDownQueryText, Mode: "lexical"},
		},
		{
			// Browse does NOT touch the embedder either. Same SR-8
			// no-partial-degradation rule as lexical.
			name: "browse",
			req:  testkit.SurfaceRequest{Mode: "browse"},
		},
	}

	// Subtests run sequentially: each takes ~1-3s (CLI subprocess is
	// the long tail), 12 subtests total. Parallel subtests would race
	// the outer function's ctx cancel (fired by t.Cleanup on return);
	// the epic gate's 600s timeout comfortably covers a serial pass
	// and the failure output stays readable.
	for _, m := range modes {
		m := m
		t.Run("cli_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunCLI(runCtx, h, m.req)
			assertRefusedWithEmbedderReason(t, testkit.StatusSurfaceCLI, m.name, err)
		})
		t.Run("mcp_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunMCP(runCtx, h, m.req)
			assertRefusedWithEmbedderReason(t, testkit.StatusSurfaceMCP, m.name, err)
		})
		t.Run("rest_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			// Use the raw REST helper so the assertion inspects the
			// HTTP status code AND the body — testkit.RunREST wraps
			// non-200 as an error string, which is enough for the
			// reason-identity check but not for the D2 503 shape.
			status, body := postRawRESTQuery(t, runCtx, h, m.req)
			assertREST503WithEmbedderReason(t, m.name, status, body)
		})
	}
}

// assertRefusedWithEmbedderReason pins the identity property: the caller's
// surface returned an error and that error mentions the exact
// availability.ReasonEmbedderDown constant. Substring match is deliberate
// — CLI wraps stderr, MCP wraps tool text, REST wraps status+body — but
// every surface's error path MUST carry the reason constant verbatim.
func assertRefusedWithEmbedderReason(t *testing.T, surface, mode string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("surface %q mode %q: expected refusal, got success (SR-8 no-partial-degradation)",
			surface, mode)
	}
	if !strings.Contains(err.Error(), availability.ReasonEmbedderDown) {
		t.Errorf("surface %q mode %q: error %q does not contain reason %q",
			surface, mode, err.Error(), availability.ReasonEmbedderDown)
	}
}

// assertREST503WithEmbedderReason pins design decision D2 for the REST
// query surface: the response is HTTP 503 with the reason in the error
// body. The body is expected to be JSON {"error":"..."} per the shared
// writeJSONError shape; the reason MUST appear in the error field.
func assertREST503WithEmbedderReason(t *testing.T, mode string, status int, body []byte) {
	t.Helper()
	if status != http.StatusServiceUnavailable {
		t.Errorf("REST mode %q: status = %d; want %d (D2 503 for refused query)\n--- body ---\n%s",
			mode, status, http.StatusServiceUnavailable, string(body))
	}
	if !bytes.Contains(body, []byte(availability.ReasonEmbedderDown)) {
		t.Errorf("REST mode %q: body %q does not contain reason %q",
			mode, string(body), availability.ReasonEmbedderDown)
	}
}

// postRawRESTQuery issues POST /v1/query against the harness with the
// SurfaceRequest and returns the raw HTTP status code + body — the two
// signals D2 pins. Independent of testkit.RunREST (which wraps non-200
// as an error string, discarding the status code).
func postRawRESTQuery(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) (int, []byte) {
	t.Helper()
	// Build the same wire body testkit.RunREST would send. The subset
	// used here (text, mode) is enough for every mode row; the shared
	// helper lives in surfacerunner.go but is unexported, so we build
	// the minimal body inline rather than widening the testkit API for
	// one call site.
	body := map[string]any{}
	if req.Text != "" {
		body["text"] = req.Text
	}
	if req.Mode != "" {
		body["mode"] = req.Mode
	}
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal REST body: %v", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(buf))
	if err != nil {
		t.Fatalf("build REST request: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(httpReq)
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
