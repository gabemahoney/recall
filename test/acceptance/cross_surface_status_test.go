package acceptance

// Cross-surface status equivalence acceptance (E14 Task 2 subtask
// t3.o7w.kh.33.dw). Drives one resident `recall serve` subprocess
// per scenario and calls testkit.Status to fan out `recall status
// --json`, GET /v1/status, and MCP recall_status. Each response is
// decoded into the shared availability.Status struct and the three
// must be field-identical.
//
// Two scenarios:
//
//   (a) "healthy" — TEI + llama-server (chunker) health seams both
//       resolve to loopback httptest servers that answer the probes
//       the availability package hits (/info + /embed for TEI,
//       /health for llama-server). The query path must report
//       operational on every surface.
//
//   (b) "embedder down" — TEI endpoint is redirected to a closed
//       loopback listener so ProbeEmbedder returns down; llama-server
//       stays reachable. The query path must report not_operational
//       with reason ReasonEmbedderDown on every surface, and the
//       reason string must be BYTE-IDENTICAL across CLI / REST / MCP.
//
// Exhaustive fault coverage (chunker down, DB down, upgrade in
// progress, etc.) is Task 3's cross-surface runner responsibility —
// this file only proves the epic's parity criterion with two
// representative cases.
//
// Discipline (per ticket): uses only testkit helpers and constants
// plus availability's exported reason surface. The equivalence
// checker (testkit.CheckStatusEquivalence) lives in the same
// testkit/statusrunner.go the Task 3 harness ships, so the acceptance
// assertion goes through the same first-diverging-field diagnostic an
// exhaustive fault sweep would use.

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// startFakeLlamaServer returns a loopback httptest.Server that
// answers llm.HTTPClient.Health: GET /health with {"status":"ok"}.
// Same cleanup discipline as startFakeTEI.
func startFakeLlamaServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// pickClosedLoopbackURL binds a fresh loopback listener, records its
// address, and closes it immediately. The returned URL points at a
// port on 127.0.0.1 that is guaranteed to refuse a new connection
// for the duration of the test — driving ProbeEmbedder to return
// down with ReasonEmbedderDown.
func pickClosedLoopbackURL(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind loopback: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "http://" + addr
}

// startStatusHarness prepares a state dir (fake embedder tier for the
// query worker, though this test never issues a query) and starts a
// `recall serve` subprocess wired via extraEnv appended AFTER the
// testkit's fake-tier defaults. Passing RECALL_EMBEDDER= (empty)
// overrides the default so the subprocess resolves the DEFAULT TEI
// tier — used by the embedder-down scenario to genuinely fail the
// TEI probe.
func startStatusHarness(t *testing.T, extraEnv []string) *testkit.ServeHarness {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env:      extraEnv,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness
}

// TestStatus_CrossSurfaceEquivalence_Healthy pins the epic parity
// criterion in the "everything reachable" case: all three surfaces
// return field-identical availability.Status structs, and the query
// path is operational on every surface. Ingest may be down (a
// loopback serve process has no Slack tail — ProbeTail reports
// tail-unavailable), but the state MUST match on all three surfaces.
func TestStatus_CrossSurfaceEquivalence_Healthy(t *testing.T) {
	llmSrv := startFakeLlamaServer(t)
	// Fake tier is the sanitised-env default (testkit.sanitisedServeEnv
	// primes RECALL_EMBEDDER=fake + a valid concept table path so the
	// tier-aware embedder probe reports healthy in-process). We only
	// need to point RECALL_LLM_ENDPOINT at a live health seam so the
	// chunker probe agrees.
	h := startStatusHarness(t, []string{
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	// The Status runner already invoked CheckStatusEquivalence; a
	// nil return means the three surfaces agreed. Re-check
	// explicitly so the acceptance test's own diagnostic surfaces on
	// a future refactor that stops calling the checker internally.
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}

	// Baseline the CLI surface — CheckStatusEquivalence picks a
	// deterministic baseline alphabetically (cli); asserting the
	// baseline's query state pins the "healthy query path" fact
	// once and every other surface follows by equivalence.
	baseline := statuses[testkit.StatusSurfaceCLI]
	if baseline.Query.State != availability.StateOperational {
		t.Fatalf("query path expected operational on healthy backends; got %+v\n--- serve output ---\n%s",
			baseline.Query, h.Output.String())
	}
	if baseline.Query.Reason != "" {
		t.Fatalf("operational query path must carry empty Reason; got %q", baseline.Query.Reason)
	}
}

// TestStatus_CrossSurfaceEquivalence_EmbedderDown pins the epic
// parity criterion under an injected fault: TEI is unreachable, so
// the query path is down with ReasonEmbedderDown, and every surface
// reports the SAME reason string (the SR-8 identity property applied
// to cross-surface status rendering).
func TestStatus_CrossSurfaceEquivalence_EmbedderDown(t *testing.T) {
	// Force the default TEI tier by explicitly clearing
	// RECALL_EMBEDDER (later-wins overrides the sanitised env's fake
	// default) and point RECALL_TEI_ENDPOINT at a closed loopback
	// port so the TEI probe genuinely fails to dial. llama-server
	// stays healthy so the ingest-side chunker probe agrees across
	// surfaces and the failure is unambiguously the embedder.
	closedTEI := pickClosedLoopbackURL(t)
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=", // clear fake-tier default
		config.TEIEndpointEnvVar + "=" + closedTEI,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with embedder down: %v", err)
	}

	// Every surface must name the embedder as the failing dependency
	// with the exact ReasonEmbedderDown constant. Iterating all three
	// (rather than just the baseline) makes the "identical reason"
	// property explicit in the failure diagnostic.
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceREST, testkit.StatusSurfaceMCP} {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing from Status runner output", surface)
		}
		if s.Query.State != availability.StateNotOperational {
			t.Fatalf("surface %q: query state = %q; want %q", surface, s.Query.State, availability.StateNotOperational)
		}
		if s.Query.Reason != availability.ReasonEmbedderDown {
			t.Fatalf("surface %q: query reason = %q; want %q (identity across surfaces)",
				surface, s.Query.Reason, availability.ReasonEmbedderDown)
		}
	}
}

// Guardrail — assert testkit surface constants stay aligned. A rename
// on the runner side (say, "cli" → "cli_status") would silently break
// the acceptance's per-surface iteration above; pinning the map keys
// here catches such drift with a clear diagnostic.
func TestStatus_CrossSurface_RunnerSurfaceKeysStable(t *testing.T) {
	want := map[string]string{
		"cli":  testkit.StatusSurfaceCLI,
		"rest": testkit.StatusSurfaceREST,
		"mcp":  testkit.StatusSurfaceMCP,
	}
	for expected, got := range want {
		if got != expected {
			t.Fatalf("testkit surface constant drift: %s != %q", got, expected)
		}
	}
}

// Belt-and-braces — used only for a debug failure line so t.Logf
// stays readable during subprocess flake investigations.
func fmtStatusForLog(s availability.Status) string {
	return fmt.Sprintf("query=%s/%q ingest=%s/%q upgrade=%v",
		s.Query.State, s.Query.Reason, s.Ingest.State, s.Ingest.Reason, s.Upgrade)
}

var _ = fmtStatusForLog // suppress unused warning until a debug log needs it
