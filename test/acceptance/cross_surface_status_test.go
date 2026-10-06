package acceptance

// Cross-surface status equivalence acceptance (E14 Task 2 subtask
// t3.o7w.kh.33.dw). Drives one resident `recall serve` subprocess
// per scenario and calls testkit.Status to fan out `recall status
// --json` and MCP recall_status. Each response is decoded into the
// shared availability.Status struct and the two must be
// field-identical.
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
//       reason string must be BYTE-IDENTICAL across CLI / MCP.
//
// Byte identity (SR-14.1, SR-17): with no supervisor state, each
// scenario's CLI --json, CLI table and MCP text output are byte-identical
// to commit 237ea59's (testkit.StatusGolden). A third scenario writes a
// fresh supervisor heartbeat into the healthy setup's state directory:
// the supervisor block is then present and equal on both surfaces, and
// cutting it out leaves the healthy goldens byte for byte. The stale
// heartbeat, serve-down, sidecar, degraded-start and embedder device
// (selected device, device not_started reasons) cases live in
// status_supervisor_test.go.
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
	"bytes"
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
	"github.com/gabemahoney/recall/internal/supervise"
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
// criterion in the "everything reachable" case: both surfaces
// return field-identical availability.Status structs, and the query
// path is operational on every surface. Ingest may be down (a
// loopback serve process has no Slack tail — ProbeTail reports
// tail-unavailable), but the state MUST match on both surfaces.
func TestStatus_CrossSurfaceEquivalence_Healthy(t *testing.T) {
	t.Parallel()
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
	// nil return means the two surfaces agreed. Re-check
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
	assertStatusGoldens(t, testkit.StatusScenarioHealthy, captureStatusOutputs(ctx, t, h), false)
}

// TestStatus_CrossSurfaceEquivalence_EmbedderDown pins the epic
// parity criterion under an injected fault: TEI is unreachable, so
// the query path is down with ReasonEmbedderDown, and every surface
// reports the SAME reason string (the SR-8 identity property applied
// to cross-surface status rendering).
//
// Serial: the TEI endpoint is a closed port that must stay closed for the
// whole test; a parallel test could bind it.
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
	// with the exact ReasonEmbedderDown constant. Iterating both
	// surfaces (rather than just the baseline) makes the "identical
	// reason" property explicit in the failure diagnostic.
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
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
	assertStatusGoldens(t, testkit.StatusScenarioEmbedderDown, captureStatusOutputs(ctx, t, h), false)
}

// TestStatus_CrossSurfaceEquivalence_SupervisorBlock is the healthy
// scenario plus a fresh supervisor heartbeat with recorded children in
// the state directory. Both surfaces carry the block, equal field by
// field, with the running verdict and the children as recorded; with
// the block cut out, every output is still the healthy golden byte for
// byte.
func TestStatus_CrossSurfaceEquivalence_SupervisorBlock(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})
	written := testkit.WriteSupervisorState(t, h.StateDir, testkit.FreshSupervisorState(
		testkit.SupervisorChildFixture{Name: supervise.ChildServe, State: supervise.ChildRunning, RestartsLastHour: 1},
	))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with supervisor state: %v", err)
	}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		sup := statuses[surface].Supervisor
		if sup == nil {
			t.Fatalf("surface %q: no supervisor block with supervisor state present", surface)
		}
		if sup.Heartbeat.String() != testkit.SupervisorHeartbeatRunning {
			t.Fatalf("surface %q: verdict %q, want %q", surface, sup.Heartbeat, testkit.SupervisorHeartbeatRunning)
		}
		if sup.LastHeartbeatAt == nil || !sup.LastHeartbeatAt.Equal(written.Heartbeat.BeatAt) {
			t.Fatalf("surface %q: last heartbeat %v, want %v", surface, sup.LastHeartbeatAt, written.Heartbeat.BeatAt)
		}
		serve := written.Children[supervise.ChildServe]
		if len(sup.Children) != 1 || sup.Children[0].Name != supervise.ChildServe ||
			sup.Children[0].State != string(serve.State) || sup.Children[0].RestartsLastHour != serve.RestartsLastHour {
			t.Fatalf("surface %q: children %+v, want one %q child as recorded (%+v)", surface, sup.Children, supervise.ChildServe, serve)
		}
	}
	assertStatusGoldens(t, testkit.StatusScenarioHealthy, captureStatusOutputs(ctx, t, h), true)
}

// statusOutputs holds one scenario's raw status output per golden
// surface.
type statusOutputs map[string][]byte

// captureStatusOutputs reads the raw CLI --json, CLI table and MCP text
// status output from the harness.
func captureStatusOutputs(ctx context.Context, t *testing.T, h *testkit.ServeHarness) statusOutputs {
	t.Helper()
	cliJSON, err := testkit.RunCLIStatusOutput(ctx, h, true)
	if err != nil {
		t.Fatalf("recall status --json: %v", err)
	}
	cliTable, err := testkit.RunCLIStatusOutput(ctx, h, false)
	if err != nil {
		t.Fatalf("recall status: %v", err)
	}
	mcpText, err := testkit.RunMCPStatusText(ctx, h)
	if err != nil {
		t.Fatalf("recall_status: %v", err)
	}
	return statusOutputs{
		testkit.StatusGoldenCLIJSON:  cliJSON,
		testkit.StatusGoldenCLITable: cliTable,
		testkit.StatusGoldenMCPText:  []byte(mcpText),
	}
}

// assertStatusGoldens compares each output with scenario's 237ea59
// golden byte for byte. With withBlock, each output must carry the
// supervisor block, which is cut out first; without it, the raw output
// is compared as is.
func assertStatusGoldens(t *testing.T, scenario string, outs statusOutputs, withBlock bool) {
	t.Helper()
	for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable, testkit.StatusGoldenMCPText} {
		got := outs[surface]
		if withBlock {
			var err error
			if surface == testkit.StatusGoldenCLITable {
				got, err = testkit.StripSupervisorTable(got)
			} else {
				got, err = testkit.StripSupervisorJSON(got)
			}
			if err != nil {
				t.Fatalf("%s/%s: %v\n--- output ---\n%s", scenario, surface, err, outs[surface])
			}
		}
		want, err := testkit.StatusGolden(scenario, surface)
		if err != nil {
			t.Fatalf("%v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s/%s differs from the 237ea59 golden\n--- got ---\n%q\n--- golden ---\n%q", scenario, surface, got, want)
		}
	}
}

// Guardrail — assert testkit surface constants stay aligned. A rename
// on the runner side (say, "cli" → "cli_status") would silently break
// the acceptance's per-surface iteration above; pinning the map keys
// here catches such drift with a clear diagnostic.
func TestStatus_CrossSurface_RunnerSurfaceKeysStable(t *testing.T) {
	t.Parallel()
	want := map[string]string{
		"cli": testkit.StatusSurfaceCLI,
		"mcp": testkit.StatusSurfaceMCP,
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
