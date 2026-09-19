package acceptance

// Cross-surface equivalence acceptance (E10 Task 4 subtask mw —
// t3.o7w.w7.5k.mw). Drives one resident `recall serve` subprocess and,
// for a representative query set covering every retrieval mode, dispatches
// the SAME SurfaceRequest through CLI (subprocess), REST (loopback POST),
// and MCP (SDK client over Streamable HTTP) via testkit.RunCLI / RunREST /
// RunMCP. testkit.CheckEquivalence asserts the three *core.Page results
// agree on IDs / order / scores (within epsilon) and cursor-presence.
//
// Coverage pins to the ticket's mode categories:
//
//   - browse   (no text, source+scope filter)
//   - lexical  (distinctive token)
//   - filtered (tag/kv annotation filter — annotation seeded through the
//               live REST surface so all three surfaces observe the same
//               committed row when they query)
//   - semantic (paraphrase text against the fake concept-basis embedder)
//   - hybrid   (paraphrase text plus distinctive token)
//
// Every case here runs on all three surfaces. Semantic and hybrid
// need the fake concept-basis embedder wired into every subprocess
// (the resident serve + each ephemeral CLI); testkit.StartServe
// records ServeOptions.Env onto ServeHarness.Env, and RunCLI appends
// that same slice onto the sanitised child env — so passing the
// fake-tier knobs to StartServe transparently reaches the CLI too.
//
// Two additional pins per the ticket:
//
//   * InjectedDivergence — perturb a copy of one surface's page (swap two
//     results; nudge a score beyond epsilon) and assert CheckEquivalence
//     REPORTS the divergence. Proves the checker's sensitivity without
//     touching real fixtures on disk.
//
//   * NoCredentials — no Authorization header on any surface request; no
//     auth env vars appended to the serve subprocess. Loopback is
//     credentials-free by design (SR-7.1).
//
// No corpus literals appear here; every item / channel / token / concept
// query flows through the testkit constant surface.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// equivEpsilon bounds the per-envelope score comparison in
// CheckEquivalence. Every surface routes through the same core.Query on
// the same DB, so the three copies of a score should be byte-identical.
// A small non-zero epsilon protects against a future JSON codec swap
// (e.g. shortest-round-trip vs %v) turning a bit-exact value into a
// visibly-equivalent but non-identical float; a real ranking regression
// dwarfs this budget.
const equivEpsilon = 1e-9

// equivFilterTag is the tag we annotate onto a single corpus item so the
// filtered-mode query has a deterministic single-item expected set. The
// name is unique to this file so a shared-DB regression (an unrelated
// suite writing the same tag) surfaces as a test failure rather than a
// silent pass.
const equivFilterTag = "e10-equiv-filter-tag"

// startEquivalenceHarness prepares a state dir with the fake embedder
// (drained to completion so semantic KNN has vectors on disk) and starts
// one `recall serve` subprocess wired to the same fake tier via env
// pass-through. Callers reuse ONE harness across every equivalence
// subtest — build cost is real (a full `go build` on the first call).
func startEquivalenceHarness(t *testing.T) *testkit.ServeHarness {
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
	// Close the store BEFORE the subprocess opens the SQLite file — same
	// discipline as prepareStateDir in serve_lifecycle_test.go.
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	// Concept table file the CLI's fake.LoadConceptTable will pick up
	// when the serve subprocess resolves its embedder.
	ctPath := testkit.WriteFakeConceptTableJSON(t)

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env: []string{
			config.EmbedderEnvVar + "=" + config.EmbedderTierFake,
			config.FakeConceptTablePathEnvVar + "=" + ctPath,
		},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness
}

// seedEquivFilterTag posts a single annotate to the live REST server so
// every subsequent query — from any surface — sees the same committed
// tag row. Using REST rather than a direct-store write keeps the state
// change on the same code path a real client would use, so a regression
// in the annotate handler surfaces here too.
func seedEquivFilterTag(t *testing.T, h *testkit.ServeHarness) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": testkit.ItemInfraOncallBoot,
		"tags":        []string{equivFilterTag},
	})
	if err != nil {
		t.Fatalf("marshal annotate body: %v", err)
	}
	req, err := http.NewRequestWithContext(context.Background(),
		http.MethodPost, h.BaseURL+rest.AnnotatePath, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build annotate request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", rest.AnnotatePath, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("seed annotate: status %d: %s", resp.StatusCode, string(respBody))
	}
}

// equivCase is one entry in the equivalence matrix. Surfaces enumerates
// which of {"cli","rest","mcp"} must agree; every named surface must
// return a *core.Page and CheckEquivalence must accept the map.
type equivCase struct {
	name     string
	req      testkit.SurfaceRequest
	surfaces []string
}

// runSurface dispatches req through the named surface and returns the
// decoded *core.Page or fatals via t.
func runSurface(ctx context.Context, t *testing.T, name string, h *testkit.ServeHarness, req testkit.SurfaceRequest) *core.Page {
	t.Helper()
	var (
		page *core.Page
		err  error
	)
	switch name {
	case "cli":
		page, err = testkit.RunCLI(ctx, h, req)
	case "rest":
		page, err = testkit.RunREST(ctx, h, req)
	case "mcp":
		page, err = testkit.RunMCP(ctx, h, req)
	default:
		t.Fatalf("unknown surface %q", name)
	}
	if err != nil {
		t.Fatalf("surface %q: %v", name, err)
	}
	if page == nil {
		t.Fatalf("surface %q returned nil page", name)
	}
	return page
}

// TestCrossSurfaceEquivalence_AllModes is the load-bearing acceptance
// pin. One serve subprocess + one seeded annotation, then five queries
// each dispatched through every surface listed on their equivCase.
// CheckEquivalence over the resulting map must return nil for every
// case; a divergence points at a production bug in one of the three
// bindings.
func TestCrossSurfaceEquivalence_AllModes(t *testing.T) {
	h := startEquivalenceHarness(t)
	seedEquivFilterTag(t, h)
	ctx := context.Background()

	kFive := 5
	kTen := 10
	twenty := 20

	all := []string{"cli", "rest", "mcp"}

	cases := []equivCase{
		{
			name: "browse_sec_triage_ring",
			req: testkit.SurfaceRequest{
				Mode:   "browse",
				Source: testkit.SourceSlackfake,
				Scope:  testkit.ChannelSecTriageRing,
				K:      &kFive,
			},
			surfaces: all,
		},
		{
			name: "lexical_token_beacon",
			req: testkit.SurfaceRequest{
				Mode: "lexical",
				Text: testkit.TokenBeacon,
				K:    &kTen,
			},
			surfaces: all,
		},
		{
			name: "filtered_by_seeded_tag",
			req: testkit.SurfaceRequest{
				// No mode / no text: this is a browse-shaped query
				// whose only predicate is the seeded annotation. The
				// three surfaces route the same filters[] payload
				// through core.Query and must agree exactly.
				Source:  testkit.SourceSlackfake,
				Filters: []testkit.SurfaceFilter{{Key: equivFilterTag}},
				K:       &kFive,
			},
			surfaces: all,
		},
		{
			name: "semantic_cost_surprise",
			req: testkit.SurfaceRequest{
				Mode: "semantic",
				Text: testkit.ConceptQueryCostSurprise,
				K:    &kTen,
			},
			surfaces: all,
		},
		{
			name: "hybrid_three_hit_kinds",
			req: testkit.SurfaceRequest{
				Mode: "hybrid",
				Text: testkit.HybridQueryText,
				K:    &twenty,
			},
			surfaces: all,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			pages := make(map[string]*core.Page, len(tc.surfaces))
			for _, s := range tc.surfaces {
				pages[s] = runSurface(ctx, t, s, h, tc.req)
			}
			if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
				t.Errorf("cross-surface divergence:\n%v", err)
			}
			// Sanity: non-empty except for filtered_by_seeded_tag where
			// exactly one item is expected but still non-empty. A
			// silently-empty result set on every surface would pass
			// CheckEquivalence trivially and hide a bug; assert
			// non-emptiness on the baseline surface.
			base := pages[tc.surfaces[0]]
			if len(base.Results) == 0 {
				t.Errorf("baseline surface %q returned 0 results; the case must exercise a non-empty page",
					tc.surfaces[0])
			}
		})
	}
}

// clonePageForPerturbation deep-copies enough of a *core.Page for the
// injected-divergence test to mutate ordering / scores without touching
// the original. Constituents and MatchedConstituents inside envelopes
// are aliased (not deep-copied) — we only mutate top-level fields.
func clonePageForPerturbation(p *core.Page) *core.Page {
	if p == nil {
		return nil
	}
	out := &core.Page{
		HasMore: p.HasMore,
		Results: make([]coretype.Envelope, len(p.Results)),
	}
	copy(out.Results, p.Results)
	if p.NextCursor != nil {
		s := *p.NextCursor
		out.NextCursor = &s
	}
	return out
}

// TestCrossSurfaceEquivalence_InjectedDivergenceDetected proves the
// checker's sensitivity: two forms of perturbation (swap two results;
// nudge a score beyond epsilon) applied to a COPY of the baseline page
// must be reported by CheckEquivalence. Ensures a real ranking
// divergence in production could not slip past the checker as a false
// negative. Fixtures on disk are untouched — we only mutate an
// in-memory copy.
func TestCrossSurfaceEquivalence_InjectedDivergenceDetected(t *testing.T) {
	h := startEquivalenceHarness(t)
	ctx := context.Background()
	kFive := 5

	req := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &kFive,
	}
	base, err := testkit.RunREST(ctx, h, req)
	if err != nil {
		t.Fatalf("baseline RunREST: %v", err)
	}
	if len(base.Results) < 2 {
		t.Fatalf("baseline page needs >=2 results for the swap perturbation; got %d",
			len(base.Results))
	}

	// Perturbation 1: swap the top two envelopes on a COPY. Since the
	// two envelopes carry distinct constituent item IDs, the checker
	// must flag a rank-0 constituent-ID mismatch.
	swap := clonePageForPerturbation(base)
	swap.Results[0], swap.Results[1] = swap.Results[1], swap.Results[0]
	pagesSwap := map[string]*core.Page{
		"aaa_base": base,
		"bbb_swap": swap,
	}
	if err := testkit.CheckEquivalence(pagesSwap, equivEpsilon); err == nil {
		t.Errorf("CheckEquivalence accepted a swapped copy; expected a rank/ID mismatch report")
	} else if !strings.Contains(err.Error(), "constituent IDs mismatch") {
		t.Errorf("swap: err=%v; want it to name the constituent IDs mismatch", err)
	}

	// Perturbation 2: nudge rank-0 score well beyond epsilon on a copy.
	// The checker must flag a score mismatch.
	scored := clonePageForPerturbation(base)
	scored.Results[0].Score += 1.0
	pagesScore := map[string]*core.Page{
		"aaa_base":  base,
		"bbb_score": scored,
	}
	if err := testkit.CheckEquivalence(pagesScore, equivEpsilon); err == nil {
		t.Errorf("CheckEquivalence accepted a score-nudged copy; expected a score mismatch report")
	} else if !strings.Contains(err.Error(), "score mismatch") {
		t.Errorf("score nudge: err=%v; want it to name the score mismatch", err)
	}

	// Belt-and-braces: the ORIGINAL base compared against itself must
	// still pass — proves the perturbations didn't mutate the shared
	// backing arrays.
	pagesSelf := map[string]*core.Page{
		"a": base,
		"b": base,
	}
	if err := testkit.CheckEquivalence(pagesSelf, equivEpsilon); err != nil {
		t.Errorf("base vs base unexpectedly diverged: %v", err)
	}
}

// TestCrossSurfaceEquivalence_NoCredentialsSurface pins the "no auth"
// contract. Two assertions:
//
//   - A raw POST /v1/query without an Authorization header returns 200.
//     Documents that the loopback REST surface accepts no credentials
//     (SR-7.1).
//   - The harness's subprocess is not launched with any auth-shaped env
//     var. We assert this by construction: we never appended one in
//     startEquivalenceHarness, and testkit.sanitisedServeEnv passes the
//     parent env through minus the fake-tier keys — auth vars, if
//     present in the parent, are also passed through, but recall
//     interprets none of them. Rather than dump the child env, we probe
//     the wire: a request with a syntactically-valid Authorization
//     header must be accepted (proving no policy checks it) and the
//     absence of a header must also be accepted.
func TestCrossSurfaceEquivalence_NoCredentialsSurface(t *testing.T) {
	h := startEquivalenceHarness(t)

	body := []byte(`{"mode":"browse","source":"` + testkit.SourceSlackfake +
		`","scope":"` + testkit.ChannelSecTriageRing + `"}`)

	// Case 1: no Authorization header.
	req1, err := http.NewRequest(http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request 1: %v", err)
	}
	req1.Header.Set("Content-Type", "application/json")
	if got := req1.Header.Get("Authorization"); got != "" {
		t.Fatalf("test built a request that carries Authorization=%q; loopback surface must be exercised without credentials",
			got)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatalf("POST /v1/query without auth: %v", err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Errorf("no-auth POST returned %d; want 200 (SR-7.1 loopback is credentials-free)", resp1.StatusCode)
	}

	// Case 2: an ignored Authorization header must not change the
	// response (no auth policy is consulted).
	req2, err := http.NewRequest(http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request 2: %v", err)
	}
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer ignored-by-surface")
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("POST /v1/query with auth header: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Errorf("auth-header POST returned %d; want 200 (SR-7.1: loopback ignores Authorization)", resp2.StatusCode)
	}
}
