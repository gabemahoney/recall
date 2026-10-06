package acceptance

// Cross-surface equivalence acceptance (E10 Task 4 subtask mw —
// t3.o7w.w7.5k.mw). Drives one resident `recall serve` subprocess and,
// for a representative query set covering every retrieval mode, dispatches
// the SAME SurfaceRequest through CLI (subprocess) and MCP (SDK client
// over Streamable HTTP) via testkit.RunCLI / RunMCP.
// testkit.CheckEquivalence asserts the two *core.Page results agree on
// IDs / order / scores (within epsilon) and cursor-presence.
//
// Coverage pins to the ticket's mode categories:
//
//   - browse   (no text, source+scope filter)
//   - lexical  (distinctive token)
//   - filtered (tag/kv annotation filter — annotation seeded through the
//               live MCP surface so both surfaces observe the same
//               committed row when they query)
//   - semantic (paraphrase text against the fake concept-basis embedder)
//   - hybrid   (paraphrase text plus distinctive token)
//
// Every case here runs on both surfaces. Semantic and hybrid
// need the fake concept-basis embedder wired into every subprocess
// (the resident serve + each ephemeral CLI); testkit.StartServe
// records ServeOptions.Env onto ServeHarness.Env, and RunCLI appends
// that same slice onto the sanitised child env — so passing the
// fake-tier knobs to StartServe transparently reaches the CLI too.
//
// Additional pins per the ticket:
//
//   * request_id echo/distinctness — every surface's fresh-query page
//     carries a present, well-formed canonical lowercase v4 UUID
//     request_id (SR-2.1), asserted per surface via
//     testkit.WellFormedRequestID, and the ids are PAIRWISE
//     DISTINCT (per-fresh-query minting). Distinctness is asserted HERE,
//     never inside CheckEquivalence, which by design never value-compares
//     ids (PM ruling).
//
//   * InjectedDivergence — perturb a copy of one surface's page (swap two
//     results; nudge a score beyond epsilon; and, on copies carrying the
//     poster-filter fixture's matched_posters (SR-9.1), drop an entry,
//     reorder entries, change a current_name, null a current_name, and
//     absent vs an empty list; and, on copies carrying envelope posters
//     (SR-9.2) built from the poster-filter fixture's constants, drop or
//     reorder an entry, change a poster_id, change, drop or reorder a
//     names_at_ingest name, null names_at_ingest, change or null a
//     current_name and absent vs present lists) and assert
//     CheckEquivalence REPORTS the divergence, naming both surfaces.
//     Proves the checker's sensitivity without touching real fixtures on
//     disk.
//
//   * ConnectorPosters — a connector deployment (Epic 10's connector
//     serve env) loaded with the testkit poster-filter fixture
//     (testkit.PreparePosterFilterState), enforced visibility: admin and
//     both declared bot callers run every mode WITHOUT the poster filter
//     on both surfaces, and the pages must be equivalent, envelope posters
//     included. The multi-author thread chunk is on every ranked page of
//     a caller who can see it, with its posters in first-appearance
//     order. What each entry holds is internal/core's to test; the JSON
//     shape is cmd/recall's.
//
//   * request_id sensitivity — extend the perturbation pattern to the
//     request_id SHAPE dimension: a missing or malformed id is REPORTED
//     (naming the surface), while a value-only id difference is NOT
//     reported. Guards both that a surface dropping the field is caught
//     and that the checker never regresses into value-comparing ids.
//
//   * NoCredentials — no Authorization header on the MCP Streamable HTTP
//     request; no auth env vars appended to the serve subprocess. The MCP
//     HTTP surface is credentials-free by design (SR-7.1).
//
// No corpus literals appear here; every item / channel / token / concept
// query flows through the testkit constant surface.

import (
	"context"
	"slices"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// equivEpsilon bounds the per-envelope score comparison in
// CheckEquivalence. Every surface routes through the same core.Query on
// the same DB, so the two copies of a score should be byte-identical.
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

// seedEquivFilterTag calls the live MCP recall_annotate tool over the
// Streamable HTTP surface so every subsequent query — from any surface —
// sees the same committed tag row. Seeding through a live serving surface
// rather than a direct-store write keeps the state change on the same code
// path a real client would use, so a regression in the annotate handler
// surfaces here too.
func seedEquivFilterTag(t *testing.T, h *testkit.ServeHarness) {
	t.Helper()
	ctx := context.Background()
	session, err := testkit.DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		t.Fatalf("dial MCP for annotate seed: %v", err)
	}
	defer func() { _ = session.Close() }()

	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name: "recall_annotate",
		Arguments: map[string]any{
			"source":      testkit.SourceSlackfake,
			"external_id": testkit.ItemInfraOncallBoot,
			"tags":        []string{equivFilterTag},
		},
	})
	if err != nil {
		t.Fatalf("recall_annotate CallTool: %v", err)
	}
	if res.IsError {
		t.Fatalf("recall_annotate seed tool error: %s", mcpAnnotateTextOf(res))
	}
}

// mcpAnnotateTextOf extracts the first TextContent block from a
// recall_annotate CallToolResult for diagnostics on the error path.
func mcpAnnotateTextOf(res *sdk.CallToolResult) string {
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			return tc.Text
		}
	}
	return ""
}

// equivCase is one entry in the equivalence matrix. Surfaces enumerates
// which of {"cli","mcp"} must agree; every named surface must return a
// *core.Page and CheckEquivalence must accept the map.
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

// assertPerSurfaceRequestIDs asserts the SR-2.1 request-id contract on a
// map of fresh-query pages: each surface's page carries a present,
// well-formed canonical lowercase v4 UUID request_id (via the shared
// testkit.WellFormedRequestID predicate), and the ids are PAIRWISE
// distinct across surfaces. Distinctness is asserted here — never inside
// testkit.CheckEquivalence, which by design never value-compares ids —
// because every surface run in this suite is an independent fresh query
// that must mint its own id. A shared/echoed id (e.g. a surface that
// forwarded another's id, or a global cached id) would collide here.
func assertPerSurfaceRequestIDs(t *testing.T, pages map[string]*core.Page) {
	t.Helper()
	seen := make(map[string]string, len(pages)) // id -> first surface that carried it
	for name, p := range pages {
		if p == nil {
			t.Errorf("surface %q: nil page (cannot check request_id)", name)
			continue
		}
		if p.RequestID == nil {
			t.Errorf("surface %q: request_id absent; SR-2.1 mints one on every fresh query", name)
			continue
		}
		id := *p.RequestID
		if !testkit.WellFormedRequestID(id) {
			t.Errorf("surface %q: request_id %q is not a canonical lowercase v4 UUID", name, id)
			continue
		}
		if prev, dup := seen[id]; dup {
			t.Errorf("request_id collision: surfaces %q and %q both minted %q; each fresh query must mint a distinct id (SR-2.1/SR-7.2)",
				prev, name, id)
			continue
		}
		seen[id] = name
	}
}

// TestCrossSurfaceEquivalence_AllModes is the load-bearing acceptance
// pin. One serve subprocess + one seeded annotation, then five queries
// each dispatched through every surface listed on their equivCase.
// CheckEquivalence over the resulting map must return nil for every
// case; a divergence points at a production bug in one of the two
// bindings.
func TestCrossSurfaceEquivalence_AllModes(t *testing.T) {
	t.Parallel()
	h := startEquivalenceHarness(t)
	seedEquivFilterTag(t, h)
	ctx := context.Background()

	kFive := 5
	kTen := 10
	twenty := 20

	all := []string{"cli", "mcp"}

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
				// two surfaces route the same filters[] payload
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
			// SR-2.1 / SR-7.2: every surface mints its own request_id on a
			// fresh query. CheckEquivalence already shape-checks presence
			// and well-formedness per page (and deliberately never
			// value-compares ids), but per the PM ruling cross-surface
			// DISTINCTNESS is asserted HERE, never inside the checker.
			// Assert (a) each surface's id is present + a canonical
			// lowercase v4 UUID via the shared testkit helper, and (b) the
			// ids are PAIRWISE distinct — proving each surface run is an
			// independent fresh query that mints its own id rather than
			// echoing a shared one.
			assertPerSurfaceRequestIDs(t, pages)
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
//
// RequestID is copied through (a fresh *string) so the clone carries a
// present, well-formed id by default. CheckEquivalence now
// unconditionally shape-checks request_id on EVERY page, so a clone that
// dropped the field would inject a spurious "request_id absent" line into
// the diagnostic and mask which perturbation the test is actually
// isolating. Copying it keeps each perturbation test surgical: only the
// mutation under test appears in the reported divergence. The request_id
// sensitivity tests below mutate this copied id deliberately.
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
	if p.RequestID != nil {
		id := *p.RequestID
		out.RequestID = &id
	}
	if p.MatchedPosters != nil {
		out.MatchedPosters = cloneMatchedPosters(p.MatchedPosters)
	}
	return out
}

// cloneMatchedPosters deep-copies a matched_posters list (its name
// pointers included), so a perturbation never reaches the original.
func cloneMatchedPosters(ms []core.MatchedPoster) []core.MatchedPoster {
	out := make([]core.MatchedPoster, len(ms))
	for i, m := range ms {
		out[i] = core.MatchedPoster{PosterID: m.PosterID}
		if m.MatchedName != nil {
			v := *m.MatchedName
			out[i].MatchedName = &v
		}
		if m.CurrentName != nil {
			v := *m.CurrentName
			out[i].CurrentName = &v
		}
	}
	return out
}

// TestCrossSurfaceEquivalence_InjectedDivergenceDetected proves the
// checker's sensitivity: perturbations (swap two results; nudge a score
// beyond epsilon; the matched_posters and envelope posters forms of
// assertMatchedPostersDivergenceDetected and
// assertHitPostersDivergenceDetected) applied to a COPY of the baseline
// page must be reported by CheckEquivalence. Ensures a real ranking
// divergence in production could not slip past the checker as a false
// negative. Fixtures on disk are untouched — we only mutate an
// in-memory copy.
func TestCrossSurfaceEquivalence_InjectedDivergenceDetected(t *testing.T) {
	t.Parallel()
	h := startEquivalenceHarness(t)
	ctx := context.Background()
	kFive := 5

	req := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &kFive,
	}
	base, err := testkit.RunMCP(ctx, h, req)
	if err != nil {
		t.Fatalf("baseline RunMCP: %v", err)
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

	assertMatchedPostersDivergenceDetected(t, base)
	assertHitPostersDivergenceDetected(t, base)
}

// assertMatchedPostersDivergenceDetected perturbs the matched_posters
// (SR-9.1) of copies of base and requires CheckEquivalence to report
// each perturbation as a matched_posters mismatch naming both surfaces.
// The baseline copy carries the poster-filter fixture's shared-name
// resolution (two entries, both names present on each); a pair of
// identical copies must still pass.
func assertMatchedPostersDivergenceDetected(t *testing.T, base *core.Page) {
	t.Helper()
	withMatched := func(ms []core.MatchedPoster) *core.Page {
		p := clonePageForPerturbation(base)
		p.MatchedPosters = nil
		if ms != nil {
			p.MatchedPosters = cloneMatchedPosters(ms)
		}
		return p
	}
	want := testkit.PosterFilterCaseShared.Matched
	if len(want) < 2 {
		t.Fatalf("premise: the shared-name resolution has %d entries, want at least 2", len(want))
	}
	if err := testkit.CheckEquivalence(map[string]*core.Page{"aaa_base": withMatched(want), "bbb_same": withMatched(want)}, equivEpsilon); err != nil {
		t.Errorf("identical matched_posters reported as diverging: %v", err)
	}
	changedName := "changed"
	perturbations := []struct {
		name    string
		base    []core.MatchedPoster
		perturb func([]core.MatchedPoster) []core.MatchedPoster
	}{
		{"dropped entry", want, func(ms []core.MatchedPoster) []core.MatchedPoster { return ms[:len(ms)-1] }},
		{"reordered entries", want, func(ms []core.MatchedPoster) []core.MatchedPoster {
			ms[0], ms[1] = ms[1], ms[0]
			return ms
		}},
		{"changed current_name", want, func(ms []core.MatchedPoster) []core.MatchedPoster {
			ms[0].CurrentName = &changedName
			return ms
		}},
		{"null current_name", want, func(ms []core.MatchedPoster) []core.MatchedPoster {
			ms[0].CurrentName = nil
			return ms
		}},
		{"null matched_name", want, func(ms []core.MatchedPoster) []core.MatchedPoster {
			ms[1].MatchedName = nil
			return ms
		}},
		{"absent vs empty list", []core.MatchedPoster{}, func([]core.MatchedPoster) []core.MatchedPoster { return nil }},
		{"empty list vs entries", []core.MatchedPoster{}, func([]core.MatchedPoster) []core.MatchedPoster { return cloneMatchedPosters(want) }},
	}
	for _, p := range perturbations {
		t.Run("matched_posters "+p.name, func(t *testing.T) {
			pages := map[string]*core.Page{
				"aaa_base":      withMatched(p.base),
				"bbb_perturbed": withMatched(p.perturb(cloneMatchedPosters(p.base))),
			}
			err := testkit.CheckEquivalence(pages, equivEpsilon)
			if err == nil {
				t.Fatalf("CheckEquivalence accepted a %s; expected a matched_posters mismatch report", p.name)
			}
			for _, needle := range []string{"matched_posters mismatch", "aaa_base", "bbb_perturbed"} {
				if !strings.Contains(err.Error(), needle) {
					t.Errorf("%s: err=%v; want it to contain %q", p.name, err, needle)
				}
			}
		})
	}
}

// cloneHitPosters deep-copies an envelope's posters (names and name
// pointers included), keeping a nil list or nil names_at_ingest nil, so
// a perturbation never reaches the original.
func cloneHitPosters(ps []coretype.HitPoster) []coretype.HitPoster {
	if ps == nil {
		return nil
	}
	out := make([]coretype.HitPoster, len(ps))
	for i, p := range ps {
		out[i] = coretype.HitPoster{PosterID: p.PosterID}
		if p.NamesAtIngest != nil {
			out[i].NamesAtIngest = append([]string{}, p.NamesAtIngest...)
		}
		if p.CurrentName != nil {
			v := *p.CurrentName
			out[i].CurrentName = &v
		}
	}
	return out
}

// assertHitPostersDivergenceDetected perturbs the posters (SR-9.2) of
// rank 1 of copies of base and requires CheckEquivalence to report each
// perturbation as a rank 1 posters mismatch naming both surfaces. The
// baseline list is built from the poster-filter fixture's constants and
// covers every field form: two names, an empty names_at_ingest, a
// current name and a null one. A pair of identical copies must pass.
func assertHitPostersDivergenceDetected(t *testing.T, base *core.Page) {
	t.Helper()
	withPosters := func(ps []coretype.HitPoster) *core.Page {
		p := clonePageForPerturbation(base)
		p.Results[1].Posters = cloneHitPosters(ps)
		return p
	}
	hostCurrent := testkit.PosterFilterThreadHostNewName
	lateCurrent := testkit.PosterFilterLateName
	want := []coretype.HitPoster{
		{
			PosterID:      testkit.PosterFilterThreadHostID,
			NamesAtIngest: []string{testkit.PosterFilterThreadHostName, testkit.PosterFilterThreadHostAltName},
			CurrentName:   &hostCurrent,
		},
		{PosterID: testkit.PosterFilterLateNameID, NamesAtIngest: []string{}, CurrentName: &lateCurrent},
		{PosterID: testkit.PosterFilterAuthorOnlyID, NamesAtIngest: []string{testkit.PosterFilterAuthorOnlyName}},
	}
	if err := testkit.CheckEquivalence(map[string]*core.Page{"aaa_base": withPosters(want), "bbb_same": withPosters(want)}, equivEpsilon); err != nil {
		t.Errorf("identical posters reported as diverging: %v", err)
	}
	changed := "changed"
	perturbations := []struct {
		name    string
		base    []coretype.HitPoster
		perturb func([]coretype.HitPoster) []coretype.HitPoster
	}{
		{"dropped entry", want, func(ps []coretype.HitPoster) []coretype.HitPoster { return ps[:len(ps)-1] }},
		{"swapped entries", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0], ps[1] = ps[1], ps[0]
			return ps
		}},
		{"changed poster_id", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[2].PosterID = testkit.PosterFilterUnknownID
			return ps
		}},
		{"changed names_at_ingest name", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0].NamesAtIngest[1] = testkit.PosterFilterThreadHostCaseName
			return ps
		}},
		{"dropped names_at_ingest name", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0].NamesAtIngest = ps[0].NamesAtIngest[:1]
			return ps
		}},
		{"reordered names_at_ingest", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0].NamesAtIngest[0], ps[0].NamesAtIngest[1] = ps[0].NamesAtIngest[1], ps[0].NamesAtIngest[0]
			return ps
		}},
		{"names_at_ingest added to an empty list", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[1].NamesAtIngest = []string{lateCurrent}
			return ps
		}},
		{"null vs empty names_at_ingest", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[1].NamesAtIngest = nil
			return ps
		}},
		{"changed current_name", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0].CurrentName = &changed
			return ps
		}},
		{"null vs value current_name", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[0].CurrentName = nil
			return ps
		}},
		{"value vs null current_name", want, func(ps []coretype.HitPoster) []coretype.HitPoster {
			ps[2].CurrentName = &changed
			return ps
		}},
		{"present vs absent", want, func([]coretype.HitPoster) []coretype.HitPoster { return nil }},
		{"absent vs present", nil, func([]coretype.HitPoster) []coretype.HitPoster { return cloneHitPosters(want) }},
		{"absent vs empty list", nil, func([]coretype.HitPoster) []coretype.HitPoster { return []coretype.HitPoster{} }},
	}
	for _, p := range perturbations {
		t.Run("posters "+p.name, func(t *testing.T) {
			pages := map[string]*core.Page{
				"aaa_base":      withPosters(p.base),
				"bbb_perturbed": withPosters(p.perturb(cloneHitPosters(p.base))),
			}
			err := testkit.CheckEquivalence(pages, equivEpsilon)
			if err == nil {
				t.Fatalf("CheckEquivalence accepted a %s; expected a posters mismatch report", p.name)
			}
			for _, needle := range []string{"rank 1 posters mismatch", "aaa_base", "bbb_perturbed"} {
				if !strings.Contains(err.Error(), needle) {
					t.Errorf("%s: err=%v; want it to contain %q", p.name, err, needle)
				}
			}
		})
	}
}

// TestCrossSurfaceEquivalence_ConnectorPosters runs every mode without
// the poster filter on a poster-filter connector deployment, for admin
// and both declared bot callers, and requires the CLI and MCP pages to
// be equivalent, envelope posters included (see the file comment).
// Premises keep the parity non-trivial: every page carries posters, and
// a ranked page of a caller who can see the thread holds its chunk
// envelope with every thread author, in first-appearance order.
func TestCrossSurfaceEquivalence_ConnectorPosters(t *testing.T) {
	t.Parallel()
	d := startPosterFilterDeployment(t)
	ctx, cancel := context.WithTimeout(context.Background(), posterFilterTimeout)
	defer cancel()

	thread := testkit.PosterFilterThread()
	threadIDs := d.st.ItemIDs(t, thread)
	var threadAuthors []string
	for _, m := range thread {
		if !slices.Contains(threadAuthors, m.Author) {
			threadAuthors = append(threadAuthors, m.Author)
		}
		if m.Conversation != thread[0].Conversation {
			t.Fatalf("premise: thread message %s is outside the thread's conversation", m.ID)
		}
	}
	if len(threadAuthors) < 2 {
		t.Fatalf("premise: the thread has %d authors, want a multi-author chunk", len(threadAuthors))
	}
	members := map[string][]string{
		testkit.PosterFilterConvOne: testkit.PosterFilterConvOneMembers,
		testkit.PosterFilterConvTwo: testkit.PosterFilterConvTwoMembers,
	}[thread[0].Conversation]

	callers := []struct {
		name       string
		caller     testkit.SurfaceCaller
		seesThread bool
	}{
		{"admin", d.admin, true},
		{"caller one", testkit.CallerLiteral(testkit.PosterFilterCallerOneID), slices.Contains(members, testkit.PosterFilterCallerOneNative)},
		{"caller two", testkit.CallerLiteral(testkit.PosterFilterCallerTwoID), slices.Contains(members, testkit.PosterFilterCallerTwoNative)},
	}
	k := core.MaxK
	for _, c := range callers {
		for _, mode := range testkit.MatrixModes {
			t.Run(c.name+"/"+string(mode), func(t *testing.T) {
				req := testkit.SurfaceRequest{Mode: string(mode), K: &k, Caller: c.caller}
				if mode != coretype.RetrievalModeBrowse {
					req.Text = testkit.PosterFilterTokenAll
				}
				cli, mcp := runBothPF(t, ctx, d, req)
				if err := testkit.CheckEquivalence(map[string]*core.Page{"cli": cli, "mcp": mcp}, equivEpsilon); err != nil {
					t.Errorf("%v", err)
				}
				withPosters := 0
				var chunk *coretype.Envelope
				for i, env := range cli.Results {
					if env.Posters != nil {
						withPosters++
					}
					if slices.ContainsFunc(env.Constituents, func(con coretype.Constituent) bool { return con.ItemID == threadIDs[0] }) {
						chunk = &cli.Results[i]
					}
				}
				if withPosters == 0 {
					t.Fatalf("premise: no envelope of %d carries posters", len(cli.Results))
				}
				if mode == coretype.RetrievalModeBrowse || !c.seesThread {
					return
				}
				if chunk == nil {
					t.Fatalf("premise: no envelope holds the thread root")
				}
				var got []int64
				for _, con := range chunk.Constituents {
					got = append(got, con.ItemID)
				}
				if !slices.Equal(got, threadIDs) {
					t.Fatalf("premise: the thread root's envelope holds %v, want the thread chunk %v", got, threadIDs)
				}
				var gotAuthors []string
				for _, p := range chunk.Posters {
					gotAuthors = append(gotAuthors, p.PosterID)
				}
				if !slices.Equal(gotAuthors, threadAuthors) {
					t.Errorf("thread chunk posters %v, want %v (first-appearance order)", gotAuthors, threadAuthors)
				}
			})
		}
	}
}

// TestCrossSurfaceEquivalence_RequestIDSensitivity proves the new
// request_id shape-check dimension of CheckEquivalence, mirroring the
// InjectedDivergence pattern for ordering/scores. Three perturbations
// applied to a COPY of a real baseline page:
//
//   - MISSING id (RequestID == nil) MUST be reported, naming the surface.
//   - MALFORMED id (non-canonical / non-v4-UUID) MUST be reported, naming
//     the surface.
//   - VALUE-ONLY difference (a DIFFERENT but still well-formed id) must
//     NOT be reported — ids are deliberately never value-compared, since
//     each fresh query legitimately mints a distinct id. This is the
//     load-bearing negative: it guards against a future checker regression
//     that "helpfully" started comparing id values and would flake the
//     AllModes suite (whose surfaces carry distinct ids).
//
// Together with the AllModes distinctness assertion and the
// InjectedDivergence ordering/score cases, this pins that the checker is
// sensitive to request_id SHAPE regressions yet blind to by-design id
// VALUE divergence.
func TestCrossSurfaceEquivalence_RequestIDSensitivity(t *testing.T) {
	t.Parallel()
	h := startEquivalenceHarness(t)
	ctx := context.Background()
	kFive := 5

	req := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &kFive,
	}
	base, err := testkit.RunMCP(ctx, h, req)
	if err != nil {
		t.Fatalf("baseline RunMCP: %v", err)
	}
	if base.RequestID == nil || !testkit.WellFormedRequestID(*base.RequestID) {
		t.Fatalf("baseline page must carry a well-formed request_id before perturbation; got %v", base.RequestID)
	}

	// Perturbation A: a page with request_id absent must be reported,
	// naming the offending surface.
	missing := clonePageForPerturbation(base)
	missing.RequestID = nil
	pagesMissing := map[string]*core.Page{
		"aaa_base":    base,
		"bbb_missing": missing,
	}
	if err := testkit.CheckEquivalence(pagesMissing, equivEpsilon); err == nil {
		t.Errorf("CheckEquivalence accepted a page with request_id absent; expected a shape report")
	} else {
		msg := err.Error()
		if !strings.Contains(msg, "request_id absent") {
			t.Errorf("missing id: err=%v; want it to report request_id absent", err)
		}
		if !strings.Contains(msg, "bbb_missing") {
			t.Errorf("missing id: err=%v; want it to name the offending surface bbb_missing", err)
		}
	}

	// Perturbation B: a malformed id (present but not a canonical
	// lowercase v4 UUID) must be reported, naming the surface.
	malformed := clonePageForPerturbation(base)
	badID := "NOT-A-UUID"
	malformed.RequestID = &badID
	pagesMalformed := map[string]*core.Page{
		"aaa_base":      base,
		"bbb_malformed": malformed,
	}
	if err := testkit.CheckEquivalence(pagesMalformed, equivEpsilon); err == nil {
		t.Errorf("CheckEquivalence accepted a malformed request_id; expected a shape report")
	} else {
		msg := err.Error()
		if !strings.Contains(msg, "not a canonical lowercase v4 UUID") {
			t.Errorf("malformed id: err=%v; want it to report the malformed id", err)
		}
		if !strings.Contains(msg, "bbb_malformed") {
			t.Errorf("malformed id: err=%v; want it to name the offending surface bbb_malformed", err)
		}
	}

	// Perturbation C (the load-bearing negative): a DIFFERENT but
	// well-formed id must NOT be reported. Everything else about the page
	// is identical to the baseline, so the only possible divergence is the
	// id value — which the checker deliberately ignores.
	valueOnly := clonePageForPerturbation(base)
	// A distinct, canonical lowercase v4 UUID (variant nibble 'a', version
	// nibble '4') that is guaranteed != base.RequestID.
	otherID := "00000000-0000-4000-a000-000000000001"
	if *base.RequestID == otherID {
		otherID = "00000000-0000-4000-a000-000000000002"
	}
	if !testkit.WellFormedRequestID(otherID) {
		t.Fatalf("test bug: substitute id %q is not well-formed", otherID)
	}
	valueOnly.RequestID = &otherID
	pagesValueOnly := map[string]*core.Page{
		"aaa_base":       base,
		"bbb_value_only": valueOnly,
	}
	if err := testkit.CheckEquivalence(pagesValueOnly, equivEpsilon); err != nil {
		t.Errorf("CheckEquivalence reported a value-only request_id difference; ids must never be value-compared: %v", err)
	}
}

// TestCrossSurfaceEquivalence_NoCredentialsSurface pins the "no auth"
// contract against the MCP Streamable HTTP surface — the only surviving
// HTTP surface. It asserts ONLY the absence-of-credentials invariant plus
// success (SR-9.1): a recall_query tool call dialed over MCP HTTP with no
// Authorization credentials must succeed. No new MCP behavior is asserted
// here beyond that invariant.
//
// The harness's subprocess is not launched with any auth-shaped env var:
// we never appended one in startEquivalenceHarness, and
// testkit.sanitisedServeEnv passes the parent env through minus the
// fake-tier keys — recall interprets no auth vars regardless. The MCP HTTP
// transport dial is credentials-free by construction (SR-7.1); a
// successful call over it proves no auth policy gates the surface.
func TestCrossSurfaceEquivalence_NoCredentialsSurface(t *testing.T) {
	t.Parallel()
	h := startEquivalenceHarness(t)
	ctx := context.Background()
	kFive := 5

	req := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &kFive,
	}

	// The MCP HTTP transport dial carries no Authorization credentials
	// (SR-7.1: the surface is credentials-free by construction). A
	// successful query over it is the whole assertion — absence of
	// credentials plus success — with no further MCP behavior probed.
	page, err := testkit.RunMCP(ctx, h, req)
	if err != nil {
		t.Fatalf("no-credentials MCP recall_query returned an error; the MCP HTTP surface must be credentials-free (SR-7.1/SR-9.1): %v", err)
	}
	if page == nil {
		t.Fatalf("no-credentials MCP recall_query returned a nil page; want a successful response")
	}
}
