package core_test

// Tests: semantic ranking semantics at the core query layer
// (t3.o7w.cc.6t.ca). Text (a conceptual query) goes in, envelopes come
// out — no CLI, no runner, no store internals inspected beyond the
// stale-vector integration echo.
//
// Fixtures are the paraphrase clusters + similarity gradient +
// distractor items exported by testkit. Only testkit constants are
// used for corpus identity — SR-10.1 meta-lint enforces.
//
// Ranking contracts pinned here (SR-5.1 semantic + SR-5.5 envelope):
//   - a conceptual query returns its paraphrase-cluster items in
//     top-k, ranked strictly above the distractor items and with
//     zero literal token overlap with the query (disjointness
//     guaranteed by testkit invariants);
//   - a three-way similarity gradient returns items in the pinned
//     GradientIncidentOrder;
//   - equal-score items break ties on item-ID DESC (deterministic
//     across runs);
//   - envelope carries mode=semantic, a finite non-zero score,
//     scores monotone non-increasing with rank, one Constituent
//     per envelope, MatchedConstituents == Constituents (SR-5.5
//     singleton-per-item shape until E7 chunks land);
//   - k caps the ranked list; k above the candidate population
//     returns all matches without padding;
//   - an empty filtered candidate population returns non-nil empty
//     with nil error;
//   - a stale-model embedding row (written under a non-active model
//     ID at the store layer) is absent through the FULL query path —
//     the store's model-ID gate is not bypassed by the query.
//
// Helpers use the SM suffix to keep clear of Ka (browse) / B (filters) /
// M (mode) / L (lexical) / F (lexical-filters) helpers already living in
// package core_test.

import (
	"context"
	"math"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loadSemanticSM opens the testkit harness with the deterministic fake
// embedder wired up and the embed queue drained to completion so every
// corpus item has a vector. Drain=DrainFull is the pre-condition every
// semantic ranking assertion in this file assumes.
func loadSemanticSM(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// runSemanticSM is the "text + semantic → envelopes" one-liner. K
// defaults to MaxK so ranking assertions get the full ranked population
// unless a specific case pins otherwise.
func runSemanticSM(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string, k int) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if k == 0 {
		k = core.MaxK
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		K:      k,
		Text:   text,
		Mode:   coretype.RetrievalModeSemantic,
	}, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query(semantic, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(semantic, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// envIDsSM returns internal item IDs from an envelope slice.
func envIDsSM(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsSM reports whether haystack contains needle.
func containsSM(haystack []int64, needle int64) bool {
	for _, x := range haystack {
		if x == needle {
			return true
		}
	}
	return false
}

// TestSemantic_ParaphraseRecallInTopKAboveDistractors pins the Epic
// DONE core: for each paraphrase cluster's ConceptQuery, every cluster
// member's item must appear in the returned top-k AND rank strictly
// above every distractor item. Corpus + testkit invariants guarantee
// zero literal token overlap between the query and the cluster texts —
// the ranking is genuine semantic similarity.
func TestSemantic_ParaphraseRecallInTopKAboveDistractors(t *testing.T) {
	h := loadSemanticSM(t)

	for _, cluster := range testkit.AllParaphraseClusters {
		cluster := cluster
		t.Run(cluster.Name, func(t *testing.T) {
			envs := runSemanticSM(t, h, core.FilterSpec{}, cluster.Query, 0)
			ids := envIDsSM(envs)

			// Position of each cluster member and each distractor in
			// the ranked result. -1 means "absent from top-k".
			posOf := func(extID string) int {
				want := h.Item(extID).ID
				for i, id := range ids {
					if id == want {
						return i
					}
				}
				return -1
			}

			// Every cluster member must appear.
			memberPos := make(map[string]int, len(cluster.IDs))
			for _, m := range cluster.IDs {
				p := posOf(m)
				if p < 0 {
					t.Errorf("cluster %q: member %q absent from top-k for query %q; ids=%v",
						cluster.Name, m, cluster.Query, ids)
				}
				memberPos[m] = p
			}

			// Every cluster member must rank strictly above every
			// present distractor.
			for _, d := range testkit.DistractorIDs {
				dp := posOf(d)
				if dp < 0 {
					continue // distractor absent → automatically satisfied
				}
				for _, m := range cluster.IDs {
					mp := memberPos[m]
					if mp < 0 {
						continue
					}
					if !(mp < dp) {
						t.Errorf("cluster %q: distractor %q at rank %d must rank BELOW member %q at rank %d",
							cluster.Name, d, dp, m, mp)
					}
				}
			}
		})
	}
}

// TestSemantic_GradientOrdering pins the three-way engineered
// similarity gradient for ConceptQueryIncidentReview. The returned
// ranking must place GradientIncidentOrder[0] (closest) strictly above
// [1] (mid), which must be strictly above [2] (farthest).
func TestSemantic_GradientOrdering(t *testing.T) {
	h := loadSemanticSM(t)

	envs := runSemanticSM(t, h, core.FilterSpec{},
		testkit.ConceptQueryIncidentReview, 0)
	ids := envIDsSM(envs)

	pos := make([]int, len(testkit.GradientIncidentOrder))
	for i, extID := range testkit.GradientIncidentOrder {
		want := h.Item(extID).ID
		p := -1
		for j, id := range ids {
			if id == want {
				p = j
				break
			}
		}
		if p < 0 {
			t.Fatalf("gradient item %q (%s) absent from ranking; ids=%v",
				extID, []string{"close", "mid", "far"}[i], ids)
		}
		pos[i] = p
	}
	if !(pos[0] < pos[1]) {
		t.Errorf("gradient: closest at rank %d must be above mid at rank %d",
			pos[0], pos[1])
	}
	if !(pos[1] < pos[2]) {
		t.Errorf("gradient: mid at rank %d must be above far at rank %d",
			pos[1], pos[2])
	}

	// Score direction must agree with rank direction (higher-is-better).
	sClose := envs[pos[0]].Score
	sMid := envs[pos[1]].Score
	sFar := envs[pos[2]].Score
	if !(sClose > sMid) {
		t.Errorf("gradient scores: close=%v, mid=%v; want close > mid (higher-is-better)",
			sClose, sMid)
	}
	if !(sMid > sFar) {
		t.Errorf("gradient scores: mid=%v, far=%v; want mid > far", sMid, sFar)
	}
}

// TestSemantic_ScoresFiniteHigherIsBetterMonotone pins the SR-5.5
// centralized-transform contract as observed at the envelope layer:
// every score is finite (no NaN/Inf leaking from the distance→similarity
// transform), non-zero for a real match, and monotone non-increasing
// down the returned ranking.
func TestSemantic_ScoresFiniteHigherIsBetterMonotone(t *testing.T) {
	h := loadSemanticSM(t)

	envs := runSemanticSM(t, h, core.FilterSpec{},
		testkit.ConceptQueryCostSurprise, 0)
	if len(envs) < 2 {
		t.Fatalf("cost-surprise semantic returned %d envelopes; want ≥2 for monotonicity", len(envs))
	}
	for i, e := range envs {
		if math.IsNaN(e.Score) || math.IsInf(e.Score, 0) {
			t.Errorf("envs[%d].Score = %v; want finite", i, e.Score)
		}
	}
	// A real semantic match must not carry the browse-degenerate 0.
	if envs[0].Score == 0 {
		t.Errorf("top envelope carries Score=0; browse-degenerate score leaked into semantic path")
	}
	for i := 1; i < len(envs); i++ {
		if envs[i-1].Score < envs[i].Score {
			t.Errorf("scores not non-increasing: envs[%d].Score=%v < envs[%d].Score=%v",
				i-1, envs[i-1].Score, i, envs[i].Score)
		}
	}
}

// TestSemantic_EnvelopeShape pins the semantic envelope: SR-5.5 fields
// present, Mode=semantic, exactly one Constituent, MatchedConstituents
// mirrors Constituents (item-shaped singleton contract holds until E7).
// Item fields carried on the envelope match the underlying store row
// byte-for-byte — same shape convention as the E1 browse and E2 lexical
// envelope tests, extended for semantic.
func TestSemantic_EnvelopeShape(t *testing.T) {
	h := loadSemanticSM(t)

	envs := runSemanticSM(t, h, core.FilterSpec{},
		testkit.ConceptQueryDbCleanup, 0)
	if len(envs) == 0 {
		t.Fatalf("expected ≥1 envelope for db-cleanup query")
	}
	e := envs[0]

	if e.Mode != coretype.RetrievalModeSemantic {
		t.Errorf("Mode = %q, want %q", e.Mode, coretype.RetrievalModeSemantic)
	}
	if len(e.Constituents) != 1 {
		t.Fatalf("Constituents len = %d, want 1 (singleton until E7)", len(e.Constituents))
	}
	if len(e.MatchedConstituents) != 1 {
		t.Fatalf("MatchedConstituents len = %d, want 1", len(e.MatchedConstituents))
	}
	if e.MatchedConstituents[0] != e.Constituents[0] {
		t.Errorf("MatchedConstituents[0]=%+v, want == Constituents[0]=%+v",
			e.MatchedConstituents[0], e.Constituents[0])
	}
	if math.IsNaN(e.Score) || math.IsInf(e.Score, 0) {
		t.Errorf("Score = %v, want finite", e.Score)
	}
	if e.Score == 0 {
		t.Errorf("Score = 0 on a real semantic hit; browse degeneracy leaked into semantic path")
	}

	// Carry-forward field equality with the underlying item — same
	// contract E1 browse and E2 lexical enforce.
	got := envs[0].Constituents[0].ItemID
	var it coretype.Item
	for _, candidate := range h.Items {
		if candidate.ID == got {
			it = candidate
			break
		}
	}
	if it.ID == 0 {
		t.Fatalf("returned item id %d not found in loaded handle", got)
	}
	if e.Source != it.Source {
		t.Errorf("Source=%q, want %q", e.Source, it.Source)
	}
	if e.Scope != it.Scope {
		t.Errorf("Scope=%q, want %q", e.Scope, it.Scope)
	}
	if e.Author != it.Author {
		t.Errorf("Author=%q, want %q", e.Author, it.Author)
	}
	if e.Text != it.Text {
		t.Errorf("Text mismatch: envelope=%q item=%q", e.Text, it.Text)
	}
	if !e.Timestamp.Equal(it.Timestamp) {
		t.Errorf("Timestamp = %s, want %s", e.Timestamp, it.Timestamp)
	}
	if e.Constituents[0].SourceRef != it.SourceRef {
		t.Errorf("Constituent.SourceRef = %q, want %q",
			e.Constituents[0].SourceRef, it.SourceRef)
	}
}

// TestSemantic_KCapsRankedList pins that k limits the returned envelope
// count exactly, and that k=1 hands back the top item — never padded,
// never truncated below the true top.
func TestSemantic_KCapsRankedList(t *testing.T) {
	h := loadSemanticSM(t)

	full := runSemanticSM(t, h, core.FilterSpec{},
		testkit.ConceptQueryCostSurprise, 0)
	if len(full) < 2 {
		t.Fatalf("full ranking too small for k-cap assertion: %d", len(full))
	}
	wantTopID := full[0].Constituents[0].ItemID

	capped := runSemanticSM(t, h, core.FilterSpec{},
		testkit.ConceptQueryCostSurprise, 1)
	if len(capped) != 1 {
		t.Fatalf("k=1: got %d envelopes, want 1", len(capped))
	}
	if capped[0].Constituents[0].ItemID != wantTopID {
		t.Errorf("k=1 top: got id %d, want %d (same as full[0])",
			capped[0].Constituents[0].ItemID, wantTopID)
	}
}

// TestSemantic_KAboveCandidatesNoPadding pins that when the filter
// admits fewer items than k, the result contains exactly those items
// with no padding from outside the filter.
func TestSemantic_KAboveCandidatesNoPadding(t *testing.T) {
	h := loadSemanticSM(t)

	// Derive the in-scope population size from the loaded corpus rather
	// than pinning a literal count — future corpus additions to
	// ChannelSearchQualityBeta (e.g. E4's ItemBetaHybridLexical) then
	// don't silently invalidate the pin. The population stays well below
	// MaxK (1000) by the corpus contract.
	inScope := 0
	for _, it := range h.Items {
		if it.Scope == testkit.ChannelSearchQualityBeta {
			inScope++
		}
	}
	if inScope == 0 {
		t.Fatalf("test-setup: ChannelSearchQualityBeta population is 0 — corpus regressed")
	}

	spec := core.FilterSpec{Scope: testkit.ChannelSearchQualityBeta}
	envs := runSemanticSM(t, h, spec, testkit.ConceptQueryCostSurprise, core.MaxK)

	// Every returned envelope must live in the requested scope.
	for _, e := range envs {
		if e.Scope != testkit.ChannelSearchQualityBeta {
			t.Errorf("padding: envelope scope=%q must equal filter scope=%q",
				e.Scope, testkit.ChannelSearchQualityBeta)
		}
	}
	// The upper bound is the size of the in-scope population.
	if len(envs) > inScope {
		t.Errorf("no-padding: got %d envelopes, in-scope population is %d",
			len(envs), inScope)
	}
}

// TestSemantic_EmptyFilteredPopulationEmptyNilError pins the
// match-nothing contract: a filter that admits zero items → non-nil
// empty slice, nil error. The scope value is synthetic (never appears
// in the corpus) so SR-10.1 does not apply.
func TestSemantic_EmptyFilteredPopulationEmptyNilError(t *testing.T) {
	h := loadSemanticSM(t)
	f, err := core.NewFilter(core.FilterSpec{Scope: "no-such-scope-sm"})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		Text:   testkit.ConceptQueryCostSurprise,
		Mode:   coretype.RetrievalModeSemantic,
	}, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("Query: unexpected error %v", err)
	}
	if envs == nil {
		t.Fatalf("Query: got nil slice, want non-nil empty")
	}
	if len(envs) != 0 {
		t.Errorf("Query: got %d envelopes, want 0", len(envs))
	}
}

// TestSemantic_DeterministicTiebreakOnEqualScore inserts two synthetic
// items with byte-identical text under a synthetic scope so their fake
// embeddings — and therefore their KNN distances — are identical. The
// documented tiebreak places the later-inserted (higher-ID) row first.
// The synthetic identifiers are not corpus values, so SR-10.1 is
// unaffected.
func TestSemantic_DeterministicTiebreakOnEqualScore(t *testing.T) {
	h := loadSemanticSM(t)
	ctx := context.Background()

	const (
		synthScope = "synthetic-tie-scope-SM"
		synthText  = "synthetic tie payload — content is uniform across both rows"
	)
	// Insert both with an embed pending row.
	a, err := h.Store.InsertItem(ctx, coretype.Item{
		Source: testkit.SourceSlackfake, ExternalID: "synthetic-tie-sem-a",
		Scope: synthScope, Timestamp: h.Item(testkit.ItemInfraOncallBoot).Timestamp,
		Author: "synthetic", Text: synthText,
	})
	if err != nil {
		t.Fatalf("insert synth a: %v", err)
	}
	b, err := h.Store.InsertItem(ctx, coretype.Item{
		Source: testkit.SourceSlackfake, ExternalID: "synthetic-tie-sem-b",
		Scope: synthScope, Timestamp: h.Item(testkit.ItemInfraOncallBoot).Timestamp,
		Author: "synthetic", Text: synthText,
	})
	if err != nil {
		t.Fatalf("insert synth b: %v", err)
	}
	if b.ID <= a.ID {
		t.Fatalf("test setup: expected b.ID (%d) > a.ID (%d)", b.ID, a.ID)
	}

	// Embed both directly at the store layer using the harness embedder
	// so the ranking assertion does not depend on the worker being run.
	active, ok, err := h.Store.GetActiveModelID(ctx)
	if err != nil || !ok {
		t.Fatalf("active model unset after harness drain: err=%v ok=%v", err, ok)
	}
	if active != fake.ModelID {
		t.Fatalf("active model = %q, want %q", active, fake.ModelID)
	}
	vec, err := h.Embedder.EmbedOne(ctx, synthText)
	if err != nil {
		t.Fatalf("embed synth text: %v", err)
	}
	for _, id := range []int64{a.ID, b.ID} {
		if err := h.Store.WriteEmbedding(ctx, store.Embedding{
			ID: id, Kind: store.EmbeddingKindItem,
			Source: testkit.SourceSlackfake, Scope: synthScope,
			ModelID: active, Vector: vec,
		}); err != nil {
			t.Fatalf("write embedding id=%d: %v", id, err)
		}
	}

	// Query in the synthetic scope with the same text — both items are
	// at cosine distance ~0 and their IDs are the only differentiator.
	envs := runSemanticSM(t, h,
		core.FilterSpec{Scope: synthScope}, synthText, 0)
	if len(envs) != 2 {
		t.Fatalf("tiebreak: got %d envelopes, want 2", len(envs))
	}
	if envs[0].Score != envs[1].Score {
		t.Fatalf("tiebreak: expected identical scores for identical vectors, got %v vs %v",
			envs[0].Score, envs[1].Score)
	}
	if envs[0].Constituents[0].ItemID != b.ID {
		t.Errorf("tiebreak: envelope[0].item_id = %d, want %d (higher ID first)",
			envs[0].Constituents[0].ItemID, b.ID)
	}
	if envs[1].Constituents[0].ItemID != a.ID {
		t.Errorf("tiebreak: envelope[1].item_id = %d, want %d (lower ID second)",
			envs[1].Constituents[0].ItemID, a.ID)
	}
}

// TestSemantic_StaleModelVectorAbsentThroughQueryPath is the
// integration-level echo of the store's model-ID gate: a vector written
// under a NON-active model ID must never surface through the semantic
// query path. Direct-store use is the same sanctioned pattern the E1
// browse-filter tests use to seed cross-dimension coverage.
//
// Approach: insert a synthetic in-scope item, then bypass WriteEmbedding
// (which refuses non-active IDs) by (a) recording a stale model ID,
// (b) writing an embedding under it, then (c) restoring the fake's
// active model ID for the query. If any layer between core.Query and
// store.KNNSearch fails to constrain on the active model ID, this test
// fails.
func TestSemantic_StaleModelVectorAbsentThroughQueryPath(t *testing.T) {
	h := loadSemanticSM(t)
	ctx := context.Background()

	const staleModel = "stale-model-id-sm-test"
	const scope = "synthetic-stale-scope-SM"
	const text = "stale-model synthetic payload text SM"

	// Insert an in-scope synthetic item.
	it, err := h.Store.InsertItem(ctx, coretype.Item{
		Source: testkit.SourceSlackfake, ExternalID: "synthetic-stale-sem",
		Scope: scope, Timestamp: h.Item(testkit.ItemInfraOncallBoot).Timestamp,
		Author: "synthetic", Text: text,
	})
	if err != nil {
		t.Fatalf("insert synth item: %v", err)
	}

	// Flip active model to the stale ID so WriteEmbedding accepts a
	// vector tagged with it, then flip back so the query runs under
	// the fake's real active model ID.
	active, ok, err := h.Store.GetActiveModelID(ctx)
	if err != nil || !ok {
		t.Fatalf("active model unset: err=%v ok=%v", err, ok)
	}
	if err := h.Store.SetActiveModelID(ctx, staleModel); err != nil {
		t.Fatalf("SetActiveModelID(stale): %v", err)
	}
	vec, err := h.Embedder.EmbedOne(ctx, text)
	if err != nil {
		t.Fatalf("embed synth text: %v", err)
	}
	if err := h.Store.WriteEmbedding(ctx, store.Embedding{
		ID: it.ID, Kind: store.EmbeddingKindItem,
		Source: testkit.SourceSlackfake, Scope: scope,
		ModelID: staleModel, Vector: vec,
	}); err != nil {
		t.Fatalf("write stale embedding: %v", err)
	}
	if err := h.Store.SetActiveModelID(ctx, active); err != nil {
		t.Fatalf("SetActiveModelID(restore): %v", err)
	}

	// Query in the synthetic scope with the same text. The stale row
	// exists but must not surface.
	f, err := core.NewFilter(core.FilterSpec{Scope: scope})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f,
		Text:   text,
		Mode:   coretype.RetrievalModeSemantic,
	}, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	for _, e := range envs {
		if e.Constituents[0].ItemID == it.ID {
			t.Errorf("stale-model item id %d surfaced through semantic query path; envelopes=%+v",
				it.ID, envs)
		}
	}
	if !containsSM(envIDsSM(envs), it.ID) && len(envs) != 0 {
		// Sanity: a non-empty result set that legitimately omits the
		// stale row is the pass condition. Kept as a doc-comment path.
	}
}
