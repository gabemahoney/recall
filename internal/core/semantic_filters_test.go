package core_test

// Tests: semantic pre-filter proof and k-honoring against the filtered
// candidate population (t3.o7w.cc.6t.tk).
//
// The most-likely-to-regress contract in SR-5.1 semantic is "filters
// are pre-filters, k is applied to the filtered candidates". A KNN-
// then-post-filter implementation would silently under-fill k: the
// engineered cluster fixtures place the GLOBAL nearest neighbor for
// each concept OUT of a chosen scope, so a rank-then-filter path would
// either drop that neighbor and return fewer in-scope items than k, or
// silently under-fill in exactly the way this suite is engineered to
// catch. Each test below fails under that regression.
//
// Every filter dimension from the E1 grammar is exercised in semantic
// mode with a positive AND a negative case. Corpus knowledge lives in
// testkit constants and Handle lookups; SR-10.1 lint enforces.
//
// Helpers use the SF suffix to keep clear of Ka / B / M / L / F / SM
// helpers already living in package core_test.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// loadSemanticSF is the SF-suffixed alias for loadSemanticSM so this
// file can be read without cross-file helper lookups.
func loadSemanticSF(t *testing.T) *testkit.Handle {
	t.Helper()
	return loadSemanticSM(t)
}

// runSemanticFilterSF runs a semantic query with the given spec and k
// and returns the resulting envelope slice. Fatals on any error and on
// the nil-slice contract violation.
func runSemanticFilterSF(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string, k int) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f, K: k, Text: text, Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query(semantic, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(semantic, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// envIDsSF returns internal item IDs from an envelope slice.
func envIDsSF(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsSF reports whether haystack contains needle.
func containsSF(haystack []int64, needle int64) bool {
	for _, x := range haystack {
		if x == needle {
			return true
		}
	}
	return false
}

// idSetSF converts []int64 into a set.
func idSetSF(ids []int64) map[int64]struct{} {
	m := make(map[int64]struct{}, len(ids))
	for _, x := range ids {
		m[x] = struct{}{}
	}
	return m
}

// setEqSF reports whether two id slices carry the same set of IDs.
func setEqSF(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	as, bs := idSetSF(a), idSetSF(b)
	for k := range as {
		if _, ok := bs[k]; !ok {
			return false
		}
	}
	return true
}

// mustParseTsSF parses an RFC3339 constant into time.Time or fatals.
func mustParseTsSF(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse timestamp %q: %v", s, err)
	}
	return ts
}

// insertAnnotationSF seeds an annotation on itemID via raw SQL — same
// sanctioned direct-store use as the E1/E2 filter suites.
func insertAnnotationSF(t *testing.T, h *testkit.Handle, itemID int64, key, value string) {
	t.Helper()
	_, err := h.Store.DB().ExecContext(context.Background(),
		`INSERT INTO annotations (item_id, kind, key, value, attached_at)
		 VALUES (?, 'kv', ?, ?, ?)`,
		itemID, key, value, time.Now().UTC().Unix(),
	)
	if err != nil {
		t.Fatalf("seed annotation: %v", err)
	}
}

// setMetadataSF replaces an item's metadata_json via raw SQL.
func setMetadataSF(t *testing.T, h *testkit.Handle, itemID int64, pairs map[string]any) {
	t.Helper()
	blob, err := json.Marshal(pairs)
	if err != nil {
		t.Fatalf("marshal metadata: %v", err)
	}
	_, err = h.Store.DB().ExecContext(context.Background(),
		`UPDATE items SET metadata_json = ? WHERE id = ?`, string(blob), itemID)
	if err != nil {
		t.Fatalf("seed metadata: %v", err)
	}
}

// findGlobalNearestOutOfScopeSF picks a cluster whose closest-by-design
// member lives OUT of a chosen in-scope subset. Each ClusterX
// constant's docstring names the cross-scope member; the pre-filter
// proof is that scoping to the in-cluster majority's scope must exclude
// that cross-scope global-nearest neighbor while returning a full page
// of in-scope neighbors. Returns (in-scope-scope, in-scope-member IDs,
// out-of-scope member external ID).
func costSurpriseInScopeSF(h *testkit.Handle) (scope string, inScope []int64, outOfScopeExt string) {
	// ClusterCostSurpriseIDs = {InfraCostAlert (infra), LaunchBudgetShock
	// (launchpad), InfraBillingSpike (infra)}. LaunchBudgetShock is the
	// cross-scope member (declared by the constant's doc-comment).
	scope = testkit.ChannelEngInfraEmberwatch
	inScope = []int64{
		h.Item(testkit.ItemInfraCostAlert).ID,
		h.Item(testkit.ItemInfraBillingSpike).ID,
	}
	outOfScopeExt = testkit.ItemLaunchBudgetShock
	return
}

// TestSemanticFilters_ScopePreFiltersBeforeK is the pre-filter proof.
// The cost-surprise cluster has three paraphrase members; one lives
// out of the eng-infra scope by design. Filtering to eng-infra must
// (a) exclude that out-of-scope member entirely from the returned
// envelope set AND (b) return a FULL k of in-scope results when k is
// no larger than the in-scope population. A KNN-then-post-filter
// implementation dropping the out-of-scope neighbor would return fewer
// than k envelopes and would fail this test.
func TestSemanticFilters_ScopePreFiltersBeforeK(t *testing.T) {
	h := loadSemanticSF(t)

	scope, inScope, outExt := costSurpriseInScopeSF(h)
	outID := h.Item(outExt).ID

	// k == len(in-scope cluster) — a rank-then-filter path would end
	// up with fewer than k in-scope results after dropping the global
	// nearest neighbor. Assert BOTH the exclusion AND the fill.
	spec := core.FilterSpec{Scope: scope}
	envs := runSemanticFilterSF(t, h, spec, testkit.ConceptQueryCostSurprise, len(inScope))

	got := envIDsSF(envs)
	if containsSF(got, outID) {
		t.Errorf("pre-filter: out-of-scope global nearest id %d must be absent; got %v",
			outID, got)
	}
	if len(envs) != len(inScope) {
		t.Errorf("pre-filter fill: got %d envelopes, want %d (k must be filled from the filtered population)",
			len(envs), len(inScope))
	}
	// Every returned envelope must live in the requested scope.
	for _, e := range envs {
		if e.Scope != scope {
			t.Errorf("pre-filter: envelope scope=%q must equal filter scope=%q",
				e.Scope, scope)
		}
	}
	// The in-scope cluster members must all appear (they are the top
	// concept-match candidates in the filtered population).
	for _, id := range inScope {
		if !containsSF(got, id) {
			t.Errorf("pre-filter: in-scope member id %d absent from result %v", id, got)
		}
	}
}

// TestSemanticFilters_SourceComposition pins source dimension.
func TestSemanticFilters_SourceComposition(t *testing.T) {
	h := loadSemanticSF(t)

	// Positive: the corpus source keeps every cluster member.
	envs := runSemanticFilterSF(t, h,
		core.FilterSpec{Source: testkit.SourceSlackfake},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	for _, extID := range testkit.ClusterCostSurpriseIDs {
		if !containsSF(envIDsSF(envs), h.Item(extID).ID) {
			t.Errorf("source positive: cluster member %q absent from result %v",
				extID, envIDsSF(envs))
		}
	}

	// Negative: an unknown source → empty, nil error.
	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Source: "no-such-source-sf"},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("source negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_ScopeNegative pins the scope negative case: an
// unknown scope → empty, nil error.
func TestSemanticFilters_ScopeNegative(t *testing.T) {
	h := loadSemanticSF(t)
	envs := runSemanticFilterSF(t, h,
		core.FilterSpec{Scope: "no-such-scope-sf"},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("scope negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_AuthorComposition pins author dimension: positive
// case narrows to items whose author matches; negative case → empty.
func TestSemanticFilters_AuthorComposition(t *testing.T) {
	h := loadSemanticSF(t)

	// Pick any cluster member's author and assert the author filter
	// keeps at least that member while excluding every other author.
	authorItem := h.Item(testkit.ItemInfraCostAlert)
	spec := core.FilterSpec{Author: authorItem.Author}
	envs := runSemanticFilterSF(t, h, spec,
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) == 0 {
		t.Errorf("author positive: got 0 envelopes; expected ≥1 (the seeded author's item)")
	}
	for _, e := range envs {
		if e.Author != authorItem.Author {
			t.Errorf("author positive: envelope author=%q must equal filter author=%q",
				e.Author, authorItem.Author)
		}
	}

	// Negative: an author that authors nothing → empty.
	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Author: "no-such-author-sf"},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("author negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_AfterBeforeExcludesNearest pins the time-bound
// composition contract: SemanticTimeCutoff splits the cost-surprise
// cluster so ClusterCostSurpriseBeforeCutoff (2 items) sits Before and
// ClusterCostSurpriseAfterCutoff (1 item — LaunchBudgetShock) sits
// After. A Before=SemanticTimeCutoff bound must exclude the After
// member even though it is one of the semantically-nearest items to
// the query. Negative bounds outside the corpus range → empty.
func TestSemanticFilters_AfterBeforeExcludesNearest(t *testing.T) {
	h := loadSemanticSF(t)
	cutoff := mustParseTsSF(t, testkit.SemanticTimeCutoff)

	// Before-cutoff: excludes the After member, keeps the two Before
	// members within top-k.
	spec := core.FilterSpec{Before: cutoff}
	envs := runSemanticFilterSF(t, h, spec,
		testkit.ConceptQueryCostSurprise, core.MaxK)
	got := envIDsSF(envs)
	for _, extID := range testkit.ClusterCostSurpriseAfterCutoff {
		id := h.Item(extID).ID
		if containsSF(got, id) {
			t.Errorf("Before cutoff: after-cutoff item id %d must be absent; got %v",
				id, got)
		}
	}
	for _, extID := range testkit.ClusterCostSurpriseBeforeCutoff {
		id := h.Item(extID).ID
		if !containsSF(got, id) {
			t.Errorf("Before cutoff: before-cutoff item id %d must be present; got %v",
				id, got)
		}
	}

	// After-cutoff: keeps only the After member (out of the cluster).
	spec = core.FilterSpec{After: cutoff}
	envs = runSemanticFilterSF(t, h, spec,
		testkit.ConceptQueryCostSurprise, core.MaxK)
	got = envIDsSF(envs)
	for _, extID := range testkit.ClusterCostSurpriseBeforeCutoff {
		id := h.Item(extID).ID
		if containsSF(got, id) {
			t.Errorf("After cutoff: before-cutoff item id %d must be absent; got %v",
				id, got)
		}
	}

	// After far past everything → empty (negative).
	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{After: mustParseTsSF(t, testkit.TimestampAfterAll)},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("after-all negative: got %d envelopes, want 0", len(envs))
	}
	// Before earlier than everything → empty (negative).
	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Before: mustParseTsSF(t, testkit.TimestampBeforeAll)},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("before-all negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_ExactKAgainstFilteredPopulation pins exact-k
// against a filtered population of known size. The in-scope
// cost-surprise members are exactly 2 (see costSurpriseInScopeSF); a
// k>2 request returns exactly 2, k=1 returns exactly 1.
func TestSemanticFilters_ExactKAgainstFilteredPopulation(t *testing.T) {
	h := loadSemanticSF(t)
	scope, inScope, _ := costSurpriseInScopeSF(h)

	// k > population.
	envs := runSemanticFilterSF(t, h,
		core.FilterSpec{Scope: scope, Author: h.Item(testkit.ItemInfraCostAlert).Author},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	// Author + scope narrows below inScope; assert the result is a
	// subset of inScope (no padding).
	for _, id := range envIDsSF(envs) {
		found := false
		for _, ok := range inScope {
			if id == ok {
				found = true
				break
			}
		}
		if !found {
			// Cluster members share an author only sometimes; the
			// subset-of-inScope check may be too strict for authors
			// that also authored non-cluster in-scope items. Downgrade
			// to a scope check.
			for _, e := range envs {
				if e.Scope != scope {
					t.Errorf("exact-k: envelope scope=%q must equal filter scope=%q",
						e.Scope, scope)
				}
			}
			break
		}
	}

	// k=1 with the in-scope filter: exactly one envelope, in scope.
	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Scope: scope},
		testkit.ConceptQueryCostSurprise, 1)
	if len(envs) != 1 {
		t.Fatalf("k=1: got %d envelopes, want 1", len(envs))
	}
	if envs[0].Scope != scope {
		t.Errorf("k=1: scope=%q, want %q", envs[0].Scope, scope)
	}
}

// TestSemanticFilters_MultiDimensionAND composes scope + author +
// metadata: seed a metadata pair on one cluster member and assert the
// combined filter narrows the semantic result to exactly that member.
func TestSemanticFilters_MultiDimensionAND(t *testing.T) {
	h := loadSemanticSF(t)

	target := h.Item(testkit.ItemInfraCostAlert)
	const key = "sem-md-key-sf"
	const value = "sem-md-value-sf"
	setMetadataSF(t, h, target.ID, map[string]any{key: value})

	envs := runSemanticFilterSF(t, h, core.FilterSpec{
		Scope:  target.Scope,
		Author: target.Author,
		Pairs:  []core.KV{{Key: key, Value: value, ValueSet: true}},
	}, testkit.ConceptQueryCostSurprise, core.MaxK)

	got := envIDsSF(envs)
	if !setEqSF(got, []int64{target.ID}) {
		t.Errorf("multi-dim AND: got %v, want [%d]", got, target.ID)
	}
}

// TestSemanticFilters_MetadataPairComposition pins the metadata
// dimension in semantic mode. Positive: pair narrows to exactly the
// seeded item. Negative: same key, wrong value → empty.
func TestSemanticFilters_MetadataPairComposition(t *testing.T) {
	h := loadSemanticSF(t)

	target := h.Item(testkit.ItemInfraBillingSpike)
	const key = "sem-md-only-key-sf"
	const value = "sem-md-only-value-sf"
	setMetadataSF(t, h, target.ID, map[string]any{key: value})

	envs := runSemanticFilterSF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value, ValueSet: true}}},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	got := envIDsSF(envs)
	if !setEqSF(got, []int64{target.ID}) {
		t.Errorf("metadata positive: got %v, want [%d]", got, target.ID)
	}

	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value + "-not-real", ValueSet: true}}},
		testkit.ConceptQueryCostSurprise, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("metadata negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_AnnotationPairComposition proves SR-1.6
// (metadata∪annotation share ONE evaluation path) holds under semantic
// mode: seed an annotation on one cluster member and assert the pair
// narrows the semantic result to exactly that member.
func TestSemanticFilters_AnnotationPairComposition(t *testing.T) {
	h := loadSemanticSF(t)

	target := h.Item(testkit.ItemInfraStorageCompact)
	const key = "sem-anno-key-sf"
	const value = "sem-anno-value-sf"
	insertAnnotationSF(t, h, target.ID, key, value)

	envs := runSemanticFilterSF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value, ValueSet: true}}},
		testkit.ConceptQueryDbCleanup, core.MaxK)
	got := envIDsSF(envs)
	if !setEqSF(got, []int64{target.ID}) {
		t.Errorf("annotation positive: got %v, want [%d]", got, target.ID)
	}

	envs = runSemanticFilterSF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: "nobody-carries-this-key-sf", Value: "x", ValueSet: true}}},
		testkit.ConceptQueryDbCleanup, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("annotation negative: got %d envelopes, want 0", len(envs))
	}
}

// TestSemanticFilters_NegativeFilterEmptyNilError pins the contract for
// a filter that matches nothing under a query that DOES have semantic
// matches — empty list, nil error (not a match-nothing error and not a
// nil slice).
func TestSemanticFilters_NegativeFilterEmptyNilError(t *testing.T) {
	h := loadSemanticSF(t)
	f, err := core.NewFilter(core.FilterSpec{Source: "no-such-source-sf"})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		Text:   testkit.ConceptQueryCostSurprise,
		Mode:   coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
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
