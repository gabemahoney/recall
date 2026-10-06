package core_test

// Tests: lexical pre-filter proof and k-honoring against the filtered
// candidate population (t3.o7w.co.d4.xj).
//
// The most-likely-to-regress contract in SR-5.2 is "filters are
// pre-filters, k is applied to the filtered candidates" — swapping to
// rank-then-filter would show up here as either padding from outside
// the filter or as an off-by-one on top-k under a scope narrow. Each
// test below fails under that regression.
//
// Every filter dimension from the E1 grammar is exercised in lexical
// mode with a positive AND a negative case. Corpus knowledge lives in
// testkit constants and Handle lookups; SR-10.1 lint enforces.
//
// Helpers use the F suffix to keep clear of the Ka (browse) / B
// (filters) / M (mode) / L (lexical ranking) helpers already living in
// package core_test.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// runLexicalFilterF runs a lexical query with the given spec and k and
// returns the resulting envelope slice. Fatals on any error and on a
// nil-slice contract violation.
func runLexicalFilterF(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string, k int) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		K:      k,
		Text:   text,
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Query(lexical, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(lexical, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// envIDsF returns internal item IDs from an envelope slice.
func envIDsF(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsF reports whether haystack contains needle.
func containsF(haystack []int64, needle int64) bool {
	for _, x := range haystack {
		if x == needle {
			return true
		}
	}
	return false
}

// idSetF converts []int64 into a set.
func idSetF(ids []int64) map[int64]struct{} {
	m := make(map[int64]struct{}, len(ids))
	for _, x := range ids {
		m[x] = struct{}{}
	}
	return m
}

// setEqF reports whether two id slices carry the same set of IDs.
func setEqF(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	as, bs := idSetF(a), idSetF(b)
	for k := range as {
		if _, ok := bs[k]; !ok {
			return false
		}
	}
	return true
}

// mustParseTsF parses an RFC3339 constant into time.Time or fatals.
func mustParseTsF(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse timestamp %q: %v", s, err)
	}
	return ts
}

// insertAnnotationF seeds an annotation on itemID via raw SQL. The
// annotate write path lands in E9; direct-store use here is the same
// sanctioned pattern used by browse_filters_test.go's insertAnnotationKa
// for cross-dimension proofs.
func insertAnnotationF(t *testing.T, h *testkit.Handle, itemID int64, key, value string) {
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

// setMetadataF replaces an item's metadata_json via raw SQL. Same
// sanctioned direct-store use as insertAnnotationF: engineered lexical
// items ship with empty metadata, and seeding a pair here lets the
// metadata dimension compose with a lexical token without inventing a
// second corpus surface.
func setMetadataF(t *testing.T, h *testkit.Handle, itemID int64, pairs map[string]any) {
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

// TestLexicalFilters_ScopePreFiltersBeforeK is the pre-filter proof.
// TokenBeacon appears in three items across TWO scopes. Filtering to
// the alpha scope must return exactly BeaconExpectedInAlpha (2 items)
// even when k is small; a rank-then-filter implementation would first
// pick the top-k across ALL scopes and then drop the out-of-scope beta
// beacon, potentially returning fewer than 2 items or missing an
// in-scope beacon entirely.
func TestLexicalFilters_ScopePreFiltersBeforeK(t *testing.T) {
	h := testkit.Load(t)

	spec := core.FilterSpec{Scope: testkit.ChannelSearchQualityAlpha}

	// k >= the in-scope match count: assert exact set membership.
	envs := runLexicalFilterF(t, h, spec, testkit.TokenBeacon, core.MaxK)
	gotIDs := envIDsF(envs)

	wantIDs := make([]int64, 0, len(testkit.BeaconExpectedInAlpha))
	for _, extID := range testkit.BeaconExpectedInAlpha {
		wantIDs = append(wantIDs, h.Item(extID).ID)
	}
	if !setEqF(gotIDs, wantIDs) {
		t.Errorf("scope pre-filter: got ids %v, want %v (BeaconExpectedInAlpha)", gotIDs, wantIDs)
	}

	// Out-of-scope beacon item must never appear.
	outOfScope := h.Item(testkit.ItemBetaBeaconThree).ID
	if containsF(gotIDs, outOfScope) {
		t.Errorf("scope pre-filter: out-of-scope item id %d must be absent from result %v",
			outOfScope, gotIDs)
	}

	// k=1 with the scope filter: the returned envelope must still be
	// an in-scope beacon item. Under rank-then-filter this could hand
	// back the out-of-scope beta beacon (or nothing).
	envsTop := runLexicalFilterF(t, h, spec, testkit.TokenBeacon, 1)
	if len(envsTop) != 1 {
		t.Fatalf("scope + k=1: got %d envelopes, want 1", len(envsTop))
	}
	top := envsTop[0].Constituents[0].ItemID
	if top == outOfScope {
		t.Errorf("scope + k=1: returned out-of-scope item id %d; pre-filter broken", top)
	}
	if !containsF(wantIDs, top) {
		t.Errorf("scope + k=1: returned id %d not in BeaconExpectedInAlpha set %v", top, wantIDs)
	}
}

// TestLexicalFilters_KAboveFilteredSetNoPadding pins that when k
// exceeds the count of matching items in the filtered candidate
// population, the result is the filtered set as-is — no padding from
// outside the filter, no error.
func TestLexicalFilters_KAboveFilteredSetNoPadding(t *testing.T) {
	h := testkit.Load(t)

	spec := core.FilterSpec{Scope: testkit.ChannelSearchQualityAlpha}
	envs := runLexicalFilterF(t, h, spec, testkit.TokenBeacon, core.MaxK)

	want := len(testkit.BeaconExpectedInAlpha)
	if len(envs) != want {
		t.Fatalf("k >> filtered count: got %d envelopes, want %d (no padding)",
			len(envs), want)
	}
}

// TestLexicalFilters_KSmallerReturnsTopKByScore pins that a k below the
// number of unfiltered matches returns exactly the top-k in
// score-descending order. Uses TokenFreq: FreqRelativeOrder[0] must
// win at k=1.
func TestLexicalFilters_KSmallerReturnsTopKByScore(t *testing.T) {
	h := testkit.Load(t)

	envs := runLexicalFilterF(t, h, core.FilterSpec{}, testkit.TokenFreq, 1)
	if len(envs) != 1 {
		t.Fatalf("k=1: got %d envelopes, want 1", len(envs))
	}
	wantTop := h.Item(testkit.FreqRelativeOrder[0]).ID
	if envs[0].Constituents[0].ItemID != wantTop {
		t.Errorf("k=1 top: got id %d, want %d (FreqRelativeOrder[0])",
			envs[0].Constituents[0].ItemID, wantTop)
	}
}

// TestLexicalFilters_SourceComposition pins source dimension composition
// under lexical mode.
func TestLexicalFilters_SourceComposition(t *testing.T) {
	h := testkit.Load(t)

	// Positive: the corpus source keeps every TokenBeacon item.
	envs := runLexicalFilterF(t, h,
		core.FilterSpec{Source: testkit.SourceSlackfake},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != len(testkit.BeaconExpectedIDs) {
		t.Errorf("source positive: got %d envelopes, want %d (full beacon set)",
			len(envs), len(testkit.BeaconExpectedIDs))
	}

	// Negative: an unknown source → empty, nil error.
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Source: "no-such-source-f"},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("source negative: got %d envelopes, want 0", len(envs))
	}
}

// TestLexicalFilters_AuthorComposition pins author dimension composition.
// AuthorMiraOkafor authored ItemAlphaBeaconOne and ItemBetaBeaconThree
// per the seeded corpus; assert the result is exactly that subset.
func TestLexicalFilters_AuthorComposition(t *testing.T) {
	h := testkit.Load(t)

	// Positive: filter to an author who authored some beacon items.
	spec := core.FilterSpec{Author: testkit.AuthorMiraOkafor}
	envs := runLexicalFilterF(t, h, spec, testkit.TokenBeacon, core.MaxK)
	got := envIDsF(envs)

	// Compute expected: beacon items whose Author matches, from Handle.
	var want []int64
	for _, extID := range testkit.BeaconExpectedIDs {
		it := h.Item(extID)
		if it.Author == testkit.AuthorMiraOkafor {
			want = append(want, it.ID)
		}
	}
	if len(want) == 0 {
		t.Fatalf("test setup: expected AuthorMiraOkafor to author at least one beacon item")
	}
	if !setEqF(got, want) {
		t.Errorf("author positive: got %v, want %v", got, want)
	}

	// Negative: an author who authors no beacon item → empty.
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Author: "no-such-author-f"},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("author negative: got %d envelopes, want 0", len(envs))
	}
}

// TestLexicalFilters_AfterBeforeComposition pins the time-bound
// composition contract: an After bound past one token-bearing item
// excludes it while keeping an in-range one; a Before bound before one
// includes only the earliest.
func TestLexicalFilters_AfterBeforeComposition(t *testing.T) {
	h := testkit.Load(t)

	beaconOne := h.Item(testkit.ItemAlphaBeaconOne)    // earliest
	beaconTwo := h.Item(testkit.ItemAlphaBeaconTwo)    // middle
	beaconThree := h.Item(testkit.ItemBetaBeaconThree) // latest

	// After = middle timestamp: excludes ItemAlphaBeaconOne, keeps two
	// (SQL `timestamp >= after` inclusive).
	envs := runLexicalFilterF(t, h,
		core.FilterSpec{After: beaconTwo.Timestamp},
		testkit.TokenBeacon, core.MaxK)
	got := envIDsF(envs)
	if containsF(got, beaconOne.ID) {
		t.Errorf("after positive: out-of-range item id %d must be absent; got %v",
			beaconOne.ID, got)
	}
	if !containsF(got, beaconTwo.ID) || !containsF(got, beaconThree.ID) {
		t.Errorf("after positive: in-range items missing; got %v want subset containing %d, %d",
			got, beaconTwo.ID, beaconThree.ID)
	}

	// After far past everything → empty (negative).
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{After: mustParseTsF(t, testkit.TimestampAfterAll)},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("after negative: got %d envelopes, want 0", len(envs))
	}

	// Before = earliest beacon timestamp: keeps only that one
	// (SQL `timestamp <= before` inclusive).
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Before: beaconOne.Timestamp},
		testkit.TokenBeacon, core.MaxK)
	got = envIDsF(envs)
	if !setEqF(got, []int64{beaconOne.ID}) {
		t.Errorf("before positive: got %v, want [%d] (only earliest beacon)",
			got, beaconOne.ID)
	}

	// Before earlier than everything → empty (negative).
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Before: mustParseTsF(t, testkit.TimestampBeforeAll)},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("before negative: got %d envelopes, want 0", len(envs))
	}
}

// TestLexicalFilters_MetadataPairComposition seeds a metadata pair on
// one TokenBeacon item and asserts the pair narrows the lexical result
// to exactly that item. Negative case uses the same key with a wrong
// value.
func TestLexicalFilters_MetadataPairComposition(t *testing.T) {
	h := testkit.Load(t)

	target := h.Item(testkit.ItemAlphaBeaconOne)
	const key = "lex-metadata-key-f"
	const value = "lex-metadata-value-f"
	setMetadataF(t, h, target.ID, map[string]any{key: value})

	// Positive: pair narrows the beacon set to exactly the seeded item.
	envs := runLexicalFilterF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value, ValueSet: true}}},
		testkit.TokenBeacon, core.MaxK)
	got := envIDsF(envs)
	if !setEqF(got, []int64{target.ID}) {
		t.Errorf("metadata positive: got %v, want [%d]", got, target.ID)
	}

	// Negative: same key with a wrong value → empty.
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value + "-not-real", ValueSet: true}}},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("metadata negative: got %d envelopes, want 0", len(envs))
	}
}

// TestLexicalFilters_AnnotationPairComposition seeds an annotation on
// one TokenBeacon item and asserts the pair narrows the lexical result
// to exactly that item. Proves SR-1.6 (metadata∪annotation share ONE
// evaluation path) also holds under lexical mode. Negative case uses a
// key no item carries.
func TestLexicalFilters_AnnotationPairComposition(t *testing.T) {
	h := testkit.Load(t)

	target := h.Item(testkit.ItemAlphaBeaconTwo)
	const key = "lex-annotation-key-f"
	const value = "lex-annotation-value-f"
	insertAnnotationF(t, h, target.ID, key, value)

	// Positive: annotation pair narrows the beacon set to exactly the
	// seeded item.
	envs := runLexicalFilterF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value, ValueSet: true}}},
		testkit.TokenBeacon, core.MaxK)
	got := envIDsF(envs)
	if !setEqF(got, []int64{target.ID}) {
		t.Errorf("annotation positive: got %v, want [%d]", got, target.ID)
	}

	// Negative: an annotation key no item carries → empty.
	envs = runLexicalFilterF(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: "nobody-carries-this-key-f", Value: "x", ValueSet: true}}},
		testkit.TokenBeacon, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("annotation negative: got %d envelopes, want 0", len(envs))
	}
}

// TestLexicalFilters_NegativeFilterEmptyNilError pins the contract for
// a filter that matches nothing under a token that DOES match items —
// empty list, nil error (not a match-nothing error and not a nil slice).
func TestLexicalFilters_NegativeFilterEmptyNilError(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{Source: "no-such-source-f"})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f,
		Text:   testkit.TokenBeacon,
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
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
