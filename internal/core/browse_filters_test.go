package core_test

// Tests: browse per-dimension filter narrowing, AND composition,
// metadata∪annotation union, boundary semantics, and the two
// empty-result contracts.
// Also covers pair-filter population size through QueryPage in all modes,
// where browse and the ranked legs share the unbounded annotation read.
//
// Metadata-attached and annotation-attached pairs match
// through ONE evaluation path (core.matchesPair). Annotation values
// are seeded via raw SQL through h.Store.DB() because the annotate
// write path is exercised separately; this read-adjacent check uses
// the store layer.
//
// Boundary semantics pinned here (verified from internal/store/items.go):
//   - After  → SQL `timestamp >= after`  (INCLUSIVE lower bound)
//   - Before → SQL `timestamp <= before` (INCLUSIVE upper bound)
//   - After  > Before → NewFilter succeeds; Query short-circuits to
//                       an empty slice (trivially-empty contract).

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/queryseed"
)

// The default max_total must not limit the population inspected for --filter.
// Only two of the 32,767 candidates pass: one by metadata, one by annotation.
func TestQueryPage_PairFilterBeyondBindVariableLimit(t *testing.T) {
	h := loadPreDrainEI(t)
	ids, _ := queryseed.Seed(t, h.Store.DB(), queryseed.VariableLimit+1, false)
	ctx := t.Context()
	vec, err := h.Embedder.EmbedOne(ctx, queryseed.SelectedText)
	if err != nil {
		t.Fatal(err)
	}
	model, err := h.Embedder.Probe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{ids[0], ids[len(ids)-1]}
	for _, id := range want {
		skipped, err := h.Store.WriteEmbedding(ctx, store.Embedding{
			ID: id, Kind: store.EmbeddingKindItem, Source: queryseed.Source,
			Scope: queryseed.Scope, Text: queryseed.SelectedText, ModelID: model.ModelID, Vector: vec,
		})
		if err != nil || skipped {
			t.Fatalf("embed item %d: skipped=%v err=%v", id, skipped, err)
		}
	}
	filter, err := core.NewFilter(core.FilterSpec{
		Source: queryseed.Source,
		Pairs:  []core.KV{{Key: queryseed.SelectedKey, Value: queryseed.SelectedValue, ValueSet: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []coretype.RetrievalMode{
		coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid,
	} {
		t.Run(string(mode), func(t *testing.T) {
			req := core.PageRequest{Filter: filter, Mode: mode}
			if mode != coretype.RetrievalModeBrowse {
				req.Text = queryseed.SelectedText
			}
			page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
			if err != nil {
				t.Fatal(err)
			}
			var got []int64
			for _, env := range page.Results {
				if len(env.Constituents) != 1 || env.Source != queryseed.Source || env.Scope != queryseed.Scope {
					t.Fatalf("unexpected envelope: %+v", env)
				}
				got = append(got, env.Constituents[0].ItemID)
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("result IDs=%v, want %v", got, want)
			}
			if page.HasMore || page.MoreBeyondBudget || page.NextCursor != nil {
				t.Fatalf("two matching rows must exhaust default budget: %+v", page)
			}
		})
	}
}

// mustParseTsKa parses an RFC3339 corpus-range constant to time.Time
// or fatals. Used to keep the tests string-literal-free while still
// exercising the exported testkit timestamp constants.
func mustParseTsKa(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse timestamp %q: %v", s, err)
	}
	return ts
}

// firstMetadataPairKa returns one (key,value) pair drawn from the
// given item's persisted metadata JSON. Callers pass an item whose
// metadata is known to be non-empty so we can seed pair-filter tests
// without hardcoding a corpus key literal.
func firstMetadataPairKa(t *testing.T, it coretype.Item) (string, string) {
	t.Helper()
	if it.MetadataJSON == "" || it.MetadataJSON == "{}" {
		t.Fatalf("item %q has no metadata to draw a pair from", it.ExternalID)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		t.Fatalf("parse metadata for %q: %v", it.ExternalID, err)
	}
	for k, v := range m {
		s, ok := v.(string)
		if !ok {
			continue
		}
		if s == "" {
			continue
		}
		return k, s
	}
	t.Fatalf("item %q has no string-valued metadata entry", it.ExternalID)
	return "", ""
}

// itemIDsKa extracts envelope item IDs in order.
func itemIDsKa(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsIDKa reports whether ids includes want.
func containsIDKa(ids []int64, want int64) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// insertAnnotationKa attaches an annotation to itemID via raw SQL.
// The annotate write path is tested separately; direct-store seeding
// here proves the cross-dimension union.
func insertAnnotationKa(t *testing.T, h *testkit.Handle, itemID int64, key, value string) {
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

// TestBrowseFilters_SourceDimensionNarrows: positive uses SourceSlackfake
// (every corpus item), negative uses a source no item carries.
func TestBrowseFilters_SourceDimensionNarrows(t *testing.T) {
	h := testkit.Load(t)

	envs := runBrowseKa(t, h, core.FilterSpec{Source: testkit.SourceSlackfake}, core.MaxK)
	if len(envs) != len(h.Items) {
		t.Errorf("Source=slackfake: got %d envelopes, want %d (all corpus items)",
			len(envs), len(h.Items))
	}

	envs = runBrowseKa(t, h, core.FilterSpec{Source: "no-such-source-ka"}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("Source=unknown: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_ScopeDimensionNarrows: emberwatch has 10 items,
// launchpad 5, sec 4 — assert scope filter picks the right subset
// and rejects an unknown scope.
func TestBrowseFilters_ScopeDimensionNarrows(t *testing.T) {
	h := testkit.Load(t)

	envs := runBrowseKa(t, h, core.FilterSpec{Scope: testkit.ChannelEngInfraEmberwatch}, core.MaxK)
	// Sanity: every returned item's scope matches.
	for _, e := range envs {
		if e.Scope != testkit.ChannelEngInfraEmberwatch {
			t.Errorf("scope narrow: got envelope with scope %q, want %q",
				e.Scope, testkit.ChannelEngInfraEmberwatch)
		}
	}
	// Count expected via corpus lookup (no literal count).
	var wantN int
	for _, it := range h.Items {
		if it.Scope == testkit.ChannelEngInfraEmberwatch {
			wantN++
		}
	}
	if len(envs) != wantN {
		t.Errorf("scope narrow: got %d envelopes, want %d", len(envs), wantN)
	}

	envs = runBrowseKa(t, h, core.FilterSpec{Scope: "no-such-scope-ka"}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("scope unknown: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_AuthorDimensionNarrows uses a testkit author
// constant for the positive case; a non-corpus author for negative.
func TestBrowseFilters_AuthorDimensionNarrows(t *testing.T) {
	h := testkit.Load(t)

	envs := runBrowseKa(t, h, core.FilterSpec{Author: testkit.AuthorSanjayNair}, core.MaxK)
	if len(envs) == 0 {
		t.Fatalf("author narrow: expected at least one envelope, got 0")
	}
	var wantN int
	for _, it := range h.Items {
		if it.Author == testkit.AuthorSanjayNair {
			wantN++
		}
	}
	if len(envs) != wantN {
		t.Errorf("author narrow: got %d envelopes, want %d", len(envs), wantN)
	}
	for _, e := range envs {
		if e.Author != testkit.AuthorSanjayNair {
			t.Errorf("author narrow: envelope has Author=%q, want %q", e.Author, testkit.AuthorSanjayNair)
		}
	}

	envs = runBrowseKa(t, h, core.FilterSpec{Author: "no-such-author-ka"}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("author unknown: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_AfterDimensionNarrows: After=RangeEnd includes the
// item at exactly that timestamp (inclusive), Before-only left open.
func TestBrowseFilters_AfterDimensionNarrows(t *testing.T) {
	h := testkit.Load(t)

	rangeEnd := mustParseTsKa(t, testkit.TimestampRangeEnd)
	envs := runBrowseKa(t, h, core.FilterSpec{After: rangeEnd}, core.MaxK)
	// SQL uses `timestamp >= after`; the item AT rangeEnd must appear.
	var expectedIDs []int64
	for _, it := range h.Items {
		if !it.Timestamp.Before(rangeEnd) {
			expectedIDs = append(expectedIDs, it.ID)
		}
	}
	if len(envs) != len(expectedIDs) {
		t.Fatalf("after=RangeEnd: got %d envelopes, want %d (boundary-inclusive)",
			len(envs), len(expectedIDs))
	}
	for _, wid := range expectedIDs {
		if !containsIDKa(itemIDsKa(envs), wid) {
			t.Errorf("after=RangeEnd: missing expected item id %d", wid)
		}
	}

	// Negative: After far past every timestamp → empty.
	envs = runBrowseKa(t, h, core.FilterSpec{After: mustParseTsKa(t, testkit.TimestampAfterAll)}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("after=AfterAll: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_BeforeDimensionNarrows: Before=RangeStart is
// inclusive (SQL `timestamp <= before`); a Before earlier than every
// timestamp returns empty.
func TestBrowseFilters_BeforeDimensionNarrows(t *testing.T) {
	h := testkit.Load(t)

	rangeStart := mustParseTsKa(t, testkit.TimestampRangeStart)
	envs := runBrowseKa(t, h, core.FilterSpec{Before: rangeStart}, core.MaxK)
	var expectedIDs []int64
	for _, it := range h.Items {
		if !it.Timestamp.After(rangeStart) {
			expectedIDs = append(expectedIDs, it.ID)
		}
	}
	if len(envs) != len(expectedIDs) {
		t.Fatalf("before=RangeStart: got %d envelopes, want %d (boundary-inclusive)",
			len(envs), len(expectedIDs))
	}
	if len(expectedIDs) == 0 {
		t.Fatalf("test setup: expected at least the boundary item to match")
	}

	envs = runBrowseKa(t, h, core.FilterSpec{Before: mustParseTsKa(t, testkit.TimestampBeforeAll)}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("before=BeforeAll: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_BoundaryInclusiveOnExactItemTs pins inclusivity
// against a specific corpus item's exact timestamp — protects against
// a future switch from `>=` / `<=` to `>` / `<`.
func TestBrowseFilters_BoundaryInclusiveOnExactItemTs(t *testing.T) {
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraOncallBoot)

	// After == item.Timestamp: item must appear (>= is inclusive).
	envs := runBrowseKa(t, h, core.FilterSpec{After: target.Timestamp}, core.MaxK)
	if !containsIDKa(itemIDsKa(envs), target.ID) {
		t.Errorf("After == item.Timestamp: item id %d missing (inclusivity broken)", target.ID)
	}
	// Before == item.Timestamp: item must appear (<= is inclusive).
	envs = runBrowseKa(t, h, core.FilterSpec{Before: target.Timestamp}, core.MaxK)
	if !containsIDKa(itemIDsKa(envs), target.ID) {
		t.Errorf("Before == item.Timestamp: item id %d missing (inclusivity broken)", target.ID)
	}
}

// TestBrowseFilters_MetadataPairNarrows draws a real (key,value) pair
// out of a metadata-bearing corpus item's parsed MetadataJSON at
// runtime — no key literals — and asserts filtering to that pair
// selects that item.
func TestBrowseFilters_MetadataPairNarrows(t *testing.T) {
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraTerraDrift)
	k, v := firstMetadataPairKa(t, target)

	envs := runBrowseKa(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: k, Value: v, ValueSet: true}}},
		core.MaxK,
	)
	if !containsIDKa(itemIDsKa(envs), target.ID) {
		t.Errorf("metadata pair narrow: expected item %d in result, got ids %v",
			target.ID, itemIDsKa(envs))
	}
	// Negative: same key with a definitely-wrong value → empty.
	envs = runBrowseKa(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: k, Value: v + "-not-a-real-value", ValueSet: true}}},
		core.MaxK,
	)
	if len(envs) != 0 {
		t.Errorf("metadata pair wrong value: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_MetadataAnnotationUnionSharesEvaluationPath is the
// proof: seed an annotation carrying (K,V) on an item that has
// NO metadata (so its match must come through the annotation branch),
// and confirm one filter finds BOTH the metadata-bearing item and the
// annotation-bearing item in a single query.
func TestBrowseFilters_MetadataAnnotationUnionSharesEvaluationPath(t *testing.T) {
	h := testkit.Load(t)

	metaItem := h.Item(testkit.ItemInfraTerraDrift) // metadata carrier
	annItem := h.Item(testkit.ItemInfraOncallBoot)  // empty metadata

	// Sanity: annItem carries no metadata for the key we're about to use.
	k, v := firstMetadataPairKa(t, metaItem)
	if annItem.MetadataJSON != "" && annItem.MetadataJSON != "{}" {
		var m map[string]any
		_ = json.Unmarshal([]byte(annItem.MetadataJSON), &m)
		if _, present := m[k]; present {
			t.Fatalf("test setup: annotation-side item unexpectedly has metadata key %q", k)
		}
	}

	insertAnnotationKa(t, h, annItem.ID, k, v)

	envs := runBrowseKa(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: k, Value: v, ValueSet: true}}},
		core.MaxK,
	)
	ids := itemIDsKa(envs)
	if !containsIDKa(ids, metaItem.ID) {
		t.Errorf("union: metadata-side item %d missing from result %v", metaItem.ID, ids)
	}
	if !containsIDKa(ids, annItem.ID) {
		t.Errorf("union: annotation-side item %d missing from result %v", annItem.ID, ids)
	}
}

// TestBrowseFilters_ANDCompositionAcrossDimensions asserts multiple
// dimensions AND together. The corpus is small enough that a specific
// (scope, author) pair identifies a single item — narrowing further
// with a non-matching author yields empty.
func TestBrowseFilters_ANDCompositionAcrossDimensions(t *testing.T) {
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraTerraDrift)

	envs := runBrowseKa(t, h, core.FilterSpec{
		Source: testkit.SourceSlackfake,
		Scope:  target.Scope,
		Author: target.Author,
		After:  target.Timestamp,
		Before: target.Timestamp,
	}, core.MaxK)
	if len(envs) != 1 {
		t.Fatalf("AND narrow: got %d envelopes, want 1", len(envs))
	}
	if envs[0].Constituents[0].ItemID != target.ID {
		t.Errorf("AND narrow: got item id %d, want %d", envs[0].Constituents[0].ItemID, target.ID)
	}

	// Contradictory AND (wrong author) → empty, not error.
	other := testkit.AuthorLuciaVandenberg
	if other == target.Author {
		other = testkit.AuthorMiraOkafor
	}
	envs = runBrowseKa(t, h, core.FilterSpec{
		Scope:  target.Scope,
		Author: other,
		After:  target.Timestamp,
		Before: target.Timestamp,
	}, core.MaxK)
	if len(envs) != 0 {
		t.Errorf("AND contradiction: got %d envelopes, want 0", len(envs))
	}
}

// TestBrowseFilters_NoMatchReturnsEmptyNilError pins the specified
// "empty match → empty list, not error" contract for a first-class
// dimension.
func TestBrowseFilters_NoMatchReturnsEmptyNilError(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{Author: "no-such-author-ka"})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f}, testkit.OpenVisibility)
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

// TestBrowseFilters_UnknownPairKeyReturnsEmptyNilError pins the same
// contract for the pair-predicate side: "filter on a property no item
// carries → empty list, not error" (acceptance).
func TestBrowseFilters_UnknownPairKeyReturnsEmptyNilError(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{
		Pairs: []core.KV{{Key: "nobody-carries-this-key-ka", Value: "irrelevant", ValueSet: true}},
	})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f}, testkit.OpenVisibility)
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

// TestBrowseFilters_AfterGreaterThanBeforeTriviallyEmpty pins the
// documented "After>Before is a valid filter with a trivially-empty
// result" contract: NewFilter succeeds, TrivialEmpty is true, Query
// returns an empty non-nil slice.
func TestBrowseFilters_AfterGreaterThanBeforeTriviallyEmpty(t *testing.T) {
	h := testkit.Load(t)
	rangeStart := mustParseTsKa(t, testkit.TimestampRangeStart)
	rangeEnd := mustParseTsKa(t, testkit.TimestampRangeEnd)
	f, err := core.NewFilter(core.FilterSpec{After: rangeEnd, Before: rangeStart})
	if err != nil {
		t.Fatalf("NewFilter: want no error for After>Before, got %v", err)
	}
	if !f.TrivialEmpty() {
		t.Errorf("After>Before: TrivialEmpty() = false, want true")
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Query: unexpected error %v", err)
	}
	if envs == nil || len(envs) != 0 {
		t.Errorf("Query: got %v, want non-nil empty slice", envs)
	}
}
