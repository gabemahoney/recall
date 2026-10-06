package core_test

// Tests: real-write-path synchronous filterability of annotations
// across every query mode (t3.o7w.hu.sg.ei — Task A / SR-6).
//
// The E1/E2 filter suites (browse_filters_test.go, lexical_filters_test.go,
// semantic_filters_test.go) proved the metadata∪annotations filter path
// by SEEDING annotations directly via raw SQL through h.Store.DB().
// This file exercises the REAL write path end-to-end — every annotation
// arrives via core.Annotate — and asserts:
//
//   - synchronous visibility: filter-on-just-attached-tag/entry hits
//     immediately with ZERO worker activity between the Annotate call
//     and the query;
//   - ingest-vs-post-hoc parity: one filter matches a metadata-side
//     item (property attached at ingest) AND an annotation-side item
//     (property attached post-hoc via core.Annotate) in one query;
//   - multi-valued-key semantics: attaching key=v1 and key=v2 to one
//     item makes filter key=v1 AND filter key=v2 each match;
//   - key-exists marker: an entry with an empty value is reachable
//     through BOTH the bare key-exists expression core.KV{Key:k}
//     (ValueSet=false — the recommended form under C1) and the strict
//     empty-equality expression core.KV{Key:k, Value:"", ValueSet:true};
//   - SR-9 interplay: annotating an ingested-but-unembedded item
//     (worker paused) makes browse/lexical see it immediately; semantic
//     still excludes it until drain; after drain, the pre-embedding
//     annotation filter finds it in semantic mode too.
//
// Grammar note (C1, /tmp/tag-filter-consult.md — SUPERSEDES the
// /tmp/dobee-e9-question-1.md option-A pin): a bare tag T is not a
// distinct filter dimension — it is expressed as the bare key-exists
// predicate core.KV{Key:T} (ValueSet=false; CLI `--filter T`), which
// matchesPair evaluates against metadata∪annotations by key presence
// alone, any value, any kind. `--filter T=` (core.KV{Key:T, Value:"",
// ValueSet:true}) remains a DISTINCT, narrower strict-empty-equality
// predicate. This file's tag-side tests use the bare expression
// verbatim so a future grammar drift breaks the tests loud.
//
// Helpers use the EI suffix to keep clear of Ka / B / M / L / F / SM /
// SF / IS / RC helpers already living in package core_test.

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/testkit"
)

// ---------------------------------------------------------------------
// harness helpers
// ---------------------------------------------------------------------

// loadPreDrainEI opens a testkit handle with the fake embedder wired up
// but the embed queue NOT drained: every corpus item has a pending
// embed row and no vector yet. This is the pre-condition SR-9 interplay
// tests below assume; used only where "worker paused" is part of the
// contract being pinned.
func loadPreDrainEI(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainNone},
	})
}

// annotateEI is the "run the real write path, fatal on error" one-liner.
// Every test in this file uses it — no direct-SQL annotation seeding.
func annotateEI(t *testing.T, h *testkit.Handle, req core.AnnotateRequest) core.AnnotateResult {
	t.Helper()
	res, err := core.Annotate(context.Background(), h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Annotate: %v", err)
	}
	return res
}

// envIDsEI extracts envelope item IDs in order.
func envIDsEI(envs []coretype.Envelope) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, e.Constituents[0].ItemID)
	}
	return out
}

// containsEI reports whether ids includes want.
func containsEI(ids []int64, want int64) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// setEqEI reports whether two id slices carry the same set of IDs.
func setEqEI(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	as := map[int64]struct{}{}
	for _, x := range a {
		as[x] = struct{}{}
	}
	for _, x := range b {
		if _, ok := as[x]; !ok {
			return false
		}
	}
	return true
}

// runBrowseEI issues a browse query with the given spec and returns
// envelopes; fatals on any error and on the nil-slice contract
// violation. Deliberately not a wrapper around browse_test.go's
// runBrowseKa so a future refactor there doesn't quietly change the
// shape of the assertions here.
func runBrowseEI(t *testing.T, h *testkit.Handle, spec core.FilterSpec) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f, K: core.MaxK,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Query(browse): %v", err)
	}
	if envs == nil {
		t.Fatalf("core.Query(browse) returned nil slice; contract is non-nil empty")
	}
	return envs
}

// runLexicalEI issues a lexical query with (text, filter) at MaxK.
func runLexicalEI(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f, K: core.MaxK,
		Text: text, Mode: coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Query(lexical, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(lexical, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// runSemanticEI issues a semantic query with (text, filter) at MaxK,
// using h.Embedder as the query-time embedder.
func runSemanticEI(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: f, K: core.MaxK,
		Text: text, Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query(semantic, %q): %v", text, err)
	}
	if envs == nil {
		t.Fatalf("core.Query(semantic, %q) returned nil slice; contract is non-nil empty", text)
	}
	return envs
}

// firstMetadataPairEI returns one string-valued (key,value) pair drawn
// from the item's persisted metadata JSON. Mirrors browse_filters_test.go's
// firstMetadataPairKa so parity assertions stay independent of a
// hardcoded corpus key literal.
func firstMetadataPairEI(t *testing.T, it coretype.Item) (string, string) {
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
		if !ok || s == "" {
			continue
		}
		return k, s
	}
	t.Fatalf("item %q has no string-valued metadata entry", it.ExternalID)
	return "", ""
}

// ---------------------------------------------------------------------
// synchronous filterability — tag (real write path)
// ---------------------------------------------------------------------

// TestAnnotationFilters_SynchronousTagAcrossModes: annotate an
// already-embedded corpus item with a tag through the REAL write path
// (core.Annotate), then — with ZERO worker activity in between — filter
// on the tag via browse, lexical (known token + tag filter), and
// semantic (paraphrase query + tag filter). All three modes find the
// item on the first call.
//
// Target: ItemAlphaBeaconOne. It is already embedded (DrainFull), it
// carries TokenBeacon so lexical (TokenBeacon + tag) narrows to it, and
// semantic pre-filters candidates to items carrying the tag — a
// single-item candidate pool KNN over any query text returns exactly
// that item. The paraphrase query is used verbatim to satisfy the
// ticket's "paraphrase query + tag filter" phrasing.
//
// Grammar pin (C1): filter expression for a bare tag T is the bare
// key-exists predicate core.KV{Key:T} — see file header note.
func TestAnnotationFilters_SynchronousTagAcrossModes(t *testing.T) {
	h := loadSemanticSM(t)

	target := h.Item(testkit.ItemAlphaBeaconOne)
	const tag = "sync-tag-ei-across-modes"

	// Real write path.
	res := annotateEI(t, h, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{tag},
	})
	if res.ItemID != target.ID {
		t.Fatalf("Annotate.ItemID = %d, want %d", res.ItemID, target.ID)
	}
	if len(res.NewTags) != 1 || res.NewTags[0] != tag {
		t.Fatalf("Annotate.NewTags = %v, want [%q]", res.NewTags, tag)
	}

	// Grammar pin (C1): bare-tag filter is the bare key-exists predicate.
	tagFilter := core.FilterSpec{Pairs: []core.KV{{Key: tag}}}

	// Browse: annotation-side match through the shared matchesPair path.
	if got := envIDsEI(runBrowseEI(t, h, tagFilter)); !containsEI(got, target.ID) {
		t.Errorf("browse: tag %q filter missed target %d; got %v", tag, target.ID, got)
	}

	// Lexical: known token in target's text + tag filter → target present.
	if got := envIDsEI(runLexicalEI(t, h, tagFilter, testkit.TokenBeacon)); !containsEI(got, target.ID) {
		t.Errorf("lexical: (%q + tag %q) missed target %d; got %v",
			testkit.TokenBeacon, tag, target.ID, got)
	}

	// Semantic: paraphrase query + tag filter → target present (the
	// tag narrows the candidate pool to exactly this item, so KNN
	// returns it regardless of the query text's cluster affinity —
	// but the query is a real paraphrase query per the ticket's
	// phrasing).
	if got := envIDsEI(runSemanticEI(t, h, tagFilter, testkit.ConceptQueryCostSurprise)); !containsEI(got, target.ID) {
		t.Errorf("semantic: (%q + tag %q) missed target %d; got %v",
			testkit.ConceptQueryCostSurprise, tag, target.ID, got)
	}
}

// TestAnnotationFilters_SynchronousKVAcrossModes: same shape as the
// tag test, but the annotation is a key/value entry. Pair filter is
// (k, v).
func TestAnnotationFilters_SynchronousKVAcrossModes(t *testing.T) {
	h := loadSemanticSM(t)

	target := h.Item(testkit.ItemAlphaBeaconOne)
	const key = "sync-kv-ei-key"
	const value = "sync-kv-ei-value"

	res := annotateEI(t, h, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: key, Value: value}},
	})
	if res.ItemID != target.ID {
		t.Fatalf("Annotate.ItemID = %d, want %d", res.ItemID, target.ID)
	}
	if len(res.NewEntries) != 1 || res.NewEntries[0] != (core.AnnotateEntry{Key: key, Value: value}) {
		t.Fatalf("Annotate.NewEntries = %+v, want [{%q %q}]", res.NewEntries, key, value)
	}

	kvFilter := core.FilterSpec{Pairs: []core.KV{{Key: key, Value: value, ValueSet: true}}}

	if got := envIDsEI(runBrowseEI(t, h, kvFilter)); !setEqEI(got, []int64{target.ID}) {
		t.Errorf("browse: kv filter got %v, want [%d]", got, target.ID)
	}
	if got := envIDsEI(runLexicalEI(t, h, kvFilter, testkit.TokenBeacon)); !setEqEI(got, []int64{target.ID}) {
		t.Errorf("lexical: (token + kv) got %v, want [%d]", got, target.ID)
	}
	if got := envIDsEI(runSemanticEI(t, h, kvFilter, testkit.ConceptQueryCostSurprise)); !setEqEI(got, []int64{target.ID}) {
		t.Errorf("semantic: (concept + kv) got %v, want [%d]", got, target.ID)
	}
}

// ---------------------------------------------------------------------
// ingest-vs-post-hoc parity
// ---------------------------------------------------------------------

// TestAnnotationFilters_IngestVsPostHocParity: one metadata pair
// (drawn from ItemInfraTerraDrift's real metadata at load time) is the
// property. Item A carries it from ingest via metadata_json; item B
// (a distinct corpus item with no matching metadata key) gets the
// SAME pair attached post-hoc via core.Annotate. ONE filter query
// with that pair returns BOTH items — SR-1.6's "one evaluation path
// over metadata∪annotations" holds under the real write path.
func TestAnnotationFilters_IngestVsPostHocParity(t *testing.T) {
	h := loadSemanticSM(t)

	metaItem := h.Item(testkit.ItemInfraTerraDrift) // metadata carrier
	annItem := h.Item(testkit.ItemInfraOncallBoot)  // empty metadata

	k, v := firstMetadataPairEI(t, metaItem)

	// Sanity: annItem must not already carry the key through metadata.
	if annItem.MetadataJSON != "" && annItem.MetadataJSON != "{}" {
		var m map[string]any
		_ = json.Unmarshal([]byte(annItem.MetadataJSON), &m)
		if _, present := m[k]; present {
			t.Fatalf("test setup: post-hoc target already carries metadata key %q", k)
		}
	}

	// Attach the same (k, v) pair to annItem via the REAL write path.
	annotateEI(t, h, core.AnnotateRequest{
		Ref:     core.ItemRefByID(annItem.ID),
		Entries: []core.AnnotateEntry{{Key: k, Value: v}},
	})

	// ONE filter, one query — must return BOTH items.
	spec := core.FilterSpec{Pairs: []core.KV{{Key: k, Value: v, ValueSet: true}}}
	got := envIDsEI(runBrowseEI(t, h, spec))
	if !containsEI(got, metaItem.ID) {
		t.Errorf("parity: metadata-side item %d missing from %v", metaItem.ID, got)
	}
	if !containsEI(got, annItem.ID) {
		t.Errorf("parity: post-hoc-annotated item %d missing from %v", annItem.ID, got)
	}
}

// ---------------------------------------------------------------------
// multi-valued-key pin
// ---------------------------------------------------------------------

// TestAnnotationFilters_MultiValuedKeyBothValuesMatch: attach key=v1
// AND key=v2 to one item via the real write path. Filter key=v1
// matches the item AND filter key=v2 matches the item — the
// multi-valued-key contract (SR-1.6: "same key with a different value
// accumulates"; overwriting would be covert deletion). Uses the pinned
// pair-grammar expression only (no filter grammar extension) — see
// /tmp/dobee-e9-question-1.md.
func TestAnnotationFilters_MultiValuedKeyBothValuesMatch(t *testing.T) {
	h := loadSemanticSM(t)

	target := h.Item(testkit.ItemAlphaBeaconOne)
	const key = "multi-val-ei-key"
	const v1 = "multi-val-ei-v1"
	const v2 = "multi-val-ei-v2"

	// One call attaches both — same transaction, both rows land.
	res := annotateEI(t, h, core.AnnotateRequest{
		Ref: core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{
			{Key: key, Value: v1},
			{Key: key, Value: v2},
		},
	})
	if len(res.NewEntries) != 2 {
		t.Fatalf("multi-val: NewEntries len = %d, want 2 (v1 and v2 must accumulate, not overwrite)",
			len(res.NewEntries))
	}

	// Both filter values must independently match the same item.
	for _, val := range []string{v1, v2} {
		got := envIDsEI(runBrowseEI(t, h,
			core.FilterSpec{Pairs: []core.KV{{Key: key, Value: val, ValueSet: true}}}))
		if !containsEI(got, target.ID) {
			t.Errorf("multi-val: filter (%q,%q) missed target %d; got %v",
				key, val, target.ID, got)
		}
	}
}

// ---------------------------------------------------------------------
// empty-value key-exists marker
// ---------------------------------------------------------------------

// TestAnnotationFilters_EmptyValueKeyExistsMarkerReachable: attach a
// kv entry whose Value is the empty string (a legitimate "key-exists"
// marker under SR-1.6 and the CLI --set K= form). Under C1 the marker
// must be reachable through BOTH grammar shapes: the recommended bare
// key-exists predicate core.KV{Key:k} (CLI `--filter k`) and the
// distinct, narrower strict-empty-equality predicate core.KV{Key:k,
// Value:"", ValueSet:true} (CLI `--filter k=`). If the store were to
// reject empty values or either predicate stopped matching an
// empty-value row, this test would fail — pinning the "must not be
// writable-but-unreachable" contract.
func TestAnnotationFilters_EmptyValueKeyExistsMarkerReachable(t *testing.T) {
	h := loadSemanticSM(t)

	target := h.Item(testkit.ItemAlphaBeaconOne)
	const key = "empty-val-marker-ei-key"

	res := annotateEI(t, h, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: key, Value: ""}},
	})
	if len(res.NewEntries) != 1 || res.NewEntries[0].Value != "" {
		t.Fatalf("empty-value: NewEntries = %+v, want one entry with empty value", res.NewEntries)
	}

	// Bare key-exists (`--filter k`) — the C1-recommended expression.
	bare := core.FilterSpec{Pairs: []core.KV{{Key: key}}}
	if got := envIDsEI(runBrowseEI(t, h, bare)); !containsEI(got, target.ID) {
		t.Errorf("marker: target %d not reachable via bare KV{Key:%q}; got %v",
			target.ID, key, got)
	}

	// Strict empty-string equality (`--filter k=`) — distinct predicate,
	// still matches the empty-value row.
	strict := core.FilterSpec{Pairs: []core.KV{{Key: key, Value: "", ValueSet: true}}}
	if got := envIDsEI(runBrowseEI(t, h, strict)); !containsEI(got, target.ID) {
		t.Errorf("marker: target %d not reachable via KV{Key:%q, Value:\"\", ValueSet:true}; got %v",
			target.ID, key, got)
	}
}

// ---------------------------------------------------------------------
// C1 predicate-shape disambiguation — bare k vs k= vs k=v
// ---------------------------------------------------------------------

// TestAnnotationFilters_C1PredicateShapesDisambiguated pins that the
// three grammar shapes are THREE DISTINCT predicates (C1 /
// t3.o7w.ad.pz.9r as amended):
//
//   - bare `k` (KV{Key:k})                      → any-value key-exists
//   - `k=`     (KV{Key:k, Value:"", ValueSet})  → strict empty equality
//   - `k=v`    (KV{Key:k, Value:v, ValueSet})   → strict equality
//
// Item A carries k=<value>; item B carries k=<empty>. Bare matches
// both; `k=` matches only B; `k=<value>` matches only A.
func TestAnnotationFilters_C1PredicateShapesDisambiguated(t *testing.T) {
	h := loadSemanticSM(t)

	itemA := h.Item(testkit.ItemAlphaBeaconOne)
	itemB := h.Item(testkit.ItemInfraOncallBoot)
	const key = "c1-shapes-ei-key"
	const val = "c1-shapes-ei-value"

	annotateEI(t, h, core.AnnotateRequest{
		Ref:     core.ItemRefByID(itemA.ID),
		Entries: []core.AnnotateEntry{{Key: key, Value: val}},
	})
	annotateEI(t, h, core.AnnotateRequest{
		Ref:     core.ItemRefByID(itemB.ID),
		Entries: []core.AnnotateEntry{{Key: key, Value: ""}},
	})

	// Bare key-exists: both items, any value.
	bare := envIDsEI(runBrowseEI(t, h, core.FilterSpec{Pairs: []core.KV{{Key: key}}}))
	if !containsEI(bare, itemA.ID) || !containsEI(bare, itemB.ID) {
		t.Errorf("bare %q: want both %d and %d, got %v", key, itemA.ID, itemB.ID, bare)
	}

	// Strict empty equality: item B only.
	strictEmpty := envIDsEI(runBrowseEI(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: "", ValueSet: true}}}))
	if containsEI(strictEmpty, itemA.ID) {
		t.Errorf("%q=: must NOT match item %d carrying %q=%q; got %v",
			key, itemA.ID, key, val, strictEmpty)
	}
	if !containsEI(strictEmpty, itemB.ID) {
		t.Errorf("%q=: must match empty-value item %d; got %v", key, itemB.ID, strictEmpty)
	}

	// Strict equality: item A only.
	strictVal := envIDsEI(runBrowseEI(t, h,
		core.FilterSpec{Pairs: []core.KV{{Key: key, Value: val, ValueSet: true}}}))
	if !containsEI(strictVal, itemA.ID) {
		t.Errorf("%q=%q: must match item %d; got %v", key, val, itemA.ID, strictVal)
	}
	if containsEI(strictVal, itemB.ID) {
		t.Errorf("%q=%q: must NOT match empty-value item %d; got %v",
			key, val, itemB.ID, strictVal)
	}
}

// TestAnnotationFilters_BareKeySupersetAcrossProvenance pins the
// accepted C1 consequence: a bare-key filter matches on EITHER
// provenance — an item TAGGED with name K (annotation row, empty
// value) AND a separate item whose ingest-time METADATA carries key K
// with some arbitrary value. One bare filter, one query, both items.
func TestAnnotationFilters_BareKeySupersetAcrossProvenance(t *testing.T) {
	h := loadSemanticSM(t)

	metaItem := h.Item(testkit.ItemInfraTerraDrift) // metadata carrier
	tagItem := h.Item(testkit.ItemInfraOncallBoot)  // empty metadata

	// The "tag name" is a real metadata key of metaItem, so the bare
	// filter exercises both provenances with one key.
	k, _ := firstMetadataPairEI(t, metaItem)

	// Sanity: tagItem must not already carry the key through metadata.
	if tagItem.MetadataJSON != "" && tagItem.MetadataJSON != "{}" {
		var m map[string]any
		_ = json.Unmarshal([]byte(tagItem.MetadataJSON), &m)
		if _, present := m[k]; present {
			t.Fatalf("test setup: tag target already carries metadata key %q", k)
		}
	}

	annotateEI(t, h, core.AnnotateRequest{
		Ref:  core.ItemRefByID(tagItem.ID),
		Tags: []string{k},
	})

	got := envIDsEI(runBrowseEI(t, h, core.FilterSpec{Pairs: []core.KV{{Key: k}}}))
	if !containsEI(got, tagItem.ID) {
		t.Errorf("superset: tagged item %d missing under bare %q; got %v", tagItem.ID, k, got)
	}
	if !containsEI(got, metaItem.ID) {
		t.Errorf("superset: metadata item %d missing under bare %q; got %v", metaItem.ID, k, got)
	}
}

// ---------------------------------------------------------------------
// negative — tag no item carries
// ---------------------------------------------------------------------

// TestAnnotationFilters_NegativeTagAcrossModes: filter on a tag NO
// item carries → empty list, nil error, across every mode. The filter
// grammar treats an unknown pair as "no match", never an error — this
// is the Epic-verbatim "filter on a property no item carries → empty
// list, not error" contract, exercised through the C1 bare key-exists
// pair grammar.
func TestAnnotationFilters_NegativeTagAcrossModes(t *testing.T) {
	h := loadSemanticSM(t)

	spec := core.FilterSpec{Pairs: []core.KV{
		{Key: "nobody-carries-this-tag-ei"},
	}}

	// Browse.
	if envs := runBrowseEI(t, h, spec); len(envs) != 0 {
		t.Errorf("browse: negative tag got %d envelopes, want 0", len(envs))
	}
	// Lexical (with a token that DOES match items — the emptiness must
	// come from the tag filter, not from the token).
	if envs := runLexicalEI(t, h, spec, testkit.TokenBeacon); len(envs) != 0 {
		t.Errorf("lexical: negative tag got %d envelopes, want 0", len(envs))
	}
	// Semantic (with a paraphrase query that DOES match items).
	if envs := runSemanticEI(t, h, spec, testkit.ConceptQueryCostSurprise); len(envs) != 0 {
		t.Errorf("semantic: negative tag got %d envelopes, want 0", len(envs))
	}
}

// ---------------------------------------------------------------------
// AND composition — tag + scope
// ---------------------------------------------------------------------

// TestAnnotationFilters_TagAndScopeANDComposition: attach the same tag
// to TWO items, one in an in-scope channel and one in a different
// scope. A query with (tag pair + scope) narrows to exactly the in-scope
// tagged item — AND composition holds when one predicate is annotation-
// backed and the other is a first-class dimension.
func TestAnnotationFilters_TagAndScopeANDComposition(t *testing.T) {
	h := loadSemanticSM(t)

	// ItemInfraCostAlert lives in ChannelEngInfraEmberwatch;
	// ItemLaunchBudgetShock lives in ChannelProductLaunchpad (declared
	// by the ClusterCostSurpriseIDs doc-comment on constants.go).
	inScope := h.Item(testkit.ItemInfraCostAlert)
	outScope := h.Item(testkit.ItemLaunchBudgetShock)
	if inScope.Scope == outScope.Scope {
		t.Fatalf("test setup: expected distinct scopes, got %q == %q",
			inScope.Scope, outScope.Scope)
	}
	const tag = "and-composition-tag-ei"

	annotateEI(t, h, core.AnnotateRequest{
		Ref: core.ItemRefByID(inScope.ID), Tags: []string{tag},
	})
	annotateEI(t, h, core.AnnotateRequest{
		Ref: core.ItemRefByID(outScope.ID), Tags: []string{tag},
	})

	spec := core.FilterSpec{
		Scope: inScope.Scope,
		Pairs: []core.KV{{Key: tag}},
	}
	got := envIDsEI(runBrowseEI(t, h, spec))
	if !containsEI(got, inScope.ID) {
		t.Errorf("AND: in-scope tagged item %d missing from %v", inScope.ID, got)
	}
	if containsEI(got, outScope.ID) {
		t.Errorf("AND: out-of-scope tagged item %d present in %v (scope predicate ignored)",
			outScope.ID, got)
	}
}

// ---------------------------------------------------------------------
// SR-9 interplay — worker paused, pre-embedding annotation
// ---------------------------------------------------------------------

// TestAnnotationFilters_SR9PausedWorkerInterplay pins the full SR-9
// interplay for annotations attached BEFORE the item is embedded:
//
//  1. Load with DrainNone (worker paused → nothing embedded).
//  2. Ingest a fresh item — has a pending embed row, no vector.
//  3. core.Annotate the fresh item with a tag (real write path).
//  4. Browse + lexical with the tag filter → find the fresh item
//     immediately (no drain step).
//  5. Semantic with the tag filter → returns empty (no vector yet)
//     but nil error.
//  6. Drain the queue.
//  7. Semantic with the SAME tag filter → now finds the fresh item;
//     the pre-embedding annotation carries through unchanged.
//  8. Browse + lexical unchanged.
//
// Zero errors anywhere. Zero drain between (3) and (4)/(5) — the write
// path is synchronous.
func TestAnnotationFilters_SR9PausedWorkerInterplay(t *testing.T) {
	ctx := context.Background()
	h := loadPreDrainEI(t)

	// (2) Ingest a fresh item via the real corpus write path. Its text
	// contains TokenBeacon so lexical retrieves it, and it carries the
	// cost-surprise concept keywords so semantic ranks it once
	// embedded. freshItemRC is defined in sr9_race_test.go.
	fresh := freshItemRC()
	fresh.ExternalID = "synthetic-sr9-annotate-ei-fresh"
	if err := testingester.New([]ingest.Event{{Kind: ingest.KindNewItem, NewItem: fresh}}).
		Run(ctx, h.Sink); err != nil {
		t.Fatalf("ingest fresh: %v", err)
	}
	freshItem, err := h.Store.LookupItemByExternalID(ctx, fresh.Source, fresh.ExternalID)
	if err != nil {
		t.Fatalf("lookup fresh: %v", err)
	}

	// (3) Attach a tag via the real annotate write path. NO drain step.
	const tag = "sr9-annotate-ei-tag"
	annotateEI(t, h, core.AnnotateRequest{
		Ref:  core.ItemRefByID(freshItem.ID),
		Tags: []string{tag},
	})

	tagFilter := core.FilterSpec{Pairs: []core.KV{{Key: tag}}}

	// (4) Browse + lexical: immediate visibility, no drain.
	browseGot := envIDsEI(runBrowseEI(t, h, tagFilter))
	if !containsEI(browseGot, freshItem.ID) {
		t.Errorf("paused-worker browse: fresh item %d missing under tag filter; got %v",
			freshItem.ID, browseGot)
	}
	lexGot := envIDsEI(runLexicalEI(t, h, tagFilter, testkit.TokenBeacon))
	if !containsEI(lexGot, freshItem.ID) {
		t.Errorf("paused-worker lexical: fresh item %d missing under tag filter; got %v",
			freshItem.ID, lexGot)
	}

	// (5) Semantic: pre-drain semantic must exclude the fresh item
	// (no vector) but must not error.
	semPre := envIDsEI(runSemanticEI(t, h, tagFilter, testkit.ConceptQueryCostSurprise))
	if containsEI(semPre, freshItem.ID) {
		t.Errorf("paused-worker semantic: fresh item %d must be absent before drain; got %v",
			freshItem.ID, semPre)
	}

	// (6) Drain the queue.
	if h.Worker == nil {
		t.Fatalf("harness worker nil; Drain option should have built one")
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("worker.Drain: %v", err)
	}

	// (7) Semantic must NOW find the fresh item — the pre-embedding
	// annotation filter carries through unchanged.
	semPost := envIDsEI(runSemanticEI(t, h, tagFilter, testkit.ConceptQueryCostSurprise))
	if !containsEI(semPost, freshItem.ID) {
		t.Errorf("post-drain semantic: fresh item %d must appear under pre-embedding tag filter; got %v",
			freshItem.ID, semPost)
	}

	// (8) Browse + lexical unchanged (no visibility flap).
	if got := envIDsEI(runBrowseEI(t, h, tagFilter)); !containsEI(got, freshItem.ID) {
		t.Errorf("post-drain browse: fresh item %d missing under tag filter; got %v",
			freshItem.ID, got)
	}
	if got := envIDsEI(runLexicalEI(t, h, tagFilter, testkit.TokenBeacon)); !containsEI(got, freshItem.ID) {
		t.Errorf("post-drain lexical: fresh item %d missing under tag filter; got %v",
			freshItem.ID, got)
	}
}
