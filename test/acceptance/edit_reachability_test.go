package acceptance

// E11 Task 1 acceptance: post-edit reachability across every query mode
// and filter combination (ticket t3.o7w.4m.qq.dy). Ingests a fresh
// annotated item through the fake ingester, fires an ingest.KindEdit
// through the same Sink, drains every queue (edit-propagate → embed →
// chunk → summary), and then runs a matrix of core.Query calls to
// prove the Epic's DONE criteria on the shipped query pipeline.
//
// # Fixture strategy — how "pre-edit token" is proved unreachable in
// # semantic / hybrid modes without begging the question
//
// The Epic's DONE clause reads "pre-edit content unreachable via any
// surface, mode, or filter, and post-edit content matched". Semantic
// mode is not a lexical index — a raw pre-edit LEXICAL token as
// semantic query text embeds to an arbitrary vector and the assertion
// "the item does not appear" would depend on hash-vector proximity
// noise rather than on the propagation contract. To prove the contract
// with semantic + hybrid modes as the query surface we author the
// pre-edit body so it activates a KNOWN concept cluster (cost_surprise:
// keywords lifted from ConceptQueryCostSurprise and
// ClusterCostSurpriseIDs — see testkit/concepts.go). Pre-edit the
// fresh item lands INSIDE the cluster of ~3 corpus rows for
// ConceptQueryCostSurprise; post-edit the body is rewritten to
// activate a DIFFERENT cluster (cred_rotation), so the fresh item's
// updated embedding sits with cred_rotation-activated corpus rows and
// falls out of the cost_surprise top-K. The assertion is then
// mechanical: for a cost_surprise semantic query, the edited item must
// NOT rank inside the cluster's top-K anymore.
//
// SR-10.1: the fresh item's identifiers + tokens are NOT corpus
// literals; they are test-owned strings. The concept-activation
// KEYWORDS are the same tokens the fake concept table exposes as
// activation triggers — testkit lists them in concepts.go — and are
// exercised here through concept-cluster corpus rows already.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/testkit"
)

// Test-owned identifiers. These are NOT corpus rows.
const (
	editReachExternalID = "e11-acceptance-freshitem"
	editReachAuthor     = "e11-acceptance-author"
	editReachSourceRef  = "https://example.test/e11-acceptance"

	// Unique lexical sentinels — one per side of the edit. Neither is
	// a testkit corpus literal (SR-10.1 clean).
	editReachPreToken  = "PreEditReachabilityTokenAlpha77"
	editReachPostToken = "PostEditReachabilityTokenBeta88"

	// Pre-edit body: activates cost_surprise via cluster-side keywords
	// {cost, egress, invoice, overspend, tripled, forecast} (see
	// testkit/concepts.go ConceptKeywords[cost_surprise]) so a semantic
	// query for ConceptQueryCostSurprise ranks the fresh item alongside
	// the cluster's real corpus rows. The lexical sentinel is appended
	// so lexical-mode pre-edit assertions have a clean unique token.
	editReachPreText = "monthly hosting cost anomaly egress invoice overspend tripled forecast " +
		"PreEditReachabilityTokenAlpha77"

	// Post-edit body: activates cred_rotation via cluster-side keywords
	// {rotated, vault, unseal, credentials, cycled, quarterly}. Item
	// leaves the cost_surprise neighbourhood entirely.
	editReachPostText = "quarterly rotated vault unseal credentials cycled passphrases bastion " +
		"PostEditReachabilityTokenBeta88"

	editReachMetadataJSON = `{"e11acceptancemetakey":"e11acceptancemetavalue"}`
	editReachMetaKey      = "e11acceptancemetakey"
	editReachMetaValue    = "e11acceptancemetavalue"

	editReachTag = "e11-acceptance-tag"
	editReachKVK = "e11-acceptance-annkey"
	editReachKVV = "e11-acceptance-annvalue"
)

// TestAcceptance_EditReachabilityMatrix — SR-2.3 / SR-1.6 gate.
func TestAcceptance_EditReachabilityMatrix(t *testing.T) {
	t.Parallel()
	// Full corpus so the cost_surprise / cred_rotation clusters exist
	// alongside our fresh item — the concept-cluster proof depends on
	// having peer items to out-rank the fresh item post-edit.
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker: &testkit.ChunkerOptions{
			Kind:        testkit.LLMFake,
			FakeOptions: testkit.StandupSummaryFakeOptions(),
		},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	ctx := context.Background()

	// ------------------------------------------------------------------
	// Step 1: ingest the fresh annotated item via the fake ingester.
	// ------------------------------------------------------------------
	ingestTS := time.Unix(1_800_000_000, 0).UTC()
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       testkit.SourceSlackfake,
			ExternalID:   editReachExternalID,
			Scope:        testkit.ChannelRecallStandup,
			Timestamp:    ingestTS,
			Author:       editReachAuthor,
			SourceRef:    editReachSourceRef,
			Text:         editReachPreText,
			MetadataJSON: editReachMetadataJSON,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit new-item: %v", err)
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain (post-ingest): %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByExternal(testkit.SourceSlackfake, editReachExternalID),
		Tags:    []string{editReachTag},
		Entries: []core.AnnotateEntry{{Key: editReachKVK, Value: editReachKVV}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate: %v", err)
	}

	// Precondition: fresh item currently reachable via lexical pre-edit
	// token. If this fails the test setup itself is broken.
	{
		req := makeQueryReq(t, core.FilterSpec{Source: testkit.SourceSlackfake},
			editReachPreToken, coretype.RetrievalModeLexical, 20)
		if !itemInResults(t, h, req, editReachExternalID) {
			t.Fatalf("precondition: fresh item not reachable via lexical query %q pre-edit",
				editReachPreToken)
		}
	}

	// ------------------------------------------------------------------
	// Step 2: fire the edit, drain every queue in dependency order.
	// ------------------------------------------------------------------
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindEdit,
		Edit: &ingest.Edit{
			Source:     testkit.SourceSlackfake,
			ExternalID: editReachExternalID,
			NewText:    editReachPostText,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit edit: %v", err)
	}
	ew, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	if _, err := ew.Drain(ctx); err != nil {
		t.Fatalf("EditWorker.Drain: %v", err)
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain (post-edit): %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	// ------------------------------------------------------------------
	// Step 3a: LEXICAL matrix. Pre-edit token → zero hits across every
	// filter combo (unfiltered / scope / metadata / annotation). This is
	// the strict "no query surface returns pre-edit content" proof for
	// the lexical mode — the E11 handler dropped the pre-edit tokens
	// from the FTS row and from search_fts_content, so no filter combo
	// can resurrect them.
	// ------------------------------------------------------------------
	filterCombos := map[string]core.FilterSpec{
		"unfiltered": {Source: testkit.SourceSlackfake},
		"scope":      {Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup},
		"metadata_key_exists": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachMetaKey}},
		},
		"metadata_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachMetaKey, Value: editReachMetaValue, ValueSet: true}},
		},
		"annotation_tag": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachTag}},
		},
		"annotation_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachKVK, Value: editReachKVV, ValueSet: true}},
		},
	}
	for name, spec := range filterCombos {
		name := name
		spec := spec
		t.Run("pre_edit_absent/lexical/"+name, func(t *testing.T) {
			req := makeQueryReq(t, spec, editReachPreToken, coretype.RetrievalModeLexical, 50)
			if itemInResults(t, h, req, editReachExternalID) {
				t.Errorf("pre-edit token %q still surfaces item in lexical mode / filter %s",
					editReachPreToken, name)
			}
		})
	}

	// Step 3b: SEMANTIC + HYBRID pre-edit absence via a CONCEPT query
	// the item used to activate. Filter is source-only so top-K is
	// bounded by the concept cluster (~3 corpus rows) — an annotation-
	// or key-narrowing filter would trivially match the sole in-filter
	// candidate, which is a corpus-shape artifact and not the SR-2.3
	// invariant we are pinning. K deliberately equals the cluster size:
	// pre-edit the fresh item shared cluster membership and would rank
	// in top-K; post-edit the item's cred_rotation-flavoured embedding
	// falls out of the cost_surprise neighbourhood, so top-3 becomes
	// the pure cluster (no fresh item).
	sourceOnly := core.FilterSpec{Source: testkit.SourceSlackfake}
	t.Run("pre_edit_absent/semantic/concept_cluster", func(t *testing.T) {
		req := makeQueryReq(t, sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs))
		if itemInResults(t, h, req, editReachExternalID) {
			t.Errorf("post-edit item still in top-%d semantic results for cost_surprise concept query — "+
				"pre-edit concept activation survived the edit",
				len(testkit.ClusterCostSurpriseIDs))
		}
	})
	t.Run("pre_edit_absent/hybrid/concept_plus_lexical_token", func(t *testing.T) {
		req := makeQueryReq(t, sourceOnly,
			testkit.ConceptQueryCostSurprise+" "+editReachPreToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCostSurpriseIDs))
		if itemInResults(t, h, req, editReachExternalID) {
			t.Errorf("post-edit item still in top-%d hybrid results for concept + pre-edit token",
				len(testkit.ClusterCostSurpriseIDs))
		}
	})

	// ------------------------------------------------------------------
	// Step 3c: post-edit content matched in every applicable text mode.
	// - lexical: post-edit unique token.
	// - semantic: cred_rotation concept query (the cluster the post-
	//   edit body activates).
	// - hybrid: concept + post-edit token.
	// ------------------------------------------------------------------
	t.Run("post_edit_matched/lexical/token", func(t *testing.T) {
		req := makeQueryReq(t, sourceOnly, editReachPostToken, coretype.RetrievalModeLexical, 20)
		if !itemInResults(t, h, req, editReachExternalID) {
			t.Errorf("post-edit token %q failed to surface item in lexical mode", editReachPostToken)
		}
	})
	t.Run("post_edit_matched/semantic/concept", func(t *testing.T) {
		// K bumped past the pure cred_rotation cluster so the fresh
		// item — a fourth cred_rotation-activated row — always fits.
		req := makeQueryReq(t, sourceOnly, testkit.ConceptQueryCredRotation,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCredRotationIDs)+2)
		if !itemInResults(t, h, req, editReachExternalID) {
			t.Errorf("post-edit item missing from top-%d semantic results for cred_rotation concept query",
				len(testkit.ClusterCredRotationIDs)+2)
		}
	})
	t.Run("post_edit_matched/hybrid/concept_plus_lexical_token", func(t *testing.T) {
		req := makeQueryReq(t, sourceOnly,
			testkit.ConceptQueryCredRotation+" "+editReachPostToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCredRotationIDs)+2)
		if !itemInResults(t, h, req, editReachExternalID) {
			t.Errorf("post-edit item missing from top-%d hybrid results for concept + post-edit token",
				len(testkit.ClusterCredRotationIDs)+2)
		}
	})

	// ------------------------------------------------------------------
	// Step 3d: BROWSE with annotation filters + metadata filters.
	// Proves annotations byte-identical (SR-1.6) and metadata_json
	// untouched by an edit that carried no NewMetadataJSON.
	// ------------------------------------------------------------------
	browseFilters := map[string]core.FilterSpec{
		"annotation_tag": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachTag}},
		},
		"annotation_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachKVK, Value: editReachKVV, ValueSet: true}},
		},
		"metadata_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachMetaKey, Value: editReachMetaValue, ValueSet: true}},
		},
		"metadata_key_exists": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: editReachMetaKey}},
		},
	}
	for name, spec := range browseFilters {
		name := name
		spec := spec
		t.Run("browse_survives/"+name, func(t *testing.T) {
			req := makeQueryReq(t, spec, "", coretype.RetrievalModeBrowse, 50)
			if !itemInResults(t, h, req, editReachExternalID) {
				t.Errorf("browse+%s failed to surface item post-edit — annotation or metadata state did not survive",
					name)
			}
		})
	}

	// Step 3e: post-edit canonical text landed cleanly + metadata blob
	// preserved byte-identically. Direct-read belt-and-braces on top of
	// the query-matrix pins above.
	after, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, editReachExternalID)
	if err != nil {
		t.Fatalf("post-edit lookup: %v", err)
	}
	if after.Text != editReachPostText {
		t.Errorf("canonical text: got %q, want %q", after.Text, editReachPostText)
	}
	if after.MetadataJSON != editReachMetadataJSON {
		t.Errorf("metadata_json mutated across edit: got %q, want %q",
			after.MetadataJSON, editReachMetadataJSON)
	}
}

func makeQueryReq(t *testing.T, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int) core.QueryRequest {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter(%+v): %v", spec, err)
	}
	return core.QueryRequest{Filter: f, K: k, Text: text, Mode: mode}
}

func itemInResults(t *testing.T, h *testkit.Handle, req core.QueryRequest, wantExtID string) bool {
	t.Helper()
	envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	wantItem, err := h.Store.LookupItemByExternalID(context.Background(), testkit.SourceSlackfake, wantExtID)
	if err != nil {
		t.Fatalf("lookup wanted item: %v", err)
	}
	for _, e := range envs {
		for _, c := range e.Constituents {
			if c.ItemID == wantItem.ID {
				return true
			}
		}
	}
	return false
}
