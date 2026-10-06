package acceptance

// E11 Task 2 acceptance: post-delete unreachability across every query
// mode and filter combination (ticket t3.o7w.4m.38.bb, parent
// t2.o7w.4m.38). Ingests TWO fresh annotated items into the same scope
// through the fake ingester, fires ingest.KindDelete for one of them
// through the same Sink, drains every queue in dependency order
// (delete-propagate → embed → chunk → summary), and then runs a matrix
// of core.Query calls to prove the Epic's DONE criteria on the shipped
// query pipeline.
//
// # Fixture strategy — how "deleted content" is proved unreachable in
// # semantic / hybrid modes without begging the question
//
// The Epic's DONE clause reads "post-propagation: item unreachable
// across every surface, mode, and filter; its annotations unreachable
// via any filter." Semantic mode is not a lexical index — a deleted
// item's raw LEXICAL sentinel embedded as a semantic query lands at
// an arbitrary vector, so "the item does not appear" would depend on
// hash-vector proximity noise rather than on the propagation contract.
// We author BOTH fresh items to activate the SAME known concept
// cluster (cost_surprise: keywords lifted from ConceptQueryCostSurprise
// and ClusterCostSurpriseIDs — see testkit/concepts.go). Pre-delete
// both items live INSIDE the cost_surprise neighbourhood alongside the
// ~3 corpus rows; post-delete only the sibling remains, and a
// cost_surprise semantic query at K = clusterSize+2 must NOT rank the
// deleted item — its rows (item, embeddings, chunk memberships) were
// removed transactionally by the DeleteWorker. The sibling still
// ranks; that's the survivor-reachability half of the invariant.
//
// SR-10.1: the fresh items' identifiers + lexical sentinels are NOT
// corpus literals; they are test-owned strings. The concept-activation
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
	deleteReachDeletedExternalID = "e11-delete-acceptance-deleted"
	deleteReachSiblingExternalID = "e11-delete-acceptance-sibling"
	deleteReachDeletedAuthor     = "e11-delete-acceptance-deleted-author"
	deleteReachSiblingAuthor     = "e11-delete-acceptance-sibling-author"
	deleteReachDeletedSourceRef  = "https://example.test/e11-delete-deleted"
	deleteReachSiblingSourceRef  = "https://example.test/e11-delete-sibling"

	// Unique lexical sentinels — one per item. Neither is a testkit
	// corpus literal (SR-10.1 clean).
	deleteReachDeletedToken = "DeletedUnreachabilityTokenGamma99"
	deleteReachSiblingToken = "SiblingUnreachabilityTokenDelta11"

	// Deleted item body: activates cost_surprise via cluster-side
	// keywords {cost, egress, invoice, overspend, tripled, forecast}
	// (see testkit/concepts.go ConceptKeywords[cost_surprise]) so a
	// semantic query for ConceptQueryCostSurprise ranks it alongside
	// the cluster's real corpus rows pre-delete. The lexical sentinel
	// is appended so lexical-mode assertions have a clean unique
	// token that must return zero hits after delete.
	deleteReachDeletedText = "monthly hosting cost anomaly egress invoice overspend tripled forecast " +
		"DeletedUnreachabilityTokenGamma99"

	// Sibling item body: also activates cost_surprise so that the
	// sibling stays reachable via the SAME concept query after the
	// deleted peer is dissolved. Different sentinel so lexical
	// assertions can distinguish them cleanly.
	deleteReachSiblingText = "monthly hosting cost anomaly egress invoice overspend tripled forecast " +
		"SiblingUnreachabilityTokenDelta11"

	// Metadata: two disjoint blobs, one per item. The deleted item's
	// metadata filter must return zero hits after delete; the sibling's
	// must still surface the sibling.
	deleteReachDeletedMetadataJSON = `{"e11deletedmetakey":"e11deletedmetavalue"}`
	deleteReachDeletedMetaKey      = "e11deletedmetakey"
	deleteReachDeletedMetaValue    = "e11deletedmetavalue"

	deleteReachSiblingMetadataJSON = `{"e11siblingmetakey":"e11siblingmetavalue"}`
	deleteReachSiblingMetaKey      = "e11siblingmetakey"
	deleteReachSiblingMetaValue    = "e11siblingmetavalue"

	// Annotations: disjoint tags and kv entries per item.
	deleteReachDeletedTag = "e11-deleted-acceptance-tag"
	deleteReachDeletedKVK = "e11-deleted-acceptance-annkey"
	deleteReachDeletedKVV = "e11-deleted-acceptance-annvalue"

	deleteReachSiblingTag = "e11-sibling-acceptance-tag"
	deleteReachSiblingKVK = "e11-sibling-acceptance-annkey"
	deleteReachSiblingKVV = "e11-sibling-acceptance-annvalue"
)

// TestAcceptance_DeleteUnreachabilityMatrix — SR-2.3 gate.
func TestAcceptance_DeleteUnreachabilityMatrix(t *testing.T) {
	t.Parallel()
	// Full corpus so the cost_surprise cluster exists alongside our
	// two fresh items — the concept-cluster proof depends on having
	// peer items to bound top-K around.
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
	// Step 1: ingest the two fresh annotated items via the fake
	// ingester. Same scope so the chunker CAN group them (>= 2
	// constituents required by the chunks_min_two_items trigger); if
	// it does, the delete handler's chunk-dissolution + survivor
	// re-chunk paths get exercised end-to-end.
	// ------------------------------------------------------------------
	ingestTS := time.Unix(1_800_000_000, 0).UTC()
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       testkit.SourceSlackfake,
			ExternalID:   deleteReachDeletedExternalID,
			Scope:        testkit.ChannelRecallStandup,
			Timestamp:    ingestTS,
			Author:       deleteReachDeletedAuthor,
			SourceRef:    deleteReachDeletedSourceRef,
			Text:         deleteReachDeletedText,
			MetadataJSON: deleteReachDeletedMetadataJSON,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit new-item (deleted): %v", err)
	}
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       testkit.SourceSlackfake,
			ExternalID:   deleteReachSiblingExternalID,
			Scope:        testkit.ChannelRecallStandup,
			Timestamp:    ingestTS.Add(time.Second),
			Author:       deleteReachSiblingAuthor,
			SourceRef:    deleteReachSiblingSourceRef,
			Text:         deleteReachSiblingText,
			MetadataJSON: deleteReachSiblingMetadataJSON,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit new-item (sibling): %v", err)
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain (post-ingest): %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByExternal(testkit.SourceSlackfake, deleteReachDeletedExternalID),
		Tags:    []string{deleteReachDeletedTag},
		Entries: []core.AnnotateEntry{{Key: deleteReachDeletedKVK, Value: deleteReachDeletedKVV}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate (deleted): %v", err)
	}
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByExternal(testkit.SourceSlackfake, deleteReachSiblingExternalID),
		Tags:    []string{deleteReachSiblingTag},
		Entries: []core.AnnotateEntry{{Key: deleteReachSiblingKVK, Value: deleteReachSiblingKVV}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate (sibling): %v", err)
	}

	// Capture the deleted item's internal ID BEFORE the delete so we
	// can assert non-appearance in post-delete result envelopes
	// without relying on LookupItemByExternalID (which is expected to
	// stop resolving the deleted external ID after propagation).
	deletedItem, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, deleteReachDeletedExternalID)
	if err != nil {
		t.Fatalf("pre-delete lookup (deleted): %v", err)
	}
	deletedItemID := deletedItem.ID

	sourceOnly := core.FilterSpec{Source: testkit.SourceSlackfake}

	// Precondition: both items currently reachable via lexical +
	// semantic. If either fails the fixture is broken.
	{
		req := makeDeleteQueryReq(t, sourceOnly, deleteReachDeletedToken, coretype.RetrievalModeLexical, 20)
		if !itemIDInResults(t, h, req, deletedItemID) {
			t.Fatalf("precondition: deleted item not reachable via lexical query %q pre-delete",
				deleteReachDeletedToken)
		}
	}
	{
		req := makeDeleteQueryReq(t, sourceOnly, deleteReachSiblingToken, coretype.RetrievalModeLexical, 20)
		if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
			t.Fatalf("precondition: sibling item not reachable via lexical query %q pre-delete",
				deleteReachSiblingToken)
		}
	}
	{
		req := makeDeleteQueryReq(t, sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs)+2)
		if !itemIDInResults(t, h, req, deletedItemID) {
			t.Fatalf("precondition: deleted item not in cost_surprise semantic top-K pre-delete")
		}
		if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
			t.Fatalf("precondition: sibling item not in cost_surprise semantic top-K pre-delete")
		}
	}

	// ------------------------------------------------------------------
	// Step 2: fire the delete, drain every queue in dependency order.
	// ------------------------------------------------------------------
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindDelete,
		Delete: &ingest.Delete{
			Source:     testkit.SourceSlackfake,
			ExternalID: deleteReachDeletedExternalID,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit delete: %v", err)
	}
	dw, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	if _, err := dw.Drain(ctx); err != nil {
		t.Fatalf("DeleteWorker.Drain: %v", err)
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain (post-delete): %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	// ------------------------------------------------------------------
	// Step 3a: LEXICAL matrix. Deleted item's unique token → zero hits
	// across every filter combo (unfiltered / scope / metadata /
	// annotation). This is the strict "no query surface returns
	// deleted content" proof for the lexical mode — the DeleteWorker
	// dropped the FTS row along with the canonical item row inside
	// one transaction so no filter combo can resurrect them. Filter
	// grammar note: tag T is expressed as core.KV{Key: T} (empty
	// value), matching the harness idiom in the edit test.
	// ------------------------------------------------------------------
	filterCombos := map[string]core.FilterSpec{
		"unfiltered": {Source: testkit.SourceSlackfake},
		"scope":      {Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup},
		"metadata_key_exists": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedMetaKey}},
		},
		"metadata_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedMetaKey, Value: deleteReachDeletedMetaValue, ValueSet: true}},
		},
		"annotation_tag": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedTag}},
		},
		"annotation_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedKVK, Value: deleteReachDeletedKVV, ValueSet: true}},
		},
	}
	for name, spec := range filterCombos {
		name := name
		spec := spec
		t.Run("deleted_absent/lexical/"+name, func(t *testing.T) {
			req := makeDeleteQueryReq(t, spec, deleteReachDeletedToken, coretype.RetrievalModeLexical, 50)
			if itemIDInResults(t, h, req, deletedItemID) {
				t.Errorf("deleted token %q still surfaces item in lexical mode / filter %s",
					deleteReachDeletedToken, name)
			}
		})
	}

	// Step 3b: SEMANTIC + HYBRID deleted absence via the CONCEPT query
	// the deleted item used to activate. Filter is source-only so
	// top-K is bounded by the concept cluster + our two fresh items.
	// K = clusterSize + 2 comfortably fits the sibling and every
	// corpus cluster member; the deleted item's rows and embedding
	// are gone, so it can never rank in.
	t.Run("deleted_absent/semantic/concept_cluster", func(t *testing.T) {
		req := makeDeleteQueryReq(t, sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs)+2)
		if itemIDInResults(t, h, req, deletedItemID) {
			t.Errorf("deleted item still in top-%d semantic results for cost_surprise concept query",
				len(testkit.ClusterCostSurpriseIDs)+2)
		}
	})
	t.Run("deleted_absent/hybrid/concept_plus_lexical_token", func(t *testing.T) {
		req := makeDeleteQueryReq(t, sourceOnly,
			testkit.ConceptQueryCostSurprise+" "+deleteReachDeletedToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCostSurpriseIDs)+2)
		if itemIDInResults(t, h, req, deletedItemID) {
			t.Errorf("deleted item still in top-%d hybrid results for concept + deleted token",
				len(testkit.ClusterCostSurpriseIDs)+2)
		}
	})

	// Step 3c: BROWSE with the deleted item's annotation + metadata
	// filters. Zero hits proves the annotation rows and metadata
	// blob went with the item — no orphaned annotation row is
	// reachable through any filter.
	deletedOnlyFilters := map[string]core.FilterSpec{
		"annotation_tag": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedTag}},
		},
		"annotation_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedKVK, Value: deleteReachDeletedKVV, ValueSet: true}},
		},
		"metadata_key_exists": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedMetaKey}},
		},
		"metadata_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachDeletedMetaKey, Value: deleteReachDeletedMetaValue, ValueSet: true}},
		},
	}
	for name, spec := range deletedOnlyFilters {
		name := name
		spec := spec
		t.Run("deleted_absent/browse/"+name, func(t *testing.T) {
			req := makeDeleteQueryReq(t, spec, "", coretype.RetrievalModeBrowse, 50)
			envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
			if err != nil {
				t.Fatalf("core.Query browse+%s: %v", name, err)
			}
			// The deleted item's tags/kv/metadata are disjoint from
			// every other item in the fixture, so ANY hit here is a
			// bug: an orphaned annotation row survived, or the
			// metadata blob was not removed, or the item row itself
			// is still queryable through browse.
			if len(envs) != 0 {
				t.Errorf("browse+%s returned %d envelope(s); expected zero — an orphaned annotation/metadata surface survived delete",
					name, len(envs))
			}
			// Belt-and-braces: even if some overlapping row snuck in,
			// the deleted item's internal ID must not appear.
			for _, e := range envs {
				for _, c := range e.Constituents {
					if c.ItemID == deletedItemID {
						t.Errorf("browse+%s surfaces deleted item (id=%d)", name, deletedItemID)
					}
				}
			}
		})
	}

	// ------------------------------------------------------------------
	// Step 4: sibling survives — reachable in every mode and via
	// every one of ITS filters. Includes any survivor re-chunk that
	// the delete handler enqueued (already drained above).
	// ------------------------------------------------------------------
	t.Run("sibling_reachable/lexical/token", func(t *testing.T) {
		req := makeDeleteQueryReq(t, sourceOnly, deleteReachSiblingToken, coretype.RetrievalModeLexical, 20)
		if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
			t.Errorf("sibling token %q failed to surface sibling in lexical mode post-delete",
				deleteReachSiblingToken)
		}
	})
	t.Run("sibling_reachable/semantic/concept", func(t *testing.T) {
		req := makeDeleteQueryReq(t, sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs)+2)
		if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
			t.Errorf("sibling missing from top-%d cost_surprise semantic results post-delete",
				len(testkit.ClusterCostSurpriseIDs)+2)
		}
	})
	t.Run("sibling_reachable/hybrid/concept_plus_lexical_token", func(t *testing.T) {
		req := makeDeleteQueryReq(t, sourceOnly,
			testkit.ConceptQueryCostSurprise+" "+deleteReachSiblingToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCostSurpriseIDs)+2)
		if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
			t.Errorf("sibling missing from top-%d hybrid results for concept + sibling token post-delete",
				len(testkit.ClusterCostSurpriseIDs)+2)
		}
	})

	siblingBrowseFilters := map[string]core.FilterSpec{
		"annotation_tag": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachSiblingTag}},
		},
		"annotation_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachSiblingKVK, Value: deleteReachSiblingKVV, ValueSet: true}},
		},
		"metadata_key_exists": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachSiblingMetaKey}},
		},
		"metadata_kv": {
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: deleteReachSiblingMetaKey, Value: deleteReachSiblingMetaValue, ValueSet: true}},
		},
	}
	for name, spec := range siblingBrowseFilters {
		name := name
		spec := spec
		t.Run("sibling_reachable/browse/"+name, func(t *testing.T) {
			req := makeDeleteQueryReq(t, spec, "", coretype.RetrievalModeBrowse, 50)
			if !itemInResults(t, h, req, deleteReachSiblingExternalID) {
				t.Errorf("browse+%s failed to surface sibling post-delete — its annotation or metadata state did not survive the peer's delete",
					name)
			}
		})
	}

	// Step 5: sibling's canonical text + metadata blob preserved
	// byte-identically through the peer's delete propagation. This
	// is the direct-read belt-and-braces on top of the query-matrix
	// pins above.
	sibling, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, deleteReachSiblingExternalID)
	if err != nil {
		t.Fatalf("post-delete sibling lookup: %v", err)
	}
	if sibling.Text != deleteReachSiblingText {
		t.Errorf("sibling canonical text mutated: got %q, want %q", sibling.Text, deleteReachSiblingText)
	}
	if sibling.MetadataJSON != deleteReachSiblingMetadataJSON {
		t.Errorf("sibling metadata_json mutated across peer delete: got %q, want %q",
			sibling.MetadataJSON, deleteReachSiblingMetadataJSON)
	}
}

// makeDeleteQueryReq mirrors makeQueryReq in edit_reachability_test.go
// but is renamed to avoid a duplicate symbol at package scope. Same
// contract: build a filter, wrap it into a QueryRequest with the given
// text / mode / K.
func makeDeleteQueryReq(t *testing.T, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int) core.QueryRequest {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter(%+v): %v", spec, err)
	}
	return core.QueryRequest{Filter: f, K: k, Text: text, Mode: mode}
}

// itemIDInResults is the deleted-item variant of itemInResults. It
// avoids LookupItemByExternalID (which fails once the external ID is
// no longer resolvable post-delete) by taking the pre-delete internal
// item ID directly.
func itemIDInResults(t *testing.T, h *testkit.Handle, req core.QueryRequest, wantItemID int64) bool {
	t.Helper()
	envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	for _, e := range envs {
		for _, c := range e.Constituents {
			if c.ItemID == wantItemID {
				return true
			}
		}
	}
	return false
}
