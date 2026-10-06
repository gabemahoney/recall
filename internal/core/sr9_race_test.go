package core_test

// Tests: SR-9 ingest-then-query race matrix (t3.o7w.cc.6t.e5).
//
// The Epic DONE promise: content ingested but not yet embedded is
// visible to lexical/browse immediately and to semantic once its
// embedding lands — never an error while indexing is in flight. This
// file proves that with ONE deterministic sequence (no sleeps, no
// wall-clock waits):
//
//   1. Load the harness with the fake embedder wired up but NO drain,
//      so every corpus item has a pending embed row and no vector.
//   2. Semantic on the pre-drain state succeeds (nil error) — the
//      "best available" contract: it returns whatever CAN be embedded
//      (nothing yet, so an empty envelope slice is the only shape it
//      CAN return without a stored vector).
//   3. Ingest a fresh new item via testingester → browse and lexical
//      immediately return it; semantic still returns it never (its
//      embed row is still pending, and neither the corpus items are
//      indexed).
//   4. Drain the queue → semantic now returns the fresh item; browse
//      and lexical are unchanged.
//
// No goroutines, no sleeps: DrainFull is synchronous. The ingest step
// runs through h.Sink (already present on the Handle).
//
// TestSR9_PendingItemDoesNotHideEmbeddedItems pins the steady state of
// continuous ingestion (b.xtx): the corpus is embedded and one newer
// item still waits on its embed row. That pending item must not change
// what the semantic leg returns, in semantic or hybrid mode.
//
// Helpers use the RC suffix to keep clear of Ka / B / M / L / F / SM /
// SF helpers already living in package core_test.

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// freshItemRC returns the ingest.NewItem the race sequence appends to
// the corpus. External ID is synthetic (SR-10.1 unaffected) and its
// text carries the paraphrase-cluster keywords for cost_surprise so
// the fake's designed similarity places it near the cost-surprise
// concept query.
func freshItemRC() *ingest.NewItem {
	return &ingest.NewItem{
		Source:     testkit.SourceSlackfake,
		ExternalID: "synthetic-sr9-race-fresh",
		Scope:      testkit.ChannelEngInfraEmberwatch,
		Timestamp:  time.Date(2099, 6, 1, 12, 0, 0, 0, time.UTC),
		Author:     "synthetic-sr9-race",
		SourceRef:  "synthetic-sr9-race-ref",
		// Text contains cost_surprise concept keywords AND the token
		// TokenBeacon so a lexical query for TokenBeacon retrieves it
		// immediately — proving lexical never waits on the queue.
		Text: "synthetic sr9 race fresh item — unexpected cost surge in monthly infrastructure spending Nimbus7Beacon",
	}
}

// TestSR9_RaceMatrixVisibility runs the deterministic sequence and
// asserts the three visibility states in one t.Run-free flow.
func TestSR9_RaceMatrixVisibility(t *testing.T) {
	ctx := context.Background()

	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	// Load with Embedder wired but Drain=DrainNone: every corpus item
	// enqueues an embed pending row and no vector is written.
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainNone},
	})

	// --------------------------------------------------------------
	// STATE 1: pre-ingest, pre-drain.
	// Semantic must succeed (nil error) even with no vectors yet —
	// "best available" contract. The result is an empty envelope
	// slice because no item has been embedded.
	// --------------------------------------------------------------
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise,
		Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("pre-drain semantic: unexpected error: %v", err)
	}
	if envs == nil {
		t.Fatalf("pre-drain semantic: got nil slice; contract is non-nil empty")
	}
	if len(envs) != 0 {
		t.Errorf("pre-drain semantic: got %d envelopes, want 0 (no vectors indexed)", len(envs))
	}

	// --------------------------------------------------------------
	// STATE 2: ingest a fresh item. Browse + lexical see it immediately.
	// Semantic must still succeed nil-error; must NOT include the fresh
	// item (embed row is still pending).
	// --------------------------------------------------------------
	fresh := freshItemRC()
	ig := testingester.New([]ingest.Event{{Kind: ingest.KindNewItem, NewItem: fresh}})
	if err := ig.Run(ctx, h.Sink); err != nil {
		t.Fatalf("ingest fresh: %v", err)
	}
	freshItem, err := h.Store.LookupItemByExternalID(ctx, fresh.Source, fresh.ExternalID)
	if err != nil {
		t.Fatalf("lookup fresh: %v", err)
	}

	// Browse: filter to synthetic scope so we get exactly the fresh item.
	browseFilter, err := core.NewFilter(core.FilterSpec{Scope: fresh.Scope})
	if err != nil {
		t.Fatalf("NewFilter(scope): %v", err)
	}
	browseEnvs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: browseFilter, K: core.MaxK,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("post-ingest browse: %v", err)
	}
	if !containsSM(envIDsSM(browseEnvs), freshItem.ID) {
		t.Errorf("post-ingest browse: fresh item id %d missing from result %v",
			freshItem.ID, envIDsSM(browseEnvs))
	}

	// Lexical: TokenBeacon lives in the fresh item's text — it must
	// be visible immediately without any embed drain.
	lexEnvs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: browseFilter, K: core.MaxK,
		Text: testkit.TokenBeacon, Mode: coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("post-ingest lexical: %v", err)
	}
	if !containsSM(envIDsSM(lexEnvs), freshItem.ID) {
		t.Errorf("post-ingest lexical: fresh item id %d missing from result %v",
			freshItem.ID, envIDsSM(lexEnvs))
	}

	// Semantic on pre-drain (still no vectors) → nil error, fresh
	// item ABSENT (no vector).
	semEnvs, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise,
		Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("post-ingest semantic (pre-drain): unexpected error: %v", err)
	}
	if containsSM(envIDsSM(semEnvs), freshItem.ID) {
		t.Errorf("post-ingest semantic (pre-drain): fresh item id %d must be absent (no vector yet); got %v",
			freshItem.ID, envIDsSM(semEnvs))
	}

	// --------------------------------------------------------------
	// STATE 3: drain the queue. Semantic must now surface the fresh
	// item. Browse + lexical must be unchanged.
	// --------------------------------------------------------------
	if h.Worker == nil {
		t.Fatalf("harness worker nil; Drain option should have built one")
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("worker.Drain: %v", err)
	}

	semEnvsPost, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise,
		Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("post-drain semantic: %v", err)
	}
	if !containsSM(envIDsSM(semEnvsPost), freshItem.ID) {
		t.Errorf("post-drain semantic: fresh item id %d must appear; got %v",
			freshItem.ID, envIDsSM(semEnvsPost))
	}

	// Browse + lexical after the drain must still see the fresh item
	// (no visibility flap either direction).
	browseEnvsPost, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: browseFilter, K: core.MaxK,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("post-drain browse: %v", err)
	}
	if !containsSM(envIDsSM(browseEnvsPost), freshItem.ID) {
		t.Errorf("post-drain browse: fresh item id %d missing from %v",
			freshItem.ID, envIDsSM(browseEnvsPost))
	}
	lexEnvsPost, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: browseFilter, K: core.MaxK,
		Text: testkit.TokenBeacon, Mode: coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("post-drain lexical: %v", err)
	}
	if !containsSM(envIDsSM(lexEnvsPost), freshItem.ID) {
		t.Errorf("post-drain lexical: fresh item id %d missing from %v",
			freshItem.ID, envIDsSM(lexEnvsPost))
	}
}

// TestSR9_PendingItemDoesNotHideEmbeddedItems ingests one fresh item into
// a fully embedded corpus and queries before its embed row is drained.
// Every item is a KNN candidate, so the pending one is too, and before
// b.xtx its missing vector emptied the whole KNN with no error: semantic
// mode returned nothing and hybrid kept only its lexical leg.
//
// At k=MaxK the semantic leg returns every embedded item, so:
//
//   - semantic must return exactly what it returned before the ingest;
//   - hybrid must return all of those plus the fresh item, which its
//     lexical leg matches. HybridTrioAConceptualOnly is among them and
//     shares no token with HybridQueryText, so only the semantic leg
//     can return it.
func TestSR9_PendingItemDoesNotHideEmbeddedItems(t *testing.T) {
	ctx := context.Background()
	h := loadSemanticSM(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	query := func(mode coretype.RetrievalMode) []int64 {
		t.Helper()
		envs, err := core.Query(ctx, h.Store, core.QueryRequest{
			Filter: f, K: core.MaxK, Text: testkit.HybridQueryText, Mode: mode,
		}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
		if err != nil {
			t.Fatalf("%s query: %v", mode, err)
		}
		return envIDsSM(envs)
	}
	semBefore := query(coretype.RetrievalModeSemantic)
	witness := h.Item(testkit.HybridTrioAConceptualOnly).ID
	if !containsSM(semBefore, witness) {
		t.Fatalf("premise: semantic before the ingest lacks HybridTrioAConceptualOnly (id %d): %v", witness, semBefore)
	}

	fresh := freshItemRC()
	fresh.ExternalID = "synthetic-sr9-pending-fresh"
	if err := testingester.New([]ingest.Event{{Kind: ingest.KindNewItem, NewItem: fresh}}).
		Run(ctx, h.Sink); err != nil {
		t.Fatalf("ingest fresh: %v", err)
	}
	freshItem, err := h.Store.LookupItemByExternalID(ctx, fresh.Source, fresh.ExternalID)
	if err != nil {
		t.Fatalf("lookup fresh: %v", err)
	}
	if has, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, freshItem.ID); err != nil || has {
		t.Fatalf("premise: fresh item HasEmbedding = (%v, %v), want (false, nil): its embed row must still be pending", has, err)
	}

	if got := query(coretype.RetrievalModeSemantic); !slices.Equal(got, semBefore) {
		t.Errorf("semantic with a pending item = %v, want the pre-ingest result %v (a pending candidate must not change the KNN)", got, semBefore)
	}
	hybrid := query(coretype.RetrievalModeHybrid)
	var missing []int64
	for _, id := range append([]int64{freshItem.ID}, semBefore...) {
		if !containsSM(hybrid, id) {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		t.Errorf("hybrid with a pending item lacks ids %v (fresh=%d, semantic-only witness=%d): the semantic leg must still contribute every embedded hit; got %v",
			missing, freshItem.ID, witness, hybrid)
	}
}
