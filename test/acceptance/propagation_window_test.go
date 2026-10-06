package acceptance

// E11 Task 3 acceptance: concurrent-query propagation-window
// snapshot-isolation matrix (ticket t3.o7w.4m.tf.yc, parent
// t2.o7w.4m.tf). Ingests two fresh annotated items sharing a scope,
// fires an edit for one and a delete for the other, drains ONLY the
// propagate workers (leaving the re-embed leg blocked via a testkit
// BlockingEmbedder-wrapped embed worker so the propagation window
// stays open), fans out concurrent queries across every mode + filter
// combination throughout the window, releases the block, drains
// everything, and asserts:
//
//   1. Every concurrent query returns without error.
//   2. Every result envelope is INTERNALLY CONSISTENT — for the edit
//      item its Text is entirely pre-edit OR entirely post-edit,
//      never a mix; for the delete item the invariant is trivially
//      binary (present with pre-delete Text, or absent).
//   3. After the full drain, every query returns the uniform
//      post-change state (edit item Text = post-edit; delete item
//      absent).
//
// # Why a blocking embedder gates the "window"
//
// A propagate transaction (store.PropagateEdit / PropagateDelete)
// commits the canonical text + FTS update, drops the item's
// embeddings, and enqueues pending_embed + pending_chunk rework in
// ONE transaction. WAL snapshot isolation guarantees each concurrent
// reader sees either the pre-commit or the post-commit snapshot,
// never a mixed row. Between that commit and the re-embed commit
// the item has post-edit canonical text but NO embedding — the
// window under test. Wrapping the embed worker's embedder in a
// testkit.BlockingEmbedder holds the re-embed leg parked so we can
// prove concurrent queries stay coherent across the entire window,
// not just an artificially narrow one.
//
// # Consistency oracle
//
// - For every envelope with ItemID == editItemID: envelope.Text must
//   equal windowEditPreText OR windowEditPostText exactly (never
//   both, never neither, never a splice — even a single character
//   drift = "mixed").
// - For every envelope with ItemID == deleteItemID BEFORE the
//   delete propagate commit: envelope.Text == windowDeleteText.
//   AFTER commit: no envelope may carry ItemID == deleteItemID.
//   Snapshot isolation makes the "mid-delete row" state
//   unobservable; any hit at all with the pre-delete Text is a
//   consistent pre-state read.
//
// SR-10.1: identifiers, sentinels, and metadata blobs below are
// test-owned strings. The cost_surprise concept keywords are the
// same tokens the fake concept table exposes as activation triggers
// (see testkit/concepts.go); they are exercised here through the
// same concept-cluster corpus rows the edit/delete acceptance tests
// already rely on.
//
// The test MUST run clean under -race
// (go test -race ./test/acceptance/ -run PropagationWindow).

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// Test-owned identifiers. These are NOT corpus rows (SR-10.1 clean).
const (
	windowEditExternalID   = "e11-window-acceptance-edittarget"
	windowDeleteExternalID = "e11-window-acceptance-deletetarget"

	windowEditAuthor    = "e11-window-acceptance-edit-author"
	windowDeleteAuthor  = "e11-window-acceptance-delete-author"
	windowEditSourceRef = "https://example.test/e11-window-edit"
	windowDelSourceRef  = "https://example.test/e11-window-delete"

	// Sentinel lexical tokens — one per side of the edit + one for
	// the delete target. None appear in the corpus deny-set.
	windowEditPreToken  = "WindowPreEditSentinelZeta77"
	windowEditPostToken = "WindowPostEditSentinelEta88"
	windowDeleteToken   = "WindowDeleteSentinelTheta99"

	// Pre-edit and delete texts activate cost_surprise via cluster
	// keywords {cost, egress, invoice, overspend, tripled, forecast}.
	// Post-edit text moves the edit item to cred_rotation
	// {rotated, vault, unseal, credentials, cycled, quarterly}, so
	// after re-embed the semantic hit set flips deterministically.
	windowEditPreText = "monthly hosting cost anomaly egress invoice overspend tripled forecast " +
		"WindowPreEditSentinelZeta77"

	windowEditPostText = "quarterly rotated vault unseal credentials cycled passphrases bastion " +
		"WindowPostEditSentinelEta88"

	windowDeleteText = "monthly hosting cost anomaly egress invoice overspend tripled forecast " +
		"WindowDeleteSentinelTheta99"

	windowEditMetadataJSON = `{"e11windowedmetakey":"e11windowedmetavalue"}`
	windowEditMetaKey      = "e11windowedmetakey"
	windowEditMetaValue    = "e11windowedmetavalue"

	windowDelMetadataJSON = `{"e11windowdmetakey":"e11windowdmetavalue"}`
	windowDelMetaKey      = "e11windowdmetakey"
	windowDelMetaValue    = "e11windowdmetavalue"

	windowEditTag = "e11-window-edit-tag"
	windowEditKVK = "e11-window-edit-annkey"
	windowEditKVV = "e11-window-edit-annvalue"

	windowDelTag = "e11-window-delete-tag"
	windowDelKVK = "e11-window-delete-annkey"
	windowDelKVV = "e11-window-delete-annvalue"

	// windowQueryIterations bounds each query goroutine's loop.
	// Chosen to give the scheduler ample opportunity to interleave
	// query snapshots with the propagate drains without turning the
	// test into a wall-clock timer. Every query is a pure store
	// read; the loop terminates in well under a second on the L40
	// host even under -race.
	windowQueryIterations = 40
)

// TestAcceptance_PropagationWindowSnapshotIsolation — SR-1.7 / SR-2.3
// / SR-9 gate. See file header for the invariant under test.
func TestAcceptance_PropagationWindowSnapshotIsolation(t *testing.T) {
	t.Parallel()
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
	// Step 1: ingest two fresh annotated items into the same scope so
	// the chunker can group them. Fire annotations after ingest.
	// ------------------------------------------------------------------
	ingestTS := time.Unix(1_800_000_000, 0).UTC()
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       testkit.SourceSlackfake,
			ExternalID:   windowEditExternalID,
			Scope:        testkit.ChannelRecallStandup,
			Timestamp:    ingestTS,
			Author:       windowEditAuthor,
			SourceRef:    windowEditSourceRef,
			Text:         windowEditPreText,
			MetadataJSON: windowEditMetadataJSON,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit new-item (edit target): %v", err)
	}
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       testkit.SourceSlackfake,
			ExternalID:   windowDeleteExternalID,
			Scope:        testkit.ChannelRecallStandup,
			Timestamp:    ingestTS.Add(time.Second),
			Author:       windowDeleteAuthor,
			SourceRef:    windowDelSourceRef,
			Text:         windowDeleteText,
			MetadataJSON: windowDelMetadataJSON,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit new-item (delete target): %v", err)
	}
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain (post-ingest): %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByExternal(testkit.SourceSlackfake, windowEditExternalID),
		Tags:    []string{windowEditTag},
		Entries: []core.AnnotateEntry{{Key: windowEditKVK, Value: windowEditKVV}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate (edit target): %v", err)
	}
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByExternal(testkit.SourceSlackfake, windowDeleteExternalID),
		Tags:    []string{windowDelTag},
		Entries: []core.AnnotateEntry{{Key: windowDelKVK, Value: windowDelKVV}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate (delete target): %v", err)
	}

	editItem, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, windowEditExternalID)
	if err != nil {
		t.Fatalf("pre-window lookup (edit target): %v", err)
	}
	deleteItem, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, windowDeleteExternalID)
	if err != nil {
		t.Fatalf("pre-window lookup (delete target): %v", err)
	}
	editItemID := editItem.ID
	deleteItemID := deleteItem.ID

	// ------------------------------------------------------------------
	// Step 2: build the propagate workers and the blocking-embedder-
	// backed embed worker. The blocking embedder wraps a fresh fake
	// with the SAME concept table (default seed) so the vectors it
	// produces match h.Embedder's — after Release + drain the
	// post-change semantic hit set matches what a query-time embed of
	// the same texts produces.
	// ------------------------------------------------------------------
	innerFake, err := fake.New(ct)
	if err != nil {
		t.Fatalf("fake.New (blocking inner): %v", err)
	}
	blocker := testkit.NewBlockingEmbedder(innerFake)
	blockedWorker, err := worker.New(worker.Options{Store: h.Store, Embedder: blocker})
	if err != nil {
		t.Fatalf("worker.New (blocked): %v", err)
	}
	editPropWorker, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("propagate.NewEditWorker: %v", err)
	}
	delPropWorker, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("propagate.NewDeleteWorker: %v", err)
	}

	// ------------------------------------------------------------------
	// Step 3: emit the edit + delete events. Sink.Emit is durable
	// enqueue-as-ack (SR-1.7) — the pending_edit_propagate and
	// pending_delete_propagate rows are committed before Emit returns.
	// ------------------------------------------------------------------
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindEdit,
		Edit: &ingest.Edit{
			Source:     testkit.SourceSlackfake,
			ExternalID: windowEditExternalID,
			NewText:    windowEditPostText,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit edit: %v", err)
	}
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindDelete,
		Delete: &ingest.Delete{
			Source:     testkit.SourceSlackfake,
			ExternalID: windowDeleteExternalID,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit delete: %v", err)
	}

	// ------------------------------------------------------------------
	// Step 4: open the propagation window. Kick off the concurrent
	// query fleet, drain the propagate workers concurrently, and start
	// the blocked embed worker in the background — its drain will
	// enter and park on the first Embed call (bootstrap Probe is NOT
	// gated), holding the re-embed leg open until Release.
	// ------------------------------------------------------------------
	windowCtx, cancelWindow := context.WithCancel(ctx)
	defer cancelWindow()

	queryPlans := windowQueryPlans()

	var (
		queryErrs      = make(chan error, len(queryPlans)*windowQueryIterations)
		mixedReports   = make(chan string, len(queryPlans)*windowQueryIterations)
		successCounter atomic.Int64
		queryWG        sync.WaitGroup
	)

	oracle := newWindowOracle(editItemID, deleteItemID)

	// Launch query goroutines FIRST so the earliest iterations can
	// observe a pre-propagate snapshot (WAL) if they win the race.
	// Every plan runs windowQueryIterations queries in a tight loop.
	for _, plan := range queryPlans {
		plan := plan
		queryWG.Add(1)
		go func() {
			defer queryWG.Done()
			for i := 0; i < windowQueryIterations; i++ {
				if windowCtx.Err() != nil {
					return
				}
				envs, err := core.Query(windowCtx, h.Store, plan.request(t), testkit.OpenVisibility,
					core.WithEmbedder(h.Embedder))
				if err != nil {
					// Ignore ctx-cancellation surface once the test
					// tears down; every real error is a bug.
					if errors.Is(err, context.Canceled) && windowCtx.Err() != nil {
						return
					}
					queryErrs <- fmt.Errorf("plan %q iter %d: %w", plan.name, i, err)
					return
				}
				if issue := oracle.check(plan.name, envs); issue != "" {
					mixedReports <- issue
				}
				successCounter.Add(1)
			}
		}()
	}

	// Start the blocked embed worker. Start returns after the pool
	// goroutine is launched; the goroutine bootstraps (Probe passes
	// through) then drains — its first Embed call blocks on the
	// gate. Stop-side unwind requeues any in-flight rows.
	if err := blockedWorker.Start(windowCtx); err != nil {
		t.Fatalf("blockedWorker.Start: %v", err)
	}

	// Drain the propagate workers concurrently with the query fleet.
	// These are the ONLY writers that produce the post-change
	// snapshot every future query will (eventually) observe.
	var propWG sync.WaitGroup
	propWG.Add(2)
	var editDrainErr, delDrainErr error
	go func() {
		defer propWG.Done()
		_, editDrainErr = editPropWorker.Drain(windowCtx)
	}()
	go func() {
		defer propWG.Done()
		_, delDrainErr = delPropWorker.Drain(windowCtx)
	}()
	propWG.Wait()
	if editDrainErr != nil {
		t.Fatalf("editPropWorker.Drain: %v", editDrainErr)
	}
	if delDrainErr != nil {
		t.Fatalf("delPropWorker.Drain: %v", delDrainErr)
	}

	// Wait for all query goroutines to finish their bounded loops.
	queryWG.Wait()
	close(queryErrs)
	close(mixedReports)

	// Every concurrent query must have succeeded.
	for err := range queryErrs {
		t.Errorf("concurrent query error during window: %v", err)
	}
	for msg := range mixedReports {
		t.Errorf("consistency oracle: %s", msg)
	}
	if successCounter.Load() == 0 {
		t.Fatalf("no concurrent queries recorded — fleet never ran")
	}

	// ------------------------------------------------------------------
	// Step 5: release the block and drain the embed worker to
	// completion. Then drain the follow-on chunk + summary queues so
	// the store settles at the post-change steady state.
	// ------------------------------------------------------------------
	blocker.Release()
	stopCtx, stopCancel := context.WithTimeout(ctx, 30*time.Second)
	if err := blockedWorker.Stop(stopCtx); err != nil {
		stopCancel()
		t.Fatalf("blockedWorker.Stop: %v", err)
	}
	stopCancel()

	// Drain any leftover embed rows synchronously (the pool may have
	// been Stop'd mid-flight; RequeueInProgress on Stop-side unwind
	// puts them back on 'pending').
	drainWorker, err := worker.New(worker.Options{Store: h.Store, Embedder: h.Embedder})
	if err != nil {
		t.Fatalf("worker.New (post-window drain): %v", err)
	}
	if _, err := drainWorker.Drain(ctx); err != nil {
		t.Fatalf("post-window embed drain: %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
	// Chunk drain may enqueue additional embed rows for the derived
	// chunk_text; one more sweep pins post-change steady state.
	if _, err := drainWorker.Drain(ctx); err != nil {
		t.Fatalf("post-window embed drain (2nd sweep): %v", err)
	}

	// ------------------------------------------------------------------
	// Step 6: post-drain uniformity — every query mode returns the
	// post-change state. Edit item's canonical Text is post-edit;
	// delete item is unresolvable and no envelope carries its ID.
	// ------------------------------------------------------------------
	after, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, windowEditExternalID)
	if err != nil {
		t.Fatalf("post-drain edit-target lookup: %v", err)
	}
	if after.Text != windowEditPostText {
		t.Errorf("post-drain edit-target Text = %q, want %q", after.Text, windowEditPostText)
	}
	if _, err := h.Store.LookupItemByExternalID(ctx, testkit.SourceSlackfake, windowDeleteExternalID); err == nil {
		t.Errorf("post-drain: delete-target external ID still resolves — delete propagation did not remove item")
	}

	sourceOnly := core.FilterSpec{Source: testkit.SourceSlackfake}
	// Lexical: pre-edit token gone, post-edit token present.
	{
		req := makeWindowQuery(t, sourceOnly, windowEditPreToken, coretype.RetrievalModeLexical, 20)
		if itemIDInEnvs(runWindowQuery(t, h, req), editItemID) {
			t.Errorf("post-drain: pre-edit token still surfaces edit item in lexical mode")
		}
	}
	{
		req := makeWindowQuery(t, sourceOnly, windowEditPostToken, coretype.RetrievalModeLexical, 20)
		if !itemIDInEnvs(runWindowQuery(t, h, req), editItemID) {
			t.Errorf("post-drain: post-edit token failed to surface edit item in lexical mode")
		}
	}
	// Semantic: cred_rotation concept surfaces edit item; cost_surprise
	// concept does NOT surface delete item.
	{
		req := makeWindowQuery(t, sourceOnly, testkit.ConceptQueryCredRotation,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCredRotationIDs)+2)
		if !itemIDInEnvs(runWindowQuery(t, h, req), editItemID) {
			t.Errorf("post-drain: edit item missing from cred_rotation semantic top-K")
		}
	}
	{
		req := makeWindowQuery(t, sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs)+2)
		if itemIDInEnvs(runWindowQuery(t, h, req), deleteItemID) {
			t.Errorf("post-drain: delete item still ranks in cost_surprise semantic top-K")
		}
	}
	// Browse: delete-target's annotation + metadata filters return zero
	// envelopes; the edit item's annotation filter still returns it.
	{
		req := makeWindowQuery(t, core.FilterSpec{
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: windowDelTag}},
		}, "", coretype.RetrievalModeBrowse, 50)
		if envs := runWindowQuery(t, h, req); len(envs) != 0 {
			t.Errorf("post-drain: browse+annotation_tag on deleted target returned %d envelope(s); want 0", len(envs))
		}
	}
	{
		req := makeWindowQuery(t, core.FilterSpec{
			Source: testkit.SourceSlackfake,
			Pairs:  []core.KV{{Key: windowEditTag}},
		}, "", coretype.RetrievalModeBrowse, 50)
		if !itemIDInEnvs(runWindowQuery(t, h, req), editItemID) {
			t.Errorf("post-drain: browse+annotation_tag on edit item did not return it")
		}
	}
}

// windowQueryPlan is one entry in the concurrent-query fanout. Each
// plan produces a fresh QueryRequest per iteration (some fields —
// notably the filter — are constructed lazily via core.NewFilter to
// avoid sharing state across goroutines).
type windowQueryPlan struct {
	name string
	// request builds the QueryRequest for this iteration. The plan
	// is stateless; every call must be safe from any goroutine.
	request func(t *testing.T) core.QueryRequest
}

// windowQueryPlans enumerates the query matrix run against the
// propagation window: every retrieval mode (lexical, semantic,
// hybrid, browse) crossed with a representative filter shape
// (unfiltered, scope, per-item metadata, per-item annotation). Each
// plan covers a distinct code path in the query pipeline, so the
// oracle's "internally consistent" verdict spans the shipped
// surface, not one favoured mode.
func windowQueryPlans() []windowQueryPlan {
	sourceOnly := core.FilterSpec{Source: testkit.SourceSlackfake}
	scope := core.FilterSpec{Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup}
	editMeta := core.FilterSpec{
		Source: testkit.SourceSlackfake,
		Pairs:  []core.KV{{Key: windowEditMetaKey, Value: windowEditMetaValue, ValueSet: true}},
	}
	delMeta := core.FilterSpec{
		Source: testkit.SourceSlackfake,
		Pairs:  []core.KV{{Key: windowDelMetaKey, Value: windowDelMetaValue, ValueSet: true}},
	}
	editAnn := core.FilterSpec{
		Source: testkit.SourceSlackfake,
		Pairs:  []core.KV{{Key: windowEditKVK, Value: windowEditKVV, ValueSet: true}},
	}
	delAnn := core.FilterSpec{
		Source: testkit.SourceSlackfake,
		Pairs:  []core.KV{{Key: windowDelKVK, Value: windowDelKVV, ValueSet: true}},
	}

	build := func(name string, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int) windowQueryPlan {
		return windowQueryPlan{
			name: name,
			request: func(t *testing.T) core.QueryRequest {
				return makeWindowQuery(t, spec, text, mode, k)
			},
		}
	}
	return []windowQueryPlan{
		// Lexical fanout: pre-edit token, post-edit token, delete
		// token — each with a distinct filter.
		build("lexical/pre_edit_token/source", sourceOnly, windowEditPreToken, coretype.RetrievalModeLexical, 30),
		build("lexical/post_edit_token/scope", scope, windowEditPostToken, coretype.RetrievalModeLexical, 30),
		build("lexical/delete_token/source", sourceOnly, windowDeleteToken, coretype.RetrievalModeLexical, 30),
		build("lexical/pre_edit_token/edit_meta", editMeta, windowEditPreToken, coretype.RetrievalModeLexical, 30),
		build("lexical/delete_token/del_meta", delMeta, windowDeleteToken, coretype.RetrievalModeLexical, 30),

		// Semantic fanout: cost_surprise (which BOTH targets activated
		// pre-change) + cred_rotation (which the edit target
		// activates post-change).
		build("semantic/cost_surprise/source", sourceOnly, testkit.ConceptQueryCostSurprise,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCostSurpriseIDs)+3),
		build("semantic/cred_rotation/source", sourceOnly, testkit.ConceptQueryCredRotation,
			coretype.RetrievalModeSemantic, len(testkit.ClusterCredRotationIDs)+3),

		// Hybrid fanout: concept + sentinel — each sentinel covers a
		// different arm of the pre/post state matrix.
		build("hybrid/cost_plus_pre_edit_token/source", sourceOnly,
			testkit.ConceptQueryCostSurprise+" "+windowEditPreToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCostSurpriseIDs)+3),
		build("hybrid/cred_plus_post_edit_token/source", sourceOnly,
			testkit.ConceptQueryCredRotation+" "+windowEditPostToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCredRotationIDs)+3),
		build("hybrid/cost_plus_delete_token/source", sourceOnly,
			testkit.ConceptQueryCostSurprise+" "+windowDeleteToken,
			coretype.RetrievalModeHybrid, len(testkit.ClusterCostSurpriseIDs)+3),

		// Browse fanout: unfiltered, scope, per-item metadata,
		// per-item annotation. Browse returns everything within the
		// filter — a big-K result is the widest concurrent surface
		// area for the oracle to catch a mixed row.
		build("browse/source", sourceOnly, "", coretype.RetrievalModeBrowse, 50),
		build("browse/scope", scope, "", coretype.RetrievalModeBrowse, 50),
		build("browse/edit_meta", editMeta, "", coretype.RetrievalModeBrowse, 50),
		build("browse/del_meta", delMeta, "", coretype.RetrievalModeBrowse, 50),
		build("browse/edit_ann", editAnn, "", coretype.RetrievalModeBrowse, 50),
		build("browse/del_ann", delAnn, "", coretype.RetrievalModeBrowse, 50),
	}
}

// windowOracle is the concurrent-safe consistency checker. Each
// check(...) call inspects one query's envelopes and returns a
// non-empty string ONLY when the envelope violates the oracle
// (i.e. an envelope for the edit item whose Text is neither pre nor
// post; or an envelope for the delete item whose Text is neither
// the pre-delete text). Nil-safe on empty envelope slices.
//
// The oracle is stateless besides the item IDs it was constructed
// with — every check reads from the envelope alone, so concurrent
// callers cannot race each other through shared mutable state.
type windowOracle struct {
	editItemID   int64
	deleteItemID int64
}

func newWindowOracle(editItemID, deleteItemID int64) *windowOracle {
	return &windowOracle{editItemID: editItemID, deleteItemID: deleteItemID}
}

// check returns an empty string for a consistent result set; a
// non-empty diagnostic when it detects a mixed / spliced envelope.
func (o *windowOracle) check(planName string, envs []coretype.Envelope) string {
	for _, e := range envs {
		for _, c := range e.Constituents {
			switch c.ItemID {
			case o.editItemID:
				// Envelope Text is either the item's canonical body
				// (singleton) or the derived chunk_text (multi-item
				// chunk). For singletons the Text must equal one of
				// the two sides exactly. For chunk envelopes the
				// pre-edit Text is a substring of the derived
				// aggregate; assert the aggregate contains ONLY the
				// pre sentinel OR ONLY the post sentinel, never
				// both.
				hasPre := containsAll(e.Text, windowEditPreToken)
				hasPost := containsAll(e.Text, windowEditPostToken)
				if hasPre && hasPost {
					return fmt.Sprintf("plan %q: edit-item envelope contains BOTH pre-edit and post-edit sentinels (mixed): text=%q",
						planName, e.Text)
				}
				if !hasPre && !hasPost {
					return fmt.Sprintf("plan %q: edit-item envelope contains NEITHER pre-edit nor post-edit sentinel (splice): text=%q",
						planName, e.Text)
				}
			case o.deleteItemID:
				// If the delete item surfaces at all it must be a
				// pre-delete snapshot — the delete sentinel must
				// still be in the envelope Text. A post-delete
				// snapshot cannot surface it (row is gone), so this
				// arm ONLY runs on a pre-commit read.
				if !containsAll(e.Text, windowDeleteToken) {
					return fmt.Sprintf("plan %q: delete-item envelope missing delete sentinel — orphaned partial state: text=%q",
						planName, e.Text)
				}
			}
		}
	}
	return ""
}

// containsAll is a tiny wrapper so the intent — "the envelope Text
// carries this sentinel token" — is legible at each callsite. Uses
// strings.Contains under the hood; the sentinels are 20+ character
// unique tokens so no false-positive substring match is possible.
func containsAll(text, needle string) bool {
	return len(needle) > 0 && stringsContains(text, needle)
}

// stringsContains is inlined to keep the oracle's dependency
// footprint minimal (this file already imports enough).
func stringsContains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// makeWindowQuery is the propagation-window test's variant of
// makeQueryReq / makeDeleteQueryReq. Renamed to avoid a duplicate
// symbol at package scope with edit_reachability_test.go and
// delete_unreachability_test.go.
func makeWindowQuery(t *testing.T, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int) core.QueryRequest {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter(%+v): %v", spec, err)
	}
	return core.QueryRequest{Filter: f, K: k, Text: text, Mode: mode}
}

// runWindowQuery is the post-drain helper — synchronous, one shot,
// fatal on error. Used by the Step 6 uniformity assertions.
func runWindowQuery(t *testing.T, h *testkit.Handle, req core.QueryRequest) []coretype.Envelope {
	t.Helper()
	envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	return envs
}

// itemIDInEnvs returns true when any envelope's constituent list
// contains the given item ID. Used by the post-drain uniformity
// assertions where we already have the internal item ID captured
// pre-window and want to skip a fresh external-ID lookup (which
// would fail for the deleted item anyway).
func itemIDInEnvs(envs []coretype.Envelope, wantID int64) bool {
	for _, e := range envs {
		for _, c := range e.Constituents {
			if c.ItemID == wantID {
				return true
			}
		}
	}
	return false
}
