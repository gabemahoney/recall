package acceptance

// E8 Task 3 topic-recall acceptance tier (t3.o7w.fq.t8.qd).
//
// The Epic acceptance criterion (SR-3.3 + envelope surface): a
// topic-recall query returns a multi-item chunk envelope whose
// TopicSummary identifies the topic in one line, and that identification
// happens WITHOUT reading constituent text and WITHOUT a second query.
// Singletons in the same result set carry no summary. The query path
// touches ZERO LLM machinery — the summary was materialised at ingest
// time (WriteChunk → PendingSummary → SummaryWorker →
// UpdateChunkTopicSummary) and lives on the chunk row; core.QueryPage
// merely reads it.
//
// # Fixture-driven, not test-body-driven
//
// The behavioral pin lives in the on-disk fixture at
// testdata/queries/chunking/topic_recall.jsonl. That entry authors:
//
//   - the query (mode=lexical, text=testkit.TokenChunkable,
//     scope=testkit.ChannelRecallStandup);
//   - the expected chunk envelope's Constituents / MatchedConstituents;
//   - the expected TopicSummary string (testkit.TopicSummaryStandupChunk).
//
// The runner's expected_chunks[i].topic_summary field (added to
// ChunkExpectation / rawChunkExpect for this Epic) evaluates the last
// item: envelope.TopicSummary MUST equal the fixture's value byte-for-
// byte. The test file itself contains NO corpus literals and NO query
// strings — the SR-10.1 posture is enforced by delegating every
// assertion the fixture can carry to the runner (testkit.RunEntry).
//
// # Determinism
//
// testkit.StandupSummaryFakeOptions pins the fake LLM's summary output
// to testkit.TopicSummaryStandupChunk irrespective of prompt bytes.
// Every summary the worker persists during DrainSummaryQueue is that
// string; the fixture's expected value is that same constant; the
// runner's byte-compare therefore succeeds iff the WriteChunk →
// PendingSummary → SummaryWorker → UpdateChunkTopicSummary → chunk
// row read → envelope population chain preserved the string end-to-
// end. A single link breaking surfaces here.
//
// # No-LLM-at-query-time proof
//
// After DrainSummaryQueue the summary lives ON THE CHUNK ROW; the
// query path (the chunkify fold → store.ReadChunkifySnapshot → the
// coretype.Chunk projection → envelope.TopicSummary) never touches
// llm.Client. The second scenario proves this two ways:
//
//   1. Opens a FRESH store handle against the loaded harness's state
//      dir (no Chunker wired, so no llm.Client exists in the second
//      handle's world at all). Runs the same query. Envelope's
//      TopicSummary is still the canned value.
//
//   2. Sweeps h.LLMClient.Recorded() before/after the primary handle's
//      query. Zero delta — the chunkify path never dispatched a
//      completion for any envelope in the returned page.
//
// Together these pin the "query is offline w.r.t. the summariser"
// contract: neither a fresh store handle without an LLM nor the
// original handle whose LLM would be observable saw a Complete call
// on the query hot path.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loadTopicRecallHandle prepares a corpus-loaded, chunk-drained,
// SUMMARY-drained handle wired with the canned fake LLM. This is a
// superset of loadChunkingHandle's E8 shape — kept as its own helper
// so the topic-recall assertion can be read start-to-finish without
// chasing the shared chunking-suite loader up-file.
func loadTopicRecallHandle(t *testing.T) *testkit.Handle {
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
		Chunker: &testkit.ChunkerOptions{
			Kind:        testkit.LLMFake,
			FakeOptions: testkit.StandupSummaryFakeOptions(),
		},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
	return h
}

// findTopicRecallEntry locates the fixture-authored topic-recall entry
// by name. Fatalf'ing rather than returning a zero value means an
// accidental fixture-rename lands on the acceptance suite with a
// clear diagnosis rather than an "entry ran with all-empty
// expectations" false pass.
func findTopicRecallEntry(t *testing.T, h *testkit.Handle) testkit.QueryEntry {
	t.Helper()
	entries := testkit.LoadQueriesInCategory(t, h, testkit.TopicRecallCategory)
	for _, e := range entries {
		if e.Name == testkit.TopicRecallEntryName {
			return e
		}
	}
	t.Fatalf("topic-recall fixture entry %q not found under testdata/queries/%s/",
		testkit.TopicRecallEntryName, testkit.TopicRecallCategory)
	return testkit.QueryEntry{}
}

// TestAcceptance_TopicRecall_ChunkEnvelopeCarriesSummary runs the
// fixture-authored topic-recall query through the shared runner and,
// on top of the runner's expected_chunks pin (Constituents +
// MatchedConstituents + TopicSummary), sweeps every returned envelope
// to prove no singleton carries a topic summary. The singleton sweep
// is expressed in-test rather than in the fixture because the fixture
// pins the chunk envelope's positive case; the negative "singletons
// never carry summaries" contract is a universal invariant across
// EVERY result envelope, not a per-entry assertion, and belongs at the
// same layer as SR-1.3's browse-singleton contract in
// TestAcceptance_Browse_SingletonsOverChunkedCorpus.
func TestAcceptance_TopicRecall_ChunkEnvelopeCarriesSummary(t *testing.T) {
	t.Parallel()
	h := loadTopicRecallHandle(t)
	entry := findTopicRecallEntry(t, h)

	res := testkit.RunEntry(context.Background(), h, entry)
	if !res.Passed {
		t.Fatalf("%s", res.FailureMessage)
	}

	// Singleton sweep: SR-3.3 refusal is a wire-level contract — no
	// singleton envelope, on any page, may carry a TopicSummary. The
	// generator errors ErrSingletonSummary for <2-constituent chunks
	// and the worker completes the row without writing the field, so
	// a violation here means either a store regression populated the
	// column despite the refusal, or the envelope-population path in
	// core/chunkify.go started leaking the chunk summary onto a
	// singleton envelope.
	var chunkCount int
	for i, env := range res.Envelopes {
		if testkit.IsChunkEnvelope(env) {
			chunkCount++
			continue
		}
		if env.TopicSummary != "" {
			t.Errorf("envelope[%d] singleton TopicSummary = %q; want empty (SR-3.3 refusal on <2 constituents)",
				i, env.TopicSummary)
		}
	}
	if chunkCount == 0 {
		t.Fatalf("no chunk envelope in returned page — fixture invariant broke (expected exactly one)")
	}
}

// TestAcceptance_TopicRecall_NoLLMAtQueryTime proves the query path
// never invokes the LLM after the summary has been persisted. Two
// mutually-reinforcing pins:
//
//   - A FRESH store opened directly against the harness's state dir,
//     with NO Chunker wired (no llmfake.Client exists in this second
//     handle's world), still surfaces the persisted TopicSummary on
//     the chunk envelope. If any query-path branch tried to backfill
//     the summary via an LLM call, this handle would either error
//     (nil client) or leave TopicSummary empty.
//
//   - The primary handle's h.LLMClient.Recorded() sweep before/after
//     the query shows zero new entries. This closes the loophole where
//     "fresh handle without LLM" could still pass by silently swallowing
//     the missing client.
//
// The two together pin the invariant: the summariser and the query
// engine are decoupled across the pending-work seam; nothing on the
// hot path re-derives a summary.
func TestAcceptance_TopicRecall_NoLLMAtQueryTime(t *testing.T) {
	t.Parallel()
	h := loadTopicRecallHandle(t)
	entry := findTopicRecallEntry(t, h)
	ctx := context.Background()

	// Baseline Recorded() on the primary handle's LLM before the
	// query — captures every Complete call the DrainChunk +
	// DrainSummary passes issued during Load. The delta must stay
	// zero across the query.
	baseline := len(h.LLMClient.Recorded())

	// --- Pin 1: fresh store, zero LLM wired ---
	//
	// store.Open on the same state dir gives a second handle that
	// shares no runtime state with h (no worker pool, no LLM client).
	// A query through this store proves TopicSummary reads out of the
	// persisted chunk row, not out of a runtime cache or a lazy LLM
	// call.
	freshStore, err := store.Open(h.StateDir)
	if err != nil {
		t.Fatalf("store.Open(%q): %v", h.StateDir, err)
	}
	t.Cleanup(func() { _ = freshStore.Close() })

	filter, err := core.NewFilter(entry.FilterSpec)
	if err != nil {
		t.Fatalf("core.NewFilter for pre-validated spec: %v", err)
	}
	req := core.PageRequest{
		Filter:    filter,
		K:         entry.K,
		KHasValue: entry.K > 0,
		Text:      entry.Text,
		Mode:      entry.Mode,
	}
	freshPage, err := core.QueryPage(ctx, freshStore, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.QueryPage(fresh store, no LLM): %v", err)
	}

	var freshChunk coretype.Envelope
	freshChunkFound := false
	for _, env := range freshPage.Results {
		if testkit.IsChunkEnvelope(env) {
			freshChunk = env
			freshChunkFound = true
			break
		}
	}
	if !freshChunkFound {
		t.Fatalf("fresh-store query returned no chunk envelope (%d envelope(s))", len(freshPage.Results))
	}
	if freshChunk.TopicSummary != testkit.TopicSummaryStandupChunk {
		t.Errorf("fresh-store chunk TopicSummary = %q; want %q (summary must survive round-trip through the chunk row without any LLM in play)",
			freshChunk.TopicSummary, testkit.TopicSummaryStandupChunk)
	}
	// Singleton sweep on the fresh-store page too — the invariant
	// holds regardless of which handle drove the query.
	for i, env := range freshPage.Results {
		if testkit.IsChunkEnvelope(env) {
			continue
		}
		if env.TopicSummary != "" {
			t.Errorf("fresh-store envelope[%d] singleton TopicSummary = %q; want empty",
				i, env.TopicSummary)
		}
	}

	// --- Pin 2: primary handle's LLM saw no Complete call ---
	//
	// Now re-drive the same query through the original handle (whose
	// h.LLMClient we CAN observe) and confirm the Recorded() log did
	// not grow. If any query-path branch called Complete on our fake,
	// this delta would surface the call site immediately.
	primaryPage, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.QueryPage(primary handle): %v", err)
	}
	if got := len(h.LLMClient.Recorded()); got != baseline {
		t.Errorf("h.LLMClient.Recorded() grew from %d to %d across the query; want zero LLM calls on the query hot path",
			baseline, got)
	}
	// Belt-and-braces: primary handle's chunk envelope must ALSO
	// carry the canned summary (proves the two handles agree byte-
	// exactly on the persisted value).
	var primaryChunk coretype.Envelope
	primaryChunkFound := false
	for _, env := range primaryPage.Results {
		if testkit.IsChunkEnvelope(env) {
			primaryChunk = env
			primaryChunkFound = true
			break
		}
	}
	if !primaryChunkFound {
		t.Fatalf("primary-handle query returned no chunk envelope (%d envelope(s))", len(primaryPage.Results))
	}
	if primaryChunk.TopicSummary != testkit.TopicSummaryStandupChunk {
		t.Errorf("primary-handle chunk TopicSummary = %q; want %q",
			primaryChunk.TopicSummary, testkit.TopicSummaryStandupChunk)
	}
}
