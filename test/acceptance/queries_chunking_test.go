package acceptance

// SR-5.5 / SR-5.4 chunk-envelope acceptance coverage (E7). Runs every
// shipped entry under testkit/testdata/queries/chunking/ through the
// shared testkit runner and asserts all pass. Per-entry t.Run so a
// single failure names the exact entry and its file:line origin.
//
// Two extensions over the pagination gate:
//
//   - The chunker worker drains before queries fire. Load populates
//     the store with items + pending_chunk rows; without a drain the
//     chunks table is empty and every query behaves as if no item
//     belonged to any chunk, silently defeating the entire Epic
//     surface. testkit.DrainChunkQueue is the drain step.
//
//   - The runner honors expected_chunks entries (see testkit/queries.go)
//     — a chunk-shape or dedup-across-pages entry pins constituent
//     order, matched-constituent order, TimestampRange presence, and
//     within/across-page no-co-occurrence via a single loader-validated
//     block.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// loadChunkingHandle mirrors loadSemanticHandle's shape but adds the
// chunker drain step. Extracted so behavioral tests can reuse exactly
// the same harness — a copy/paste would drift.
//
// E8 Task 3 extension: the handle now also arms a fake LLM client via
// Options.Chunker and drains PendingSummary rows so every chunk row
// carries its TopicSummary. The fake is pinned to
// testkit.TopicSummaryStandupChunk via StandupSummaryFakeOptions so
// the chunking suite's on-disk topic-recall fixture entry (see
// testdata/queries/chunking/topic_recall.jsonl) can pin the exact
// summary value without coupling to the summary-prompt template.
func loadChunkingHandle(t *testing.T) *testkit.Handle {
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

// TestAcceptance_AllChunkingQueriesPass drives every entry under
// testkit/testdata/queries/chunking/ through the shared runner.
func TestAcceptance_AllChunkingQueriesPass(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "chunking")
	if len(entries) == 0 {
		t.Fatalf("no chunking entries loaded — either the fixture directory regressed or category-name drift")
	}

	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			res := testkit.RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}
