package testkit

// Topic-summary fixture wiring for E8 Task 3 acceptance tests.
//
// The acceptance tier needs a DETERMINISTIC, byte-pinnable summary
// value so an on-disk fixture entry can carry the expected string and
// the runner can compare it exactly. The default llmfake summary is
// deterministic but derived from the entire prompt bytes (preamble +
// chunk text + trailer, tokenised and sorted) — pinning it in a
// fixture would couple the fixture to the prompt template, so any
// change to renderSummaryPrompt in internal/worker/summary.go would
// break every summary-carrying entry.
//
// This file exposes a canned WithSummaryFunc that returns a fixed
// string regardless of prompt. The same constant is embedded in the
// fixture on-disk (testkit/testdata/queries/topic_recall/*.jsonl) so
// the two stay in lockstep with a single edit point: the value of
// TopicSummaryStandupChunk below.
//
// # Determinism
//
// The canned function is prompt-independent by design — every drain
// of the summary queue for any chunk in the loaded corpus yields
// TopicSummaryStandupChunk. Fixture entries that pin this value must
// therefore restrict themselves to a scope where the chunk envelope
// the entry expects is the only multi-item chunk the corpus produces
// (recall-standup, whose sole tier-1 chunk is C1..C4 by fixture
// construction — see testkit/testdata/corpus/recall-standup.jsonl).

import (
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
)

// TopicSummaryStandupChunk is the canned one-line topic summary the
// StandupSummaryFakeOptions helper pins on every summary produced by
// the fake LLM client. Duplicated into the E8 topic-recall fixture
// on-disk (testdata/queries/topic_recall/) so the runner's
// expected_chunks[].topic_summary field can be compared byte-exactly.
//
// The exact value is arbitrary but chosen to look like a plausible
// tier-2 summary (leading "topic:" marker followed by a short
// topical phrase) so a log-diver reading the envelope sees a shape
// congruent with a real llama-server output.
const TopicSummaryStandupChunk = "topic: recall standup cadence"

// TopicRecallEntryName is the fixture entry name for the E8 Task 3
// topic-recall acceptance query. Kept as a constant so the acceptance
// test can look the entry up by symbol rather than by string literal
// (SR-10.1 no-literals-in-tests posture).
const TopicRecallEntryName = "topic-recall-standup-summary"

// TopicRecallCategory is the testdata/queries subdirectory that holds
// the topic-recall entry. The entry is co-located with the E7 chunking
// fixtures (chunk_shape, dedup_cross_page) since it exercises the same
// chunk-envelope surface — E8 layers TopicSummary onto the same chunk
// row the E7 fixtures already pin.
const TopicRecallCategory = "chunking"

// StandupSummaryFakeOptions returns the llmfake.Option slice that
// pins every summary the fake generates to TopicSummaryStandupChunk.
// Pass this into testkit.ChunkerOptions.FakeOptions when Loading a
// harness that will DrainSummaryQueue and needs a byte-pinnable
// summary value for on-disk fixture comparison.
func StandupSummaryFakeOptions() []llmfake.Option {
	return []llmfake.Option{
		llmfake.WithSummaryFunc(func(string) string {
			return TopicSummaryStandupChunk
		}),
	}
}
