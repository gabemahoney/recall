package testkit

// Chunk-worker drain step for the acceptance harness (E7).
//
// The seed corpus enqueues one pending_chunk row per ingested new_item.
// The chunker worker rewrites those rows into `chunks` table entries
// that internal/core's chunkify fold then reads via
// store.ReadChunkifySnapshot. Until the drain runs, the chunks table is
// empty and every query behaves as if no item belonged to any chunk —
// silently defeating the chunk-envelope contract this Epic exists to
// prove.
//
// Load's existing Drain option targets pending_embed only. This helper
// runs a second drain pass over pending_chunk on a Handle that Load
// already prepared with an embedder (the chunker requires one to embed
// each derived chunk_text). It is the single call every chunk-aware
// acceptance test makes right after testkit.Load returns.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/worker"
)

// DrainChunkQueue drives the ChunkWorker to Drain-completion on the
// supplied Handle. The Handle MUST have been loaded with a non-nil
// Embedder (Options.Embedder set); the chunker embeds each derived
// chunk_text before writing the chunks row, so a nil embedder is a
// caller bug that Fatalf's rather than silently no-op.
//
// The chunker is constructed here (not on the Handle) so this helper
// stays a pure test-harness extension — no production plumbing lands
// on Handle for a workflow only tests need.
func DrainChunkQueue(tb testing.TB, h *Handle) {
	tb.Helper()
	if h == nil || h.Store == nil {
		tb.Fatalf("testkit.DrainChunkQueue: nil handle or store")
	}
	if h.Embedder == nil {
		tb.Fatalf("testkit.DrainChunkQueue: Handle has no Embedder — " +
			"Load with Options.Embedder set (the chunker embeds each derived chunk_text)")
	}
	// A Handle loaded with Options.Chunker exposes a Resolver here;
	// callers who leave Chunker unset get the exact pre-E8 behaviour
	// (nil Resolver → unresolved boundaries drop-split), preserving
	// every existing chunker test's expectations.
	cw, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    h.Store,
		Embedder: h.Embedder,
		Resolver: h.Resolver,
	})
	if err != nil {
		tb.Fatalf("testkit.DrainChunkQueue: NewChunkWorker: %v", err)
	}
	if _, err := cw.Drain(context.Background()); err != nil {
		tb.Fatalf("testkit.DrainChunkQueue: Drain: %v", err)
	}
}

// DrainSummaryQueue drives the SummaryWorker to Drain-completion on
// the supplied Handle. Mirrors DrainChunkQueue: constructed here (not
// on Handle) so this stays a pure test-harness extension; synchronous,
// no pool Start (matches DrainChunkQueue's shape).
//
// The Handle MUST have been loaded with Options.Chunker set — that is
// what wires h.LLMClient (the *llmfake.Client) which backs the
// generator. A nil LLMClient is a caller bug that Fatalf's rather than
// silently no-op, matching DrainChunkQueue's stance on a missing
// embedder.
//
// Ordering: callers should invoke DrainChunkQueue FIRST so chunk rows
// exist to be summarised; a summary drain against an unchunked corpus
// finds an empty PendingSummary queue and returns immediately.
func DrainSummaryQueue(tb testing.TB, h *Handle) {
	tb.Helper()
	if h == nil || h.Store == nil {
		tb.Fatalf("testkit.DrainSummaryQueue: nil handle or store")
	}
	if h.LLMClient == nil {
		tb.Fatalf("testkit.DrainSummaryQueue: Handle has no LLMClient — " +
			"Load with Options.Chunker set (the summariser needs an llm.Client)")
	}
	gen, err := worker.NewLLMSummaryGenerator(h.Store, h.LLMClient)
	if err != nil {
		tb.Fatalf("testkit.DrainSummaryQueue: NewLLMSummaryGenerator: %v", err)
	}
	sw, err := worker.NewSummaryWorker(worker.SummaryOptions{
		Store:     h.Store,
		Generator: gen,
	})
	if err != nil {
		tb.Fatalf("testkit.DrainSummaryQueue: NewSummaryWorker: %v", err)
	}
	if _, err := sw.Drain(context.Background()); err != nil {
		tb.Fatalf("testkit.DrainSummaryQueue: Drain: %v", err)
	}
}
