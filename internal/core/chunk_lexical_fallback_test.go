package core_test

// Integration coverage for the appendChunkLexicalHits fallback branch
// (query_chunk.go ~206): when lexicalMatchedConstituents returns nil
// because no constituent's raw text contains any query token as a Go
// substring, the code falls back to allConstituents so the envelope is
// not silently dropped.
//
// # How the fallback fires
//
// The FTS5 query expression uses buildFTSMatchExprWith: each whitespace-
// delimited token from req.Text is double-quoted and ANDed together, e.g.
// "on-call" → `"on-call"`. The FTS5 unicode61 tokenizer splits "on-call"
// at the hyphen into two adjacent tokens ["on", "call"], so the phrase
// matches the chunk_text wherever "on" and "call" appear consecutively.
//
// The chunk_text is the newline-joined constituent texts:
//
//	"we are on\ncall rotation this week"
//
// After tokenization the adjacency is: "on" | "\n" (separator) | "call"
// — the two tokens are adjacent in the FTS index, so FTS matches. But:
//
//	strings.Contains("we are on", "on-call")   = false
//	strings.Contains("call rotation …", "on-call") = false
//
// lexicalMatchedConstituents receives queryTokens = ["on-call"] (one
// element — strings.Fields keeps the hyphen). Neither constituent's
// raw text contains "on-call" as a substring, so the function returns
// nil. The fallback in appendChunkLexicalHits then invokes
// allConstituents, marking every constituent as matched.
//
// This test asserts that the envelope is not dropped and carries all
// constituents, verifying the fallback path end-to-end.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// openFallbackStore opens a fresh bare store for the fallback integration
// test. Uses t.TempDir() so the file is cleaned up after the test.
func openFallbackStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestChunkLexicalFallback_BoundarySpanningPhrase is the integration pin
// for the allConstituents fallback in appendChunkLexicalHits. It reaches
// the branch by constructing a fixture where the FTS query matches the
// stitched chunk_text across a constituent boundary but no single
// constituent's raw text contains the query token as a Go substring.
func TestChunkLexicalFallback_BoundarySpanningPhrase(t *testing.T) {
	ctx := context.Background()
	s := openFallbackStore(t)

	// Synthetic model ID — no real embedder; we write a zero vector for
	// the chunk embedding (WriteChunk requires one but the test never
	// exercises KNN).
	const modelID = "fallback-test-model-v1"
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	// Constituent C1: ends with the first half of the boundary phrase.
	// Its raw text does NOT contain "on-call".
	c1, err := s.InsertItem(ctx, coretype.Item{
		Source:     "slackfake",
		ExternalID: "fallback-c1",
		Scope:      "fallback-scope",
		Timestamp:  time.Date(2027, 6, 1, 9, 0, 0, 0, time.UTC),
		Author:     "alice",
		SourceRef:  "https://example.test/fallback-c1",
		Text:       "we are on",
	})
	if err != nil {
		t.Fatalf("InsertItem C1: %v", err)
	}

	// Constituent C2: starts with the second half of the boundary phrase.
	// Its raw text does NOT contain "on-call".
	c2, err := s.InsertItem(ctx, coretype.Item{
		Source:     "slackfake",
		ExternalID: "fallback-c2",
		Scope:      "fallback-scope",
		Timestamp:  time.Date(2027, 6, 1, 9, 3, 0, 0, time.UTC),
		Author:     "alice",
		SourceRef:  "https://example.test/fallback-c2",
		Text:       "call rotation this week",
	})
	if err != nil {
		t.Fatalf("InsertItem C2: %v", err)
	}

	// Chunk text = newline-joined constituent texts. FTS5 tokenises "on"
	// and "call" as adjacent tokens across the newline separator, so the
	// phrase query "on-call" (which unicode61 splits into ["on","call"])
	// matches this chunk_text even though neither constituent contains
	// "on-call" as a Go substring.
	chunkText := "we are on\ncall rotation this week"

	// Zero vector is valid for WriteChunk; this test exercises the FTS
	// path, not KNN.
	vec := make([]float32, store.EmbeddingDim)

	_, err = s.WriteChunk(ctx, store.ChunkWrite{
		Source:             "slackfake",
		Scope:              "fallback-scope",
		ConstituentItemIDs: []int64{c1.ID, c2.ID},
		ChunkText:          chunkText,
		TSStart:            c1.Timestamp,
		TSEnd:              c2.Timestamp,
		ModelID:            modelID,
		Vector:             vec,
	})
	if err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	// Query with "on-call". strings.Fields("on-call") = ["on-call"] (one
	// element — the hyphen is not whitespace). lexicalMatchedConstituents
	// checks strings.Contains(lower(c.Text), "on-call"):
	//   "we are on"              → false
	//   "call rotation this week" → false
	// → returns nil → fallback fires → all constituents are marked matched.
	f, err := core.NewFilter(core.FilterSpec{
		Source: "slackfake",
		Scope:  "fallback-scope",
	})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	page, err := core.QueryPage(ctx, s, core.PageRequest{
		Filter:    f,
		Text:      "on-call",
		Mode:      coretype.RetrievalModeLexical,
		K:         10,
		KHasValue: true,
	})
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}

	// The chunk envelope must appear — if the fallback silently dropped
	// the envelope instead of marking all constituents, Results would be
	// empty.
	if len(page.Results) == 0 {
		t.Fatalf("QueryPage returned 0 results; want the boundary-spanning chunk envelope (fallback must not drop it)")
	}

	// Exactly one envelope and it must be a chunk (TimestampRange non-nil).
	env := page.Results[0]
	if env.TimestampRange == nil {
		t.Fatalf("result[0] is not a chunk envelope (TimestampRange nil); want the chunk")
	}

	// Fallback contract: MatchedConstituents must be all constituents,
	// not a subset. With two constituents both must appear.
	if len(env.MatchedConstituents) != 2 {
		t.Errorf("MatchedConstituents length = %d; want 2 (fallback to allConstituents must include both C1 and C2)",
			len(env.MatchedConstituents))
	}

	// Both constituent item IDs must appear in MatchedConstituents.
	matched := map[int64]struct{}{}
	for _, mc := range env.MatchedConstituents {
		matched[mc.ItemID] = struct{}{}
	}
	if _, ok := matched[c1.ID]; !ok {
		t.Errorf("C1 (id=%d, text=%q) absent from MatchedConstituents; fallback allConstituents must include it", c1.ID, c1.Text)
	}
	if _, ok := matched[c2.ID]; !ok {
		t.Errorf("C2 (id=%d, text=%q) absent from MatchedConstituents; fallback allConstituents must include it", c2.ID, c2.Text)
	}
}
