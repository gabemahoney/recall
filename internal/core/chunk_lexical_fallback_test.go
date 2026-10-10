package core_test

// Integration coverage for the appendChunkLexicalHits fallback branch
// (query_chunk.go): when lexicalMatchedConstituents returns nil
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
//
// # With a filter active (b.x4h, SR-5.2)
//
// The fallback is decided on token matches alone, BEFORE admission, so a
// filter can only narrow the fallback's all-constituents list to the
// passing constituents, or suppress the chunk when none pass. C1 is
// alice's and C2 is bob's and carries the "urgent" annotation, so
// filtered subcases can select either constituent, or neither.

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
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
		Author:     "bob",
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

	_, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
		Source:              "slackfake",
		Scope:               "fallback-scope",
		ConstituentItemIDs:  []int64{c1.ID, c2.ID},
		ConstituentTexts:    []string{c1.Text, c2.Text},
		ConstituentMetadata: []string{c1.MetadataJSON, c2.MetadataJSON},
		ChunkText:           chunkText,
		TSStart:             c1.Timestamp,
		TSEnd:               c2.Timestamp,
		ModelID:             modelID,
		Vector:              vec,
	})
	if err != nil || skipped {
		t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
	}
	if _, err := s.AttachAnnotations(ctx, c2.ID, nil, []store.AnnotationEntry{{Key: "urgent", Value: "high"}}); err != nil {
		t.Fatalf("AttachAnnotations C2: %v", err)
	}

	// Query with "on-call". strings.Fields("on-call") = ["on-call"] (one
	// element — the hyphen is not whitespace). lexicalMatchedConstituents
	// checks strings.Contains(lower(c.Text), "on-call"):
	//   "we are on"              → false
	//   "call rotation this week" → false
	// → returns nil → fallback fires → all constituents are marked matched,
	// then admission keeps the ones passing the filter. No item contains
	// the phrase, so the chunk leg is the only producer.
	urgent := core.KV{Key: "urgent"}
	cases := []struct {
		name   string
		author string
		pairs  []core.KV
		want   []int64 // nil = chunk suppressed
	}{
		{"no author or pair filter keeps every constituent", "", nil, []int64{c1.ID, c2.ID}},
		{"author on C1 narrows the fallback to C1", "alice", nil, []int64{c1.ID}},
		{"pair on C2 narrows the fallback to C2", "", []core.KV{urgent}, []int64{c2.ID}},
		{"author on neither constituent suppresses the chunk", "dave", nil, nil},
		{"author and pair on different constituents suppress the chunk", "alice", []core.KV{urgent}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, err := core.NewFilter(core.FilterSpec{
				Source: "slackfake",
				Scope:  "fallback-scope",
				Author: tc.author,
				Pairs:  tc.pairs,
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
			}, testkit.OpenVisibility)
			if err != nil {
				t.Fatalf("QueryPage: %v", err)
			}

			if tc.want == nil {
				if len(page.Results) != 0 {
					t.Fatalf("got %d results; want none (no constituent passes the filter, so the fallback chunk must be suppressed)", len(page.Results))
				}
				return
			}

			// The chunk envelope must appear — if the fallback silently
			// dropped the envelope instead of marking all constituents,
			// Results would be empty.
			if len(page.Results) != 1 {
				t.Fatalf("QueryPage returned %d results; want the boundary-spanning chunk envelope (fallback must not drop it)", len(page.Results))
			}
			env := page.Results[0]
			if env.TimestampRange == nil {
				t.Fatalf("result[0] is not a chunk envelope (TimestampRange nil); want the chunk")
			}

			// Fallback contract: MatchedConstituents is every constituent
			// passing the filter (all of them unfiltered), in order.
			got := make([]int64, 0, len(env.MatchedConstituents))
			for _, mc := range env.MatchedConstituents {
				got = append(got, mc.ItemID)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("MatchedConstituents = %v, want %v (C1=%d, C2=%d: the fallback's constituents that pass the filter)", got, tc.want, c1.ID, c2.ID)
			}
			if len(env.Constituents) != 2 {
				t.Errorf("Constituents has %d entries, want 2 (non-passing constituents stay as context)", len(env.Constituents))
			}
		})
	}
}
