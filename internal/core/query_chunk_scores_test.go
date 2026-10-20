package core_test

// Scope: b.kvm's single-shot envelope count and b.qu7's score merge through
// the public query pipeline. Bare stores give the item and chunk legs
// independent scores, including negative cosine similarity, and keep a
// nonmatching constituent as context. No backend or corpus dependency.

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const tokenCS = "mergescoretoken"

type itemCS struct {
	text string
	// nil means no item vector; cosine is against unitEmbedderCA's e0.
	cosine *float64
}

func cosineCS(x float64) *float64 { return &x }

func vectorCS(cosine float64) []float32 {
	v := make([]float32, store.EmbeddingDim)
	v[0], v[1] = float32(cosine), float32(math.Sqrt(1-cosine*cosine))
	return v
}

// seedCS writes one chunk over the first chunkSize items. Only the first
// constituent and the singletons pass Author=selected; the rest remain
// context. Chunk text/vector are independent of the constituent values.
func seedCS(t *testing.T, specs []itemCS, chunkSize int, chunkText string, chunkCosine float64) (*store.Store, []coretype.Item) {
	t.Helper()
	ctx := context.Background()
	s := openFallbackStore(t)
	if err := s.SetActiveModelID(ctx, modelIDCA); err != nil {
		t.Fatal(err)
	}
	var items []coretype.Item
	for i, spec := range specs {
		author := "selected"
		if i > 0 && i < chunkSize {
			author = "context"
		}
		it, err := s.InsertItem(ctx, coretype.Item{
			Source: sourceCA, Scope: scopeCA, ExternalID: fmt.Sprintf("score-%d", i),
			Timestamp: time.Date(2026, 1, 1, 0, i, 0, 0, time.UTC),
			Author:    author, SourceRef: fmt.Sprintf("https://example.test/score/%d", i), Text: spec.text,
		})
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, it)
		if spec.cosine != nil {
			if skipped, err := s.WriteEmbedding(ctx, store.Embedding{
				ID: it.ID, Kind: store.EmbeddingKindItem, Source: it.Source, Scope: it.Scope,
				ModelID: modelIDCA, Text: it.Text, Vector: vectorCS(*spec.cosine),
			}); err != nil || skipped {
				t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
			}
		}
	}
	var ids []int64
	var texts, metadata []string
	for _, it := range items[:chunkSize] {
		ids, texts, metadata = append(ids, it.ID), append(texts, it.Text), append(metadata, it.MetadataJSON)
	}
	if _, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
		Source: sourceCA, Scope: scopeCA, ConstituentItemIDs: ids, ConstituentTexts: texts,
		ConstituentMetadata: metadata, ChunkText: chunkText, TSStart: items[0].Timestamp,
		TSEnd: items[chunkSize-1].Timestamp, ModelID: modelIDCA, Vector: vectorCS(chunkCosine),
	}); err != nil || skipped {
		t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
	}
	return s, items
}

func filterCS(t *testing.T, author string) core.Filter {
	t.Helper()
	f, err := core.NewFilter(core.FilterSpec{Source: sourceCA, Scope: scopeCA, Author: author})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func queryCS(t *testing.T, s *store.Store, mode coretype.RetrievalMode, k int, author string) []coretype.Envelope {
	t.Helper()
	emb := &countingEmbedderCA{}
	got, err := core.Query(context.Background(), s, core.QueryRequest{
		Filter: filterCS(t, author), Text: tokenCS, Mode: mode, K: k,
	}, testkit.OpenVisibility, core.WithEmbedder(emb))
	if err != nil {
		t.Fatal(err)
	}
	wantEmbeds := 1
	if mode == coretype.RetrievalModeLexical {
		wantEmbeds = 0
	}
	if emb.embedOnes != wantEmbeds {
		t.Errorf("EmbedOne calls=%d, want %d", emb.embedOnes, wantEmbeds)
	}
	return got
}

func chunkCS(t *testing.T, envs []coretype.Envelope, items []coretype.Item) coretype.Envelope {
	t.Helper()
	var chunks []coretype.Envelope
	seen := map[int64]bool{}
	for _, e := range envs {
		if testkit.IsChunkEnvelope(e) {
			chunks = append(chunks, e)
		}
		for _, c := range e.Constituents {
			if seen[c.ItemID] {
				t.Fatalf("constituent %d emitted twice", c.ItemID)
			}
			seen[c.ItemID] = true
		}
	}
	if len(chunks) != 1 {
		t.Fatalf("got %d chunks in %v, want one", len(chunks), envIdentitiesMBB(envs))
	}
	ch := chunks[0]
	if len(ch.Constituents) != 2 || ch.Constituents[0].ItemID != items[0].ID || ch.Constituents[1].ItemID != items[1].ID {
		t.Fatalf("lost chunk context: %+v", ch.Constituents)
	}
	if len(ch.MatchedConstituents) != 1 || ch.MatchedConstituents[0].ItemID != items[0].ID {
		t.Fatalf("matched constituents=%+v; want only selected item %d", ch.MatchedConstituents, items[0].ID)
	}
	return ch
}

func TestQuery_SingleShotKCountsFoldedEnvelopes(t *testing.T) {
	// Each leg's top three are constituents. Four fold into one chunk;
	// two weaker singletons must still be returned at k=3.
	var specs []itemCS
	for range 4 {
		specs = append(specs, itemCS{strings.Repeat(tokenCS+" ", 3), cosineCS(.9)})
	}
	for range 2 {
		specs = append(specs, itemCS{tokenCS + strings.Repeat(" filler", 20), cosineCS(.1)})
	}
	s, _ := seedCS(t, specs, 4, tokenCS, .8)
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		for _, tc := range []struct{ k, want int }{{1, 1}, {3, 3}, {10, 3}, {0, 3}} {
			t.Run(fmt.Sprintf("%s/k=%d", mode, tc.k), func(t *testing.T) {
				got := queryCS(t, s, mode, tc.k, "")
				if len(got) != tc.want {
					t.Fatalf("k=%d returned %d envelopes %v, want %d", tc.k, len(got), envIdentitiesMBB(got), tc.want)
				}
				ids := envIdentitiesMBB(got)
				if len(slices.Compact(slices.Sorted(slices.Values(ids)))) != len(ids) {
					t.Fatalf("duplicate envelopes: %v", ids)
				}
			})
		}
	}
}

func TestQuery_HybridExhaustedLegsKeepFullUnionBeforeFolding(t *testing.T) {
	// Semantic has A,S2; lexical has B,S1. Both return only two hits at
	// depth 3, so both report exhaustion immediately. Their four-item
	// union folds to three envelopes. Capping fused items at 3 drops a
	// singleton, and all=true prevents any further deepening to recover it.
	s, _ := seedCS(t, []itemCS{
		{"semantic constituent", cosineCS(.9)}, {tokenCS, nil},
		{tokenCS, nil}, {"semantic singleton", cosineCS(.1)},
	}, 2, tokenCS, .9)
	got := queryCS(t, s, coretype.RetrievalModeHybrid, 3, "")
	if len(got) != 3 {
		t.Fatalf("exhausted legs returned %d envelopes %v; want chunk and both singletons", len(got), envIdentitiesMBB(got))
	}
}

func TestQuery_SingleShotDefaultKAfterFolding(t *testing.T) {
	specs := []itemCS{{tokenCS, cosineCS(.9)}, {tokenCS, cosineCS(.9)}}
	for range core.DefaultK {
		specs = append(specs, itemCS{tokenCS + strings.Repeat(" filler", 20), cosineCS(.1)})
	}
	s, _ := seedCS(t, specs, 2, tokenCS, .8)
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			if got := queryCS(t, s, mode, 0, ""); len(got) != core.DefaultK {
				t.Fatalf("default k returned %d envelopes, want %d from %d available", len(got), core.DefaultK, core.DefaultK+1)
			}
		})
	}
}

func TestQuery_SingleShotCapIncludesDirectOnlyChunk(t *testing.T) {
	s, items := seedCS(t, []itemCS{{"first context", nil}, {"second context", nil}, {tokenCS, cosineCS(.6)}}, 2, tokenCS, .9)
	// Equal lexical scores favor the singleton's higher item ID. Semantic
	// favors the direct chunk's .9 cosine over the singleton's .6; hybrid
	// ties at rank one in both pools and favors the chunk's lower item ID.
	for _, tc := range []struct {
		mode      coretype.RetrievalMode
		wantChunk bool
		wantScore float64
	}{
		{coretype.RetrievalModeLexical, false, 0},
		{coretype.RetrievalModeSemantic, true, -math.Sqrt(.2)},
		{coretype.RetrievalModeHybrid, true, 2.0 / 61},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			got := queryCS(t, s, tc.mode, 1, "selected")
			if len(got) != 1 {
				t.Fatalf("k=1 returned %d envelopes %v after direct chunk addition", len(got), envIdentitiesMBB(got))
			}
			if tc.wantChunk {
				ch := chunkCS(t, got, items)
				if math.Abs(ch.Score-tc.wantScore) > 1e-6 {
					t.Errorf("winning chunk score=%.9f, want %.9f", ch.Score, tc.wantScore)
				}
			} else if testkit.IsChunkEnvelope(got[0]) || len(got[0].Constituents) != 1 || got[0].Constituents[0].ItemID != items[2].ID {
				t.Fatalf("winning envelope=%+v, want singleton %d", got[0], items[2].ID)
			}
		})
	}
}

func TestQuery_ChunkSemanticScoreIsMaxAcrossFoldAndDirectLeg(t *testing.T) {
	for _, tc := range []struct {
		name               string
		item, direct, want float64
	}{
		{"higher direct score promotes chunk", .2, .9, -math.Sqrt(.2)},
		{"lower direct score retains fold", .95, .4, -math.Sqrt(.1)},
		{"negative scores use max without zero floor", -.8, -.2, -math.Sqrt(2.4)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, items := seedCS(t, []itemCS{{tokenCS, cosineCS(tc.item)}, {"context only", nil}, {"singleton", cosineCS(.6)}}, 2, tokenCS, tc.direct)
			got := queryCS(t, s, coretype.RetrievalModeSemantic, 3, "selected")
			ch := chunkCS(t, got, items)
			if math.Abs(ch.Score-tc.want) > 1e-6 {
				t.Fatalf("chunk score=%.9f, want -L2 MAX %.9f (item cosine %.2f, direct cosine %.2f)", ch.Score, tc.want, tc.item, tc.direct)
			}
			if (testkit.IsChunkEnvelope(got[0])) != (tc.want > -math.Sqrt(.8)) {
				t.Errorf("merged score did not determine rank: %v", envIdentitiesMBB(got))
			}
			t.Logf("fold %.9f, direct %.9f -> chunk %.9f", -math.Sqrt(2-2*tc.item), -math.Sqrt(2-2*tc.direct), ch.Score)
		})
	}
}

func TestQuery_ChunkLexicalScoreIsMaxAcrossFoldAndDirectLeg(t *testing.T) {
	for _, tc := range []struct {
		name, itemText, chunkText string
		directWins                bool
	}{
		{"higher direct BM25", tokenCS + strings.Repeat(" filler", 100), tokenCS, true},
		{"lower direct BM25", tokenCS, tokenCS + strings.Repeat(" filler", 100), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, items := seedCS(t, []itemCS{{tc.itemText, nil}, {"context only", nil}, {tokenCS, nil}}, 2, tc.chunkText, .9)
			ctx := context.Background()
			lf := store.ListFilter{Source: sourceCA, Scope: scopeCA, Conversations: store.Unrestricted()}
			itemHits, err := s.LexicalSearch(ctx, tokenCS, lf, 10)
			if err != nil {
				t.Fatal(err)
			}
			chunkHits, err := s.LexicalSearchChunks(ctx, tokenCS, lf, nil, 10, true)
			if err != nil {
				t.Fatal(err)
			}
			var folded float64
			for _, h := range itemHits {
				if h.Item.ID == items[0].ID {
					folded = h.Score
				}
			}
			if len(chunkHits) != 1 || folded <= 0 {
				t.Fatalf("invalid score fixture: items=%v chunks=%v", itemHits, chunkHits)
			}
			direct := chunkHits[0].Score
			if (direct > folded) != tc.directWins {
				t.Fatalf("fixture: direct=%g folded=%g", direct, folded)
			}
			ch := chunkCS(t, queryCS(t, s, coretype.RetrievalModeLexical, 3, "selected"), items)
			if math.Abs(ch.Score-max(folded, direct)) > 1e-12 {
				t.Fatalf("chunk=%g; want max(fold=%g,direct=%g)", ch.Score, folded, direct)
			}
			t.Logf("fold %.12g, direct %.12g -> chunk %.12g", folded, direct, ch.Score)
		})
	}
}

func TestQuery_HybridChunkScoresUseRRFBeforeMax(t *testing.T) {
	// 60 is the SR-5.1 RRF constant; raw negative L2 and BM25 scores must
	// never compete with these ~.03 fused item scores.
	for _, tc := range []struct {
		name, chunkText string
		itemVector      *float64
		itemText        string
		want            float64
	}{
		{"both direct legs beat folded rank two", tokenCS, cosineCS(.2), tokenCS + strings.Repeat(" filler", 100), 2.0 / 61},
		{"semantic-only direct loses to two item legs", "summary without query", cosineCS(.2), tokenCS + strings.Repeat(" filler", 100), 2.0 / 62},
		{"direct-only chunk fuses both legs", tokenCS, nil, "item without query", 2.0 / 61},
		{"direct-only semantic chunk contributes one rank", "summary without query", nil, "item without query", 1.0 / 61},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, items := seedCS(t, []itemCS{{tc.itemText, tc.itemVector}, {"context only", nil}, {tokenCS, cosineCS(.6)}}, 2, tc.chunkText, .9)
			got := queryCS(t, s, coretype.RetrievalModeHybrid, 3, "selected")
			ch := chunkCS(t, got, items)
			if math.Abs(ch.Score-tc.want) > 1e-12 {
				t.Fatalf("chunk=%.12f, want RRF MAX %.12f", ch.Score, tc.want)
			}
			t.Logf("hybrid chunk %.12f", ch.Score)
		})
	}
}

func TestQueryPage_MergedChunkScoreDecaysOnceAndPagesWithoutDuplicates(t *testing.T) {
	s, items := seedCS(t, []itemCS{{tokenCS, cosineCS(.2)}, {"context only", nil}, {"singleton", cosineCS(.6)}}, 2, tokenCS, .9)
	req := core.PageRequest{Filter: filterCS(t, "selected"), Text: tokenCS, Mode: coretype.RetrievalModeSemantic, K: 1, KHasValue: true, MaxTotal: 3, HalfLifeDays: 365}
	emb := &countingEmbedderCA{}
	first, err := core.QueryPage(context.Background(), s, req, testkit.OpenVisibility, core.WithEmbedder(emb))
	if err != nil {
		t.Fatal(err)
	}
	if !first.HasMore || first.NextCursor == nil {
		t.Fatalf("expected two-envelope cursor chain, got %+v", first)
	}
	payload, err := core.DecodeCursor(*first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	req.Cursor = *first.NextCursor
	last, err := core.QueryPage(context.Background(), s, req, testkit.OpenVisibility, core.WithEmbedder(emb))
	if err != nil {
		t.Fatal(err)
	}
	if last.HasMore || last.MoreBeyondBudget || len(first.Results) != 1 || len(last.Results) != 1 {
		t.Fatalf("unexpected page sizes/terminal state: first=%+v last=%+v", first, last)
	}
	ch := chunkCS(t, append(first.Results, last.Results...), items)
	ageDays := payload.ReferenceTime.Sub(ch.Timestamp).Hours() / 24
	want := -math.Sqrt(.2) * math.Exp2(-ageDays/req.HalfLifeDays)
	if math.Abs(ch.Score-want) > 1e-6 {
		t.Fatalf("chunk score=%.9f, want MAX -sqrt(.2) decayed once=%.9f", ch.Score, want)
	}
	if emb.embedOnes != 2 {
		t.Errorf("two pages embedded %d times, want once per read", emb.embedOnes)
	}
}
