package core

// Scope: foldItemHits' choice of item-leg depth (item_legs.go). On
// the paginated path Query calls it with the base depth equal to want, the
// retrieval limit max_total+1 (at least 2), and the depth it ranks at is
// the smallest depth, from want up, whose item hits fold into want
// envelopes, or the legs' whole population when no depth does; the hits
// at that depth fold into the result. Cover, with the base depth equal to
// want as Query passes it: a base depth that already folds into want
// envelopes ranks once; a crowded head deepens over one or more doublings
// and cuts back below the deepest ranking, to the minimal depth even where
// the deepest ranking was the whole population; the minimal depth can be
// the deepest ranking itself; legs that run out first fold their whole
// population; and the deepest ranking asked for stays under twice the
// depth used.
//
// In-package so the test drives foldItemHits with scripted legs (a fixed
// head-stable ranking over items seeded in a bare store, with two chunks)
// and reads the depths it ranked at. The folds it is compared with come
// from readChunkifySnapshot and chunkifySnapshot.fold over a prefix of the
// same ranking, not from the fold count foldItemHits deepens by. Not here:
// the real legs and the budget contract they serve
// (more_beyond_budget_test.go's tests).
//
// Synthetic sources, scopes and texts only; no corpus literal.

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// scriptedLegsIL ranks a fixed list of singleton hits: rank(depth) is its
// first depth hits, all of them once depth reaches its length. It records
// every depth asked for.
type scriptedLegsIL struct {
	ranking []coretype.Envelope
	depths  []int
}

func (l *scriptedLegsIL) rank(_ context.Context, _ *store.Store, depth int) ([]coretype.Envelope, bool, error) {
	l.depths = append(l.depths, depth)
	if depth >= len(l.ranking) {
		return slices.Clone(l.ranking), true, nil
	}
	return slices.Clone(l.ranking[:depth]), false, nil
}

// Rankings over seedIL's items, best first. In crowdedIL chunk A's five
// hits crowd the head, so its first d hits fold into this many envelopes:
//
//	d:      1-5  6  7-8  9  10
//	folded:   1  2    3  4   5
//
// In headFreeIL the first d hits fold into d envelopes up to d = 3.
var (
	crowdedIL  = []string{"a1", "a2", "a3", "a4", "a5", "s1", "b1", "b2", "s2", "s3"}
	headFreeIL = []string{"s1", "s2", "a1", "a2", "a3", "a4", "a5", "b1", "b2", "s3"}
)

// seedIL seeds a bare store with chunk A (a1..a5), chunk B (b1, b2) and
// three singletons (s1..s3), and returns it with a function that ranks the
// items in the given order as lexical singleton hits, best first.
func seedIL(t *testing.T) (*store.Store, func(order []string) []coretype.Envelope) {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const (
		source  = "il-source"
		scope   = "il-scope"
		modelID = "il-model"
	)
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	start := time.Date(2027, 6, 1, 9, 0, 0, 0, time.UTC)
	byName := map[string]coretype.Item{}
	for i, name := range []string{"a1", "a2", "a3", "a4", "a5", "b1", "b2", "s1", "s2", "s3"} {
		it, err := s.InsertItem(ctx, coretype.Item{
			Source:     source,
			ExternalID: "il-" + name,
			Scope:      scope,
			Timestamp:  start.Add(time.Duration(i) * time.Minute),
			Author:     "il-author",
			SourceRef:  "https://example.test/il-" + name,
			Text:       "il text " + name,
		})
		if err != nil {
			t.Fatalf("InsertItem %s: %v", name, err)
		}
		byName[name] = it
	}
	for _, chunk := range [][]string{{"a1", "a2", "a3", "a4", "a5"}, {"b1", "b2"}} {
		var (
			ids      []int64
			texts    []string
			metadata []string
		)
		for _, name := range chunk {
			ids = append(ids, byName[name].ID)
			texts = append(texts, byName[name].Text)
			metadata = append(metadata, byName[name].MetadataJSON)
		}
		first, last := byName[chunk[0]], byName[chunk[len(chunk)-1]]
		if _, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
			Source:              source,
			Scope:               scope,
			ConstituentItemIDs:  ids,
			ConstituentTexts:    texts,
			ConstituentMetadata: metadata,
			ChunkText:           fmt.Sprintf("il chunk %v", chunk),
			TSStart:             first.Timestamp,
			TSEnd:               last.Timestamp,
			ModelID:             modelID,
			Vector:              make([]float32, store.EmbeddingDim),
		}); err != nil || skipped {
			t.Fatalf("WriteChunk %v: skipped=%v err=%v", chunk, skipped, err)
		}
	}
	return s, func(order []string) []coretype.Envelope {
		ranking := make([]coretype.Envelope, 0, len(order))
		for i, name := range order {
			ranking = append(ranking, lexicalEnvelope(store.LexicalHit{Item: byName[name], Score: float64(len(order) - i)}))
		}
		return ranking
	}
}

// foldSummaryIL names each envelope of a fold by its constituent item IDs
// and, for a chunk, the matched ones, which grow with the depth folded.
func foldSummaryIL(envs []coretype.Envelope) []string {
	out := make([]string, 0, len(envs))
	for _, e := range envs {
		ids := func(cs []coretype.Constituent) []int64 {
			out := make([]int64, 0, len(cs))
			for _, c := range cs {
				out = append(out, c.ItemID)
			}
			return out
		}
		if isChunkEnvelope(e) {
			out = append(out, fmt.Sprintf("chunk%v matched%v", ids(e.Constituents), ids(e.MatchedConstituents)))
		} else {
			out = append(out, fmt.Sprintf("item%v", ids(e.Constituents)))
		}
	}
	return out
}

// TestFoldItemHits_DepthIsTheMinimalSufficientOne: called as Query calls
// it, with the base depth equal to want, foldItemHits yields the fold of
// the minimal sufficient depth's hits, or of every hit when no depth
// suffices, and the deepest ranking it asks for is under twice that depth.
// A base depth that already folds into want envelopes, or already reaches
// every hit, ranks once.
func TestFoldItemHits_DepthIsTheMinimalSufficientOne(t *testing.T) {
	ctx := context.Background()
	s, rankingOf := seedIL(t)
	mode := coretype.RetrievalModeLexical
	restr := store.Unrestricted()
	foldPrefix := func(t *testing.T, ranking []coretype.Envelope, d int) []coretype.Envelope {
		t.Helper()
		hits := slices.Clone(ranking[:min(d, len(ranking))])
		snap, err := readChunkifySnapshot(ctx, s, hits, false, restr)
		if err != nil {
			t.Fatalf("readChunkifySnapshot(first %d): %v", d, err)
		}
		envs, err := snap.fold(hits, mode, QueryRequest{})
		if err != nil {
			t.Fatalf("fold(first %d): %v", d, err)
		}
		return envs
	}
	// Premise: the fold counts the cases below are derived from.
	for _, p := range []struct {
		order []string
		folds map[int]int
	}{
		{crowdedIL, map[int]int{2: 1, 5: 1, 6: 2, 7: 3, 8: 3, 9: 4, 10: 5}},
		{headFreeIL, map[int]int{3: 3}},
	} {
		for d, want := range p.folds {
			if got := len(foldPrefix(t, rankingOf(p.order), d)); got != want {
				t.Fatalf("premise: the first %d hits of %v fold into %d envelopes, want %d", d, p.order, got, want)
			}
		}
	}

	cases := []struct {
		name  string
		order []string
		// want is the envelope count foldItemHits must reach, and its
		// base depth, as on the paginated path.
		want int
		// depth is the minimal depth whose hits fold into want
		// envelopes, or 0 when none does and the legs run out.
		depth int
		// once: the base depth decides, so the legs rank once.
		once bool
	}{
		{"s1, s2 and chunk A at the base depth: ranked once", headFreeIL, 3, 3, true},
		{"chunk A's five hits crowd the head: s1 at depth 6", crowdedIL, 2, 6, false},
		{"chunk B's first hit at depth 7", crowdedIL, 3, 7, false},
		{"b2 adds no envelope: s2 at depth 9", crowdedIL, 4, 9, false},
		{"s3 at depth 10, the whole population", crowdedIL, 5, 10, false},
		{"the population folds into 5 envelopes: every hit", crowdedIL, 6, 0, false},
		{"base depth past the population: every hit, ranked once", crowdedIL, 11, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ranking := rankingOf(tc.order)
			wantEnvs := foldPrefix(t, ranking, len(ranking))
			if tc.depth > 0 {
				wantEnvs = foldPrefix(t, ranking, tc.depth)
			}
			legs := &scriptedLegsIL{ranking: ranking}
			got, err := foldItemHits(ctx, s, legs, mode, QueryRequest{}, restr, tc.want, tc.want)
			if err != nil {
				t.Fatalf("foldItemHits: %v", err)
			}
			if !reflect.DeepEqual(got, wantEnvs) {
				t.Errorf("folded %v; want the fold of the first %d hits (0: all), %v",
					foldSummaryIL(got), tc.depth, foldSummaryIL(wantEnvs))
			}
			if tc.once && len(legs.depths) != 1 {
				t.Errorf("ranked at depths %v; the base depth %d decides, so want one ranking", legs.depths, tc.want)
			}
			if deepest := slices.Max(legs.depths); tc.depth > 0 && deepest >= 2*tc.depth {
				t.Errorf("ranked at depths %v; the deepest, %d, is not under twice the depth used, %d", legs.depths, deepest, tc.depth)
			}
		})
	}
}
