package store

// Store-level contract of the author-set restriction, ListFilter.Authors
// (SR-9.1; Epic 17 t2.4oh.j7.2d, the poster filter's resolved poster set).
//
// Scope: the restriction as applied by every store primitive that reads
// through the shared item predicates (itemPredicates): ListItems,
// CountItems (including its per-conversation fast path, which must not
// answer an author-set count), LexicalSearch, LexicalSearchAny, and the
// constituent-filtered chunk reads ListChunkIDs and LexicalSearchChunks
// (ConstituentFilter.Items). Pinned here:
//
//   - nil Authors is unused: every row matches, as with no restriction;
//   - a non-nil set admits only items whose author is in it, and only
//     chunks with at least one such constituent;
//   - a non-nil EMPTY set admits nothing from every primitive, without
//     error (never "unrestricted");
//   - an authorless item never matches a non-nil set, even one holding "";
//   - the set ANDs with Author, Source, Scope and the Epic 8 conversation
//     restriction; a non-overlapping combination is empty;
//   - the set narrows the population before ORDER BY and LIMIT;
//   - a set larger than SQLite's default bind-variable limit works (it
//     binds as one JSON array).
//
// Not here: how core resolves a poster value into the set and applies it
// on each query leg (internal/core poster-filter and chunk admission
// tests), and the conversation restriction on its own
// (visibility_items_test.go, visibility_chunks_test.go).
//
// The fixture is synthetic and file-local (package store cannot import
// testkit); its names carry an `as` prefix.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

const (
	asModel   = "test-model/author-set"
	asSourceA = "as-src-a"
	asSourceB = "as-src-b"
	asScope1  = "as-conv-1"
	asScope2  = "as-conv-2"

	asPoster1     = "as-poster-1"
	asPoster2     = "as-poster-2"
	asPoster3     = "as-poster-3"
	asPosterGhost = "as-poster-ghost" // authors nothing

	// asTerm appears in every seeded item and chunk text, so an
	// unrestricted lexical search over it returns the whole population.
	asTerm = "asterm"

	// asBeyondBindLimit is larger than SQLite's default limit of 32,766
	// bind variables, so a placeholder-per-ID construction would fail.
	asBeyondBindLimit = 40_000
)

// asFixture is a store seeded by seedAuthorSetStore. Items and Chunks map
// each seeded name to its row ID.
type asFixture struct {
	S      *Store
	Ctx    context.Context
	Items  map[string]int64
	Chunks map[string]int64
}

// seedAuthorSetStore opens a fresh store with asModel active and seeds:
//
//	item     (source, scope)  author    minute  text
//	p1-a1    (A, conv-1)      poster-1  0       long
//	p1-a2    (A, conv-2)      poster-1  1       long
//	p2-a1    (A, conv-1)      poster-2  2       short
//	p2-b1    (B, conv-1)      poster-2  3       short
//	p3-a1    (A, conv-1)      poster-3  4       short
//	p3-a2    (A, conv-2)      poster-3  5       short
//	none-a1  (A, conv-1)      (none)    6       short
//	p3-b1    (B, conv-1)      poster-3  7       short
//
//	chunk  (source, scope)  constituents      constituent authors
//	c1     (A, conv-1)      p1-a1, p2-a1      poster-1, poster-2
//	c2     (A, conv-1)      p3-a1, none-a1    poster-3 (and none)
//	c3     (B, conv-1)      p2-b1, p3-b1      poster-2, poster-3
//	c4     (A, conv-2)      p1-a2, p3-a2      poster-1, poster-3
//
// poster-1's items are the oldest and have the longest text, and its
// chunks c1 and c4 have the longest chunk text, so they rank last both
// newest-first and by BM25: a restriction to poster-1 applied after LIMIT
// would return nothing.
func seedAuthorSetStore(t *testing.T) *asFixture {
	t.Helper()
	s := openStoreB(t)
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, asModel); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	const (
		long  = asTerm + " padding padding padding padding padding padding padding padding"
		short = asTerm + " " + asTerm
	)
	base := time.Unix(1_700_000_000, 0).UTC()
	fx := &asFixture{S: s, Ctx: ctx, Items: map[string]int64{}, Chunks: map[string]int64{}}
	items := map[string]coretype.Item{}
	for i, r := range []struct{ name, source, scope, author, text string }{
		{"p1-a1", asSourceA, asScope1, asPoster1, long},
		{"p1-a2", asSourceA, asScope2, asPoster1, long},
		{"p2-a1", asSourceA, asScope1, asPoster2, short},
		{"p2-b1", asSourceB, asScope1, asPoster2, short},
		{"p3-a1", asSourceA, asScope1, asPoster3, short},
		{"p3-a2", asSourceA, asScope2, asPoster3, short},
		{"none-a1", asSourceA, asScope1, "", short},
		{"p3-b1", asSourceB, asScope1, asPoster3, short},
	} {
		it, err := s.InsertItem(ctx, coretype.Item{
			Source:     r.source,
			ExternalID: "as-" + r.name,
			Scope:      r.scope,
			Timestamp:  base.Add(time.Duration(i) * time.Minute),
			Author:     r.author,
			Text:       r.text,
		})
		if err != nil {
			t.Fatalf("InsertItem(%s): %v", r.name, err)
		}
		fx.Items[r.name] = it.ID
		items[r.name] = it
	}

	for _, c := range []struct {
		name, source, scope string
		constituents        [2]string
		text                string
	}{
		{"c1", asSourceA, asScope1, [2]string{"p1-a1", "p2-a1"}, long + " aschunkone"},
		{"c2", asSourceA, asScope1, [2]string{"p3-a1", "none-a1"}, short + " aschunktwo"},
		{"c3", asSourceB, asScope1, [2]string{"p2-b1", "p3-b1"}, short + " aschunkthree"},
		{"c4", asSourceA, asScope2, [2]string{"p1-a2", "p3-a2"}, long + " aschunkfour"},
	} {
		first, second := items[c.constituents[0]], items[c.constituents[1]]
		vec := make([]float32, EmbeddingDim)
		vec[0] = 1
		ch, skipped, err := s.WriteChunk(ctx, ChunkWrite{
			Source:              c.source,
			Scope:               c.scope,
			ConstituentItemIDs:  []int64{first.ID, second.ID},
			ConstituentTexts:    []string{first.Text, second.Text},
			ConstituentMetadata: []string{first.MetadataJSON, second.MetadataJSON},
			ChunkText:           c.text,
			TSStart:             first.Timestamp,
			TSEnd:               second.Timestamp,
			ModelID:             asModel,
			Vector:              vec,
		})
		if err != nil || skipped {
			t.Fatalf("WriteChunk(%s): skipped=%v err=%v", c.name, skipped, err)
		}
		fx.Chunks[c.name] = ch.ID
	}
	return fx
}

// asNames maps row IDs back to their seeded names, sorted, so failures read
// as fixture rows rather than IDs.
func asNames(t *testing.T, byName map[string]int64, ids []int64) []string {
	t.Helper()
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		found := false
		for name, seeded := range byName {
			if seeded == id {
				out = append(out, name)
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("ID %d is not a seeded row", id)
		}
	}
	slices.Sort(out)
	return out
}

// asSetBeyondBindLimit returns asBeyondBindLimit authors that match no
// item, plus asPoster1.
func asSetBeyondBindLimit() []string {
	set := make([]string, 0, asBeyondBindLimit+1)
	for i := range asBeyondBindLimit {
		set = append(set, fmt.Sprintf("as-poster-absent-%d", i))
	}
	return append(set, asPoster1)
}

// TestAuthorSet_PrimitivesHonourSet runs every case through each
// primitive: ListItems, CountItems (which must agree with ListItems),
// LexicalSearch, LexicalSearchAny, and ListChunkIDs and
// LexicalSearchChunks with the filter as the ConstituentFilter's Items.
// The want lists are sorted seeded names.
func TestAuthorSet_PrimitivesHonourSet(t *testing.T) {
	fx := seedAuthorSetStore(t)
	convA2 := RestrictToConversations([]ConversationKey{{Source: asSourceA, Scope: asScope2}})
	convB1 := RestrictToConversations([]ConversationKey{{Source: asSourceB, Scope: asScope1}})
	convNone := RestrictToConversations(nil)
	allItems := []string{"none-a1", "p1-a1", "p1-a2", "p2-a1", "p2-b1", "p3-a1", "p3-a2", "p3-b1"}
	allChunks := []string{"c1", "c2", "c3", "c4"}

	cases := []struct {
		name       string
		f          ListFilter
		wantItems  []string
		wantChunks []string
	}{
		// nil is "unused": identical to no restriction, authorless row
		// included.
		{"nil set admits every row", ListFilter{Authors: nil}, allItems, allChunks},
		{"single author", ListFilter{Authors: []string{asPoster1}},
			[]string{"p1-a1", "p1-a2"}, []string{"c1", "c4"}},
		{"two authors, one with no items", ListFilter{Authors: []string{asPoster2, asPosterGhost}},
			[]string{"p2-a1", "p2-b1"}, []string{"c1", "c3"}},
		{"set naming only an absent author admits nothing", ListFilter{Authors: []string{asPosterGhost}}, nil, nil},
		{"empty set admits nothing", ListFilter{Authors: []string{}}, nil, nil},
		{"authorless item never matches, even a set holding the empty string",
			ListFilter{Authors: []string{""}}, nil, nil},

		// ANDs with the first-class author predicate.
		{"author inside the set", ListFilter{Author: asPoster1, Authors: []string{asPoster1, asPoster2}},
			[]string{"p1-a1", "p1-a2"}, []string{"c1", "c4"}},
		{"author outside the set is empty", ListFilter{Author: asPoster3, Authors: []string{asPoster1, asPoster2}}, nil, nil},
		{"author with empty set is empty", ListFilter{Author: asPoster1, Authors: []string{}}, nil, nil},

		// ANDs with source and scope.
		{"set and scope", ListFilter{Scope: asScope1, Authors: []string{asPoster2, asPoster3}},
			[]string{"p2-a1", "p2-b1", "p3-a1", "p3-b1"}, []string{"c1", "c2", "c3"}},
		{"set and source", ListFilter{Source: asSourceB, Authors: []string{asPoster2, asPoster3}},
			[]string{"p2-b1", "p3-b1"}, []string{"c3"}},
		{"set, source and scope", ListFilter{Source: asSourceA, Scope: asScope2, Authors: []string{asPoster2, asPoster3}},
			[]string{"p3-a2"}, []string{"c4"}},
		{"set and non-overlapping source is empty", ListFilter{Source: asSourceB, Authors: []string{asPoster1}}, nil, nil},

		// ANDs with the Epic 8 conversation restriction. A restricted
		// count is otherwise answered from item_conversation_counts,
		// which has no author column: these cases fail if that fast path
		// answers an author-set count.
		{"nil set and conversation restriction (fast-path control)", ListFilter{Conversations: convB1},
			[]string{"p2-b1", "p3-b1"}, []string{"c3"}},
		{"set and conversation restriction", ListFilter{Conversations: convA2, Authors: []string{asPoster1, asPoster2}},
			[]string{"p1-a2"}, []string{"c4"}},
		{"set and non-overlapping conversation restriction is empty",
			ListFilter{Conversations: convB1, Authors: []string{asPoster1}}, nil, nil},
		{"set and restricted-empty conversations is empty",
			ListFilter{Conversations: convNone, Authors: []string{asPoster1}}, nil, nil},
		{"empty set and conversation restriction is empty",
			ListFilter{Conversations: convB1, Authors: []string{}}, nil, nil},

		{"set beyond the bind-variable limit", ListFilter{Authors: asSetBeyondBindLimit()},
			[]string{"p1-a1", "p1-a2"}, []string{"c1", "c4"}},
		{"set beyond the bind-variable limit with conversation restriction",
			ListFilter{Conversations: convA2, Authors: asSetBeyondBindLimit()},
			[]string{"p1-a2"}, []string{"c4"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantItems := tc.wantItems
			if wantItems == nil {
				wantItems = []string{}
			}
			wantChunks := tc.wantChunks
			if wantChunks == nil {
				wantChunks = []string{}
			}

			list, err := fx.S.ListItems(fx.Ctx, tc.f)
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			listIDs := make([]int64, 0, len(list))
			for _, it := range list {
				listIDs = append(listIDs, it.ID)
			}
			if got := asNames(t, fx.Items, listIDs); !slices.Equal(got, wantItems) {
				t.Errorf("ListItems = %v, want %v", got, wantItems)
			}

			n, err := fx.S.CountItems(fx.Ctx, tc.f)
			if err != nil {
				t.Fatalf("CountItems: %v", err)
			}
			if n != int64(len(wantItems)) {
				t.Errorf("CountItems = %d, want %d", n, len(wantItems))
			}

			for _, lex := range []struct {
				name string
				fn   func(context.Context, string, ListFilter, int) ([]LexicalHit, error)
			}{
				{"LexicalSearch", fx.S.LexicalSearch},
				{"LexicalSearchAny", fx.S.LexicalSearchAny},
			} {
				hits, err := lex.fn(fx.Ctx, asTerm, tc.f, 0)
				if err != nil {
					t.Fatalf("%s: %v", lex.name, err)
				}
				ids := make([]int64, 0, len(hits))
				for _, h := range hits {
					ids = append(ids, h.Item.ID)
				}
				if got := asNames(t, fx.Items, ids); !slices.Equal(got, wantItems) {
					t.Errorf("%s = %v, want %v", lex.name, got, wantItems)
				}
			}

			cf := &ConstituentFilter{Items: tc.f}
			chunkIDs, err := fx.S.ListChunkIDs(fx.Ctx, ListFilter{}, cf)
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			if got := asNames(t, fx.Chunks, chunkIDs); !slices.Equal(got, wantChunks) {
				t.Errorf("ListChunkIDs = %v, want %v", got, wantChunks)
			}

			for _, anyToken := range []bool{false, true} {
				hits, err := fx.S.LexicalSearchChunks(fx.Ctx, asTerm, ListFilter{}, cf, 0, anyToken)
				if err != nil {
					t.Fatalf("LexicalSearchChunks(anyToken=%v): %v", anyToken, err)
				}
				ids := make([]int64, 0, len(hits))
				for _, h := range hits {
					ids = append(ids, h.ChunkID)
				}
				if got := asNames(t, fx.Chunks, ids); !slices.Equal(got, wantChunks) {
					t.Errorf("LexicalSearchChunks(anyToken=%v) = %v, want %v", anyToken, got, wantChunks)
				}
			}
		})
	}
}

// TestAuthorSet_AppliesBeforeLimit pins that the set narrows the
// population before ORDER BY and LIMIT. poster-1's rows rank last by
// recency and by BM25, so a set applied after a LIMIT of 1 would return
// nothing. ListItems is checked on both its plain path and its restricted
// path (a conversation restriction with a Limit reads through a
// subquery).
func TestAuthorSet_AppliesBeforeLimit(t *testing.T) {
	fx := seedAuthorSetStore(t)

	// Premise: without the set, the top row of each ranking is not
	// poster-1's.
	top, err := fx.S.ListItems(fx.Ctx, ListFilter{Limit: 1})
	if err != nil || len(top) != 1 || top[0].Author == asPoster1 {
		t.Fatalf("premise: ListItems limit 1 = %v, %v; want one non-%s item", top, err, asPoster1)
	}
	topLex, err := fx.S.LexicalSearch(fx.Ctx, asTerm, ListFilter{}, 1)
	if err != nil || len(topLex) != 1 || topLex[0].Item.Author == asPoster1 {
		t.Fatalf("premise: LexicalSearch limit 1 = %v, %v; want one non-%s item", topLex, err, asPoster1)
	}
	topChunk, err := fx.S.LexicalSearchChunks(fx.Ctx, asTerm, ListFilter{}, nil, 1, false)
	if err != nil || len(topChunk) != 1 || topChunk[0].ChunkID == fx.Chunks["c1"] || topChunk[0].ChunkID == fx.Chunks["c4"] {
		t.Fatalf("premise: LexicalSearchChunks limit 1 = %v, %v; want c2 or c3", topChunk, err)
	}

	set := []string{asPoster1}
	both := RestrictToConversations([]ConversationKey{
		{Source: asSourceA, Scope: asScope1},
		{Source: asSourceA, Scope: asScope2},
	})

	for _, tc := range []struct {
		name string
		f    ListFilter
	}{
		{"unrestricted", ListFilter{Authors: set, Limit: 1}},
		{"conversation restricted", ListFilter{Authors: set, Conversations: both, Limit: 1}},
	} {
		t.Run("ListItems "+tc.name, func(t *testing.T) {
			list, err := fx.S.ListItems(fx.Ctx, tc.f)
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			// Newest-first: p1-a2 is poster-1's newest item.
			if len(list) != 1 || list[0].ID != fx.Items["p1-a2"] {
				t.Errorf("ListItems = %v, want [p1-a2 (%d)]", list, fx.Items["p1-a2"])
			}
		})
	}

	f := ListFilter{Authors: set}
	hits, err := fx.S.LexicalSearch(fx.Ctx, asTerm, f, 1)
	if err != nil {
		t.Fatalf("LexicalSearch: %v", err)
	}
	if len(hits) != 1 || hits[0].Item.Author != asPoster1 {
		t.Errorf("LexicalSearch limit 1 = %v, want one %s item", hits, asPoster1)
	}

	chunkHits, err := fx.S.LexicalSearchChunks(fx.Ctx, asTerm, ListFilter{}, &ConstituentFilter{Items: f}, 1, false)
	if err != nil {
		t.Fatalf("LexicalSearchChunks: %v", err)
	}
	if len(chunkHits) != 1 || (chunkHits[0].ChunkID != fx.Chunks["c1"] && chunkHits[0].ChunkID != fx.Chunks["c4"]) {
		t.Errorf("LexicalSearchChunks limit 1 = %v, want one of c1 (%d) or c4 (%d)", chunkHits, fx.Chunks["c1"], fx.Chunks["c4"])
	}
}
