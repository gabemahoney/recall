package store

// Store-level visibility contract on the item primitives (SR-12.1,
// SR-12.4; Epic 8 t1.4oh.9c).
//
// Scope: ConversationRestriction as applied in store query construction
// by ListItems, CountItems, LexicalSearch, LexicalSearchAny and the forget
// enumeration (ListItemIdentifiersBySourceScopeWithin), and the KNNSearch
// empty-candidate contract that keeps a restricted-empty semantic leg from
// widening to an unconstrained search. Pinned here:
//
//   - the zero value and Unrestricted() admit every row (the control);
//   - a restriction admits only its conversations' rows, and a
//     restriction naming a nonexistent conversation, or no conversation at
//     all, admits nothing (zero rows, not merely no error);
//   - (source, scope) is the key: the same scope under another source is
//     not matched, and an item with a NULL or empty scope never matches;
//   - the restriction narrows the population before ORDER BY and LIMIT,
//     and CountItems agrees with ListItems under it;
//   - the restricted browse page and total (migration 010's recency
//     index and per-conversation counts) equal an independent oracle for
//     every restriction shape x first-class filter x limit, before and
//     after deletes and moves between conversations;
//   - KNNSearch with a nil or empty candidate set and no Unconstrained
//     intent returns no hits for both kinds, even with no active model,
//     and Unconstrained alongside candidates is an error;
//   - the semantic leg's restricted read (ListItems under a restriction,
//     then KNN over those candidate IDs) pages past vec0MaxK within the
//     visible population: more than vec0MaxK visible embedded items all
//     come back once, in rank order, and no invisible one does;
//   - the annotate path's two primitives (SR-12.4 item 9):
//     LookupItemByExternalIDWithin and AttachAnnotationsWithin. An item
//     outside the restriction (including a NULL- or empty-scope item under
//     any restriction) gives ErrNotFound with the same text as a
//     nonexistent item, and a refused attach writes no annotation row; a
//     visible item is looked up or annotated as unrestricted. The attach's
//     visibility probe runs inside its write transaction, so a conversation
//     move committed while the attach waits on the write lock is seen.
//
// Not here: chunk primitives (visibility_chunks_test.go), the core read
// path x decision matrix, including core annotate by both reference forms
// and status (internal/core/visibility_test.go), the forget path's
// decision handling (internal/serve/forget_visibility_test.go), and
// unrestricted candidate-set KNN paging itself (modelid_test.go).
//
// The seeding helper (seedVisStore) is the store-package visibility
// fixture: package store cannot import testkit, so it is synthetic and
// file-local, and its names carry the `Vis` suffix/prefix. The chunk and
// annotate/status visibility tests extend and reuse it.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

const (
	visModel   = "test-model/vis"
	visSourceA = "vis-src-a"
	visSourceB = "vis-src-b"
	visScope1  = "vis-conv-1"
	visScope2  = "vis-conv-2"

	// visTerm appears in every seeded item's text, so an unrestricted
	// lexical search over it returns the whole population.
	visTerm = "visterm"
)

// The seeded conversations, plus one that has no rows.
var (
	visConvA1    = ConversationKey{Source: visSourceA, Scope: visScope1}
	visConvA2    = ConversationKey{Source: visSourceA, Scope: visScope2}
	visConvB1    = ConversationKey{Source: visSourceB, Scope: visScope1} // A1's scope under a second source
	visConvGhost = ConversationKey{Source: visSourceA, Scope: "vis-conv-ghost"}
)

// visItem is one seeded item and whether it has an active-model vector.
type visItem struct {
	coretype.Item
	Embedded bool
}

// visChunk is one seeded chunk: the row as the store reads it back (topic
// summary included) and the conversation it belongs to.
type visChunk struct {
	coretype.Chunk
	Key ConversationKey
}

// visFixture is a store seeded by seedVisStore.
type visFixture struct {
	S      *Store
	Ctx    context.Context
	Items  []visItem  // insertion order
	Chunks []visChunk // insertion order
	// Tags maps each annotated item ID to its one tag.
	Tags map[int64]string
}

// seedVisStore opens a fresh store with visModel active and seeds the
// items:
//
//	name          (source, scope)        vector  minute  text
//	a1-old        (A, conv-1)            yes     0       visterm + padding
//	a1-mid        (A, conv-1)            yes     1       visterm + padding
//	a1-unembedded (A, conv-1)            no      2       visterm + padding
//	a2            (A, conv-2)            yes     3       visterm visterm
//	a2-unembedded (A, conv-2)            no      4       visterm visterm
//	b1            (B, conv-1)            yes     5       visterm visterm
//	a-null-scope  (A, NULL)              yes     6       visterm visterm
//	a-empty-scope (A, empty string)      no      7       visterm visterm
//	b1-second     (B, conv-1)            no      8       visterm visterm
//
// and one chunk per seeded conversation, each with two constituents, a
// distinct text and topic summary, a chunk-kind vector at distance d from
// visChunkQuery(), and a tag on its first constituent:
//
//	chunk  constituents            d    text
//	a1     a1-old, a1-mid          0.3  visterm + padding + vischunka1
//	a2     a2, a2-unembedded       0    visterm visterm vischunka2
//	b1     b1, b1-second           0.1  visterm visterm vischunkb1
//
// a1-unembedded is in no chunk (a singleton).
//
// Conversation A1 is the oldest and its text is the longest, so every
// other item ranks above every A1 item both newest-first (browse) and by
// BM25 (lexical): a restriction to A1 that were applied after LIMIT would
// return nothing. The same holds for the chunks: chunk a1 ranks last both
// by BM25 and by vector distance. InsertItem stores an empty scope as
// NULL, so the a-empty-scope row is given an empty-string scope by a
// direct UPDATE.
func seedVisStore(t *testing.T) *visFixture {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, visModel); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	const (
		long  = visTerm + " padding padding padding padding padding padding padding padding"
		short = visTerm + " " + visTerm
	)
	rows := []struct {
		name, source, scope, text string
		embedded                  bool
	}{
		{"a1-old", visSourceA, visScope1, long, true},
		{"a1-mid", visSourceA, visScope1, long, true},
		{"a1-unembedded", visSourceA, visScope1, long, false},
		{"a2", visSourceA, visScope2, short, true},
		{"a2-unembedded", visSourceA, visScope2, short, false},
		{"b1", visSourceB, visScope1, short, true},
		{"a-null-scope", visSourceA, "", short, true},
		{"a-empty-scope", visSourceA, "vis-scope-to-blank", short, false},
		{"b1-second", visSourceB, visScope1, short, false},
	}
	base := time.Unix(1_700_000_000, 0).UTC()
	fx := &visFixture{S: s, Ctx: ctx, Tags: map[int64]string{}}
	for i, r := range rows {
		it, err := s.InsertItem(ctx, coretype.Item{
			Source:     r.source,
			ExternalID: "vis-" + r.name,
			Scope:      r.scope,
			Timestamp:  base.Add(time.Duration(i) * time.Minute),
			Author:     "vis-author",
			Text:       r.text,
		})
		if err != nil {
			t.Fatalf("InsertItem(%s): %v", r.name, err)
		}
		if r.name == "a-empty-scope" {
			if _, err := s.db.ExecContext(ctx, `UPDATE items SET scope = '' WHERE id = ?`, it.ID); err != nil {
				t.Fatalf("blank scope of %s: %v", r.name, err)
			}
			it.Scope = ""
		}
		if r.embedded {
			vec := make([]float32, EmbeddingDim)
			vec[i] = 1
			if err := s.WriteEmbedding(ctx, Embedding{
				ID: it.ID, Kind: EmbeddingKindItem, Source: it.Source, Scope: it.Scope,
				ModelID: visModel, Vector: vec,
			}); err != nil {
				t.Fatalf("WriteEmbedding(%s): %v", r.name, err)
			}
		}
		fx.Items = append(fx.Items, visItem{Item: it, Embedded: r.embedded})
	}

	byName := func(name string) coretype.Item {
		t.Helper()
		for _, it := range fx.Items {
			if it.ExternalID == "vis-"+name {
				return it.Item
			}
		}
		t.Fatalf("no seeded item %s", name)
		return coretype.Item{}
	}
	for _, c := range []struct {
		name         string
		key          ConversationKey
		constituents [2]string
		text         string
		distance     float32
	}{
		{"a1", visConvA1, [2]string{"a1-old", "a1-mid"}, long + " vischunka1", 0.3},
		{"a2", visConvA2, [2]string{"a2", "a2-unembedded"}, short + " vischunka2", 0},
		{"b1", visConvB1, [2]string{"b1", "b1-second"}, short + " vischunkb1", 0.1},
	} {
		first, second := byName(c.constituents[0]), byName(c.constituents[1])
		vec := visChunkQuery()
		vec[1] = c.distance
		ch, err := s.WriteChunk(ctx, ChunkWrite{
			Source:             c.key.Source,
			Scope:              c.key.Scope,
			ConstituentItemIDs: []int64{first.ID, second.ID},
			ChunkText:          c.text,
			TSStart:            first.Timestamp,
			TSEnd:              second.Timestamp,
			ModelID:            visModel,
			Vector:             vec,
		})
		if err != nil {
			t.Fatalf("WriteChunk(%s): %v", c.name, err)
		}
		ch.TopicSummary = "vis-summary-" + c.name
		if err := s.UpdateChunkTopicSummary(ctx, ch.ID, ch.TopicSummary); err != nil {
			t.Fatalf("UpdateChunkTopicSummary(%s): %v", c.name, err)
		}
		tag := "vis-tag-" + c.name
		if _, err := s.AttachAnnotations(ctx, first.ID, []string{tag}, nil); err != nil {
			t.Fatalf("AttachAnnotations(%s): %v", c.constituents[0], err)
		}
		fx.Tags[first.ID] = tag
		fx.Chunks = append(fx.Chunks, visChunk{Chunk: ch, Key: c.key})
	}
	return fx
}

// visChunkQuery is the query vector the seeded chunk vectors are placed
// around.
func visChunkQuery() []float32 {
	v := make([]float32, EmbeddingDim)
	v[0] = 1
	return v
}

// allIDs returns every seeded item ID, ascending.
func (fx *visFixture) allIDs() []int64 {
	ids := make([]int64, 0, len(fx.Items))
	for _, it := range fx.Items {
		ids = append(ids, it.ID)
	}
	return ids
}

// idsIn returns the IDs of the seeded items in the given conversations,
// ascending. A key matches an item by exact (source, scope); an item whose
// scope is empty belongs to no conversation and is never returned.
func (fx *visFixture) idsIn(keys ...ConversationKey) []int64 {
	ids := make([]int64, 0)
	for _, it := range fx.Items {
		if it.Scope != "" && slices.Contains(keys, ConversationKey{Source: it.Source, Scope: it.Scope}) {
			ids = append(ids, it.ID)
		}
	}
	return ids
}

// allChunkIDs returns every seeded chunk ID, ascending.
func (fx *visFixture) allChunkIDs() []int64 {
	ids := make([]int64, 0, len(fx.Chunks))
	for _, c := range fx.Chunks {
		ids = append(ids, c.ID)
	}
	return ids
}

// chunkIDsIn returns the IDs of the seeded chunks in the given
// conversations, ascending.
func (fx *visFixture) chunkIDsIn(keys ...ConversationKey) []int64 {
	ids := make([]int64, 0)
	for _, c := range fx.Chunks {
		if slices.Contains(keys, c.Key) {
			ids = append(ids, c.ID)
		}
	}
	return ids
}

// visRestrictionCase is one restriction shape the visibility tests cross
// every primitive with. visible is nil for an unrestricted case (the whole
// population), and otherwise lists the conversations the case must
// expose, which is not always the restriction's own key list.
type visRestrictionCase struct {
	name    string
	r       ConversationRestriction
	visible []ConversationKey
}

// visRestrictionCases returns every restriction shape: the unrestricted
// controls, restrictions to seeded conversations, and the shapes that
// admit nothing.
func visRestrictionCases() []visRestrictionCase {
	return []visRestrictionCase{
		{"unrestricted zero value", ConversationRestriction{}, nil},
		{"unrestricted", Unrestricted(), nil},
		{"restricted to one conversation", RestrictToConversations([]ConversationKey{visConvA1}), []ConversationKey{visConvA1}},
		{"restricted to two conversations", RestrictToConversations([]ConversationKey{visConvA1, visConvA2}), []ConversationKey{visConvA1, visConvA2}},
		{"restricted to same scope under another source", RestrictToConversations([]ConversationKey{visConvB1}), []ConversationKey{visConvB1}},
		{"restricted to nonexistent conversation", RestrictToConversations([]ConversationKey{visConvGhost}), []ConversationKey{}},
		{"restricted empty nil", RestrictToConversations(nil), []ConversationKey{}},
		{"restricted empty slice", RestrictToConversations([]ConversationKey{}), []ConversationKey{}},
		{"restricted to empty-scope key", RestrictToConversations([]ConversationKey{{Source: visSourceA, Scope: ""}}), []ConversationKey{}},
	}
}

// sortedVis returns ids sorted ascending, non-nil.
func sortedVis(ids []int64) []int64 {
	out := append(make([]int64, 0, len(ids)), ids...)
	slices.Sort(out)
	return out
}

// intersectVis returns the members of a that are also in b, ascending.
func intersectVis(a, b []int64) []int64 {
	out := make([]int64, 0)
	for _, id := range sortedVis(a) {
		if slices.Contains(b, id) {
			out = append(out, id)
		}
	}
	return out
}

func itemIDsVis(items []coretype.Item) []int64 {
	ids := make([]int64, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	return ids
}

func lexicalIDsVis(hits []LexicalHit) []int64 {
	ids := make([]int64, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.Item.ID)
	}
	return ids
}

// TestVisibilityItems_PrimitivesHonourRestriction crosses every item
// primitive with every restriction shape. Each case asserts the exact ID
// set returned (as a set; ordering is the primitive's own contract, pinned
// elsewhere), so an empty-match case fails if it returns any row.
func TestVisibilityItems_PrimitivesHonourRestriction(t *testing.T) {
	fx := seedVisStore(t)

	// Each primitive returns the IDs it yields under r. population is
	// what it yields unrestricted; a restricted result is that population
	// cut to the visible conversations.
	primitives := []struct {
		name       string
		population []int64
		run        func(t *testing.T, r ConversationRestriction) []int64
	}{
		{"ListItems", fx.allIDs(), func(t *testing.T, r ConversationRestriction) []int64 {
			items, err := fx.S.ListItems(fx.Ctx, ListFilter{Conversations: r})
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			return itemIDsVis(items)
		}},
		{"LexicalSearch", fx.allIDs(), func(t *testing.T, r ConversationRestriction) []int64 {
			hits, err := fx.S.LexicalSearch(fx.Ctx, visTerm, ListFilter{Conversations: r}, 0)
			if err != nil {
				t.Fatalf("LexicalSearch: %v", err)
			}
			return lexicalIDsVis(hits)
		}},
		{"LexicalSearchAny", fx.allIDs(), func(t *testing.T, r ConversationRestriction) []int64 {
			hits, err := fx.S.LexicalSearchAny(fx.Ctx, visTerm+" visabsent", ListFilter{Conversations: r}, 0)
			if err != nil {
				t.Fatalf("LexicalSearchAny: %v", err)
			}
			return lexicalIDsVis(hits)
		}},
		{"ForgetEnumeration", fx.idsIn(visConvA1), func(t *testing.T, r ConversationRestriction) []int64 {
			idents, err := fx.S.ListItemIdentifiersBySourceScopeWithin(fx.Ctx, visSourceA, visScope1, r)
			if err != nil {
				t.Fatalf("ListItemIdentifiersBySourceScopeWithin: %v", err)
			}
			ids := make([]int64, 0, len(idents))
			for _, id := range idents {
				ids = append(ids, id.ID)
			}
			return ids
		}},
	}

	restrictions := visRestrictionCases()

	for _, p := range primitives {
		for _, rc := range restrictions {
			t.Run(p.name+"/"+rc.name, func(t *testing.T) {
				if got, want := rc.r.IsRestricted(), rc.visible != nil; got != want {
					t.Fatalf("IsRestricted() = %v, want %v", got, want)
				}
				want := sortedVis(p.population)
				if rc.visible != nil {
					want = intersectVis(p.population, fx.idsIn(rc.visible...))
				}
				got := sortedVis(p.run(t, rc.r))
				if !slices.Equal(got, want) {
					t.Fatalf("IDs = %v, want %v", got, want)
				}
			})
		}
	}

	// CountItems is a total of the ListItems population: under every
	// restriction it equals the expected visible count and len(ListItems).
	for _, rc := range restrictions {
		t.Run("CountItems/"+rc.name, func(t *testing.T) {
			want := len(fx.Items)
			if rc.visible != nil {
				want = len(fx.idsIn(rc.visible...))
			}
			f := ListFilter{Conversations: rc.r}
			n, err := fx.S.CountItems(fx.Ctx, f)
			if err != nil {
				t.Fatalf("CountItems: %v", err)
			}
			items, err := fx.S.ListItems(fx.Ctx, f)
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			if n != int64(want) || n != int64(len(items)) {
				t.Fatalf("CountItems = %d, want %d (len(ListItems) = %d)", n, want, len(items))
			}
		})
	}
}

// TestVisibilityItems_ForgetEnumerationOfEmptyScope pins that the empty
// scope never matches a restriction even when it is the forget target
// itself: unrestricted, (A, empty scope) enumerates the empty-string-scope
// row; under a restriction naming (A, empty scope) it enumerates nothing.
func TestVisibilityItems_ForgetEnumerationOfEmptyScope(t *testing.T) {
	fx := seedVisStore(t)
	var blank int64
	for _, it := range fx.Items {
		if it.ExternalID == "vis-a-empty-scope" {
			blank = it.ID
		}
	}

	for _, tc := range []struct {
		name string
		r    ConversationRestriction
		want []int64
	}{
		{"unrestricted", Unrestricted(), []int64{blank}},
		{"restricted to empty-scope key", RestrictToConversations([]ConversationKey{{Source: visSourceA, Scope: ""}}), []int64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idents, err := fx.S.ListItemIdentifiersBySourceScopeWithin(fx.Ctx, visSourceA, "", tc.r)
			if err != nil {
				t.Fatalf("ListItemIdentifiersBySourceScopeWithin: %v", err)
			}
			got := make([]int64, 0, len(idents))
			for _, id := range idents {
				got = append(got, id.ID)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("IDs = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestVisibilityItems_RestrictionAppliesBeforeLimit pins that invisible
// rows never consume the limit: every non-A1 item ranks above every A1
// item, so a limit-1 read restricted to A1 must still return A1's top
// row. The unrestricted limit-1 read is checked first to prove the
// invisible rows really do outrank A1.
func TestVisibilityItems_RestrictionAppliesBeforeLimit(t *testing.T) {
	fx := seedVisStore(t)
	a1 := fx.idsIn(visConvA1)
	restrictA1 := RestrictToConversations([]ConversationKey{visConvA1})

	cases := []struct {
		name string
		run  func(t *testing.T, r ConversationRestriction, limit int) []int64
	}{
		{"ListItems", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			items, err := fx.S.ListItems(fx.Ctx, ListFilter{Conversations: r, Limit: limit})
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			return itemIDsVis(items)
		}},
		{"LexicalSearch", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			hits, err := fx.S.LexicalSearch(fx.Ctx, visTerm, ListFilter{Conversations: r}, limit)
			if err != nil {
				t.Fatalf("LexicalSearch: %v", err)
			}
			return lexicalIDsVis(hits)
		}},
		{"LexicalSearchAny", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			hits, err := fx.S.LexicalSearchAny(fx.Ctx, visTerm+" visabsent", ListFilter{Conversations: r}, limit)
			if err != nil {
				t.Fatalf("LexicalSearchAny: %v", err)
			}
			return lexicalIDsVis(hits)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			open := tc.run(t, Unrestricted(), 0)
			if len(open) <= len(a1) || slices.ContainsFunc(open[:len(open)-len(a1)], func(id int64) bool { return slices.Contains(a1, id) }) {
				t.Fatalf("fixture precondition: unrestricted ranking %v must put every A1 item %v last", open, a1)
			}
			full := tc.run(t, restrictA1, 0)
			got := tc.run(t, restrictA1, 1)
			if len(full) == 0 || !slices.Equal(got, full[:1]) || !slices.Contains(a1, got[0]) {
				t.Fatalf("restricted limit 1 = %v, want the head of the restricted ranking %v", got, full)
			}
		})
	}
}

// TestVisibilityItems_RestrictionAndsWithFilters pins that the restriction
// narrows the first-class filters rather than replacing them: a scope
// filter shared by A1 and B1 is cut to A1, and a source filter disjoint
// from the restriction yields nothing.
func TestVisibilityItems_RestrictionAndsWithFilters(t *testing.T) {
	fx := seedVisStore(t)
	restrictA1 := RestrictToConversations([]ConversationKey{visConvA1})

	for _, tc := range []struct {
		name string
		f    ListFilter
		want []int64
	}{
		{"scope filter cut to the restriction", ListFilter{Scope: visScope1, Conversations: restrictA1}, fx.idsIn(visConvA1)},
		{"source filter disjoint from the restriction", ListFilter{Source: visSourceB, Conversations: restrictA1}, []int64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items, err := fx.S.ListItems(fx.Ctx, tc.f)
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			if got := sortedVis(itemIDsVis(items)); !slices.Equal(got, tc.want) {
				t.Fatalf("ListItems IDs = %v, want %v", got, tc.want)
			}
			n, err := fx.S.CountItems(fx.Ctx, tc.f)
			if err != nil {
				t.Fatalf("CountItems: %v", err)
			}
			if n != int64(len(tc.want)) {
				t.Fatalf("CountItems = %d, want %d", n, len(tc.want))
			}
			hits, err := fx.S.LexicalSearch(fx.Ctx, visTerm, tc.f, 0)
			if err != nil {
				t.Fatalf("LexicalSearch: %v", err)
			}
			if got := sortedVis(lexicalIDsVis(hits)); !slices.Equal(got, tc.want) {
				t.Fatalf("LexicalSearch IDs = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestVisibilityItems_RestrictionCopiesKeys pins that the restriction owns
// its key set: changing the caller's slice afterwards does not change
// which rows it admits.
func TestVisibilityItems_RestrictionCopiesKeys(t *testing.T) {
	fx := seedVisStore(t)
	keys := []ConversationKey{visConvA1}
	r := RestrictToConversations(keys)
	keys[0] = visConvB1

	items, err := fx.S.ListItems(fx.Ctx, ListFilter{Conversations: r})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if got, want := sortedVis(itemIDsVis(items)), fx.idsIn(visConvA1); !slices.Equal(got, want) {
		t.Fatalf("IDs = %v, want %v (A1, the keys at construction)", got, want)
	}
}

// TestVisibilityItems_KNNEmptyCandidatesNeverUnconstrained pins that an
// empty candidate population (what a restricted-empty semantic leg
// collects) ranks nothing: nil and empty CandidateIDs without
// Unconstrained return zero hits and no error for both kinds, at any K,
// and before the active-model read, so an unset active model does not
// turn them into an error. The Unconstrained control proves each kind's
// population is non-empty, so a zero-hit result is the contract and not
// an empty table. Unconstrained alongside candidates is a usage error.
func TestVisibilityItems_KNNEmptyCandidatesNeverUnconstrained(t *testing.T) {
	fx := seedVisStore(t)

	// One chunk-kind vector over A1's embedded items, so the chunk
	// partition is populated too.
	a1 := fx.Items[:2]
	vec := make([]float32, EmbeddingDim)
	vec[0] = 1
	ch, err := fx.S.WriteChunk(fx.Ctx, ChunkWrite{
		Source:             visSourceA,
		Scope:              visScope1,
		ConstituentItemIDs: []int64{a1[0].ID, a1[1].ID},
		ChunkText:          a1[0].Text + "\n" + a1[1].Text,
		TSStart:            a1[0].Timestamp,
		TSEnd:              a1[1].Timestamp,
		ModelID:            visModel,
		Vector:             vec,
	})
	if err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	candidates := map[EmbeddingKind][]int64{
		EmbeddingKindItem:  {a1[0].ID},
		EmbeddingKindChunk: {ch.ID},
	}
	query := make([]float32, EmbeddingDim)
	query[0] = 1

	for _, kind := range []EmbeddingKind{EmbeddingKindItem, EmbeddingKindChunk} {
		t.Run(string(kind)+"/control unconstrained ranks the population", func(t *testing.T) {
			hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: query, Kind: kind, Unconstrained: true, K: 10})
			if err != nil {
				t.Fatalf("KNNSearch: %v", err)
			}
			if len(hits) == 0 {
				t.Fatalf("unconstrained KNN returned no hits; the %s partition must be populated", kind)
			}
		})
		t.Run(string(kind)+"/unconstrained with candidates errors", func(t *testing.T) {
			hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{
				Vector: query, Kind: kind, CandidateIDs: candidates[kind], Unconstrained: true, K: 10,
			})
			if err == nil || errors.Is(err, ErrActiveModelUnset) {
				t.Fatalf("KNNSearch err = %v (hits %v), want the mutually-exclusive usage error", err, hits)
			}
		})
		for _, c := range []struct {
			name       string
			candidates []int64
			k          int
		}{
			{"nil candidates", nil, 10},
			{"empty candidates", []int64{}, 10},
			{"empty candidates past vec0MaxK", []int64{}, vec0MaxK + 1},
		} {
			t.Run(string(kind)+"/"+c.name, func(t *testing.T) {
				hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: query, Kind: kind, CandidateIDs: c.candidates, K: c.k})
				if err != nil {
					t.Fatalf("KNNSearch: %v", err)
				}
				if hits == nil || len(hits) != 0 {
					t.Fatalf("hits = %#v, want an empty non-nil slice", hits)
				}
			})
		}
	}

	// With no active model, the empty-candidate return still wins: it
	// reads nothing. The Unconstrained control proves the model is unset.
	if err := fx.S.SetActiveModelID(fx.Ctx, ""); err != nil {
		t.Fatalf("clear active model: %v", err)
	}
	for _, kind := range []EmbeddingKind{EmbeddingKindItem, EmbeddingKindChunk} {
		t.Run(string(kind)+"/no active model/control unconstrained refuses", func(t *testing.T) {
			_, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: query, Kind: kind, Unconstrained: true, K: 10})
			if !errors.Is(err, ErrActiveModelUnset) {
				t.Fatalf("KNNSearch err = %v, want ErrActiveModelUnset", err)
			}
		})
		for _, c := range []struct {
			name       string
			candidates []int64
		}{
			{"nil candidates", nil},
			{"empty candidates", []int64{}},
		} {
			t.Run(string(kind)+"/no active model/"+c.name, func(t *testing.T) {
				hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: query, Kind: kind, CandidateIDs: c.candidates, K: 10})
				if err != nil {
					t.Fatalf("KNNSearch: %v", err)
				}
				if hits == nil || len(hits) != 0 {
					t.Fatalf("hits = %#v, want an empty non-nil slice", hits)
				}
			})
		}
	}
}

// visBulkFixture is a store seeded by seedVisBulkStore.
type visBulkFixture struct {
	S   *Store
	Ctx context.Context
	// Ranked is every visible embedded item, nearest to visBulkQuery()
	// first.
	Ranked []int64
	// Pending is the visible items with no vector.
	Pending []int64
	// Invisible is every item outside visConvA1, each with a vector on the
	// query vector itself.
	Invisible []int64
}

// visBulkQuery is the query vector of the bulk fixture.
func visBulkQuery() []float32 {
	v := make([]float32, EmbeddingDim)
	v[0] = 1
	return v
}

// seedVisBulkStore opens a fresh store with visModel active and seeds
// visible embedded items in conversation A1 (visible, more than vec0MaxK
// when visible > vec0MaxK), three unembedded A1 items, and invisible
// embedded items split between B1 (A1's scope under another source) and
// A2.
//
// The visible item with rank r sits at distance (r+1)/1000 from the
// query; rank is scrambled against ID order (7919 is prime and coprime to
// the visible counts used), so neither ID nor insertion order passes for
// rank order. Every invisible item sits on the query vector itself, so a
// KNN statement that lost the candidate constraint would return them
// first.
//
// Seeding is batched: the items go in one transaction (insertItemTx), and
// the vectors are written the way an upgrade does, under visModel while a
// staging model is active, then visModel is flipped active. One
// InsertItem or WriteEmbedding per row would cost thousands of commits.
func seedVisBulkStore(t *testing.T, visible, invisible int) *visBulkFixture {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, visModel+"-staging"); err != nil {
		t.Fatalf("SetActiveModelID(staging): %v", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	base := time.Unix(1_700_000_000, 0).UTC()
	n := 0
	insert := func(key ConversationKey, name string) coretype.Item {
		t.Helper()
		it, err := s.insertItemTx(ctx, tx, coretype.Item{
			Source:     key.Source,
			ExternalID: "vis-bulk-" + name,
			Scope:      key.Scope,
			Timestamp:  base.Add(time.Duration(n) * time.Second),
			Author:     "vis-author",
			Text:       visTerm + " bulk " + name,
		})
		if err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
		n++
		return it
	}

	fx := &visBulkFixture{S: s, Ctx: ctx, Ranked: make([]int64, visible)}
	entries := make([]UpgradeEmbedding, 0, visible+invisible)
	for i := range visible {
		it := insert(visConvA1, "visible-"+strconv.Itoa(i))
		r := i * 7919 % visible
		fx.Ranked[r] = it.ID
		v := visBulkQuery()
		v[1] = float32(r+1) / 1000
		entries = append(entries, UpgradeEmbedding{Kind: EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Text: it.Text, Vector: v})
	}
	for i := range 3 {
		fx.Pending = append(fx.Pending, insert(visConvA1, "pending-"+strconv.Itoa(i)).ID)
	}
	for i := range invisible {
		key := visConvB1
		if i%2 == 1 {
			key = visConvA2
		}
		it := insert(key, "invisible-"+strconv.Itoa(i))
		fx.Invisible = append(fx.Invisible, it.ID)
		entries = append(entries, UpgradeEmbedding{Kind: EmbeddingKindItem, ID: it.ID, Source: it.Source, Scope: it.Scope, Text: it.Text, Vector: visBulkQuery()})
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	if skipped, err := s.WriteUpgradeEmbeddings(ctx, visModel, entries); err != nil || skipped != 0 {
		t.Fatalf("WriteUpgradeEmbeddings = (skipped %d, %v); want (0, nil)", skipped, err)
	}
	if err := s.SetActiveModelID(ctx, visModel); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	return fx
}

// TestVisibilityItems_RestrictedKNNPagesPastVec0MaxK is b.e4t under
// restriction: the semantic leg's restricted read over more than vec0MaxK
// visible embedded items. The candidate set is what the leg collects,
// ListItems under the restriction; the KNN over it must page across vec0
// statements within the visible population. Every K row returns the exact
// top-K of the visible ranking, each item once, and no invisible item,
// though every invisible item is nearer the query than every visible one.
// The unrestricted control proves the invisible items are embedded and
// rank first.
func TestVisibilityItems_RestrictedKNNPagesPastVec0MaxK(t *testing.T) {
	const visible = vec0MaxK + 104
	fx := seedVisBulkStore(t, visible, 40)

	items, err := fx.S.ListItems(fx.Ctx, ListFilter{Conversations: RestrictToConversations([]ConversationKey{visConvA1})})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	candidates := itemIDsVis(items)
	if want := sortedVis(slices.Concat(fx.Ranked, fx.Pending)); !slices.Equal(sortedVis(candidates), want) {
		t.Fatalf("restricted candidate set has %d IDs, want the %d visible items", len(candidates), len(want))
	}

	t.Run("control: unrestricted the invisible items rank first", func(t *testing.T) {
		all, err := fx.S.ListItems(fx.Ctx, ListFilter{})
		if err != nil {
			t.Fatalf("ListItems: %v", err)
		}
		hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: visBulkQuery(), Kind: EmbeddingKindItem, CandidateIDs: itemIDsVis(all), K: len(fx.Invisible)})
		if err != nil {
			t.Fatalf("KNNSearch: %v", err)
		}
		got := make([]int64, 0, len(hits))
		for _, h := range hits {
			got = append(got, h.ID)
		}
		if !slices.Equal(sortedVis(got), sortedVis(fx.Invisible)) {
			t.Fatalf("unrestricted top %d = %v, want every invisible item %v", len(fx.Invisible), sortedVis(got), sortedVis(fx.Invisible))
		}
	})

	for _, tc := range []struct {
		name string
		k    int
		want []int64
	}{
		{"premise: k at the limit returns the visible top-k in one statement", vec0MaxK, fx.Ranked[:vec0MaxK]},
		{"k one past the limit returns the visible top-k", vec0MaxK + 1, fx.Ranked[:vec0MaxK+1]},
		{"k equal to the visible embedded count returns all of it", visible, fx.Ranked},
		{"k at the max int returns every visible embedded item", math.MaxInt, fx.Ranked},
	} {
		t.Run("KNNSearch/"+tc.name, func(t *testing.T) {
			hits, err := fx.S.KNNSearch(fx.Ctx, KNNQuery{Vector: visBulkQuery(), Kind: EmbeddingKindItem, CandidateIDs: candidates, K: tc.k})
			if err != nil {
				t.Fatalf("KNNSearch(K=%d): %v", tc.k, err)
			}
			got := make([]int64, 0, len(hits))
			for _, h := range hits {
				got = append(got, h.ID)
			}
			if d := rankDiffMID(got, tc.want); d != "" {
				t.Fatalf("KNNSearch(K=%d): %s", tc.k, d)
			}
		})
	}

	// SemanticSearch is the call the semantic leg makes; at the K a
	// max_total of the max int produces it returns the same visible set.
	t.Run("SemanticSearch/k at the max int returns every visible embedded item", func(t *testing.T) {
		hits, err := fx.S.SemanticSearch(fx.Ctx, SemanticQuery{Vector: visBulkQuery(), CandidateIDs: candidates, K: math.MaxInt})
		if err != nil {
			t.Fatalf("SemanticSearch: %v", err)
		}
		got := make([]int64, 0, len(hits))
		for _, h := range hits {
			got = append(got, h.ID)
		}
		if d := rankDiffMID(got, fx.Ranked); d != "" {
			t.Fatalf("SemanticSearch: %s", d)
		}
	})
}

// visNoSuchItemID is an item ID no seeded row has, and visNoSuchExternalID
// an external ID no seeded row has under any source.
const (
	visNoSuchItemID     int64 = 1 << 40
	visNoSuchExternalID       = "vis-no-such-item"
)

// itemVis returns the seeded item with the given seedVisStore row name.
func (fx *visFixture) itemVis(t *testing.T, name string) coretype.Item {
	t.Helper()
	for _, it := range fx.Items {
		if it.ExternalID == "vis-"+name {
			return it.Item
		}
	}
	t.Fatalf("no seeded item %s", name)
	return coretype.Item{}
}

// visAnnRow is one annotations row as stored.
type visAnnRow struct {
	ID, ItemID int64
	Kind, Key  string
	Value      sql.NullString
	AttachedAt int64
}

// annotationRowsVis returns every annotations row (tags and key/value
// entries alike; the table holds both) by ID, read straight from the
// table, with no restriction.
func annotationRowsVis(t *testing.T, fx *visFixture) []visAnnRow {
	t.Helper()
	rows, err := fx.S.db.QueryContext(fx.Ctx, `SELECT id, item_id, kind, key, value, attached_at FROM annotations ORDER BY id`)
	if err != nil {
		t.Fatalf("read annotations: %v", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]visAnnRow, 0)
	for rows.Next() {
		var r visAnnRow
		if err := rows.Scan(&r.ID, &r.ItemID, &r.Kind, &r.Key, &r.Value, &r.AttachedAt); err != nil {
			t.Fatalf("scan annotation: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read annotations: %v", err)
	}
	return out
}

// visibleUnder reports whether the seeded item id is visible under a case
// exposing visible (nil: unrestricted, every seeded item).
func (fx *visFixture) visibleUnder(id int64, visible []ConversationKey) bool {
	if visible == nil {
		return slices.Contains(fx.allIDs(), id)
	}
	return slices.Contains(fx.idsIn(visible...), id)
}

// TestVisibilityItems_AttachAnnotationsWithinHonoursRestriction crosses the
// attach primitive with every restriction shape and every seeded item, plus
// a nonexistent item ID. AttachAnnotations (the restriction-free call) is
// the control row.
//
// Each attach carries a fresh tag and a fresh key/value entry, and, for an
// item that already has a tag, that tag first. An invisible item returns
// ErrNotFound with the nonexistent item's exact text, a zero result (not an
// Existed outcome for the tag it already has), and leaves the annotations
// table row-for-row unchanged. A visible item gets exactly the fresh tag and
// entry rows, stamped by the store clock, and Existed for its existing tag.
func TestVisibilityItems_AttachAnnotationsWithinHonoursRestriction(t *testing.T) {
	fx := seedVisStore(t)
	attachedAt := time.Unix(1_800_000_000, 0).UTC()
	fx.S.SetClock(func() time.Time { return attachedAt })

	_, notFound := fx.S.AttachAnnotations(fx.Ctx, visNoSuchItemID, []string{"vis-probe"}, nil)
	if !errors.Is(notFound, ErrNotFound) {
		t.Fatalf("AttachAnnotations(nonexistent) err = %v, want ErrNotFound", notFound)
	}

	type attachFunc func(itemID int64, tags []string, entries []AnnotationEntry) (AttachAnnotationsResult, error)
	cases := []struct {
		name    string
		visible []ConversationKey
		attach  attachFunc
	}{
		{"AttachAnnotations", nil, func(id int64, tags []string, entries []AnnotationEntry) (AttachAnnotationsResult, error) {
			return fx.S.AttachAnnotations(fx.Ctx, id, tags, entries)
		}},
	}
	for _, rc := range visRestrictionCases() {
		cases = append(cases, struct {
			name    string
			visible []ConversationKey
			attach  attachFunc
		}{"AttachAnnotationsWithin/" + rc.name, rc.visible, func(id int64, tags []string, entries []AnnotationEntry) (AttachAnnotationsResult, error) {
			return fx.S.AttachAnnotationsWithin(fx.Ctx, id, tags, entries, rc.r)
		}})
	}

	type target struct {
		name string
		id   int64
	}
	targets := []target{{"nonexistent item", visNoSuchItemID}}
	for _, it := range fx.Items {
		targets = append(targets, target{it.ExternalID, it.ID})
	}

	n := 0
	for _, c := range cases {
		for _, tg := range targets {
			n++
			fresh := fmt.Sprintf("vis-attach-%d", n)
			t.Run(c.name+"/"+tg.name, func(t *testing.T) {
				tags := []string{fresh}
				wantTags := []AttachOutcome{{}}
				if existing, ok := fx.Tags[tg.id]; ok {
					tags = []string{existing, fresh}
					wantTags = []AttachOutcome{{Existed: true}, {}}
				}
				entries := []AnnotationEntry{{Key: "vis-attach-key", Value: fresh}}

				before := annotationRowsVis(t, fx)
				res, err := c.attach(tg.id, tags, entries)
				after := annotationRowsVis(t, fx)

				if !fx.visibleUnder(tg.id, c.visible) {
					if !errors.Is(err, ErrNotFound) || err.Error() != notFound.Error() {
						t.Fatalf("err = %v, want ErrNotFound with the nonexistent item's text %q", err, notFound)
					}
					if res.TagOutcomes != nil || res.EntryOutcomes != nil {
						t.Fatalf("result = %+v, want the zero result", res)
					}
					if !slices.Equal(after, before) {
						t.Fatalf("annotations changed by a refused attach:\nbefore %+v\nafter  %+v", before, after)
					}
					return
				}

				if err != nil {
					t.Fatalf("attach: %v", err)
				}
				if !slices.Equal(res.TagOutcomes, wantTags) || !slices.Equal(res.EntryOutcomes, []AttachOutcome{{}}) {
					t.Fatalf("outcomes = %+v, want tags %+v and one new entry", res, wantTags)
				}
				if len(after) != len(before)+2 || !slices.Equal(after[:len(before)], before) {
					t.Fatalf("annotations: before %+v, after %+v; want exactly two rows appended", before, after)
				}
				added := after[len(before):]
				want := []visAnnRow{
					{ID: added[0].ID, ItemID: tg.id, Kind: "tag", Key: fresh, AttachedAt: attachedAt.Unix()},
					{ID: added[1].ID, ItemID: tg.id, Kind: "kv", Key: "vis-attach-key", Value: sql.NullString{String: fresh, Valid: true}, AttachedAt: attachedAt.Unix()},
				}
				if !slices.Equal(added, want) {
					t.Fatalf("appended rows = %+v, want %+v", added, want)
				}
			})
		}
	}
}

// TestVisibilityItems_LookupItemByExternalIDWithinHonoursRestriction
// crosses the external-ID lookup with every restriction shape and every
// seeded item, plus a nonexistent external ID and a seeded external ID under
// the other source. LookupItemByExternalID (the restriction-free call) is
// the control row. A visible item comes back as seeded; an invisible one,
// including the NULL- and empty-scope items under every restriction, gives
// a zero item and ErrNotFound with the nonexistent external ID's exact text.
func TestVisibilityItems_LookupItemByExternalIDWithinHonoursRestriction(t *testing.T) {
	fx := seedVisStore(t)

	_, notFound := fx.S.LookupItemByExternalID(fx.Ctx, visSourceA, visNoSuchExternalID)
	if !errors.Is(notFound, ErrNotFound) {
		t.Fatalf("LookupItemByExternalID(nonexistent) err = %v, want ErrNotFound", notFound)
	}

	type lookupFunc func(source, externalID string) (coretype.Item, error)
	cases := []struct {
		name    string
		visible []ConversationKey
		lookup  lookupFunc
	}{
		{"LookupItemByExternalID", nil, func(source, externalID string) (coretype.Item, error) {
			return fx.S.LookupItemByExternalID(fx.Ctx, source, externalID)
		}},
	}
	for _, rc := range visRestrictionCases() {
		cases = append(cases, struct {
			name    string
			visible []ConversationKey
			lookup  lookupFunc
		}{"LookupItemByExternalIDWithin/" + rc.name, rc.visible, func(source, externalID string) (coretype.Item, error) {
			return fx.S.LookupItemByExternalIDWithin(fx.Ctx, source, externalID, rc.r)
		}})
	}

	type target struct {
		name, source, externalID string
		id                       int64 // 0: no such item
	}
	targets := []target{
		{"nonexistent external ID", visSourceA, visNoSuchExternalID, 0},
		{"external ID under the other source", visSourceB, fx.itemVis(t, "a1-old").ExternalID, 0},
	}
	for _, it := range fx.Items {
		targets = append(targets, target{it.ExternalID, string(it.Source), it.ExternalID, it.ID})
	}

	for _, c := range cases {
		for _, tg := range targets {
			t.Run(c.name+"/"+tg.name, func(t *testing.T) {
				got, err := c.lookup(tg.source, tg.externalID)
				if tg.id == 0 || !fx.visibleUnder(tg.id, c.visible) {
					if !errors.Is(err, ErrNotFound) || err.Error() != notFound.Error() {
						t.Fatalf("err = %v, want ErrNotFound with the nonexistent external ID's text %q", err, notFound)
					}
					if got.ID != 0 || got.ExternalID != "" || got.Text != "" {
						t.Fatalf("item = %+v, want the zero item", got)
					}
					return
				}
				if err != nil {
					t.Fatalf("lookup: %v", err)
				}
				for _, it := range fx.Items {
					if it.ID != tg.id {
						continue
					}
					if got.ID != it.ID || got.Source != it.Source || got.ExternalID != it.ExternalID || got.Scope != it.Scope || got.Text != it.Text {
						t.Fatalf("item = %+v, want seeded %+v", got, it.Item)
					}
				}
			})
		}
	}
}

// TestVisibilityItems_AttachProbeSharesWriteTransaction pins that the
// attach's visibility probe runs inside its write transaction, not before
// it. A concurrent writer holds the write lock while it moves a1-mid (an
// untagged A1 item) to conversation A2, and commits only once the attach,
// restricted to A1, is waiting on the lock: a1-mid is visible in the
// committed state when the attach starts and invisible once it can write.
// A probe made before the transaction would read A1 and then write onto an
// item that is no longer visible; the probe inside it reads A2, refuses
// with ErrNotFound, and the annotations table is unchanged.
func TestVisibilityItems_AttachProbeSharesWriteTransaction(t *testing.T) {
	fx := seedVisStore(t)
	mid := fx.itemVis(t, "a1-mid")
	before := annotationRowsVis(t, fx)

	mover, err := fx.S.db.BeginTx(fx.Ctx, nil)
	if err != nil {
		t.Fatalf("begin mover: %v", err)
	}
	defer func() { _ = mover.Rollback() }()
	if _, err := mover.ExecContext(fx.Ctx, `UPDATE items SET scope = ? WHERE id = ?`, visScope2, mid.ID); err != nil {
		t.Fatalf("move a1-mid: %v", err)
	}

	type attachResult struct {
		res AttachAnnotationsResult
		err error
	}
	done := make(chan attachResult, 1)
	go func() {
		res, err := fx.S.AttachAnnotationsWithin(fx.Ctx, mid.ID,
			[]string{"vis-toctou"}, []AnnotationEntry{{Key: "vis-toctou", Value: "v"}},
			RestrictToConversations([]ConversationKey{visConvA1}))
		done <- attachResult{res, err}
	}()

	// The mover holds one connection; the attach holds a second while it
	// waits on the write lock (busy timeout), so it is blocked once two are
	// in use. Poll, bounded well inside the busy timeout.
	deadline := time.Now().Add(BusyTimeout / 2)
	for fx.S.db.Stats().InUse < 2 {
		select {
		case r := <-done:
			t.Fatalf("attach finished (%+v, %v) before the mover committed; it must wait on the write lock", r.res, r.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("attach never took a connection to wait on the write lock")
		}
		time.Sleep(time.Millisecond)
	}
	if err := mover.Commit(); err != nil {
		t.Fatalf("commit mover: %v", err)
	}

	var r attachResult
	select {
	case r = <-done:
	case <-time.After(2 * BusyTimeout):
		t.Fatalf("attach did not return after the mover committed")
	}
	if !errors.Is(r.err, ErrNotFound) {
		t.Fatalf("attach err = %v (result %+v), want ErrNotFound: the probe must see the committed move", r.err, r.res)
	}
	if after := annotationRowsVis(t, fx); !slices.Equal(after, before) {
		t.Fatalf("annotations changed by a refused attach:\nbefore %+v\nafter  %+v", before, after)
	}
}

// visOrderItem is one item of the order fixture as the oracle models it.
type visOrderItem struct {
	ID     int64
	Source string
	Scope  string // "" is NULL: no conversation
	TS     int64  // unix seconds, as stored
	Author string
}

// The order fixture's third scope exists under visSourceA only, so a key
// naming it under visSourceB matches nothing.
const visScope3 = "vis-conv-3"

// visOrderAuthors are the order fixture's authors.
var visOrderAuthors = []string{"vis-author-x", "vis-author-y", "vis-author-z"}

// visOrderBase is the order fixture's earliest timestamp.
var visOrderBase = time.Unix(1_700_000_000, 0).UTC()

// seedVisOrderStore opens a fresh store with 120 items over five
// conversations (A1, A2, A3, B1, B2) plus NULL-scope items, in one
// transaction. Timestamps take only 13 distinct minutes and are scrambled
// against insertion (ID) order, so the browse order's timestamp ties are
// broken by ID throughout and neither ID nor insertion order passes for
// it. It returns the store and the oracle's model of every item.
func seedVisOrderStore(t *testing.T) (*Store, []visOrderItem) {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	keys := []ConversationKey{
		visConvA1, visConvA2, {Source: visSourceA, Scope: visScope3},
		visConvB1, {Source: visSourceB, Scope: visScope2},
		{Source: visSourceA}, // NULL scope
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	model := make([]visOrderItem, 0, 120)
	for i := range 120 {
		k := keys[(i*7)%len(keys)]
		ts := visOrderBase.Add(time.Duration((i*37)%13) * time.Minute)
		it, err := s.insertItemTx(ctx, tx, coretype.Item{
			Source:     k.Source,
			ExternalID: "vis-order-" + strconv.Itoa(i),
			Scope:      k.Scope,
			Timestamp:  ts,
			Author:     visOrderAuthors[(i*5)%len(visOrderAuthors)],
			Text:       visTerm + " order " + strconv.Itoa(i),
		})
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		model = append(model, visOrderItem{ID: it.ID, Source: k.Source, Scope: k.Scope, TS: ts.Unix(), Author: it.Author})
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return s, model
}

// visOrderOracle filters model by f's first-class predicates and, when
// visible is non-nil, by conversation, independently of the store's SQL,
// and returns the IDs in browse order (timestamp DESC, ID DESC), cut to
// f.Limit when it is positive.
func visOrderOracle(model []visOrderItem, f ListFilter, visible []ConversationKey) []int64 {
	var keep []visOrderItem
	for _, it := range model {
		switch {
		case f.Source != "" && it.Source != f.Source,
			f.Scope != "" && it.Scope != f.Scope,
			!f.After.IsZero() && it.TS < f.After.Unix(),
			!f.Before.IsZero() && it.TS > f.Before.Unix(),
			f.Author != "" && it.Author != f.Author,
			visible != nil && (it.Scope == "" || !slices.Contains(visible, ConversationKey{Source: it.Source, Scope: it.Scope})):
			continue
		}
		keep = append(keep, it)
	}
	slices.SortFunc(keep, func(a, b visOrderItem) int {
		if a.TS != b.TS {
			return int(b.TS - a.TS)
		}
		return int(b.ID - a.ID)
	})
	ids := make([]int64, 0, len(keep))
	for _, it := range keep {
		ids = append(ids, it.ID)
	}
	if f.Limit > 0 && len(ids) > f.Limit {
		ids = ids[:f.Limit]
	}
	return ids
}

// TestVisibilityItems_RestrictedBrowseMatchesFilteredOpenOrder pins the
// restricted browse page and total (migration 010's index and counts)
// to an independent oracle: for every restriction shape (the
// unrestricted control, empty, all, partial, duplicated keys, and keys of
// another source or of no conversation), every first-class filter
// (including the time and author filters, whose restricted count falls
// back from the per-conversation counts to the items count) and every
// limit, ListItems returns exactly the oracle's rows in browse order and
// CountItems its unlimited total. A browse cursor resumes inside a page
// fetched with a deeper limit (core's pagination engine), so the limits
// cover the cursor pages: each limit's page must be the head of the
// order. The matrix runs again after deletes (a forgotten conversation
// among them) and moves between conversations, so the counts the total
// reads are checked after the writes that change them.
func TestVisibilityItems_RestrictedBrowseMatchesFilteredOpenOrder(t *testing.T) {
	s, model := seedVisOrderStore(t)
	ctx := context.Background()
	convA3 := ConversationKey{Source: visSourceA, Scope: visScope3}
	convB2 := ConversationKey{Source: visSourceB, Scope: visScope2}
	every := []ConversationKey{visConvA1, visConvA2, convA3, visConvB1, convB2}

	restrictions := []struct {
		name    string
		r       ConversationRestriction
		visible []ConversationKey // nil: unrestricted
	}{
		{"unrestricted", Unrestricted(), nil},
		{"empty", RestrictToConversations(nil), []ConversationKey{}},
		{"every conversation", RestrictToConversations(every), every},
		{"partial", RestrictToConversations([]ConversationKey{visConvA1, convB2}), []ConversationKey{visConvA1, convB2}},
		{"duplicated keys", RestrictToConversations([]ConversationKey{visConvA1, convB2, visConvA1, convB2, visConvA1}), []ConversationKey{visConvA1, convB2}},
		{"keys of another source and of no conversation", RestrictToConversations([]ConversationKey{
			{Source: visSourceB, Scope: visScope3}, {Source: "vis-src-none", Scope: visScope1}, visConvGhost,
			{Source: visSourceA, Scope: ""}, visConvA2,
		}), []ConversationKey{visConvA2}},
	}
	at := func(min int) time.Time { return visOrderBase.Add(time.Duration(min) * time.Minute) }
	filters := []struct {
		name string
		f    ListFilter
	}{
		{"no filter", ListFilter{}},
		{"source", ListFilter{Source: visSourceA}},
		{"scope", ListFilter{Scope: visScope1}},
		{"source and scope", ListFilter{Source: visSourceB, Scope: visScope2}},
		{"after", ListFilter{After: at(6)}},
		{"before", ListFilter{Before: at(4)}},
		{"window", ListFilter{After: at(3), Before: at(9)}},
		{"author", ListFilter{Author: visOrderAuthors[1]}},
		{"scope and after", ListFilter{Scope: visScope2, After: at(5)}},
		{"author and source", ListFilter{Author: visOrderAuthors[2], Source: visSourceA}},
	}
	limits := []int{0, 1, 2, 3, 7, 16, 40, 119, 120, 1000}

	runMatrix := func(t *testing.T, model []visOrderItem) {
		t.Helper()
		for _, rc := range restrictions {
			for _, fc := range filters {
				t.Run(rc.name+"/"+fc.name, func(t *testing.T) {
					f := fc.f
					f.Conversations = rc.r
					all := visOrderOracle(model, f, rc.visible)
					n, err := s.CountItems(ctx, f)
					if err != nil {
						t.Fatalf("CountItems: %v", err)
					}
					if n != int64(len(all)) {
						t.Errorf("CountItems = %d, want %d", n, len(all))
					}
					for _, limit := range limits {
						f.Limit = limit
						items, err := s.ListItems(ctx, f)
						if err != nil {
							t.Fatalf("ListItems(limit %d): %v", limit, err)
						}
						if got, want := itemIDsVis(items), visOrderOracle(model, f, rc.visible); !slices.Equal(got, want) {
							t.Errorf("ListItems(limit %d) = %v, want %v", limit, got, want)
						}
					}
				})
			}
		}
	}

	t.Run("seeded", func(t *testing.T) { runMatrix(t, model) })

	// Forget A1, delete two more items, and move one item from A2 to B2
	// and another from B1 to no conversation.
	var forgotten []int64
	for _, it := range model {
		if it.Source == visConvA1.Source && it.Scope == visConvA1.Scope {
			forgotten = append(forgotten, it.ID)
		}
	}
	forgotten = append(forgotten, model[1].ID, model[2].ID)
	for _, id := range forgotten {
		if err := s.PropagateDelete(ctx, DeletePropagation{ItemID: id}); err != nil {
			t.Fatalf("PropagateDelete(%d): %v", id, err)
		}
	}
	model = slices.DeleteFunc(model, func(it visOrderItem) bool { return slices.Contains(forgotten, it.ID) })
	moves := []struct {
		from, to ConversationKey
	}{{visConvA2, convB2}, {visConvB1, ConversationKey{Source: visSourceB}}}
	for _, mv := range moves {
		i := slices.IndexFunc(model, func(it visOrderItem) bool { return it.Source == mv.from.Source && it.Scope == mv.from.Scope })
		var scope any = mv.to.Scope
		if mv.to.Scope == "" {
			scope = nil
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE items SET source = ?, scope = ? WHERE id = ?`, mv.to.Source, scope, model[i].ID); err != nil {
			t.Fatalf("move item %d: %v", model[i].ID, err)
		}
		model[i].Source, model[i].Scope = mv.to.Source, mv.to.Scope
	}
	t.Run("after deletes and moves", func(t *testing.T) { runMatrix(t, model) })
}
