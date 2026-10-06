package store

// Store-level visibility contract on the chunk primitives (SR-12.4 items
// 6-8; Epic 8 t1.4oh.9c).
//
// Scope: ConversationRestriction as applied by the store reads of the
// chunk legs: ListChunkIDs (the chunk semantic leg's candidate set, ranked
// by SemanticSearchChunks), LexicalSearchChunks, ChunksByIDsWithin,
// ReadDirectChunkSnapshot (with and without annotations),
// ReadChunkifySnapshot, and the restriction ConstituentFilter carries per
// constituent. Pinned here:
//
//   - a chunk is visible if and only if its own conversation is: the
//     unrestricted controls return every chunk, a restriction returns its
//     conversations' chunks, and a restriction naming a nonexistent
//     conversation, or no conversation, returns zero rows;
//   - the hydration primitives, handed invisible chunk IDs or invisible hit
//     IDs directly, return no invisible chunk, constituent, text, topic
//     summary or annotation, and never hydrate an invisible item even when
//     a stored chunk names one (a corrupt store);
//   - ConstituentFilter's restriction is checked per constituent and
//     intersects with the chunk-level restriction, the first-class
//     predicates and ItemIDs, never overriding them; a present but empty
//     ItemIDs admits nothing on both primitives that take one;
//   - an invisible chunk ranked above every visible chunk never takes the
//     lexical LIMIT or the semantic top-k slot;
//   - constituentExists keeps its constituent-driven join under a
//     restriction.
//
// Not here: ConstituentFilter's unrestricted query plans and bind-limit
// coverage (chunk_constituent_filter_test.go), the empty KNN candidate
// contract (visibility_items_test.go), and the core chunk legs per mode and
// decision (internal/core/visibility_test.go).
//
// Fixture: seedVisStore (visibility_items_test.go), which seeds one
// two-item chunk per seeded conversation, each with a topic summary and a
// tagged constituent.

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
)

// visChunkObs is what a chunk primitive returned, normalised for
// comparison.
type visChunkObs struct {
	// ids is every chunk ID returned (duplicates kept).
	ids []int64
	// chunks is the hydrated chunk rows by chunk ID; nil when the
	// primitive hydrates no chunk rows.
	chunks map[int64]*coretype.Chunk
	// items is the hydrated items by item ID; nil when the primitive
	// hydrates no items.
	items map[int64]coretype.Item
	// annotated reports whether items were read with annotations.
	annotated bool
}

func chunkLexicalIDsVis(hits []ChunkLexicalHit) []int64 {
	ids := make([]int64, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.ChunkID)
	}
	return ids
}

func chunkSemanticIDsVis(hits []ChunkSemanticHit) []int64 {
	ids := make([]int64, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.ChunkID)
	}
	return ids
}

// checkVisChunkObs asserts obs holds exactly the chunks want (chunk IDs)
// and nothing of any other seeded chunk: the returned IDs, the hydrated
// rows (equal to the seeded rows, topic summary included), the hydrated
// items (exactly the constituents of the wanted chunks, with their tags
// when read with annotations) and, explicitly, no text, topic summary or
// constituent of an unwanted chunk.
func checkVisChunkObs(t *testing.T, fx *visFixture, obs visChunkObs, want []int64) {
	t.Helper()
	if got := sortedVis(obs.ids); !slices.Equal(got, sortedVis(want)) {
		t.Fatalf("chunk IDs = %v, want %v", got, sortedVis(want))
	}
	if obs.chunks != nil {
		for _, c := range fx.Chunks {
			got, ok := obs.chunks[c.ID]
			if ok != slices.Contains(want, c.ID) {
				t.Fatalf("chunk %d (%v) returned = %v, want %v", c.ID, c.Key, ok, !ok)
			}
			if ok && !reflect.DeepEqual(*got, c.Chunk) {
				t.Fatalf("chunk %d = %+v, want %+v", c.ID, *got, c.Chunk)
			}
		}
		if len(obs.chunks) != len(want) {
			t.Fatalf("returned %d chunk rows, want %d", len(obs.chunks), len(want))
		}
	}
	wantItems := make([]int64, 0)
	for _, c := range fx.Chunks {
		if slices.Contains(want, c.ID) {
			wantItems = append(wantItems, c.ConstituentItemIDs...)
		}
	}
	if obs.items != nil {
		got := make([]int64, 0, len(obs.items))
		for id := range obs.items {
			got = append(got, id)
		}
		if !slices.Equal(sortedVis(got), sortedVis(wantItems)) {
			t.Fatalf("hydrated items = %v, want %v", sortedVis(got), sortedVis(wantItems))
		}
		for _, seeded := range fx.Items {
			it, ok := obs.items[seeded.ID]
			if !ok {
				continue
			}
			if it.Text != seeded.Text || it.Source != seeded.Source || it.Scope != seeded.Scope {
				t.Fatalf("item %d = (%s, %s, %q), want (%s, %s, %q)", it.ID, it.Source, it.Scope, it.Text, seeded.Source, seeded.Scope, seeded.Text)
			}
			var tags []string
			for _, a := range it.Annotations {
				tags = append(tags, a.Key)
			}
			var wantTags []string
			if tag, tagged := fx.Tags[seeded.ID]; tagged && obs.annotated {
				wantTags = []string{tag}
			}
			if !slices.Equal(tags, wantTags) {
				t.Fatalf("item %d annotations = %v, want %v", it.ID, tags, wantTags)
			}
		}
	}

	// Belt and braces: name what must be absent, not just how many.
	for _, c := range fx.Chunks {
		if slices.Contains(want, c.ID) {
			continue
		}
		if slices.Contains(obs.ids, c.ID) {
			t.Fatalf("invisible chunk %d (%v) returned", c.ID, c.Key)
		}
		for _, got := range obs.chunks {
			if got.ChunkText == c.ChunkText || got.TopicSummary == c.TopicSummary {
				t.Fatalf("returned chunk %d carries the text or summary of invisible chunk %d (%v)", got.ID, c.ID, c.Key)
			}
		}
		for _, cid := range c.ConstituentItemIDs {
			if _, ok := obs.items[cid]; ok {
				t.Fatalf("invisible constituent %d of chunk %d (%v) hydrated", cid, c.ID, c.Key)
			}
			for _, it := range obs.items {
				for _, a := range it.Annotations {
					if a.ItemID == cid || a.Key == fx.Tags[cid] {
						t.Fatalf("annotation %q of invisible item %d returned on item %d", a.Key, cid, it.ID)
					}
				}
			}
		}
	}
}

// TestVisibilityChunks_PrimitivesHonourRestriction crosses every chunk
// primitive with every restriction shape. The hydration primitives are
// handed every seeded chunk ID, or every seeded item ID as hits, so each
// invisible ID reaches them directly. Each case asserts the exact chunk
// set, rows and items returned, so a refused or empty case fails on any
// row.
func TestVisibilityChunks_PrimitivesHonourRestriction(t *testing.T) {
	fx := seedVisStore(t)

	primitives := []struct {
		name string
		run  func(t *testing.T, r ConversationRestriction) visChunkObs
	}{
		{"ListChunkIDs", func(t *testing.T, r ConversationRestriction) visChunkObs {
			ids, err := fx.S.ListChunkIDs(fx.Ctx, ListFilter{Conversations: r}, nil)
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			return visChunkObs{ids: ids}
		}},
		{"ListChunkIDs/ConstituentFilter", func(t *testing.T, r ConversationRestriction) visChunkObs {
			ids, err := fx.S.ListChunkIDs(fx.Ctx, ListFilter{}, &ConstituentFilter{Items: ListFilter{Conversations: r}})
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			return visChunkObs{ids: ids}
		}},
		{"SemanticSearchChunks over ListChunkIDs", func(t *testing.T, r ConversationRestriction) visChunkObs {
			candidates, err := fx.S.ListChunkIDs(fx.Ctx, ListFilter{Conversations: r}, nil)
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			hits, err := fx.S.SemanticSearchChunks(fx.Ctx, visChunkQuery(), "", "", candidates, 10)
			if err != nil {
				t.Fatalf("SemanticSearchChunks: %v", err)
			}
			return visChunkObs{ids: chunkSemanticIDsVis(hits)}
		}},
		{"LexicalSearchChunks", func(t *testing.T, r ConversationRestriction) visChunkObs {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm, ListFilter{Conversations: r}, nil, 0, false)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return visChunkObs{ids: chunkLexicalIDsVis(hits)}
		}},
		{"LexicalSearchChunks/any token", func(t *testing.T, r ConversationRestriction) visChunkObs {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm+" visabsent", ListFilter{Conversations: r}, nil, 0, true)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return visChunkObs{ids: chunkLexicalIDsVis(hits)}
		}},
		{"LexicalSearchChunks/ConstituentFilter", func(t *testing.T, r ConversationRestriction) visChunkObs {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm, ListFilter{}, &ConstituentFilter{Items: ListFilter{Conversations: r}}, 0, false)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return visChunkObs{ids: chunkLexicalIDsVis(hits)}
		}},
		{"ChunksByIDsWithin", func(t *testing.T, r ConversationRestriction) visChunkObs {
			chunks, err := fx.S.ChunksByIDsWithin(fx.Ctx, fx.allChunkIDs(), r)
			if err != nil {
				t.Fatalf("ChunksByIDsWithin: %v", err)
			}
			return visChunkObs{ids: mapKeysVis(chunks), chunks: chunks}
		}},
		{"ReadDirectChunkSnapshot", func(t *testing.T, r ConversationRestriction) visChunkObs {
			chunks, items, err := fx.S.ReadDirectChunkSnapshot(fx.Ctx, fx.allChunkIDs(), false, r)
			if err != nil {
				t.Fatalf("ReadDirectChunkSnapshot: %v", err)
			}
			return visChunkObs{ids: mapKeysVis(chunks), chunks: chunks, items: items}
		}},
		{"ReadDirectChunkSnapshot/with annotations", func(t *testing.T, r ConversationRestriction) visChunkObs {
			chunks, items, err := fx.S.ReadDirectChunkSnapshot(fx.Ctx, fx.allChunkIDs(), true, r)
			if err != nil {
				t.Fatalf("ReadDirectChunkSnapshot: %v", err)
			}
			return visChunkObs{ids: mapKeysVis(chunks), chunks: chunks, items: items, annotated: true}
		}},
		{"ReadChunkifySnapshot", func(t *testing.T, r ConversationRestriction) visChunkObs {
			byItem, items, err := fx.S.ReadChunkifySnapshot(fx.Ctx, fx.allIDs(), r)
			if err != nil {
				t.Fatalf("ReadChunkifySnapshot: %v", err)
			}
			// byItem maps every constituent of a returned chunk to it, and
			// nothing else.
			chunks := map[int64]*coretype.Chunk{}
			for itemID, ch := range byItem {
				if !slices.Contains(ch.ConstituentItemIDs, itemID) {
					t.Fatalf("item %d mapped to chunk %d, which does not contain it", itemID, ch.ID)
				}
				chunks[ch.ID] = ch
			}
			for _, ch := range chunks {
				for _, cid := range ch.ConstituentItemIDs {
					if byItem[cid] == nil || byItem[cid].ID != ch.ID {
						t.Fatalf("constituent %d of chunk %d not mapped to it", cid, ch.ID)
					}
				}
			}
			return visChunkObs{ids: mapKeysVis(chunks), chunks: chunks, items: items}
		}},
	}

	for _, p := range primitives {
		for _, rc := range visRestrictionCases() {
			t.Run(p.name+"/"+rc.name, func(t *testing.T) {
				want := fx.allChunkIDs()
				if rc.visible != nil {
					want = fx.chunkIDsIn(rc.visible...)
				}
				checkVisChunkObs(t, fx, p.run(t, rc.r), want)
			})
		}
	}
}

func mapKeysVis[V any](m map[int64]V) []int64 {
	ids := make([]int64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	return ids
}

// TestVisibilityChunks_SnapshotsNeverHydrateInvisibleItems pins the item
// half of both snapshot readers. WriteChunk keeps a chunk's constituents in
// its conversation, so the chunk row restriction alone hides every
// invisible item on a sound store; this case corrupts the store with an A1
// chunk row naming an A2 item (and the A1 singleton), written directly. A
// restricted read to A1 returns that visible chunk row but hydrates only
// the A1 item, without the A2 item's tag. The unrestricted control proves
// the A2 item is otherwise hydrated.
func TestVisibilityChunks_SnapshotsNeverHydrateInvisibleItems(t *testing.T) {
	fx := seedVisStore(t)
	singleton := fx.Items[2].Item // a1-unembedded, in no chunk
	invisible := fx.Chunks[1].ConstituentItemIDs[0]
	if singleton.ExternalID != "vis-a1-unembedded" || fx.Chunks[1].Key != visConvA2 || fx.Tags[invisible] == "" {
		t.Fatalf("fixture precondition: want the A1 singleton and the tagged first A2 constituent")
	}
	res, err := fx.S.db.ExecContext(fx.Ctx,
		`INSERT INTO chunks (constituent_item_ids, source, scope, chunk_text, ts_start, ts_end) VALUES (?, ?, ?, ?, ?, ?)`,
		jsonIntArray([]int64{singleton.ID, invisible}), visSourceA, visScope1, "vis corrupt chunk", singleton.Timestamp.Unix(), singleton.Timestamp.Unix())
	if err != nil {
		t.Fatalf("insert corrupt chunk: %v", err)
	}
	corrupt, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}

	readers := []struct {
		name string
		run  func(t *testing.T, r ConversationRestriction) (map[int64]coretype.Item, bool)
	}{
		{"ReadDirectChunkSnapshot", func(t *testing.T, r ConversationRestriction) (map[int64]coretype.Item, bool) {
			chunks, items, err := fx.S.ReadDirectChunkSnapshot(fx.Ctx, []int64{corrupt}, true, r)
			if err != nil {
				t.Fatalf("ReadDirectChunkSnapshot: %v", err)
			}
			return items, chunks[corrupt] != nil
		}},
		{"ReadChunkifySnapshot", func(t *testing.T, r ConversationRestriction) (map[int64]coretype.Item, bool) {
			byItem, items, err := fx.S.ReadChunkifySnapshot(fx.Ctx, []int64{singleton.ID}, r)
			if err != nil {
				t.Fatalf("ReadChunkifySnapshot: %v", err)
			}
			return items, byItem[singleton.ID] != nil && byItem[singleton.ID].ID == corrupt
		}},
	}
	for _, rd := range readers {
		for _, tc := range []struct {
			name string
			r    ConversationRestriction
			want []int64
		}{
			{"control unrestricted hydrates both", Unrestricted(), []int64{singleton.ID, invisible}},
			{"restricted hydrates only the visible item", RestrictToConversations([]ConversationKey{visConvA1}), []int64{singleton.ID}},
		} {
			t.Run(rd.name+"/"+tc.name, func(t *testing.T) {
				items, found := rd.run(t, tc.r)
				if !found {
					t.Fatalf("the visible corrupt chunk %d was not returned", corrupt)
				}
				if got := sortedVis(mapKeysVis(items)); !slices.Equal(got, sortedVis(tc.want)) {
					t.Fatalf("hydrated items = %v, want %v", got, sortedVis(tc.want))
				}
			})
		}
	}
}

// TestVisibilityChunks_ConstituentFilterIntersects pins that every
// predicate on a chunk primitive narrows the others and none replaces
// them: the chunk-level restriction (f.Conversations), the per-constituent
// restriction (cf.Items.Conversations), the per-constituent first-class
// predicates and ItemIDs. A present but empty ItemIDs admits nothing, with
// or without a restriction; only a nil ItemIDs means no ID predicate. Each
// row runs on ListChunkIDs and LexicalSearchChunks.
func TestVisibilityChunks_ConstituentFilterIntersects(t *testing.T) {
	fx := seedVisStore(t)
	a1, a2, b1 := fx.Chunks[0], fx.Chunks[1], fx.Chunks[2]
	if a1.Key != visConvA1 || a2.Key != visConvA2 || b1.Key != visConvB1 {
		t.Fatalf("fixture precondition: chunks are a1, a2, b1 in order")
	}
	rA1 := RestrictToConversations([]ConversationKey{visConvA1})
	rA2 := RestrictToConversations([]ConversationKey{visConvA2})
	rA1A2 := RestrictToConversations([]ConversationKey{visConvA1, visConvA2})
	inA1 := a1.ConstituentItemIDs[1]
	inA2 := a2.ConstituentItemIDs[0]
	inB1 := b1.ConstituentItemIDs[1]

	for _, tc := range []struct {
		name string
		f    ListFilter
		cf   ConstituentFilter
		want []int64
	}{
		{"control: nil item IDs, unrestricted, admits every chunk", ListFilter{}, ConstituentFilter{}, fx.allChunkIDs()},
		{"empty item IDs, unrestricted, admits nothing", ListFilter{}, ConstituentFilter{ItemIDs: []int64{}}, []int64{}},
		{"empty item IDs, restricted, admits nothing", ListFilter{Conversations: rA1}, ConstituentFilter{Items: ListFilter{Conversations: rA1}, ItemIDs: []int64{}}, []int64{}},
		{"item IDs inside the restricted conversation", ListFilter{}, ConstituentFilter{Items: ListFilter{Conversations: rA1}, ItemIDs: []int64{inA1}}, []int64{a1.ID}},
		{"item IDs outside the restricted conversation admit nothing", ListFilter{}, ConstituentFilter{Items: ListFilter{Conversations: rA1}, ItemIDs: []int64{inA2}}, []int64{}},
		{"item IDs straddling conversations cut to the restriction", ListFilter{}, ConstituentFilter{Items: ListFilter{Conversations: rA1}, ItemIDs: []int64{inA1, inA2, inB1}}, []int64{a1.ID}},
		{"item IDs under restricted-empty admit nothing", ListFilter{}, ConstituentFilter{Items: ListFilter{Conversations: RestrictToConversations(nil)}, ItemIDs: fx.allIDs()}, []int64{}},
		{"constituent source disjoint from the restriction admits nothing", ListFilter{}, ConstituentFilter{Items: ListFilter{Source: visSourceB, Conversations: rA1}}, []int64{}},
		{"chunk and constituent restrictions disjoint admit nothing", ListFilter{Conversations: rA1}, ConstituentFilter{Items: ListFilter{Conversations: rA2}}, []int64{}},
		{"chunk and constituent restrictions overlap at their intersection", ListFilter{Conversations: rA1A2}, ConstituentFilter{Items: ListFilter{Conversations: rA2}}, []int64{a2.ID}},
		{"chunk restriction with item IDs elsewhere admits nothing", ListFilter{Conversations: rA1}, ConstituentFilter{ItemIDs: []int64{inA2, inB1}}, []int64{}},
		{"chunk scope filter cut to the chunk restriction", ListFilter{Scope: visScope1, Conversations: RestrictToConversations([]ConversationKey{visConvB1})}, ConstituentFilter{}, []int64{b1.ID}},
	} {
		t.Run("ListChunkIDs/"+tc.name, func(t *testing.T) {
			cf := tc.cf
			ids, err := fx.S.ListChunkIDs(fx.Ctx, tc.f, &cf)
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			checkVisChunkObs(t, fx, visChunkObs{ids: ids}, tc.want)
		})
		t.Run("LexicalSearchChunks/"+tc.name, func(t *testing.T) {
			cf := tc.cf
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm, tc.f, &cf, 0, false)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			checkVisChunkObs(t, fx, visChunkObs{ids: chunkLexicalIDsVis(hits)}, tc.want)
		})
	}
}

// TestVisibilityChunks_RestrictionAppliesBeforeLimit pins that invisible
// chunks never take a ranked slot: chunk a1 ranks below every other chunk
// both by BM25 and by vector distance, so a limit-1 (or k=1) read
// restricted to A1 must still return chunk a1. The unrestricted read is
// checked first to prove the invisible chunks really do outrank it.
func TestVisibilityChunks_RestrictionAppliesBeforeLimit(t *testing.T) {
	fx := seedVisStore(t)
	a1 := fx.chunkIDsIn(visConvA1)
	rA1 := RestrictToConversations([]ConversationKey{visConvA1})

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, r ConversationRestriction, limit int) []int64
	}{
		{"LexicalSearchChunks", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm, ListFilter{Conversations: r}, nil, limit, false)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return chunkLexicalIDsVis(hits)
		}},
		{"LexicalSearchChunks/any token", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm+" visabsent", ListFilter{Conversations: r}, nil, limit, true)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return chunkLexicalIDsVis(hits)
		}},
		{"LexicalSearchChunks/ConstituentFilter", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			hits, err := fx.S.LexicalSearchChunks(fx.Ctx, visTerm, ListFilter{}, &ConstituentFilter{Items: ListFilter{Conversations: r}}, limit, false)
			if err != nil {
				t.Fatalf("LexicalSearchChunks: %v", err)
			}
			return chunkLexicalIDsVis(hits)
		}},
		{"SemanticSearchChunks over ListChunkIDs", func(t *testing.T, r ConversationRestriction, limit int) []int64 {
			if limit == 0 {
				limit = len(fx.Chunks)
			}
			candidates, err := fx.S.ListChunkIDs(fx.Ctx, ListFilter{Conversations: r}, nil)
			if err != nil {
				t.Fatalf("ListChunkIDs: %v", err)
			}
			hits, err := fx.S.SemanticSearchChunks(fx.Ctx, visChunkQuery(), "", "", candidates, limit)
			if err != nil {
				t.Fatalf("SemanticSearchChunks: %v", err)
			}
			return chunkSemanticIDsVis(hits)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			open := tc.run(t, Unrestricted(), 0)
			if len(open) != len(fx.Chunks) || !slices.Equal(open[len(open)-1:], a1) {
				t.Fatalf("fixture precondition: unrestricted ranking %v must put chunk a1 %v last", open, a1)
			}
			if got := tc.run(t, rA1, 1); !slices.Equal(got, a1) {
				t.Fatalf("restricted limit 1 = %v, want chunk a1 %v", got, a1)
			}
		})
	}
}

// TestVisibilityChunks_ConstituentExistsPlanUnderRestriction is the
// restricted counterpart of TestConstituentExists_PlanDrivesJoinFromConstituents
// (chunk_constituent_filter_test.go): with a conversation restriction in
// the per-constituent predicates, alone or alongside the other predicate
// shapes, the chunk's constituents (je) still drive the join and each is a
// single items primary-key lookup (i). The restriction's (source, scope)
// IN must not turn into an items index range driving the join.
func TestVisibilityChunks_ConstituentExistsPlanUnderRestriction(t *testing.T) {
	fx := seedVisStore(t)
	rA1 := RestrictToConversations([]ConversationKey{visConvA1})
	window := ListFilter{
		Source:        visSourceA,
		Scope:         visScope1,
		After:         fx.Items[0].Timestamp,
		Before:        fx.Items[2].Timestamp,
		Conversations: rA1,
	}
	ids := fx.idsIn(visConvA1)

	for _, tc := range []struct {
		name string
		cf   ConstituentFilter
	}{
		{"restriction", ConstituentFilter{Items: ListFilter{Conversations: rA1}}},
		{"restricted empty", ConstituentFilter{Items: ListFilter{Conversations: RestrictToConversations(nil)}}},
		{"restriction and author", ConstituentFilter{Items: ListFilter{Author: "vis-author", Conversations: rA1}}},
		{"restriction and item IDs", ConstituentFilter{Items: ListFilter{Conversations: rA1}, ItemIDs: ids}},
		{"restriction, source, scope, time window and item IDs", ConstituentFilter{Items: window, ItemIDs: ids}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exists, args := constituentExists("chunks.constituent_item_ids", tc.cf)
			rows, err := fx.S.db.QueryContext(fx.Ctx, "EXPLAIN QUERY PLAN SELECT id FROM chunks WHERE "+exists, args...)
			if err != nil {
				t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, notUsed int
				var detail string
				if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
					t.Fatalf("scan plan row: %v", err)
				}
				plan = append(plan, detail)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("plan rows: %v", err)
			}

			scanJE, searchI, searches := -1, -1, 0
			for i, line := range plan {
				switch {
				case planTouches(line, "SCAN", "je") && scanJE < 0:
					scanJE = i
				case planTouches(line, "SEARCH", "i"):
					searches++
					searchI = i
				case planTouches(line, "SCAN", "i"):
					t.Errorf("plan scans items (%q); want one primary-key lookup per constituent", line)
				}
			}
			if scanJE < 0 || searches != 1 || !strings.Contains(plan[searchI], "USING INTEGER PRIMARY KEY") || scanJE > searchI {
				t.Fatalf("plan = %q, want \"SCAN je ...\" followed by exactly one \"SEARCH i USING INTEGER PRIMARY KEY ...\" (the constituents drive the join)",
					plan)
			}
		})
	}
}
