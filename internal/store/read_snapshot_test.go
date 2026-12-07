package store

// Regression coverage for unbounded query ID populations: annotation reads,
// ranked hit-to-chunk lookup, constituent hydration and direct chunk reads.
// The small visibility matrices live in visibility_{items,chunks}_test.go;
// this table crosses the SQLite bind limit with real rows and exact results.

import (
	"fmt"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit/queryseed"
)

func TestQueryReadsBeyondBindVariableLimit(t *testing.T) {
	s := openSchemaStore(t)
	ctx := t.Context()
	// Two constituents per chunk are the minimum valid chunk population.
	ids, chunkIDs := queryseed.Seed(t, s.DB(), 2*(queryseed.VariableLimit+1), true)
	restricted := RestrictToConversations([]ConversationKey{{Source: queryseed.Source, Scope: queryseed.Scope}})
	type result struct {
		items     map[int64]coretype.Item
		chunks    map[int64]*coretype.Chunk
		annotated bool
		// Chunkify maps by constituent ID; direct reads map by chunk ID.
		byItem bool
	}
	itemMap := func(items []coretype.Item) map[int64]coretype.Item {
		out := make(map[int64]coretype.Item, len(items))
		for _, it := range items {
			out[it.ID] = it
		}
		return out
	}
	cases := []struct {
		name       string
		read       func() (result, error)
		wantItems  []int64
		wantChunks []int64
	}{
		{"ListItems_annotations", func() (result, error) {
			items, err := s.ListItems(ctx, ListFilter{Source: queryseed.Source, WithAnnotations: true})
			return result{items: itemMap(items), annotated: true}, err
		}, ids, nil},
		{"Chunkify_constituents", func() (result, error) {
			// Fewer hits than the limit, but their chunks hydrate 32,768 items.
			hits := make([]int64, 0, len(ids)/4)
			for i := 0; i < queryseed.VariableLimit+2; i += 2 {
				hits = append(hits, ids[i])
			}
			chunks, items, err := s.ReadChunkifySnapshot(ctx, hits, true, Unrestricted())
			return result{items, chunks, true, true}, err
		}, ids[:queryseed.VariableLimit+2], chunkIDs[:(queryseed.VariableLimit+2)/2]},
		{"Chunkify_hits", func() (result, error) {
			chunks, items, err := s.ReadChunkifySnapshot(ctx, ids[:queryseed.VariableLimit+1], true, Unrestricted())
			return result{items, chunks, true, true}, err
		}, ids[:queryseed.VariableLimit+2], chunkIDs[:(queryseed.VariableLimit+2)/2]},
		{"DirectChunkSnapshot_chunk_IDs", func() (result, error) {
			chunks, items, err := s.ReadDirectChunkSnapshot(ctx, chunkIDs, true, Unrestricted())
			return result{items, chunks, true, false}, err
		}, ids, chunkIDs},
		{"LexicalSearch_annotations", func() (result, error) {
			hits, err := s.LexicalSearch(ctx, queryseed.Text, ListFilter{Source: queryseed.Source, WithAnnotations: true}, len(ids))
			items := make([]coretype.Item, 0, len(hits))
			for _, hit := range hits {
				items = append(items, hit.Item)
			}
			return result{items: itemMap(items), annotated: true}, err
		}, ids, nil},
		{"ItemMap_annotations", func() (result, error) {
			items := make(map[int64]coretype.Item, len(ids))
			for _, id := range ids {
				items[id] = coretype.Item{ID: id}
			}
			err := attachItemMapAnnotationsOn(ctx, s.db, items)
			return result{items: items, annotated: true}, err
		}, ids, nil},
		{"ItemsByIDs_restricted_boundary", func() (result, error) {
			// Exactly 32,766 IDs: unrestricted still fits, restriction adds
			// the failing 32,767th parameter. Include a real invisible ID.
			requested := slices.Clone(ids[:queryseed.VariableLimit])
			requested[len(requested)-1] = ids[len(ids)-1]
			items, err := itemsByIDsOn(ctx, s.db, requested, restricted)
			return result{items: items}, err
		}, ids[:queryseed.VariableLimit-1], nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.read()
			if err != nil {
				t.Fatal(err)
			}
			if len(got.items) != len(tc.wantItems) {
				t.Fatalf("items=%d, want %d", len(got.items), len(tc.wantItems))
			}
			for _, id := range tc.wantItems {
				it, ok := got.items[id]
				if !ok || it.ID != id {
					t.Fatalf("missing/wrong item %d: %+v", id, it)
				}
				if !got.annotated {
					continue
				}
				want := []coretype.Annotation{{ItemID: id, Kind: "kv", Key: "sequence", Value: fmt.Sprint(id)}}
				if id == ids[len(ids)-1] {
					want = append(want, coretype.Annotation{ItemID: id, Kind: "kv", Key: queryseed.SelectedKey, Value: queryseed.SelectedValue})
				}
				if len(it.Annotations) != len(want) {
					t.Fatalf("item %d annotations=%+v, want %+v", id, it.Annotations, want)
				}
				for i, a := range it.Annotations {
					if a.ItemID != want[i].ItemID || a.Kind != want[i].Kind || a.Key != want[i].Key || a.Value != want[i].Value {
						t.Fatalf("item %d annotation=%+v, want %+v", id, a, want[i])
					}
				}
			}
			if tc.wantChunks == nil {
				return
			}
			wantKeys := tc.wantChunks
			if got.byItem {
				wantKeys = tc.wantItems
			}
			if len(got.chunks) != len(wantKeys) {
				t.Fatalf("chunk map keys=%d, want %d", len(got.chunks), len(wantKeys))
			}
			for i, id := range wantKeys {
				ch := got.chunks[id]
				index := i
				if got.byItem {
					index /= 2
				}
				if ch == nil || ch.ID != tc.wantChunks[index] || !slices.Equal(ch.ConstituentItemIDs, ids[2*index:2*index+2]) {
					t.Fatalf("chunk key %d: %+v, want chunk %d with constituents %v", id, ch, tc.wantChunks[index], ids[2*index:2*index+2])
				}
			}
		})
	}
}
