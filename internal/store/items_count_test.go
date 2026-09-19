package store

// CountItems store-level tests (b.b81). CountItems backs the browse-only
// total_matching magnitude hint: it must apply the SAME first-class WHERE
// clause as ListItems (source / scope / author / after / before) but issue
// a SELECT COUNT(*) with no LIMIT, so the total is the full matching
// population rather than a page.
//
// Scope of this file: the store contract only — that the count agrees with
// len(ListItems) across every filter dimension and combination, that it
// ignores Limit (a total is not a page), and that it ignores
// WithAnnotations (pair predicates are Go-side, evaluated by the core, not
// here). Browse-level attachment/rendering is covered in internal/core and
// cmd/recall.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// seedCountCorpusB inserts a small deterministic population spanning two
// sources, two scopes, two authors, and a spread of timestamps so the
// per-dimension filter assertions each select a strict subset. Synthetic
// literals are fine here (package store, not testkit corpus) — SR-10.1
// only guards corpus values.
//
// Layout (10 items):
//
//	src   scope   author  ts(unix offset from base, days)
//	A     s1      u1       0
//	A     s1      u1       1
//	A     s1      u2       2
//	A     s2      u1       3
//	A     s2      u2       4
//	B     s1      u1       5
//	B     s1      u2       6
//	B     s2      u2       7
//	B     s2      u2       8
//	B     s2      u1       9
func seedCountCorpusB(t *testing.T, s *Store) time.Time {
	t.Helper()
	ctx := context.Background()
	base := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour

	rows := []struct {
		src, scope, author string
		dayOffset          int
	}{
		{"src-A", "scope-1", "u1", 0},
		{"src-A", "scope-1", "u1", 1},
		{"src-A", "scope-1", "u2", 2},
		{"src-A", "scope-2", "u1", 3},
		{"src-A", "scope-2", "u2", 4},
		{"src-B", "scope-1", "u1", 5},
		{"src-B", "scope-1", "u2", 6},
		{"src-B", "scope-2", "u2", 7},
		{"src-B", "scope-2", "u2", 8},
		{"src-B", "scope-2", "u1", 9},
	}
	for i, r := range rows {
		ts := base.Add(time.Duration(r.dayOffset) * day)
		if _, err := s.InsertItem(ctx, coretype.Item{
			Source:     r.src,
			ExternalID: countExtID(i),
			Scope:      r.scope,
			Timestamp:  ts,
			Author:     r.author,
			Text:       "count-corpus body",
		}); err != nil {
			t.Fatalf("InsertItem %d: %v", i, err)
		}
	}
	return base
}

func countExtID(i int) string {
	return "count-corpus-" + string(rune('a'+i))
}

// TestCountItems_MatchesListItemsAcrossDimensions is the core store
// contract: for every filter dimension and a couple of combinations,
// CountItems must equal len(ListItems) with the same filter. This pins
// "same WHERE as ListItems" behaviorally rather than by inspecting SQL.
func TestCountItems_MatchesListItemsAcrossDimensions(t *testing.T) {
	s := openStoreB(t)
	base := seedCountCorpusB(t, s)
	ctx := context.Background()
	day := 24 * time.Hour

	cases := []struct {
		name string
		f    ListFilter
		want int64
	}{
		{"unfiltered (all)", ListFilter{}, 10},
		{"source A", ListFilter{Source: "src-A"}, 5},
		{"source B", ListFilter{Source: "src-B"}, 5},
		{"scope 1", ListFilter{Scope: "scope-1"}, 5},
		{"scope 2", ListFilter{Scope: "scope-2"}, 5},
		{"author u1", ListFilter{Author: "u1"}, 5},
		{"author u2", ListFilter{Author: "u2"}, 5},
		{"source A + scope 1", ListFilter{Source: "src-A", Scope: "scope-1"}, 3},
		{"source B + scope 2 + author u2", ListFilter{Source: "src-B", Scope: "scope-2", Author: "u2"}, 2},
		// after >= base+day*5 keeps the 5 newest (offsets 5..9).
		{"after (inclusive lower bound)", ListFilter{After: base.Add(5 * day)}, 5},
		// before <= base+day*4 keeps the 5 oldest (offsets 0..4).
		{"before (inclusive upper bound)", ListFilter{Before: base.Add(4 * day)}, 5},
		// after+before window offsets 3..6 (inclusive both ends) → 4.
		{"after+before window", ListFilter{After: base.Add(3 * day), Before: base.Add(6 * day)}, 4},
		{"no matches", ListFilter{Source: "src-does-not-exist"}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotCount, err := s.CountItems(ctx, tc.f)
			if err != nil {
				t.Fatalf("CountItems: %v", err)
			}
			if gotCount != tc.want {
				t.Errorf("CountItems = %d, want %d", gotCount, tc.want)
			}
			// The load-bearing invariant: the count agrees with the
			// number of rows ListItems would return for the same filter.
			list, err := s.ListItems(ctx, tc.f)
			if err != nil {
				t.Fatalf("ListItems: %v", err)
			}
			if int64(len(list)) != gotCount {
				t.Errorf("CountItems=%d disagrees with len(ListItems)=%d for %+v",
					gotCount, len(list), tc.f)
			}
		})
	}
}

// TestCountItems_IgnoresLimit pins that CountItems reports the full
// matching population regardless of f.Limit — a total is a property of the
// population, not of any one page. ListItems with the same Limit would cap;
// CountItems must not.
func TestCountItems_IgnoresLimit(t *testing.T) {
	s := openStoreB(t)
	seedCountCorpusB(t, s)
	ctx := context.Background()

	n, err := s.CountItems(ctx, ListFilter{Limit: 3})
	if err != nil {
		t.Fatalf("CountItems: %v", err)
	}
	if n != 10 {
		t.Fatalf("CountItems with Limit=3 = %d, want 10 (Limit must not cap the total)", n)
	}
	// Sanity: ListItems DOES honor the Limit, so the two intentionally
	// diverge — proving CountItems is not just delegating to a capped list.
	list, err := s.ListItems(ctx, ListFilter{Limit: 3})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(list) != 3 {
		t.Fatalf("ListItems Limit=3 returned %d, want 3 (setup assumption)", len(list))
	}
}

// TestCountItems_IgnoresWithAnnotations pins that toggling WithAnnotations
// does not change the count. CountItems only evaluates first-class SQL
// predicates; pair predicates (which is what WithAnnotations arms in
// ListItems) are evaluated Go-side by the core, never here.
func TestCountItems_IgnoresWithAnnotations(t *testing.T) {
	s := openStoreB(t)
	seedCountCorpusB(t, s)
	ctx := context.Background()

	withoutAnn, err := s.CountItems(ctx, ListFilter{Source: "src-A"})
	if err != nil {
		t.Fatalf("CountItems (no ann): %v", err)
	}
	withAnn, err := s.CountItems(ctx, ListFilter{Source: "src-A", WithAnnotations: true})
	if err != nil {
		t.Fatalf("CountItems (with ann): %v", err)
	}
	if withoutAnn != withAnn {
		t.Fatalf("CountItems must ignore WithAnnotations: got %d without / %d with",
			withoutAnn, withAnn)
	}
}
