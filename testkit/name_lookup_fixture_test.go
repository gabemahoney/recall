package testkit

// Scope: the name-lookup fixture's two forms agree. Each sub-fixture,
// written through the JSONL connector by LoadNameLookupSet, is read
// back from the store and compared with NameLookupSet.MatcherPosters:
// the same poster IDs, current names, names in first-seen order with
// their lookup forms, and the same recency order of names within each
// poster. The matcher's results over these posters are the matrix's
// concern (internal/namematch), not this file's. Also: the fixture's
// empty-after-normalization queries normalize to nothing, and its
// ranked queries do not.

import (
	"context"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
)

// TestNameLookupEmptyQueriesNormalizeToNothing: every
// NameLookupEmptyQueries entry has the empty lookup form, and no
// NameLookupQueries entry does, so the two lists never cross.
func TestNameLookupEmptyQueriesNormalizeToNothing(t *testing.T) {
	for _, q := range NameLookupEmptyQueries {
		if got := namenorm.Lookup(q); got != "" {
			t.Errorf("namenorm.Lookup(%q) = %q; want empty", q, got)
		}
	}
	for _, q := range NameLookupQueries {
		if namenorm.Lookup(q) == "" {
			t.Errorf("ranked query %q normalizes to nothing", q)
		}
	}
}

func TestNameLookupStateMatchesMatcherForm(t *testing.T) {
	for _, set := range NameLookupSets {
		t.Run(set.Name, func(t *testing.T) {
			h := LoadNameLookupSet(t, set)
			ctx := context.Background()

			ids, err := h.Store.ListPosterIDs(ctx, NameLookupInstance)
			if err != nil {
				t.Fatalf("ListPosterIDs: %v", err)
			}
			if !slices.Equal(ids, set.IDs()) {
				t.Fatalf("stored poster IDs %q, want %q", ids, set.IDs())
			}
			for _, want := range set.MatcherPosters() {
				got, err := h.Store.GetPoster(ctx, want.ID)
				if err != nil {
					t.Fatalf("GetPoster(%q): %v", want.ID, err)
				}
				if cur := nameLookupCurrent(want); got.CurrentName != cur {
					t.Errorf("%s: current name %q, want %q", want.ID, got.CurrentName, cur)
				}
				if len(got.Names) != len(want.Names) {
					t.Fatalf("%s: %d names %v, want %d %v", want.ID, len(got.Names), got.Names, len(want.Names), want.Names)
				}
				for i, n := range want.Names {
					if got.Names[i].Name != n.Display || got.Names[i].LookupForm != n.LookupForm {
						t.Errorf("%s: name %d is (%q, %q), want (%q, %q)", want.ID, i, got.Names[i].Name, got.Names[i].LookupForm, n.Display, n.LookupForm)
					}
				}
				if g, w := storedRecency(got.Names), matcherRecency(want.Names); !slices.Equal(g, w) {
					t.Errorf("%s: names by recency %q, want %q", want.ID, g, w)
				}
			}
		})
	}
}

func nameLookupCurrent(p namematch.Poster) string {
	for _, n := range p.Names {
		if n.IsCurrent {
			return n.Display
		}
	}
	return ""
}

// storedRecency and matcherRecency list display names from the most
// recently observed to the least.
func storedRecency(names []store.PosterName) []string {
	s := slices.Clone(names)
	slices.SortFunc(s, func(a, b store.PosterName) int { return int(b.LastSeenSeq - a.LastSeenSeq) })
	out := make([]string, len(s))
	for i, n := range s {
		out[i] = n.Name
	}
	return out
}

func matcherRecency(names []namematch.Name) []string {
	s := slices.Clone(names)
	slices.SortFunc(s, func(a, b namematch.Name) int { return int(b.LastSeenSeq - a.LastSeenSeq) })
	out := make([]string, len(s))
	for i, n := range s {
		out[i] = n.Display
	}
	return out
}
