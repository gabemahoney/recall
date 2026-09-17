package core

// Keyset-resume determinism tests (ticket t3.o7w.4z.p1.k5).
//
// The stateless no-overlap / no-omission guarantee rests on three
// invariants that live purely inside the ordering + resume math:
//
//  1. The mode's total order (sort key + smallest-constituent tiebreak)
//     is deterministic: permuting the input construction order never
//     changes the sorted sequence.
//  2. dropAtOrBefore + positionFrom compose into a keyset-resume that
//     delivers every item EXACTLY ONCE across a multi-page walk with
//     no duplicates and no gaps, for any pageSize <= population size.
//  3. Both ranked (score DESC, ID ASC tiebreak) and browse (timestamp
//     DESC, ID DESC tiebreak) modes obey (1) and (2) — the tiebreak
//     directions diverge and each must be pinned independently.
//
// This file drives those invariants over SYNTHETIC envelope lists built
// inline; every ItemID is an arbitrary int64 unrelated to any corpus row
// (SR-10.1: pure-math tables are outside the ban — see fusion_test.go
// header for the precedent). In-package so the tests reference the
// unexported dropAtOrBefore / positionFrom / atOrBefore directly.
//
// The full multi-page walk over the actual pipeline (real Query + real
// corpus) is already pinned by pagination_engine_test.go's
// TestQueryPage_BrowseFullCorpusWalk and TestQueryPage_LexicalFullPopulationWalk;
// duplicating those here would drag in testkit (creating an import
// cycle with package core) and add no coverage over the ordering math
// this file targets.

import (
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// -----------------------------------------------------------------------
// Synthetic-list helpers. Kept local to this test file — the shapes here
// (envelope with score OR timestamp + single-constituent ID) are pure
// pagination-math constructs and belong nowhere else. If a follow-up
// task needs to share them, promoting to testkit is a mechanical move.
// -----------------------------------------------------------------------

// rankedItem describes a single synthetic ranked-mode envelope. Fields
// are exported so table-driven tests can build a slice as a literal.
type rankedItem struct {
	ID    int64
	Score float64
}

// browseItem is the browse analogue.
type browseItem struct {
	ID int64
	TS time.Time
}

// buildRanked turns a rankedItem slice into a []coretype.Envelope in
// the ORIGINAL input order (no sort). Callers who want the pipeline's
// deterministic order pass the result through sortRanked.
func buildRanked(items []rankedItem) []coretype.Envelope {
	out := make([]coretype.Envelope, len(items))
	for i, it := range items {
		out[i] = coretype.Envelope{
			Score:        it.Score,
			Constituents: []coretype.Constituent{{ItemID: it.ID}},
		}
	}
	return out
}

func buildBrowse(items []browseItem) []coretype.Envelope {
	out := make([]coretype.Envelope, len(items))
	for i, it := range items {
		out[i] = coretype.Envelope{
			Timestamp:    it.TS,
			Constituents: []coretype.Constituent{{ItemID: it.ID}},
		}
	}
	return out
}

// sortRanked applies the ranked-mode total order (score DESC + mode-
// dependent ID tiebreak) to a slice IN PLACE. Mirrors the per-mode
// pipeline order:
//
//   - Lexical / Semantic: ID DESC on ties (matches
//     internal/store/lexical.go's `ORDER BY score DESC, items.id DESC`
//     and internal/store/semantic.go's KNN post-sort).
//   - Hybrid: ID ASC on ties (E4 pin, internal/core/fusion.go).
//
// The keyset compare (atOrBefore) is documented to match these exact
// directions, so tests validating dropAtOrBefore MUST feed it a slice
// sorted by this function (or by an equivalent stable sort) under the
// SAME mode.
func sortRanked(envs []coretype.Envelope, mode coretype.RetrievalMode) {
	idAsc := mode == coretype.RetrievalModeHybrid
	sort.SliceStable(envs, func(i, j int) bool {
		if envs[i].Score != envs[j].Score {
			return envs[i].Score > envs[j].Score
		}
		if idAsc {
			return envs[i].Constituents[0].ItemID < envs[j].Constituents[0].ItemID
		}
		return envs[i].Constituents[0].ItemID > envs[j].Constituents[0].ItemID
	})
}

// rankedModes enumerates the ranked modes each ranked-walk test iterates
// over. Kept as a package-level slice so per-test tables share the exact
// same coverage set — if a fourth ranked mode ever lands, one edit here
// picks it up everywhere.
var rankedModes = []coretype.RetrievalMode{
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// rankedTieAscending reports whether mode ties by item-ID ASC (Hybrid
// only) rather than DESC (Lexical / Semantic). Exists as a single seam
// so a mode add/remove touches one predicate.
func rankedTieAscending(mode coretype.RetrievalMode) bool {
	return mode == coretype.RetrievalModeHybrid
}

// sortBrowse applies the browse-mode total order (timestamp DESC, ID
// DESC tiebreak) in place.
func sortBrowse(envs []coretype.Envelope) {
	sort.SliceStable(envs, func(i, j int) bool {
		ti, tj := envs[i].Timestamp, envs[j].Timestamp
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return envs[i].Constituents[0].ItemID > envs[j].Constituents[0].ItemID
	})
}

// walkKeyset simulates a multi-page walk over an already-sorted envelope
// slice using ONLY the exported (well, in-package) unit primitives —
// dropAtOrBefore for the resume-slice and positionFrom for the next
// anchor. The pageSize slicing mirrors QueryPage's own arithmetic but
// omits the max_total quota (this file's tests target ordering, not the
// cap; the cap is covered in pagination_math_test.go / pagination_cap_test.go).
//
// Returns the concatenated ItemIDs across all pages, the per-page IDs,
// and the number of pages. A safeguard bounds the loop at 10× len(envs)
// so a broken predicate can't loop forever.
func walkKeyset(t *testing.T, sortedEnvs []coretype.Envelope, mode coretype.RetrievalMode, pageSize int) ([]int64, [][]int64, int) {
	t.Helper()
	if pageSize < 1 {
		t.Fatalf("walkKeyset: pageSize=%d must be >= 1", pageSize)
	}
	var pos *KeysetPosition
	var allIDs []int64
	var perPage [][]int64
	pages := 0
	safety := len(sortedEnvs)*10 + 5
	for {
		remaining := dropAtOrBefore(sortedEnvs, mode, pos)
		if len(remaining) == 0 {
			return allIDs, perPage, pages
		}
		take := pageSize
		if take > len(remaining) {
			take = len(remaining)
		}
		pageEnvs := remaining[:take]
		pageIDs := make([]int64, len(pageEnvs))
		for i, e := range pageEnvs {
			pageIDs[i] = e.Constituents[0].ItemID
		}
		allIDs = append(allIDs, pageIDs...)
		perPage = append(perPage, pageIDs)
		pages++
		anchor := positionFrom(pageEnvs[len(pageEnvs)-1], mode)
		pos = &anchor
		if pages > safety {
			t.Fatalf("walkKeyset did not terminate after %d pages (n=%d)", pages, len(sortedEnvs))
		}
	}
}

// TestKeyset_RankedFullWalk pins the exactly-once guarantee for a
// ranked-mode walk over N items in pages of k: N envelopes delivered
// total, in the mode's exact sort order, no duplicates, no gaps.
// Iterates over EVERY ranked mode because the ID-tie direction is
// mode-split (Lex/Sem = DESC, Hybrid = ASC) and each direction must
// walk cleanly independently. Iterates over multiple pageSize values
// because the keyset math must hold at pageSize=1 (worst case: every
// page requires an anchor bump) up through pageSize>N (single page
// carries everything).
func TestKeyset_RankedFullWalk(t *testing.T) {
	// 8 items with distinct scores AND some equal-score ties, so the
	// tiebreak participates in the walk.
	items := []rankedItem{
		{ID: 700, Score: 9.5},
		{ID: 300, Score: 8.0}, // tie 8.0
		{ID: 350, Score: 8.0}, // tie 8.0
		{ID: 100, Score: 7.5},
		{ID: 900, Score: 7.5}, // tie 7.5
		{ID: 550, Score: 6.0},
		{ID: 200, Score: 5.0},
		{ID: 800, Score: 4.0},
	}
	// Mode-specific expected order — score DESC in every mode; ties
	// break by ID direction pinned per mode.
	wantByMode := map[coretype.RetrievalMode][]int64{
		coretype.RetrievalModeLexical:  {700, 350, 300, 900, 100, 550, 200, 800},
		coretype.RetrievalModeSemantic: {700, 350, 300, 900, 100, 550, 200, 800},
		coretype.RetrievalModeHybrid:   {700, 300, 350, 100, 900, 550, 200, 800},
	}
	for _, mode := range rankedModes {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			sorted := buildRanked(items)
			sortRanked(sorted, mode)
			wantIDs := wantByMode[mode]
			assertIDs(t, "ranked sort", sorted, wantIDs)

			for _, pageSize := range []int{1, 2, 3, 5, 8, 10} {
				t.Run(namePageSize(pageSize), func(t *testing.T) {
					got, _, pages := walkKeyset(t, sorted, mode, pageSize)
					if !reflect.DeepEqual(got, wantIDs) {
						t.Fatalf("walk ids=%v, want %v (pages=%d)", got, wantIDs, pages)
					}
					// Duplicate check as a redundant safety net — a broken
					// dropAtOrBefore that mistakenly re-delivered an anchor
					// would still match wantIDs at some pageSizes but not
					// others; explicit dup detection catches all cases.
					assertNoDuplicates(t, got)
				})
			}
		})
	}
}

// TestKeyset_BrowseFullWalk pins the exactly-once guarantee for browse
// mode. Browse's tiebreak direction is DESC (opposite of ranked), so a
// bug where the browse compare accidentally used ranked's ASC tiebreak
// would deliver ties in the wrong order and either dup or skip on
// resume — this walk asserts the DESC tiebreak explicitly.
func TestKeyset_BrowseFullWalk(t *testing.T) {
	base := time.Date(2030, 6, 1, 0, 0, 0, 0, time.UTC)
	items := []browseItem{
		{ID: 100, TS: base.Add(5 * time.Hour)},
		{ID: 300, TS: base.Add(3 * time.Hour)},
		{ID: 350, TS: base.Add(3 * time.Hour)}, // equal-ts tie
		{ID: 200, TS: base.Add(2 * time.Hour)},
		{ID: 900, TS: base.Add(2 * time.Hour)}, // equal-ts tie
		{ID: 700, TS: base.Add(1 * time.Hour)},
		{ID: 500, TS: base},
	}
	sorted := buildBrowse(items)
	sortBrowse(sorted)
	// Expected: timestamp DESC, ID DESC on ties.
	wantIDs := []int64{100, 350, 300, 900, 200, 700, 500}
	assertIDs(t, "browse sort", sorted, wantIDs)

	for _, pageSize := range []int{1, 2, 3, 7, 20} {
		t.Run(namePageSize(pageSize), func(t *testing.T) {
			got, _, pages := walkKeyset(t, sorted, coretype.RetrievalModeBrowse, pageSize)
			if !reflect.DeepEqual(got, wantIDs) {
				t.Fatalf("walk ids=%v, want %v (pages=%d)", got, wantIDs, pages)
			}
			assertNoDuplicates(t, got)
		})
	}
}

// TestKeyset_InsertionOrderIndependence_Ranked pins that the ordering
// (and therefore the whole page walk) is a pure function of the item
// set, not the construction order. Two permutations of the same items
// yield byte-identical sorted lists AND byte-identical page walks.
//
// This is the "insertion-order independence under equal scores"
// invariant from the ticket: an equal-score tie is broken by the ID
// direction ALONE — never by which envelope entered the input slice
// first.
func TestKeyset_InsertionOrderIndependence_Ranked(t *testing.T) {
	items := []rankedItem{
		{ID: 100, Score: 8.0}, {ID: 200, Score: 8.0}, {ID: 300, Score: 8.0},
		{ID: 150, Score: 7.5}, {ID: 250, Score: 7.5},
		{ID: 400, Score: 9.0},
	}
	permutations := [][]rankedItem{
		items,
		{items[5], items[0], items[1], items[2], items[3], items[4]}, // rotated
		{items[3], items[4], items[5], items[0], items[1], items[2]}, // split
		{items[2], items[0], items[4], items[1], items[5], items[3]}, // scrambled
	}
	for _, mode := range rankedModes {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			var reference []int64
			for i, perm := range permutations {
				envs := buildRanked(perm)
				sortRanked(envs, mode)
				walk, _, _ := walkKeyset(t, envs, mode, 2)
				if i == 0 {
					reference = walk
					continue
				}
				if !reflect.DeepEqual(walk, reference) {
					t.Fatalf("permutation %d walked %v, reference %v — insertion order LEAKED into order", i, walk, reference)
				}
			}
		})
	}
}

// TestKeyset_InsertionOrderIndependence_Browse mirrors the ranked case
// for browse mode. Equal-timestamp ties MUST be broken by ID DESC only.
func TestKeyset_InsertionOrderIndependence_Browse(t *testing.T) {
	ts := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	items := []browseItem{
		{ID: 100, TS: ts.Add(2 * time.Hour)},
		{ID: 200, TS: ts.Add(2 * time.Hour)},
		{ID: 300, TS: ts.Add(2 * time.Hour)},
		{ID: 150, TS: ts.Add(time.Hour)},
		{ID: 250, TS: ts.Add(time.Hour)},
		{ID: 400, TS: ts.Add(3 * time.Hour)},
	}
	permutations := [][]browseItem{
		items,
		{items[5], items[0], items[1], items[2], items[3], items[4]},
		{items[3], items[4], items[5], items[0], items[1], items[2]},
		{items[2], items[0], items[4], items[1], items[5], items[3]},
	}
	var reference []int64
	for i, perm := range permutations {
		envs := buildBrowse(perm)
		sortBrowse(envs)
		walk, _, _ := walkKeyset(t, envs, coretype.RetrievalModeBrowse, 2)
		if i == 0 {
			reference = walk
			continue
		}
		if !reflect.DeepEqual(walk, reference) {
			t.Fatalf("permutation %d walked %v, reference %v — insertion order LEAKED into browse order",
				i, walk, reference)
		}
	}
}

// TestKeyset_RankedMidResume pins mid-list resume for ranked mode:
// starting from a keyset position mid-way through the sorted list
// yields exactly the strictly-later suffix, with no overlap and no
// omission. Table-drives over several mid positions including tie
// members, and runs the whole table under EACH ranked mode so the
// per-mode ID-tie direction (Lex/Sem DESC vs Hybrid ASC) is exercised.
func TestKeyset_RankedMidResume(t *testing.T) {
	items := []rankedItem{
		{ID: 10, Score: 10.0},
		{ID: 20, Score: 9.0},
		{ID: 25, Score: 9.0}, // tie
		{ID: 30, Score: 8.0},
		{ID: 40, Score: 7.0},
		{ID: 50, Score: 6.0},
	}
	// Per-mode expected sorted order. Score-9 tie splits by ID direction:
	// Lex/Sem (DESC) → 25 before 20; Hybrid (ASC) → 20 before 25.
	type resumeCase struct {
		name string
		pos  KeysetPosition
		want []int64
	}
	casesByMode := map[coretype.RetrievalMode][]resumeCase{
		coretype.RetrievalModeLexical: {
			{"resume after top", KeysetPosition{SortKey: 10, ItemID: 10}, []int64{25, 20, 30, 40, 50}},
			{"resume mid at first tie (larger-ID under DESC)", KeysetPosition{SortKey: 9, ItemID: 25}, []int64{20, 30, 40, 50}},
			{"resume mid at second tie (smaller-ID under DESC)", KeysetPosition{SortKey: 9, ItemID: 20}, []int64{30, 40, 50}},
			{"resume near end", KeysetPosition{SortKey: 7, ItemID: 40}, []int64{50}},
			{"resume at bottom leaves empty", KeysetPosition{SortKey: 6, ItemID: 50}, nil},
		},
		coretype.RetrievalModeSemantic: {
			{"resume after top", KeysetPosition{SortKey: 10, ItemID: 10}, []int64{25, 20, 30, 40, 50}},
			{"resume mid at first tie (larger-ID under DESC)", KeysetPosition{SortKey: 9, ItemID: 25}, []int64{20, 30, 40, 50}},
			{"resume mid at second tie (smaller-ID under DESC)", KeysetPosition{SortKey: 9, ItemID: 20}, []int64{30, 40, 50}},
			{"resume near end", KeysetPosition{SortKey: 7, ItemID: 40}, []int64{50}},
			{"resume at bottom leaves empty", KeysetPosition{SortKey: 6, ItemID: 50}, nil},
		},
		coretype.RetrievalModeHybrid: {
			{"resume after top", KeysetPosition{SortKey: 10, ItemID: 10}, []int64{20, 25, 30, 40, 50}},
			{"resume mid at first tie (smaller-ID under ASC)", KeysetPosition{SortKey: 9, ItemID: 20}, []int64{25, 30, 40, 50}},
			{"resume mid at second tie (larger-ID under ASC)", KeysetPosition{SortKey: 9, ItemID: 25}, []int64{30, 40, 50}},
			{"resume near end", KeysetPosition{SortKey: 7, ItemID: 40}, []int64{50}},
			{"resume at bottom leaves empty", KeysetPosition{SortKey: 6, ItemID: 50}, nil},
		},
	}
	for _, mode := range rankedModes {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			envs := buildRanked(items)
			sortRanked(envs, mode)
			for _, tc := range casesByMode[mode] {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					suffix := dropAtOrBefore(envs, mode, &tc.pos)
					gotIDs := extractIDs(suffix)
					if !equalIDsK5(gotIDs, tc.want) {
						t.Fatalf("resume ids=%v, want %v", gotIDs, tc.want)
					}
					// Walk from this mid position with pageSize=2 and confirm
					// the concatenated walk equals the same suffix.
					walked, _, _ := walkKeysetFrom(t, envs, mode, 2, &tc.pos)
					if !equalIDsK5(walked, tc.want) {
						t.Fatalf("walk-from-mid ids=%v, want %v", walked, tc.want)
					}
				})
			}
		})
	}
	_ = rankedTieAscending // helper retained for readers; direction is embedded in per-mode tables.
}

// TestKeyset_BrowseMidResume mirrors the ranked mid-resume test for
// browse mode. Timestamp ties + ID DESC direction are the distinct pin.
func TestKeyset_BrowseMidResume(t *testing.T) {
	base := time.Date(2030, 5, 1, 0, 0, 0, 0, time.UTC)
	items := []browseItem{
		{ID: 100, TS: base.Add(5 * time.Hour)},
		{ID: 80, TS: base.Add(3 * time.Hour)},
		{ID: 70, TS: base.Add(3 * time.Hour)}, // tie: 80 before 70 (DESC)
		{ID: 60, TS: base.Add(2 * time.Hour)},
		{ID: 50, TS: base},
	}
	envs := buildBrowse(items)
	sortBrowse(envs)
	// Sorted order (ts DESC, ID DESC on ties): 100, 80, 70, 60, 50.

	cases := []struct {
		name string
		pos  KeysetPosition
		want []int64
	}{
		{"resume after top", KeysetPosition{Timestamp: base.Add(5 * time.Hour), ItemID: 100}, []int64{80, 70, 60, 50}},
		{"resume mid at first tie", KeysetPosition{Timestamp: base.Add(3 * time.Hour), ItemID: 80}, []int64{70, 60, 50}},
		{"resume mid at second tie", KeysetPosition{Timestamp: base.Add(3 * time.Hour), ItemID: 70}, []int64{60, 50}},
		{"resume at bottom leaves empty", KeysetPosition{Timestamp: base, ItemID: 50}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			suffix := dropAtOrBefore(envs, coretype.RetrievalModeBrowse, &tc.pos)
			gotIDs := extractIDs(suffix)
			if !equalIDsK5(gotIDs, tc.want) {
				t.Fatalf("resume ids=%v, want %v", gotIDs, tc.want)
			}
			walked, _, _ := walkKeysetFrom(t, envs, coretype.RetrievalModeBrowse, 2, &tc.pos)
			if !equalIDsK5(walked, tc.want) {
				t.Fatalf("walk-from-mid ids=%v, want %v", walked, tc.want)
			}
		})
	}
}

// TestKeyset_TieHeavyWalk_Ranked pins the no-overlap/no-omission
// guarantee against a degenerate input: every item shares the same
// score, so the entire walk is driven by the tiebreak direction. If the
// keyset compare had an off-by-one at equal-key boundaries (e.g. treated
// the anchor as strictly-before rather than at-or-before), a tie-heavy
// walk would dup an anchor or skip its neighbor. Runs under every
// ranked mode — the direction diverges between Lex/Sem (DESC) and
// Hybrid (ASC), so a same-mode compare + sort must agree.
func TestKeyset_TieHeavyWalk_Ranked(t *testing.T) {
	items := []rankedItem{
		{ID: 30, Score: 5.0}, {ID: 10, Score: 5.0}, {ID: 60, Score: 5.0},
		{ID: 20, Score: 5.0}, {ID: 50, Score: 5.0}, {ID: 40, Score: 5.0},
	}
	wantByMode := map[coretype.RetrievalMode][]int64{
		coretype.RetrievalModeLexical:  {60, 50, 40, 30, 20, 10}, // DESC ties
		coretype.RetrievalModeSemantic: {60, 50, 40, 30, 20, 10}, // DESC ties
		coretype.RetrievalModeHybrid:   {10, 20, 30, 40, 50, 60}, // ASC ties
	}
	for _, mode := range rankedModes {
		mode := mode
		t.Run(string(mode), func(t *testing.T) {
			envs := buildRanked(items)
			sortRanked(envs, mode)
			wantIDs := wantByMode[mode]
			for _, pageSize := range []int{1, 2, 3, 6, 9} {
				t.Run(namePageSize(pageSize), func(t *testing.T) {
					got, _, _ := walkKeyset(t, envs, mode, pageSize)
					if !reflect.DeepEqual(got, wantIDs) {
						t.Fatalf("tie-heavy ranked walk ids=%v, want %v", got, wantIDs)
					}
					assertNoDuplicates(t, got)
				})
			}
		})
	}
}

// TestKeyset_TieHeavyWalk_Browse mirrors the tie-heavy test for browse.
// All-equal timestamps + ID DESC direction.
func TestKeyset_TieHeavyWalk_Browse(t *testing.T) {
	ts := time.Date(2030, 4, 1, 0, 0, 0, 0, time.UTC)
	items := []browseItem{
		{ID: 30, TS: ts}, {ID: 10, TS: ts}, {ID: 60, TS: ts},
		{ID: 20, TS: ts}, {ID: 50, TS: ts}, {ID: 40, TS: ts},
	}
	envs := buildBrowse(items)
	sortBrowse(envs)
	wantIDs := []int64{60, 50, 40, 30, 20, 10} // browse tiebreak = ID DESC

	for _, pageSize := range []int{1, 2, 3, 6, 9} {
		t.Run(namePageSize(pageSize), func(t *testing.T) {
			got, _, _ := walkKeyset(t, envs, coretype.RetrievalModeBrowse, pageSize)
			if !reflect.DeepEqual(got, wantIDs) {
				t.Fatalf("tie-heavy browse walk ids=%v, want %v", got, wantIDs)
			}
			assertNoDuplicates(t, got)
		})
	}
}

// -----------------------------------------------------------------------
// Local helpers. Kept private to this file — none of them are shareable
// across pagination tests (extractIDs / assertIDs / assertNoDuplicates /
// namePageSize / walkKeysetFrom / equalIDsK5 are all specific to the
// synthetic-walk shape used above).
// -----------------------------------------------------------------------

// extractIDs pulls the ItemID from Constituents[0] on each envelope.
// Returns nil (not an empty slice) when envs is empty so caller-side
// nil-vs-empty comparisons stay unambiguous.
func extractIDs(envs []coretype.Envelope) []int64 {
	if len(envs) == 0 {
		return nil
	}
	out := make([]int64, len(envs))
	for i, e := range envs {
		out[i] = e.Constituents[0].ItemID
	}
	return out
}

// assertIDs verifies that envs in slot 0..N-1 carry the ItemIDs in want,
// in order. Used post-sort to pin the deterministic pipeline order.
func assertIDs(t *testing.T, label string, envs []coretype.Envelope, want []int64) {
	t.Helper()
	got := extractIDs(envs)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s ids=%v, want %v", label, got, want)
	}
}

// assertNoDuplicates fails the test if any ID appears more than once —
// a keyset-resume bug that re-delivered an anchor row would surface
// here even if the walk length otherwise matched.
func assertNoDuplicates(t *testing.T, ids []int64) {
	t.Helper()
	seen := make(map[int64]int, len(ids))
	for i, id := range ids {
		if prev, ok := seen[id]; ok {
			t.Fatalf("duplicate id %d at positions %d and %d", id, prev, i)
		}
		seen[id] = i
	}
}

// namePageSize is a tiny subtest-name shim. Keeps the table pageSize
// discovery visible in `go test -v` output.
func namePageSize(k int) string {
	return "pageSize=" + itoaK5(k)
}

// walkKeysetFrom is walkKeyset with a caller-supplied starting position.
// Used by the mid-resume tests to prove that resuming from an anchor
// mid-list produces exactly the strictly-later suffix, even when the
// walk is broken up into multiple pages after resume.
func walkKeysetFrom(t *testing.T, sortedEnvs []coretype.Envelope, mode coretype.RetrievalMode, pageSize int, start *KeysetPosition) ([]int64, [][]int64, int) {
	t.Helper()
	if pageSize < 1 {
		t.Fatalf("walkKeysetFrom: pageSize=%d must be >= 1", pageSize)
	}
	pos := start
	var allIDs []int64
	var perPage [][]int64
	pages := 0
	safety := len(sortedEnvs)*10 + 5
	for {
		remaining := dropAtOrBefore(sortedEnvs, mode, pos)
		if len(remaining) == 0 {
			return allIDs, perPage, pages
		}
		take := pageSize
		if take > len(remaining) {
			take = len(remaining)
		}
		pageEnvs := remaining[:take]
		pageIDs := extractIDs(pageEnvs)
		allIDs = append(allIDs, pageIDs...)
		perPage = append(perPage, pageIDs)
		pages++
		anchor := positionFrom(pageEnvs[len(pageEnvs)-1], mode)
		pos = &anchor
		if pages > safety {
			t.Fatalf("walkKeysetFrom did not terminate after %d pages", pages)
		}
	}
}

// equalIDsK5 compares two int64 slices treating nil == length-0 as
// equal. The suffix-check tests declare want=nil for "empty remainder"
// and dropAtOrBefore returns nil in that case — a plain reflect.DeepEqual
// would still work, but this helper keeps the intent explicit.
func equalIDsK5(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// itoaK5 is a stdlib-free int→string; keeps the subtest names short and
// avoids importing strconv for one call site.
func itoaK5(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
