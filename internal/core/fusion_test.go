package core

// Unit tests for the reciprocal-rank fusion math in fusion.go
// (ticket t3.o7w.id.co.4i). Pure algorithmic pins: no store, no
// embedder, no filter — the tests build []coretype.Envelope from
// synthetic int64 ItemIDs and call fuseRRF directly.
//
// SR-10.1: synthetic numeric ItemIDs used here are NOT corpus literals
// (see the ticket's stale-check corrections). The literal ban covers
// corpus text / external IDs / channel names / query strings; pure-math
// tables of int64 ranks and IDs are outside that ban and precedented
// by other in-package unit tests.
//
// In-package (package core) so tests reference the unexported rrfK
// constant directly — per fusion.go's file header, k is deliberately
// unexported and tests are expected to reference the constant rather
// than hardcoding 60.

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
)

// envF builds a minimal envelope carrying a single Constituent with the
// given synthetic ItemID. The envelope's Score/Mode are intentionally
// left at their zero values so a test failure that reads them as-is (a
// bug where fuseRRF does not overwrite Score or Mode) surfaces cleanly.
func envF(id int64) coretype.Envelope {
	return coretype.Envelope{
		Constituents: []coretype.Constituent{{ItemID: id}},
	}
}

// listF builds a ranked list from a sequence of synthetic ItemIDs. The
// slice index + 1 is the 1-based rank per SR-5.1.
func listF(ids ...int64) []coretype.Envelope {
	out := make([]coretype.Envelope, len(ids))
	for i, id := range ids {
		out[i] = envF(id)
	}
	return out
}

// rrfContrib returns 1/(rrfK+rank), the per-leg contribution for an
// item at 1-based rank. Deriving expected scores from the package
// constant (rather than hardcoding 1/61, 1/62, ...) means a future
// change to rrfK is a single edit in fusion.go and this file continues
// to compute the correct expectation.
func rrfContrib(rank int) float64 {
	return 1.0 / float64(rrfK+rank)
}

// approxEq is a float comparator tolerant of the rounding differences
// between (a+b) and (b+a) accumulation orders. RRF sums a handful of
// tiny reciprocals so a relative epsilon at 1e-12 is orders of
// magnitude larger than any drift the map-iteration order could
// introduce.
func approxEq(a, b float64) bool {
	if a == b {
		return true
	}
	d := math.Abs(a - b)
	if d < 1e-12 {
		return true
	}
	return d/math.Max(math.Abs(a), math.Abs(b)) < 1e-12
}

// idsOf pulls the ordered ItemIDs off a fused envelope slice — the
// canonical way to compare fusion output order without depending on
// the (unspecified for equal-score cases) map iteration order of
// non-tiebreak fields.
func idsOf(envs []coretype.Envelope) []int64 {
	out := make([]int64, len(envs))
	for i, e := range envs {
		out[i] = e.Constituents[0].ItemID
	}
	return out
}

// scoreByID indexes a fused envelope slice by ItemID for O(1) score
// lookups in table-driven expectation checks.
func scoreByID(envs []coretype.Envelope) map[int64]float64 {
	out := make(map[int64]float64, len(envs))
	for _, e := range envs {
		out[e.Constituents[0].ItemID] = e.Score
	}
	return out
}

// TestFuseRRF_FormulaCorrectness pins the SR-5.1 RRF math. For each row,
// the expected score for a given ItemID is the sum of 1/(rrfK+rank)
// contributions across the legs it appears in — computed by summing
// rrfContrib(rank) rather than by hardcoding the value, so the rrfK
// constant drives both sides of the assertion.
func TestFuseRRF_FormulaCorrectness(t *testing.T) {
	type row struct {
		name        string
		a           []int64 // leg-a ItemIDs in rank order (rank = index+1)
		b           []int64 // leg-b ItemIDs in rank order
		wantOrdered []int64 // expected fused order
		wantScore   map[int64]float64
	}

	rows := []row{
		{
			name: "full overlap, same order — each item scores 2*contrib(rank)",
			a:    []int64{1, 2, 3},
			b:    []int64{1, 2, 3},
			// Score(1) = 2/(k+1); Score(2) = 2/(k+2); Score(3) = 2/(k+3)
			// — monotone in rank, so the fused order is the input order.
			wantOrdered: []int64{1, 2, 3},
			wantScore: map[int64]float64{
				1: rrfContrib(1) + rrfContrib(1),
				2: rrfContrib(2) + rrfContrib(2),
				3: rrfContrib(3) + rrfContrib(3),
			},
		},
		{
			name: "full overlap, reversed order — top item is the one ranked high in both legs on average",
			a:    []int64{10, 20, 30},
			b:    []int64{30, 20, 10},
			// 10: 1/(k+1)+1/(k+3); 20: 2/(k+2); 30: 1/(k+3)+1/(k+1) == 10.
			// 20 has 2/(k+2) which is larger than 1/(k+1)+1/(k+3) for k=60?
			//   2/62 ≈ 0.032258; 1/61+1/63 ≈ 0.016393+0.015873 = 0.032266.
			// So 10 and 30 tie (both ≈ 0.032266) and are ordered by ItemID asc.
			// 20 comes in between, marginally lower.
			wantOrdered: []int64{10, 30, 20},
			wantScore: map[int64]float64{
				10: rrfContrib(1) + rrfContrib(3),
				20: rrfContrib(2) + rrfContrib(2),
				30: rrfContrib(1) + rrfContrib(3),
			},
		},
		{
			name: "partial membership — items in only one leg keep single-leg score",
			a:    []int64{1, 2},
			b:    []int64{3, 4},
			// All four disjoint; only-in-one leg contributes exactly one term.
			wantOrdered: []int64{1, 3, 2, 4}, // rank1 items tie, sorted by ID; rank2 items tie, sorted by ID
			wantScore: map[int64]float64{
				1: rrfContrib(1),
				2: rrfContrib(2),
				3: rrfContrib(1),
				4: rrfContrib(2),
			},
		},
		{
			name: "mixed overlap — one shared, two disjoint",
			a:    []int64{7, 8}, // 7@1, 8@2
			b:    []int64{9, 7}, // 9@1, 7@2 (shared)
			// 7: 1/(k+1)+1/(k+2); 9: 1/(k+1); 8: 1/(k+2).
			// 7 strictly wins (two contributions); 9 > 8 (rank 1 > rank 2).
			wantOrdered: []int64{7, 9, 8},
			wantScore: map[int64]float64{
				7: rrfContrib(1) + rrfContrib(2),
				8: rrfContrib(2),
				9: rrfContrib(1),
			},
		},
	}

	for _, r := range rows {
		r := r
		t.Run(r.name, func(t *testing.T) {
			got := fuseRRF(listF(r.a...), listF(r.b...))

			if !reflect.DeepEqual(idsOf(got), r.wantOrdered) {
				t.Fatalf("fused order: got %v, want %v", idsOf(got), r.wantOrdered)
			}

			gotScores := scoreByID(got)
			if len(gotScores) != len(r.wantScore) {
				t.Fatalf("score map size: got %d, want %d", len(gotScores), len(r.wantScore))
			}
			for id, wantS := range r.wantScore {
				gotS, ok := gotScores[id]
				if !ok {
					t.Errorf("missing item %d in output", id)
					continue
				}
				if !approxEq(gotS, wantS) {
					t.Errorf("item %d score: got %.17g, want %.17g (diff %.3e)",
						id, gotS, wantS, gotS-wantS)
				}
			}
		})
	}
}

// TestFuseRRF_OneLegEmpty is the SR-5.1 PM-required corner case: a
// hybrid dispatch where one leg returns zero hits under the shared
// filter must degrade to "the other leg's items, RRF-reweighted", with
// no error. Both directions are pinned so an implementation that
// special-cases only a or only b regresses visibly.
func TestFuseRRF_OneLegEmpty(t *testing.T) {
	ids := []int64{100, 200, 300}
	full := listF(ids...)

	t.Run("a empty; b populated — output is b's items, RRF-reweighted", func(t *testing.T) {
		got := fuseRRF(nil, full)
		if len(got) != len(full) {
			t.Fatalf("output len: got %d, want %d", len(got), len(full))
		}
		if !reflect.DeepEqual(idsOf(got), ids) {
			t.Fatalf("order: got %v, want %v", idsOf(got), ids)
		}
		for i, e := range got {
			want := rrfContrib(i + 1)
			if !approxEq(e.Score, want) {
				t.Errorf("envs[%d] score: got %.17g, want %.17g", i, e.Score, want)
			}
			if e.Mode != coretype.RetrievalModeHybrid {
				t.Errorf("envs[%d] Mode: got %q, want %q",
					i, e.Mode, coretype.RetrievalModeHybrid)
			}
		}
	})

	t.Run("b empty; a populated — output is a's items, RRF-reweighted", func(t *testing.T) {
		got := fuseRRF(full, nil)
		if len(got) != len(full) {
			t.Fatalf("output len: got %d, want %d", len(got), len(full))
		}
		if !reflect.DeepEqual(idsOf(got), ids) {
			t.Fatalf("order: got %v, want %v", idsOf(got), ids)
		}
		for i, e := range got {
			want := rrfContrib(i + 1)
			if !approxEq(e.Score, want) {
				t.Errorf("envs[%d] score: got %.17g, want %.17g", i, e.Score, want)
			}
			if e.Mode != coretype.RetrievalModeHybrid {
				t.Errorf("envs[%d] Mode: got %q, want %q",
					i, e.Mode, coretype.RetrievalModeHybrid)
			}
		}
	})

	t.Run("both legs empty — empty output, no panic, no error", func(t *testing.T) {
		got := fuseRRF(nil, nil)
		if len(got) != 0 {
			t.Fatalf("both-empty output should be empty; got len=%d (%v)", len(got), idsOf(got))
		}
	})
}

// TestFuseRRF_TiebreakDeterminism pins the SR-5.1 determinism contract:
// items with byte-identical fused scores order by ascending ItemID, and
// that order is stable across repeated invocations regardless of the
// (Go map iteration order) internal accumulation order.
//
// Construction: a=[10,20,30,40], b=[40,30,20,10]. Every item appears
// at rank r in one leg and rank (5-r) in the other, so every fused
// score is 1/(k+r)+1/(k+5-r) — and by the symmetric pairing every
// item ends up with the SAME fused score. The tiebreak alone decides
// the whole order.
func TestFuseRRF_TiebreakDeterminism(t *testing.T) {
	a := listF(10, 20, 30, 40)
	b := listF(40, 30, 20, 10)

	// All four items tie on fused score: 1/(k+1)+1/(k+4) == 1/(k+2)+1/(k+3)?
	// No — those are unequal. The pairing is (1,4), (2,3), (3,2), (4,1),
	// giving two distinct score classes: {10,40} share 1/(k+1)+1/(k+4)
	// and {20,30} share 1/(k+2)+1/(k+3). Within each class, ItemID asc
	// decides. Across classes, the higher-scoring class comes first.
	class14 := rrfContrib(1) + rrfContrib(4) // 10, 40
	class23 := rrfContrib(2) + rrfContrib(3) // 20, 30

	var wantOrder []int64
	if class14 > class23 {
		wantOrder = []int64{10, 40, 20, 30}
	} else if class23 > class14 {
		wantOrder = []int64{20, 30, 10, 40}
	} else {
		// Full tie — every ID sorts asc.
		wantOrder = []int64{10, 20, 30, 40}
	}

	// Invoke many times; every run must produce the exact same order.
	// A regression in the tiebreak or a reliance on map-iteration order
	// surfaces as a mismatch on some iteration well before 100.
	const iters = 100
	for i := 0; i < iters; i++ {
		got := fuseRRF(a, b)
		if !reflect.DeepEqual(idsOf(got), wantOrder) {
			t.Fatalf("iter %d: order got %v, want %v", i, idsOf(got), wantOrder)
		}
		// Within each tied class, verify the fused score is the same
		// value we predicted from the constant — pins both math and tie.
		scores := scoreByID(got)
		if !approxEq(scores[10], class14) || !approxEq(scores[40], class14) {
			t.Fatalf("iter %d: class14 scores wrong: 10=%.17g, 40=%.17g, want %.17g",
				i, scores[10], scores[40], class14)
		}
		if !approxEq(scores[20], class23) || !approxEq(scores[30], class23) {
			t.Fatalf("iter %d: class23 scores wrong: 20=%.17g, 30=%.17g, want %.17g",
				i, scores[20], scores[30], class23)
		}
	}

	// Cross-invocation stability: the last-round output must equal the
	// first-round output byte-for-byte on the fields fusion writes.
	first := fuseRRF(a, b)
	last := fuseRRF(a, b)
	if !reflect.DeepEqual(idsOf(first), idsOf(last)) {
		t.Fatalf("cross-invocation order drift: first=%v last=%v", idsOf(first), idsOf(last))
	}
}

// TestFuseRRF_TiebreakFullEqualityCase pins the pathological all-tied
// case: every fused item has EXACTLY the same score, so ItemID asc
// decides the entire ordering. Constructed by a=[3,1,2], b=[1,2,3] —
// each id appears at rank r in one leg and (4-r) in the other, but
// only for one symmetric ID does that fully cancel; simpler to pin
// directly with a=[1,2] and b=[2,1] → both items at ranks {1,2}, fused
// scores identical, ItemID asc puts 1 before 2.
func TestFuseRRF_TiebreakFullEqualityCase(t *testing.T) {
	got := fuseRRF(listF(1, 2), listF(2, 1))
	want := []int64{1, 2}
	if !reflect.DeepEqual(idsOf(got), want) {
		t.Fatalf("fully-tied order: got %v, want %v (must be ItemID asc)", idsOf(got), want)
	}
	wantScore := rrfContrib(1) + rrfContrib(2)
	for _, e := range got {
		if !approxEq(e.Score, wantScore) {
			t.Errorf("item %d score %.17g, want %.17g",
				e.Constituents[0].ItemID, e.Score, wantScore)
		}
	}
}

// TestFuseRRF_OutputContainment pins the contract that fusion never
// introduces items outside its filtered inputs and never drops any
// input ItemID: |output| == |set(a) ∪ set(b)|, and the two ID sets
// match. This is what makes E10's cross-surface equivalence trivially
// satisfiable — hybrid has no hidden sources.
func TestFuseRRF_OutputContainment(t *testing.T) {
	cases := []struct {
		name string
		a, b []int64
	}{
		{"disjoint legs", []int64{1, 2, 3}, []int64{4, 5, 6}},
		{"heavy overlap", []int64{1, 2, 3, 4}, []int64{4, 3, 2, 1}},
		{"a empty", nil, []int64{7, 8}},
		{"b empty", []int64{9, 10, 11}, nil},
		{"single-element legs", []int64{42}, []int64{42}},
		{"single-element disjoint", []int64{42}, []int64{43}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got := fuseRRF(listF(tc.a...), listF(tc.b...))

			// Build the union set from inputs.
			union := map[int64]struct{}{}
			for _, id := range tc.a {
				union[id] = struct{}{}
			}
			for _, id := range tc.b {
				union[id] = struct{}{}
			}
			if len(got) != len(union) {
				t.Fatalf("output len %d != union size %d", len(got), len(union))
			}

			// Every output ItemID must be in the union.
			seen := map[int64]bool{}
			for _, e := range got {
				id := e.Constituents[0].ItemID
				if _, ok := union[id]; !ok {
					t.Errorf("output contains id %d not in input union", id)
				}
				if seen[id] {
					t.Errorf("output contains duplicate id %d", id)
				}
				seen[id] = true
			}
			// And every union member must be present.
			for id := range union {
				if !seen[id] {
					t.Errorf("union member %d missing from output", id)
				}
			}
		})
	}
}

// TestFuseRRF_EnvelopeModeAndScoreSet pins fuseRRF's per-envelope
// contract from the file header: on every output, Mode is set to
// RetrievalModeHybrid and Score is set to the fused RRF score. The
// input envelopes here carry zero-valued Mode/Score so any output
// field left at the input value is a bug (fusion forgot to overwrite).
func TestFuseRRF_EnvelopeModeAndScoreSet(t *testing.T) {
	got := fuseRRF(listF(1, 2, 3), listF(3, 2, 1))
	if len(got) == 0 {
		t.Fatalf("expected non-empty output")
	}
	for i, e := range got {
		if e.Mode != coretype.RetrievalModeHybrid {
			t.Errorf("envs[%d] Mode: got %q, want %q",
				i, e.Mode, coretype.RetrievalModeHybrid)
		}
		if e.Score == 0 {
			t.Errorf("envs[%d] Score is zero — fusion did not overwrite input zero", i)
		}
		if e.Score < 0 {
			t.Errorf("envs[%d] Score = %.17g; RRF sums positive terms only", i, e.Score)
		}
	}

	// Verify the descending-score ordering invariant explicitly, since
	// callers rely on it for "top-k after fusion".
	if !sort.SliceIsSorted(got, func(i, j int) bool {
		if got[i].Score != got[j].Score {
			return got[i].Score > got[j].Score
		}
		return got[i].Constituents[0].ItemID < got[j].Constituents[0].ItemID
	}) {
		t.Fatalf("output not sorted by (score desc, id asc): %s", debugFused(got))
	}
}

// TestFuseRRF_MalformedEnvelopeSkipped pins the defence-in-depth branch
// in fuseRRF: an input envelope with no Constituents is skipped without
// panicking. Legs are contractually required to populate Constituents;
// this test guards the file-header claim that a malformed leg output
// cannot crash fusion.
func TestFuseRRF_MalformedEnvelopeSkipped(t *testing.T) {
	a := []coretype.Envelope{
		{Constituents: nil}, // malformed — must be skipped
		envF(1),
	}
	b := listF(2)
	got := fuseRRF(a, b)
	if len(got) != 2 {
		t.Fatalf("expected malformed envelope skipped and both real items retained; got %d (%v)",
			len(got), idsOf(got))
	}
	ids := map[int64]bool{}
	for _, e := range got {
		ids[e.Constituents[0].ItemID] = true
	}
	if !ids[1] || !ids[2] {
		t.Fatalf("missing expected ids: got set %v", ids)
	}

	// The real item at rank 2 in a (index 1 after the skipped envelope)
	// must have been scored at rank 2, not rank 1 — the malformed row's
	// index still consumes a rank slot. This pins the current behavior:
	// index-based ranking is not compacted when a malformed row is
	// skipped. (If the intended contract were to compact, this test
	// would surface that gap for the team lead.)
	scores := scoreByID(got)
	if !approxEq(scores[1], rrfContrib(2)) {
		t.Errorf("id 1 score: got %.17g, want %.17g (rank-2 contribution — index-based ranking)",
			scores[1], rrfContrib(2))
	}
	if !approxEq(scores[2], rrfContrib(1)) {
		t.Errorf("id 2 score: got %.17g, want %.17g", scores[2], rrfContrib(1))
	}
}

// debugFused renders a fused slice compactly for failure messages.
func debugFused(envs []coretype.Envelope) string {
	s := "["
	for i, e := range envs {
		if i > 0 {
			s += " "
		}
		s += fmt.Sprintf("{id=%d score=%.6g}", e.Constituents[0].ItemID, e.Score)
	}
	return s + "]"
}
