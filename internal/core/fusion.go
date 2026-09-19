package core

// Reciprocal-rank fusion (RRF) for the hybrid retrieval mode
// (SR-5.1 hybrid). This file is the PURE algorithmic piece the hybrid
// dispatch branch calls between the two existing retrieval legs
// (querySemantic + queryLexical). By construction it performs no I/O:
// no store touch, no embedder call, no filter evaluation. Its whole
// contract is
//
//	fuse(a, b) -> ranked union, deterministically ordered
//
// where a and b are already-ranked lists produced by the legs.
//
// # Formula (SR-5.1)
//
// For an item at 1-based rank r in a leg, that leg contributes
//
//	1 / (rrfK + r)
//
// to the item's fused score. An item's fused score is the sum of its
// contributions across BOTH legs. Items appearing in only one leg
// participate with their single-leg score — the one-leg-empty case
// degrades to "the other leg's items, RRF-reweighted", covering the
// SR-5.1 corner where a leg returns zero hits under the shared filter.
//
// # Fixed k
//
// rrfK is deliberately an UNEXPORTED package-level constant, NOT a
// caller-settable parameter. Per PM decision on t3.o7w.id.ot.nq, a
// parameterized k invites drift from the SRD's fixed-constant contract
// (SR-5.1 pins k=60); tests reference this constant directly so any
// future change is a single-line edit here that ripples through the
// pin sites. Do not add an exported Fuse(k int, ...) — that seam does
// not exist by design.
//
// # Determinism
//
// Output order is:
//
//  1. fused score, descending
//  2. ItemID, ascending  (tiebreak — chosen ascending per this ticket)
//
// The ItemID tiebreak means two items with byte-identical fused scores
// always emerge in the same order across runs, across leg orderings,
// and across process instances. That determinism is what makes the E10
// cross-surface equivalence check trivially satisfiable later: the
// hybrid mode has no hidden ordering state, only its inputs.

import (
	"sort"

	"github.com/gabemahoney/recall/internal/coretype"
)

// rrfK is the SR-5.1 reciprocal-rank fusion constant. Package-private
// by design — see file header. Value pinned at 60, the standard RRF
// constant from Cormack, Clarke & Buettcher (2009).
const rrfK = 60

// fuseRRF merges two ranked envelope lists into a single ranked list
// via reciprocal-rank fusion. Inputs are the legs' outputs in their
// leg-native ranking order (rank 1 = first element). The returned
// envelopes carry:
//
//   - Score set to the fused RRF score (sum of 1/(rrfK+rank) over the
//     legs where the item appears).
//   - Mode set to RetrievalModeHybrid — the fused envelope is a hybrid
//     result, not a semantic or lexical one.
//   - All other envelope fields taken from whichever leg's envelope
//     was encountered FIRST for that ItemID. Since both legs share the
//     same filtered population and shape envelopes identically (item-
//     shaped, one constituent = the item itself), the choice of source
//     leg for the non-Score/Mode fields is observationally irrelevant;
//     this function does not attempt to merge Text or Constituents.
//
// The output length equals |set(a.ItemID) ∪ set(b.ItemID)|. Capping to
// the caller's requested k is the caller's job (Query does it after
// fusion, matching the "k applies AFTER fusion" contract in SR-5.1).
//
// No I/O. No side effects on the input slices.
func fuseRRF(a, b []coretype.Envelope) []coretype.Envelope {
	// One accumulator entry per unique ItemID: the fused score plus
	// the first envelope we saw for that ID (used for Source/Scope/
	// Text/etc. carry-through). Insertion into the map is O(1); the
	// final sort is O(n log n) on the union size.
	type acc struct {
		env   coretype.Envelope
		score float64
	}
	accs := make(map[int64]*acc, len(a)+len(b))

	add := func(list []coretype.Envelope) {
		for i, e := range list {
			// 1-based rank per SR-5.1's RRF formulation.
			rank := i + 1
			contrib := 1.0 / float64(rrfK+rank)
			if len(e.Constituents) == 0 {
				// Envelopes coming from the legs always carry at least
				// one constituent (the item itself); this branch is
				// defence-in-depth. Skip silently so a malformed leg
				// output can't crash fusion.
				continue
			}
			// Key on smallestConstituentID so chunk envelopes (multi-
			// constituent) participate under a stable, unique key regardless
			// of constituent list order. Singleton envelopes have exactly
			// one constituent so smallestConstituentID == Constituents[0].ItemID.
			id := smallestConstituentID(e)
			if cur, ok := accs[id]; ok {
				cur.score += contrib
				continue
			}
			accs[id] = &acc{env: e, score: contrib}
		}
	}
	add(a)
	add(b)

	out := make([]coretype.Envelope, 0, len(accs))
	for _, v := range accs {
		env := v.env
		env.Score = v.score
		env.Mode = coretype.RetrievalModeHybrid
		out = append(out, env)
	}

	// Deterministic order: fused score desc, then smallest-constituent-ID
	// asc as the exact-tie breaker. Using smallestConstituentID keeps the
	// tiebreak stable for chunk envelopes (multi-constituent) and matches
	// the resortRankedEnvelopes hybrid tiebreak (ascending per E4 pin).
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return smallestConstituentID(out[i]) < smallestConstituentID(out[j])
	})
	return out
}
