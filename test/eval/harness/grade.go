package harness

// Grading. Two kinds:
//
//   - item_set: compare the returned constituent set (as corpus ts
//     values) against the labeled set. exact → A; symmetric
//     difference (misses + extras) ≤ near_threshold → B; otherwise
//     >50% of the expected set recalled → C; else F.
//   - content_check: keyword presence over the returned envelopes'
//     text/author/channel. Score = fraction of (must + should) terms
//     present, with ALL must terms required for an A; thresholds from
//     the query's grade_thresholds.

// A third kind, current_decision (GradeCurrentDecision), grades a
// decision that was later reversed. The labeled item_ids are the
// CURRENT set C, stale_item_ids the STALE set S; anything else
// delivered is NEUTRAL. rank(x) is the 1-based index of the first
// graded ENVELOPE whose ts list contains x (∞ if not delivered);
// rC / rS are the min rank over C / S. Then
//
//	score = [rC < ∞] × (1 − 0.25·[rS < ∞] − 0.25·[rS < rC])
//
// current only → A 1.00; stale at or below current (a same-envelope
// tie included) → B 0.75; stale above current → C 0.50; current not
// surfaced → F 0. Neutral extras are counted in the reasoning but do
// not affect the grade. Ranking by envelope, not item position, is
// deliberate: a chunk flattens its constituents chronologically, so
// item position would always put a same-chunk stale message above
// its reversal.
//
// The runner grades current_decision both ways over the same envelope
// head. The primary grade, score, reasoning and ranks keep the historical
// selection: MatchedConstituents when non-empty, else Constituents.
// FullConstituents records the alternative grade and ranks using every
// envelope's full Constituents. Both selections use envelopeItemIDs in
// run.go, skip unknown permalinks and preserve empty envelope ranks.
//
// In lexical mode a chunk's Text shows the whole chunk, while its
// MatchedConstituents holds the retrieval-selected subset. Direct chunk
// hits select items containing any query token, falling back to all
// constituents if none match, before applying active filters. Chunks folded
// from item hits retain those hits as their matched selection when direct
// chunk hits merge into them. In the pin below, only the stale item matches
// all query terms; the visible reversal is absent from the primary grade
// but present in FullConstituents.
// See current_decision_e2e_test.go: cd-notes-fact/matched-only-chunk-omits-current-reversal pins both grades.
// Both grades appear side by side in the RunAll log and PrintReport;
// rollups use the primary grade. Only current_decision is graded both ways;
// item_set and content_check are graded once. FullConstituents is omitted
// for other query kinds and for batch-planner or execution failures.

import (
	"fmt"
	"sort"
	"strings"
)

// GradeResult is one query's grading outcome.
type GradeResult struct {
	Grade     string  `json:"grade"`
	Score     float64 `json:"score"`
	Reasoning string  `json:"reasoning"`
}

// GradeItemSet grades a returned ts set against the expectation.
func GradeItemSet(expected, returned []string, tol *Tolerance) GradeResult {
	if tol == nil {
		t := DefaultTolerance
		tol = &t
	}
	expSet := toSet(expected)
	retSet := toSet(returned)

	var hits, misses, extras int
	for id := range expSet {
		if _, ok := retSet[id]; ok {
			hits++
		} else {
			misses++
		}
	}
	for id := range retSet {
		if _, ok := expSet[id]; !ok {
			extras++
		}
	}

	overlap := 0.0
	if len(expSet) > 0 {
		overlap = float64(hits) / float64(len(expSet))
	}
	detail := fmt.Sprintf("expected %d, returned %d: %d hit, %d missed, %d extra (recall %.0f%%)",
		len(expSet), len(retSet), hits, misses, extras, overlap*100)

	switch {
	case misses == 0 && extras == 0:
		return GradeResult{Grade: tol.Exact, Score: 1, Reasoning: "exact set match; " + detail}
	case misses+extras <= tol.NearThreshold:
		return GradeResult{Grade: tol.Near, Score: overlap, Reasoning: "near match; " + detail}
	case overlap > 0.5:
		return GradeResult{Grade: tol.Far, Score: overlap, Reasoning: "majority recalled; " + detail}
	default:
		return GradeResult{Grade: tol.Wrong, Score: overlap, Reasoning: "insufficient overlap; " + detail}
	}
}

// GradeContentCheck grades keyword coverage over haystack (the
// concatenated returned content, case-insensitive).
func GradeContentCheck(must, should []string, haystack string, thresholds map[string]string) GradeResult {
	hay := strings.ToLower(haystack)
	var missingMust, missingShould []string
	found := 0
	for _, term := range must {
		if strings.Contains(hay, strings.ToLower(term)) {
			found++
		} else {
			missingMust = append(missingMust, term)
		}
	}
	for _, term := range should {
		if strings.Contains(hay, strings.ToLower(term)) {
			found++
		} else {
			missingShould = append(missingShould, term)
		}
	}
	total := len(must) + len(should)
	score := 1.0
	if total > 0 {
		score = float64(found) / float64(total)
	}

	detail := fmt.Sprintf("%d/%d terms present", found, total)
	if len(missingMust) > 0 {
		detail += "; missing must: " + strings.Join(missingMust, ", ")
	}
	if len(missingShould) > 0 {
		detail += "; missing should: " + strings.Join(missingShould, ", ")
	}

	// A requires every must AND every should; B/C come from the
	// declared percentage thresholds (defaults 80% / 50%).
	bMin, cMin := 0.8, 0.5
	if v, ok := thresholds["B"]; ok {
		if p, err := parsePercent(v); err == nil {
			bMin = p
		}
	}
	if v, ok := thresholds["C"]; ok {
		if p, err := parsePercent(v); err == nil {
			cMin = p
		}
	}
	switch {
	case len(missingMust) == 0 && len(missingShould) == 0:
		return GradeResult{Grade: "A", Score: score, Reasoning: "all terms present; " + detail}
	case len(missingMust) == 0 && score >= bMin:
		return GradeResult{Grade: "B", Score: score, Reasoning: detail}
	case score >= cMin:
		return GradeResult{Grade: "C", Score: score, Reasoning: detail}
	default:
		return GradeResult{Grade: "F", Score: score, Reasoning: detail}
	}
}

// RankNotDelivered is MinEnvelopeRank's sentinel for "no id in the
// set was delivered" (rank ∞). It is 0 so it doubles as the omitted
// value of QueryResult's current_rank / stale_rank.
const RankNotDelivered = 0

// MinEnvelopeRank returns the smallest 1-based envelope index i such
// that envelopeTs[i-1] contains any of ids, or RankNotDelivered when
// none does (including when ids or envelopeTs is empty). Every
// envelope occupies its rank position even if its ts list is empty
// (e.g. it carried only unknown permalinks).
func MinEnvelopeRank(ids []string, envelopeTs [][]string) int {
	want := toSet(ids)
	for i, ts := range envelopeTs {
		for _, id := range ts {
			if _, ok := want[id]; ok {
				return i + 1
			}
		}
	}
	return RankNotDelivered
}

// GradeCurrentDecision grades a current_decision query: current is the
// CURRENT set C, stale the STALE set S, and envelopeTs the graded
// envelopes' corpus ts values in delivery order. See the file header
// for the rule. The reasoning always names both ranks, the outcome and
// the neutral count, e.g. "current@1 stale@3 (stale below current); 4
// neutral" or "current absent stale@2 (stale only); 0 neutral".
func GradeCurrentDecision(current, stale []string, envelopeTs [][]string) GradeResult {
	rC := MinEnvelopeRank(current, envelopeTs)
	rS := MinEnvelopeRank(stale, envelopeTs)

	curSet := toSet(current)
	staleSet := toSet(stale)
	neutral := map[string]struct{}{}
	for _, ts := range envelopeTs {
		for _, id := range ts {
			_, isCur := curSet[id]
			_, isStale := staleSet[id]
			if !isCur && !isStale {
				neutral[id] = struct{}{}
			}
		}
	}

	curTok := "current absent"
	if rC != RankNotDelivered {
		curTok = fmt.Sprintf("current@%d", rC)
	}
	staleTok := "stale@none"
	if rS != RankNotDelivered {
		staleTok = fmt.Sprintf("stale@%d", rS)
	}

	var grade, outcome string
	var score float64
	switch {
	case rC == RankNotDelivered && rS != RankNotDelivered:
		grade, score, outcome = "F", 0, "stale only"
	case rC == RankNotDelivered:
		grade, score, outcome = "F", 0, "nothing surfaced"
	case rS == RankNotDelivered:
		grade, score, outcome = "A", 1, "current only"
	case rS > rC:
		grade, score, outcome = "B", 0.75, "stale below current"
	case rS == rC:
		grade, score, outcome = "B", 0.75, "stale same envelope"
	default: // rS < rC
		grade, score, outcome = "C", 0.5, "stale above current"
	}

	return GradeResult{
		Grade:     grade,
		Score:     score,
		Reasoning: fmt.Sprintf("%s %s (%s); %d neutral", curTok, staleTok, outcome, len(neutral)),
	}
}

func toSet(ids []string) map[string]struct{} {
	set := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		set[id] = struct{}{}
	}
	return set
}

// GradeOrder ranks grades for the rollup (A best).
var GradeOrder = []string{"A", "B", "C", "D", "F"}

// Rollup counts grades.
func Rollup(grades []string) map[string]int {
	out := map[string]int{}
	for _, g := range GradeOrder {
		out[g] = 0
	}
	for _, g := range grades {
		out[g]++
	}
	return out
}

// sortedKeys is a tiny helper for deterministic map rendering.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
