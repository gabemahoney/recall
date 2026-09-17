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
