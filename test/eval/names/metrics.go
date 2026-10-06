package names

// The SR-10.2 metrics and the SR-10.4 adoption bar.
//
// An arm's output is a ranked candidate list per query (CandidateLists).
// Evaluate turns the lists into per-category and overall metrics; every
// metric is kept as an integer total and the rates are derived from the
// totals, so identical lists give identical numbers and BarVerdict can
// decide on integers.

import (
	"errors"
	"fmt"
)

// TopK is the rank cut of the top-5 hit rate.
const TopK = 5

// Candidate is one poster an arm returned for a query.
type Candidate struct {
	PosterID string `json:"poster_id"`
	// Name is the poster name the candidate was found by: the matcher's
	// matched name, or the name with the best embedding similarity.
	Name string `json:"name"`
	// Score is the matcher's score, or the embedding similarity for an
	// appended neighbour.
	Score float64 `json:"score"`
	// Kind is the matcher's match kind, or KindEmbedding.
	Kind string `json:"kind"`
}

// KindEmbedding is the Kind of a candidate appended by the embedding
// arm.
const KindEmbedding = "embedding"

// CandidateLists holds an arm's ranked candidates, keyed by query ID. A
// query with no candidates has an empty (or nil) list; a query absent
// from the map was not run.
type CandidateLists map[string][]Candidate

// ErrMetrics is wrapped by every error Evaluate and BarVerdict return.
var ErrMetrics = errors.New("name-eval metrics")

// Metrics is one group of queries' metrics. The integer totals are
// always present; the rates are nil (JSON null) when the group has no
// queries, never 0 or NaN.
type Metrics struct {
	// Queries is the number of queries in the group.
	Queries int `json:"queries"`
	// Top5HitRate is Top5Hits / Queries: the share of queries whose
	// labeled poster is among the first TopK candidates.
	Top5HitRate *float64 `json:"top5_hit_rate"`
	// WrongPersonRate is WrongPersonCandidates / Queries: the mean number
	// of returned candidates that are not the labeled poster, wherever
	// they rank.
	WrongPersonRate *float64 `json:"wrong_person_rate"`
	// MeanCandidates is Candidates / Queries.
	MeanCandidates *float64 `json:"mean_candidates_per_query"`

	Top5Hits              int `json:"top5_hits"`
	WrongPersonCandidates int `json:"wrong_person_candidates"`
	Candidates            int `json:"candidates"`
}

// CategoryMetrics is one category's metrics.
type CategoryMetrics struct {
	Category Category `json:"category"`
	Metrics
}

// ArmMetrics is one arm's metrics: one row per category in the fixed
// order (Categories), and the overall row over all queries.
type ArmMetrics struct {
	Categories []CategoryMetrics `json:"categories"`
	Overall    Metrics           `json:"overall"`
}

// Evaluate computes an arm's metrics over qs from its lists. Each
// category row covers the queries of that category; the overall row
// covers every query in qs, computed from the totals rather than as a
// mean of the category rates. A category with no queries reports 0
// queries and nil rates.
//
// It is an error for a query to have no entry in lists, for a list to
// hold the same poster twice, for a query to lack exactly one label, or
// for a query's category to be unknown.
func Evaluate(qs []Query, lists CandidateLists) (ArmMetrics, error) {
	cats := Categories()
	totals := make(map[Category]*Metrics, len(cats))
	for _, c := range cats {
		totals[c] = &Metrics{}
	}
	var overall Metrics
	for _, q := range qs {
		t, ok := totals[q.Category]
		if !ok {
			return ArmMetrics{}, fmt.Errorf("%w: query %q: unknown category %q", ErrMetrics, q.ID, q.Category)
		}
		if len(q.Labels) != 1 {
			return ArmMetrics{}, fmt.Errorf("%w: query %q: has %d labels, want exactly 1", ErrMetrics, q.ID, len(q.Labels))
		}
		list, ok := lists[q.ID]
		if !ok {
			return ArmMetrics{}, fmt.Errorf("%w: query %q: the arm returned no list", ErrMetrics, q.ID)
		}
		hit, wrong, err := scoreList(q, list)
		if err != nil {
			return ArmMetrics{}, err
		}
		for _, m := range []*Metrics{t, &overall} {
			m.Queries++
			m.Candidates += len(list)
			m.WrongPersonCandidates += wrong
			if hit {
				m.Top5Hits++
			}
		}
	}
	out := ArmMetrics{Categories: make([]CategoryMetrics, len(cats))}
	for i, c := range cats {
		out.Categories[i] = CategoryMetrics{Category: c, Metrics: withRates(*totals[c])}
	}
	out.Overall = withRates(overall)
	return out, nil
}

// scoreList reports whether q's label is among the first TopK candidates
// of list, and how many candidates are not the label.
func scoreList(q Query, list []Candidate) (hit bool, wrong int, err error) {
	label := q.Label()
	seen := make(map[string]bool, len(list))
	for i, c := range list {
		if seen[c.PosterID] {
			return false, 0, fmt.Errorf("%w: query %q: poster %q is listed twice", ErrMetrics, q.ID, c.PosterID)
		}
		seen[c.PosterID] = true
		if c.PosterID != label {
			wrong++
		} else if i < TopK {
			hit = true
		}
	}
	return hit, wrong, nil
}

// withRates fills m's rates from its totals; with no queries they stay
// nil.
func withRates(m Metrics) Metrics {
	if m.Queries == 0 {
		m.Top5HitRate, m.WrongPersonRate, m.MeanCandidates = nil, nil, nil
		return m
	}
	n := float64(m.Queries)
	m.Top5HitRate = ratio(float64(m.Top5Hits), n)
	m.WrongPersonRate = ratio(float64(m.WrongPersonCandidates), n)
	m.MeanCandidates = ratio(float64(m.Candidates), n)
	return m
}

func ratio(a, b float64) *float64 {
	r := a / b
	return &r
}

// BarRule is the SR-10.4 adoption bar, as recorded in every verdict.
const BarRule = "met only if the embedding arm raises the overall top-5 hit rate by at least 5 percentage points " +
	"over phonetic+fuzzy and does not raise the overall wrong-person rate (SR-10.4); " +
	"decided on integer totals over the same queries"

// BarMinDeltaPoints is the bar's minimum top-5 gain, in percentage
// points.
const BarMinDeltaPoints = 5

// Verdict is the SR-10.4 adoption-bar verdict.
type Verdict struct {
	Rule string `json:"rule"`
	// Top5DeltaPoints is the embedding arm's overall top-5 hit rate
	// minus phonetic+fuzzy's, in percentage points.
	Top5DeltaPoints float64 `json:"top5_delta_points"`
	// WrongPersonRateDelta is the embedding arm's overall wrong-person
	// rate minus phonetic+fuzzy's.
	WrongPersonRateDelta float64 `json:"wrong_person_rate_delta"`
	// Top5Met: the top-5 gain is at least BarMinDeltaPoints.
	Top5Met bool `json:"top5_met"`
	// WrongPersonMet: the wrong-person rate is not higher.
	WrongPersonMet bool `json:"wrong_person_met"`
	// Met: both parts hold.
	Met bool `json:"met"`
}

// BarVerdict applies the bar to the overall metrics of the two arms,
// which must cover the same non-zero number of queries. The decision
// uses only the integer totals: the top-5 gain is at least 5 points
// exactly when 100 × (hits gained) ≥ 5 × queries, and the wrong-person
// rate is not higher exactly when the wrong-person total is not higher.
// The deltas are reported for reading only.
func BarVerdict(phoneticFuzzy, embedding Metrics) (Verdict, error) {
	n := phoneticFuzzy.Queries
	if n == 0 || embedding.Queries != n {
		return Verdict{}, fmt.Errorf("%w: the bar needs both arms over the same non-zero query count, got %d and %d",
			ErrMetrics, phoneticFuzzy.Queries, embedding.Queries)
	}
	gained := embedding.Top5Hits - phoneticFuzzy.Top5Hits
	moreWrong := embedding.WrongPersonCandidates - phoneticFuzzy.WrongPersonCandidates
	v := Verdict{
		Rule:                 BarRule,
		Top5DeltaPoints:      100 * float64(gained) / float64(n),
		WrongPersonRateDelta: float64(moreWrong) / float64(n),
		Top5Met:              100*gained >= BarMinDeltaPoints*n,
		WrongPersonMet:       moreWrong <= 0,
	}
	v.Met = v.Top5Met && v.WrongPersonMet
	return v, nil
}
