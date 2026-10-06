package namematch

// The one ranking path: Rank scores every accrued name of every poster,
// keeps each poster's best name, applies the threshold and orders the
// candidates. Score exposes the per-name score of the same path.

import (
	"errors"
	"sort"

	"github.com/gabemahoney/recall/internal/namenorm"
)

// ErrEmptyQuery is returned when the query is empty after normalization
// (for example whitespace only, or a lone '@'). Callers turn it into
// their validation error.
var ErrEmptyQuery = errors.New("name query is empty after normalization")

// Name is one accrued name of a poster, as stored.
type Name struct {
	// Display is the stored display (compare) form; candidates report it.
	Display string
	// LookupForm is the stored SR-8.6 lookup form of Display
	// (namenorm.Lookup), matched against the query. A name with an empty
	// lookup form never matches.
	LookupForm string
	// LastSeenSeq is the observation sequence of the name's most recent
	// observation; a higher value is more recent.
	LastSeenSeq int64
	// IsCurrent marks the poster's current name.
	IsCurrent bool
}

// Poster is a poster with its accrued names. Posters sharing an ID are
// treated as one poster holding all their names.
type Poster struct {
	ID    string
	Names []Name
}

// Candidate is one ranked poster.
type Candidate struct {
	PosterID string
	// MatchedName is the display form of the poster's best-matching name.
	MatchedName string
	// MatchedNameIsCurrent reports whether MatchedName is the current
	// name.
	MatchedNameIsCurrent bool
	// CurrentName is the display form of the poster's current name, or
	// "" when the poster has none.
	CurrentName string
	Score       float64
	Kind        Kind
}

// Rank returns every poster whose best-matching name scores at least
// Threshold for query, one candidate per poster, ordered by the reported
// score (Candidate.Score, the float64) descending and then poster ID
// ascending (bytewise). Ordering on the reported value keeps the order
// consistent with what callers see and with keyset paging on (score,
// poster ID): two posters whose exact scores differ but round to the same
// float64 are tied and ordered by ID. The list is complete and unpaged;
// nothing is picked from it.
//
// query is raw text: it is normalized here with namenorm.Lookup, and
// ErrEmptyQuery is returned when nothing is left. Names are matched by
// their stored LookupForm.
//
// A poster's matched name is its highest-scoring name; among equal
// scores the current name wins, then the higher LastSeenSeq, then the
// bytewise-smallest Display (then LookupForm, so the result never depends
// on input order). The candidate's CurrentName is the Display of the name
// marked current; should several be marked, the same order (higher
// LastSeenSeq, then smaller Display) picks one.
//
// In exact mode only names whose LookupForm equals the normalized query
// match; every candidate scores ScoreExact with KindExact.
//
// Rank is pure: it reads only its arguments, never modifies them, and
// returns identical results for identical inputs in any order.
func Rank(query string, exact bool, posters []Poster) ([]Candidate, error) {
	form := namenorm.Lookup(query)
	if form == "" {
		return nil, ErrEmptyQuery
	}
	var q *prepared
	if !exact {
		q = newPrepared(form)
	}

	type best struct {
		matched    *Name
		score      score
		kind       Kind
		current    *Name
		hasMatched bool
	}
	byID := make(map[string]*best, len(posters))
	for pi := range posters {
		p := &posters[pi]
		b := byID[p.ID]
		if b == nil {
			b = &best{}
			byID[p.ID] = b
		}
		for ni := range p.Names {
			n := &p.Names[ni]
			if n.IsCurrent && (b.current == nil || moreRecent(n, b.current)) {
				b.current = n
			}
			if n.LookupForm == "" {
				continue
			}
			var s score
			var k Kind
			switch {
			case exact:
				if n.LookupForm != form {
					continue
				}
				s, k = scoreExact, KindExact
			default:
				s, k = scoreName(q, newTarget(n.LookupForm))
				if k == KindNone {
					continue
				}
			}
			if !b.hasMatched {
				b.matched, b.score, b.kind, b.hasMatched = n, s, k, true
				continue
			}
			if c := s.cmp(b.score); c > 0 || (c == 0 && preferName(n, b.matched)) {
				b.matched, b.score, b.kind, b.hasMatched = n, s, k, true
			}
		}
	}

	// The threshold compares exact scores. The output order compares the
	// reported float64 scores, so it is the order callers see and the one
	// keyset paging resumes by: two exact scores that round to the same
	// float64 are tied and ordered by poster ID.
	type ranked struct {
		id    string
		b     *best
		score float64
	}
	kept := make([]ranked, 0, len(byID))
	for id, b := range byID {
		if b.hasMatched && b.score.cmp(scoreThreshold) >= 0 {
			kept = append(kept, ranked{id, b, b.score.float()})
		}
	}
	sort.Slice(kept, func(i, j int) bool {
		if kept[i].score != kept[j].score {
			return kept[i].score > kept[j].score
		}
		return kept[i].id < kept[j].id
	})
	out := make([]Candidate, len(kept))
	for i, r := range kept {
		b := r.b
		out[i] = Candidate{
			PosterID:             r.id,
			MatchedName:          b.matched.Display,
			MatchedNameIsCurrent: b.matched.IsCurrent,
			Score:                r.score,
			Kind:                 b.kind,
		}
		if b.current != nil {
			out[i].CurrentName = b.current.Display
		}
	}
	return out, nil
}

// preferName reports whether a wins a score tie against b: the current
// name first, then the more recently observed, then the bytewise-smaller
// display form, then the bytewise-smaller lookup form.
func preferName(a, b *Name) bool {
	if a.IsCurrent != b.IsCurrent {
		return a.IsCurrent
	}
	return moreRecent(a, b)
}

// moreRecent orders names by LastSeenSeq descending, then Display and
// LookupForm ascending.
func moreRecent(a, b *Name) bool {
	if a.LastSeenSeq != b.LastSeenSeq {
		return a.LastSeenSeq > b.LastSeenSeq
	}
	if a.Display != b.Display {
		return a.Display < b.Display
	}
	return a.LookupForm < b.LookupForm
}

// Score scores query against one name's stored lookup form by the same
// table and multi-token rule Rank uses, with no threshold applied: a
// non-match is 0 and KindNone. query is raw text, normalized here;
// ErrEmptyQuery is returned when nothing is left.
func Score(query, lookupForm string) (float64, Kind, error) {
	form := namenorm.Lookup(query)
	if form == "" {
		return 0, KindNone, ErrEmptyQuery
	}
	if lookupForm == "" {
		return 0, KindNone, nil
	}
	s, k := scoreName(newPrepared(form), newTarget(lookupForm))
	return s.float(), k, nil
}
