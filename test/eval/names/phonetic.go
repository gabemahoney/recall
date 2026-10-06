package names

// The phonetic+fuzzy arm (SR-10.3): the shipping matcher, measured
// offline. All scoring is namematch.Rank, the in-memory ranking entry
// point core lookup uses; this file only maps the set onto its input and
// copies its output.

import (
	"fmt"

	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/internal/namenorm"
)

// MatcherLastSeenSeq is the observation sequence every eval name is
// given: the set has no observation history, so all names are equally
// recent.
const MatcherLastSeenSeq = 1

// MatcherPosters maps the set's posters onto the matcher's poster shape,
// in file order: each name's display form is Name.Text, its lookup form
// is namenorm.Lookup of that, every name is current and every name has
// LastSeenSeq MatcherLastSeenSeq.
func MatcherPosters(s *Set) []namematch.Poster {
	out := make([]namematch.Poster, len(s.Posters))
	for i, p := range s.Posters {
		mp := namematch.Poster{ID: p.ID, Names: make([]namematch.Name, len(p.Names))}
		for j, n := range p.Names {
			display := n.Text()
			mp.Names[j] = namematch.Name{
				Display:     display,
				LookupForm:  namenorm.Lookup(display),
				LastSeenSeq: MatcherLastSeenSeq,
				IsCurrent:   true,
			}
		}
		out[i] = mp
	}
	return out
}

// RunPhoneticFuzzy runs the phonetic+fuzzy arm: for every query of the
// set, namematch.Rank in fuzzy mode (exact off) over MatcherPosters,
// keeping its complete, unpaged list in its order (score descending,
// then poster ID). It needs no network, sidecar or state directory and
// writes nothing. A matcher error (a query empty after normalization)
// aborts the arm.
func RunPhoneticFuzzy(s *Set) (CandidateLists, error) {
	posters := MatcherPosters(s)
	out := make(CandidateLists, len(s.Queries))
	for _, q := range s.Queries {
		ranked, err := namematch.Rank(q.Text, false, posters)
		if err != nil {
			return nil, fmt.Errorf("phonetic+fuzzy arm: query %q: %w", q.ID, err)
		}
		list := make([]Candidate, len(ranked))
		for i, c := range ranked {
			list[i] = Candidate{PosterID: c.PosterID, Name: c.MatchedName, Score: c.Score, Kind: c.Kind.String()}
		}
		out[q.ID] = list
	}
	return out, nil
}
