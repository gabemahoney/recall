package namematch

// The one ranking path: Rank scores every accrued name of every poster,
// keeps each poster's best name, applies the threshold and orders the
// candidates. Score exposes the per-name score of the same path.

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"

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
	// In fuzzy mode every distinct stored lookup form is scored once up
	// front (scoreForms); formOf maps each name, in input order, to its
	// form's score, or -1 for an empty form.
	var (
		formOf []int32
		scored []formScore
	)
	if !exact {
		formOf, scored = scoreForms(newPrepared(form), posters)
	}

	type best struct {
		matched    *Name
		score      score
		kind       Kind
		current    *Name
		hasMatched bool
	}
	slotOf := make(map[string]int32, len(posters))
	ids := make([]string, 0, len(posters))
	bests := make([]best, 0, len(posters))
	k := 0 // index of the next name in input order
	for pi := range posters {
		p := &posters[pi]
		slot, ok := slotOf[p.ID]
		if !ok {
			slot = int32(len(bests))
			slotOf[p.ID] = slot
			ids = append(ids, p.ID)
			bests = append(bests, best{})
		}
		b := &bests[slot]
		for ni := range p.Names {
			n := &p.Names[ni]
			fi := int32(-1)
			if !exact {
				fi = formOf[k]
			}
			k++
			if n.IsCurrent && (b.current == nil || moreRecent(n, b.current)) {
				b.current = n
			}
			if n.LookupForm == "" {
				continue
			}
			var s score
			var kd Kind
			switch {
			case exact:
				if n.LookupForm != form {
					continue
				}
				s, kd = scoreExact, KindExact
			default:
				s, kd = scored[fi].s, scored[fi].k
				if kd == KindNone {
					continue
				}
			}
			if !b.hasMatched {
				b.matched, b.score, b.kind, b.hasMatched = n, s, kd, true
				continue
			}
			if c := s.cmp(b.score); c > 0 || (c == 0 && preferName(n, b.matched)) {
				b.matched, b.score, b.kind, b.hasMatched = n, s, kd, true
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
	var kept []ranked
	for i := range bests {
		if b := &bests[i]; b.hasMatched && b.score.cmp(scoreThreshold) >= 0 {
			kept = append(kept, ranked{ids[i], b, b.score.float()})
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

// formScore is one distinct lookup form's score for the call's query.
type formScore struct {
	s score
	k Kind
}

// formChunk is how many distinct forms a scoring worker claims at a
// time; minFormsPerWorker is the fewest forms worth a worker of their
// own.
const (
	formChunk         = 256
	minFormsPerWorker = 1024
)

// testHookScoreForm, when non-nil, is called with each distinct form
// just before it is scored, on the goroutine scoring it. It exists only
// so tests can force a panic inside a scoring goroutine; export_test.go
// sets it and production code never does.
var testHookScoreForm func(form string)

// workerPanic carries a panic recovered on a scoring goroutine back to
// the calling goroutine, which panics again with it. It keeps the
// original value and the stack of the goroutine that panicked, which the
// re-panic would otherwise lose; printed (%v), it shows both. When the
// original value is an error, Unwrap returns it.
type workerPanic struct {
	value any
	stack []byte
}

func (p *workerPanic) Error() string {
	return fmt.Sprintf("namematch: panic in scoring goroutine: %v\n%s", p.value, p.stack)
}

func (p *workerPanic) Unwrap() error {
	err, _ := p.value.(error)
	return err
}

// scoreForms scores each distinct non-empty lookup form among the
// posters' names once (a form's score depends only on the form and the
// query) and returns, per name in input order (posters in order, then
// each poster's names in order), the index of its form's score, or -1
// for an empty form. Forms are scored on up to GOMAXPROCS goroutines,
// each with its own target; every score lands in its form's slot, so
// the result does not depend on scheduling.
//
// A panic on a scoring goroutine does not escape it: the goroutine
// recovers it, the first one recovered is kept, the other goroutines stop
// at their next chunk, and once all have finished scoreForms panics on
// the calling goroutine with a *workerPanic holding the value. A caller's
// recover (the MCP tool handlers') therefore contains it exactly as it
// would a panic on the calling goroutine itself.
func scoreForms(q *prepared, posters []Poster) ([]int32, []formScore) {
	total := 0
	for i := range posters {
		total += len(posters[i].Names)
	}
	formOf := make([]int32, total)
	index := make(map[string]int32)
	var forms []string
	k := 0
	for pi := range posters {
		for ni := range posters[pi].Names {
			f := posters[pi].Names[ni].LookupForm
			fi := int32(-1)
			if f != "" {
				var ok bool
				if fi, ok = index[f]; !ok {
					fi = int32(len(forms))
					index[f] = fi
					forms = append(forms, f)
				}
			}
			formOf[k] = fi
			k++
		}
	}

	scored := make([]formScore, len(forms))
	scoreRange := func(t *target, lo, hi int) {
		for i := lo; i < hi; i++ {
			if testHookScoreForm != nil {
				testHookScoreForm(forms[i])
			}
			t.reset(forms[i])
			s, kd := scoreName(q, t)
			scored[i] = formScore{s, kd}
		}
	}
	workers := min(runtime.GOMAXPROCS(0), len(forms)/minFormsPerWorker)
	if workers <= 1 {
		scoreRange(&target{}, 0, len(forms))
		return formOf, scored
	}
	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		panicked atomic.Pointer[workerPanic]
	)
	for range workers {
		wg.Go(func() {
			defer func() {
				if v := recover(); v != nil {
					panicked.CompareAndSwap(nil, &workerPanic{value: v, stack: debug.Stack()})
				}
			}()
			var t target
			for panicked.Load() == nil {
				lo := int(next.Add(formChunk)) - formChunk
				if lo >= len(forms) {
					return
				}
				scoreRange(&t, lo, min(lo+formChunk, len(forms)))
			}
		})
	}
	wg.Wait()
	if p := panicked.Load(); p != nil {
		panic(p)
	}
	return formOf, scored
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
