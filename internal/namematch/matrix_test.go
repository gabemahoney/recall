package namematch_test

// Scope: the SR-8.6 table-driven matrix (SR-18.4, SR-18.5), the one
// place where the scoring table, the multi-token rule, the poster
// score and its name tie-breaks, the threshold and the order are
// tested. Every poster, name and query comes from the testkit
// name-lookup fixture (testkit/name_lookup_fixture.go) through its
// in-memory form, where each expected value is derived by hand from the
// table; the literals below repeat those derivations and are never
// computed by matcher code. Scores compare with a 1e-9 tolerance,
// except the table's decimals that the matcher reports exactly (1.00,
// the prefix and cap 0.95, the typo 0.70 and 0.65, the phonetic 0.60
// and 0.55, and the threshold 0.30), which compare exactly: a score
// one float64 step off one of them is a failure. The float-tie row's
// reported score also compares exactly, since its premise is that two
// different exact scores report one float64.
//
// One row leaves the fixture: the determinism check across goroutines
// needs an input large enough for Rank to score on several, so it ranks
// the SR-20 query mix (testkit.PosterPerfLookupQueries) over a seeded
// poster plan (testkit.PlanPosterPerfDataset) and compares the result at
// GOMAXPROCS 1 with the result on many goroutines, not with literals.
//
// Not here: exact mode and the empty-query validation error (the core
// lookup operation's tests), normalization itself (namenorm's own
// table), the Double Metaphone codes (metaphone_test.go), and a panic
// on a scoring goroutine (rank_panic_test.go).

import (
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/testkit"
)

// threshold is SR-8.6's candidate threshold, written out by hand.
const threshold = 0.30

// sameScore compares a score with its hand-derived value: exactly for
// the table's decimals, within 1e-9 for every other.
func sameScore(got, want float64) bool {
	switch want {
	case 1.00, 0.95, 0.70, 0.65, 0.60, 0.55, 0.30:
		return got == want
	}
	return math.Abs(got-want) <= 1e-9
}

// fixturePoster returns the poster with the given ID from the first
// fixture set holding it, in the matcher's input form.
func fixturePoster(t *testing.T, id string) namematch.Poster {
	t.Helper()
	for _, s := range testkit.NameLookupSets {
		if slices.Contains(s.IDs(), id) {
			return s.MatcherPoster(t, id)
		}
	}
	t.Fatalf("no fixture set has poster %q", id)
	return namematch.Poster{}
}

// nameOf returns the poster's name with the given display form.
func nameOf(t *testing.T, p namematch.Poster, display string) namematch.Name {
	t.Helper()
	for _, n := range p.Names {
		if n.Display == display {
			return n
		}
	}
	t.Fatalf("fixture poster %s has no name %q", p.ID, display)
	return namematch.Name{}
}

// TestMatrixNameScores scores one query against one fixture name. Each
// row then ranks the same pair as a one-name poster, which returns the
// candidate exactly when the score is at or above the threshold.
func TestMatrixNameScores(t *testing.T) {
	cases := []struct {
		name   string
		query  string
		poster string
		target string
		score  float64
		kind   namematch.Kind
	}{
		// Both sides normalized.
		{"normalized/case folded", testkit.NameLookupQueryCase, testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 1.00, namematch.KindExact},
		{"normalized/leading @ and the space after it removed", testkit.NameLookupQueryAt, testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 1.00, namematch.KindExact},
		{"normalized/accents of query and name removed", testkit.NameLookupQueryAccent, testkit.NameLookupAuthorOnlyID, testkit.NameLookupAuthorOnlyName, 1.00, namematch.KindExact},

		// Prefix and substring ratios.
		{"prefix/of a one-token name, ratio over the name", testkit.NameLookupQueryPrefixWhole, testkit.NameLookupLadderNgramID, testkit.NameLookupLadderNgramName, 0.90 + 0.05*4/10, namematch.KindPrefix},
		{"prefix/of a token, ratio over that token", testkit.NameLookupQueryPrefixToken, testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.90 + 0.05*5/8, namematch.KindPrefix},
		{"substring/inside a token, ratio over the whole name", testkit.NameLookupQuerySubstring, testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.80 + 0.05*5/16, namematch.KindSubstring},
		{"precedence/prefix reported over its typo, phonetic and ngram matches", testkit.NameLookupQueryPrecedence, testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 0.90 + 0.05*6/7, namematch.KindPrefix},

		// Typo distance against the allowance of the shorter string.
		{"typo/d=1 at 3 code points (allowance 1)", testkit.NameLookupQueryTypoShort, testkit.NameLookupShortTokenID, testkit.NameLookupShortTokenName, 0.70, namematch.KindTypo},
		{"typo/d=1 below 3 code points (allowance 0) falls to ngram", testkit.NameLookupQueryTypoBelowShort, testkit.NameLookupShortTokenID, testkit.NameLookupShortTokenName, 0.50 * 2 / 17, namematch.KindNgram},
		{"typo/adjacent transposition is one edit", testkit.NameLookupQueryTransposition, testkit.NameLookupShortTokenID, testkit.NameLookupShortTokenName, 0.70, namematch.KindTypo},
		{"typo/d=2 at 6 code points (allowance 2)", testkit.NameLookupQueryTypoLong, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, 0.65, namematch.KindTypo},
		{"typo/true Damerau–Levenshtein: a deletion between transposed letters is d=2, not 3", testkit.NameLookupQueryTypoDamerau, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, 0.65, namematch.KindTypo},
		{"typo/d=2 beyond the shorter string's allowance 1 falls to phonetic", testkit.NameLookupQueryTypoShorterDecides, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, 0.60, namematch.KindPhonetic},
		{"typo/d=2 at 5 code points (6 bytes, allowance 1) falls to ngram", testkit.NameLookupQueryTypoCodePoints, testkit.NameLookupNonASCIIID, testkit.NameLookupNonASCIIName, 0.50 * 6 / 18, namematch.KindNgram},

		// Phonetic codes.
		{"phonetic/query primary equals a token's primary", testkit.NameLookupQueryPhoneticToken, testkit.NameLookupNonASCIIID, testkit.NameLookupNonASCIIName, 0.60, namematch.KindPhonetic},
		{"phonetic/query alternate equals a token's primary", testkit.NameLookupQueryPhoneticAlternate, testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.55, namematch.KindPhonetic},
		{"phonetic/empty codes never match", testkit.NameLookupQueryEmptyCodes, testkit.NameLookupNonLatinID, testkit.NameLookupNonLatinName, 0, namematch.KindNone},

		// Padded-trigram n-grams around the threshold.
		{"ngram/just above the threshold", testkit.NameLookupQueryNgram, testkit.NameLookupNgramAboveID, testkit.NameLookupNgramAboveName, 0.50 * 8 / 13, namematch.KindNgram},
		{"ngram/exactly at the threshold is a candidate", testkit.NameLookupQueryNgramAt, testkit.NameLookupNgramAtID, testkit.NameLookupNgramAtName, 0.30, namematch.KindNgram},
		{"ngram/just below the threshold is not", testkit.NameLookupQueryNgram, testkit.NameLookupNgramBelowID, testkit.NameLookupNgramBelowName, 0.50 * 8 / 14, namematch.KindNgram},

		// Multi-token queries.
		{"multi/mean of token scores with the lowest token kind", testkit.NameLookupQueryMultiMean, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, (0.95 + 0.70) / 2, namematch.KindTypo},
		{"multi/a token above zero but below the threshold still counts", testkit.NameLookupQueryMultiWeakToken, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, (0.95 + 0.50*6/23) / 2, namematch.KindNgram},
		{"multi/a zero-scoring token falls back to the whole query", testkit.NameLookupQueryMultiZeroToken, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, 0.50 * 14 / 30, namematch.KindNgram},
		{"multi/the whole query's higher score wins", testkit.NameLookupQueryMultiWholeWins, testkit.NameLookupNonASCIIID, testkit.NameLookupNonASCIIName, 0.90 + 0.05*10/11, namematch.KindPrefix},
		{"multi/the combined score is capped at 0.95", testkit.NameLookupQueryMultiCap, testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 0.95, namematch.KindPrefix},
		{"multi/tokens matching different name tokens never reach 1", testkit.NameLookupQueryMultiReordered, testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.95, namematch.KindPrefix},
		{"multi/tokens all equal to the name: capped, kind prefix, never exact", testkit.NameLookupQueryMultiRepeated, testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 0.95, namematch.KindPrefix},
		{"multi/an exact mean equal to the cap reports 0.95", testkit.NameLookupQueryMultiAtCap, testkit.NameLookupRenamedID, testkit.NameLookupRenamedPastName, 0.95, namematch.KindPrefix},
		{"multi/an exact mean equal to the threshold is a candidate", testkit.NameLookupQueryMultiAtThreshold, testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.30, namematch.KindNgram},
		{"multi/a mean tying the whole query keeps the whole query's kind", testkit.NameLookupQueryMultiTie, testkit.NameLookupLadderBelowID, testkit.NameLookupLadderBelowName, 0.60, namematch.KindPhonetic},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := nameOf(t, fixturePoster(t, tc.poster), tc.target)
			score, kind, err := namematch.Score(tc.query, n.LookupForm)
			if err != nil {
				t.Fatalf("Score: %v", err)
			}
			if !sameScore(score, tc.score) || kind != tc.kind {
				t.Errorf("Score = %v %q, want %v %q", score, kind, tc.score, tc.kind)
			}

			got, err := namematch.Rank(tc.query, false, []namematch.Poster{{ID: tc.poster, Names: []namematch.Name{n}}})
			if err != nil {
				t.Fatalf("Rank: %v", err)
			}
			var want []namematch.Candidate
			if tc.score >= threshold {
				want = []namematch.Candidate{{PosterID: tc.poster, MatchedName: n.Display, MatchedNameIsCurrent: n.IsCurrent, Score: tc.score, Kind: tc.kind}}
				if n.IsCurrent {
					want[0].CurrentName = n.Display
				}
			}
			checkCandidates(t, got, want)
		})
	}
}

// TestMatrixBandsDisjoint guards the table: every kind's lowest
// possible score is above the next lower kind's highest, which is what
// lets the scorer report the first kind that matches. Each edge is
// formed from the exported table and must equal its hand-written
// SR-8.6 value; a retuned table that makes two bands overlap fails here
// even when the hand-written values are updated with it.
func TestMatrixBandsDisjoint(t *testing.T) {
	// maxTypoDistance is the largest allowance (from 6 code points).
	const maxTypoDistance = 2
	cases := []struct {
		name                string
		higherLowest, want1 float64 // lowest score of the higher kind
		lowerHighest, want2 float64 // highest score of the lower kind
	}{
		{"exact above prefix at ratio 1", namematch.ScoreExact, 1.00, namematch.PrefixBase + namematch.PrefixSpan, 0.95},
		{"prefix (ratio above 0) above substring at ratio 1", namematch.PrefixBase, 0.90, namematch.SubstringBase + namematch.SubstringSpan, 0.85},
		{"substring (ratio above 0) above typo at d=1", namematch.SubstringBase, 0.80, namematch.TypoBase - namematch.TypoStep, 0.70},
		{"typo at d=2 above phonetic primary", namematch.TypoBase - maxTypoDistance*namematch.TypoStep, 0.65, namematch.PhoneticPrimary, 0.60},
		{"phonetic other above ngram at Dice 1", namematch.PhoneticOther, 0.55, namematch.NgramWeight, 0.50},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !sameScore(tc.higherLowest, tc.want1) || !sameScore(tc.lowerHighest, tc.want2) {
				t.Errorf("band edges %v and %v, want %v and %v", tc.higherLowest, tc.lowerHighest, tc.want1, tc.want2)
			}
			if tc.higherLowest <= tc.lowerHighest {
				t.Errorf("bands overlap: higher kind's lowest %v is not above lower kind's highest %v", tc.higherLowest, tc.lowerHighest)
			}
		})
	}
}

// TestMatrixRanking ranks posters: one candidate per poster at its best
// name, the threshold, the order and the name tie-breaks. The order is
// by the reported float64 score, then poster ID: the float-tie row's
// two posters differ in exact score but report the same float64, so
// they are ordered by ID, not by the exact score (the order keyset
// paging on (score, poster ID) resumes by).
func TestMatrixRanking(t *testing.T) {
	main := testkit.NameLookupMainSet
	pick := func(ids ...string) []namematch.Poster {
		out := make([]namematch.Poster, 0, len(ids))
		for _, id := range ids {
			out = append(out, main.MatcherPoster(t, id))
		}
		return out
	}
	current := func(id, name string, score float64, kind namematch.Kind) namematch.Candidate {
		return namematch.Candidate{PosterID: id, MatchedName: name, MatchedNameIsCurrent: true, CurrentName: name, Score: score, Kind: kind}
	}
	cases := []struct {
		name    string
		query   string
		posters []namematch.Poster
		want    []namematch.Candidate
		// bitExact compares every score with ==, not within 1e-9.
		bitExact bool
	}{
		{
			// Ladder IDs ascend from the lowest kind, so only the score
			// orders them; every other main-set name stays below 0.30.
			name:    "kind ladder over the main set: exact first, each kind above the next, sub-threshold absent",
			query:   testkit.NameLookupQueryLadder,
			posters: main.MatcherPosters(),
			want: []namematch.Candidate{
				current(testkit.NameLookupLadderExactID, testkit.NameLookupLadderExactName, 1.00, namematch.KindExact),
				current(testkit.NameLookupLadderPrefixID, testkit.NameLookupLadderPrefixName, 0.95, namematch.KindPrefix),
				current(testkit.NameLookupLadderSubstringID, testkit.NameLookupLadderSubstringName, 0.80+0.05*7/9, namematch.KindSubstring),
				current(testkit.NameLookupLadderTypo1ID, testkit.NameLookupLadderTypo1Name, 0.70, namematch.KindTypo),
				current(testkit.NameLookupLadderTypo2ID, testkit.NameLookupLadderTypo2Name, 0.65, namematch.KindTypo),
				current(testkit.NameLookupLadderPrimaryID, testkit.NameLookupLadderPrimaryName, 0.60, namematch.KindPhonetic),
				current(testkit.NameLookupLadderAlternateID, testkit.NameLookupLadderAlternateName, 0.55, namematch.KindPhonetic),
				current(testkit.NameLookupLadderNgramID, testkit.NameLookupLadderNgramName, 0.50*12/19, namematch.KindNgram),
			},
		},
		{
			name:    "past name: matched, not current, current name reported",
			query:   testkit.NameLookupQueryPastName,
			posters: pick(testkit.NameLookupRenamedID),
			want: []namematch.Candidate{{
				PosterID: testkit.NameLookupRenamedID, MatchedName: testkit.NameLookupRenamedPastName,
				CurrentName: testkit.NameLookupRenamedCurrentName, Score: 0.95, Kind: namematch.KindPrefix,
			}},
		},
		{
			name:    "no current name: current name empty",
			query:   testkit.NameLookupQueryAuthorOnly,
			posters: pick(testkit.NameLookupAuthorOnlyID),
			want: []namematch.Candidate{{
				PosterID: testkit.NameLookupAuthorOnlyID, MatchedName: testkit.NameLookupAuthorOnlyName, Score: 1.00, Kind: namematch.KindExact,
			}},
		},
		{
			name:    "shared name: both posters, equal scores ordered by ID bytewise, not case-insensitively",
			query:   testkit.NameLookupQueryShared,
			posters: pick(testkit.NameLookupSharedLowerID, testkit.NameLookupSharedUpperID),
			want: []namematch.Candidate{
				current(testkit.NameLookupSharedUpperID, testkit.NameLookupSharedName, 1.00, namematch.KindExact),
				current(testkit.NameLookupSharedLowerID, testkit.NameLookupSharedName, 1.00, namematch.KindExact),
			},
		},
		{
			name:    "name tie: the current name beats a more recent, bytewise-smaller name sharing its lookup form",
			query:   testkit.NameLookupQueryTieCurrent,
			posters: pick(testkit.NameLookupTieCurrentID),
			want: []namematch.Candidate{
				current(testkit.NameLookupTieCurrentID, testkit.NameLookupTieCurrentName, 0.95, namematch.KindPrefix),
			},
		},
		{
			name:    "name tie: with no current name tied, the most recent beats the bytewise-smaller",
			query:   testkit.NameLookupQueryTieRecent,
			posters: pick(testkit.NameLookupTieRecentID),
			want: []namematch.Candidate{{
				PosterID: testkit.NameLookupTieRecentID, MatchedName: testkit.NameLookupTieRecentNewerName,
				CurrentName: testkit.NameLookupTieRecentCurrentName, Score: 0.95, Kind: namematch.KindPrefix,
			}},
		},
		{
			name:    "name tie: at equal recency the bytewise-smallest wins",
			query:   testkit.NameLookupQueryTieBytewise,
			posters: []namematch.Poster{testkit.NameLookupBytewiseTiePoster()},
			want: []namematch.Candidate{{
				PosterID: testkit.NameLookupTieBytewiseID, MatchedName: testkit.NameLookupTieBytewiseName, Score: 0.95, Kind: namematch.KindPrefix,
			}},
		},
		{
			name:    "no nickname table: a common nickname does not find the full name",
			query:   testkit.NameLookupQueryNickname,
			posters: pick(testkit.NameLookupFormalID),
			want:    nil,
		},
		{
			name:    "mycc set: the MK name first through phonetic at 0.60, typo and ngram below the threshold",
			query:   testkit.NameLookupQueryMycc,
			posters: testkit.NameLookupMyccSet.MatcherPosters(),
			want: []namematch.Candidate{
				current(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60, namematch.KindPhonetic),
			},
		},
		{
			name:    "twin set: both MK names at 0.60 phonetic, ordered by ID against name order, neither picked",
			query:   testkit.NameLookupQueryMycc,
			posters: testkit.NameLookupTwinSet.MatcherPosters(),
			want: []namematch.Candidate{
				current(testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTargetName, 0.60, namematch.KindPhonetic),
				current(testkit.NameLookupMyccTwinID, testkit.NameLookupMyccTwinName, 0.60, namematch.KindPhonetic),
			},
		},
		{
			// Exact scores (fixture): lower 2137824869/2374967100,
			// higher 2125666589/2361460140, 1/23368292251922475 apart;
			// both are nearest the float64 0.9001492563833832. Ordered by
			// the exact score the higher-ID poster would come first.
			name:    "float tie: exact scores differ but report one float64, so ordered by ID, not by exact score",
			query:   testkit.NameLookupQueryFloatTie,
			posters: testkit.NameLookupFloatTieSet.MatcherPosters(),
			want: []namematch.Candidate{
				current(testkit.NameLookupFloatTieLowerID, testkit.NameLookupFloatTieLowerName, 0.9001492563833832, namematch.KindPrefix),
				current(testkit.NameLookupFloatTieHigherID, testkit.NameLookupFloatTieHigherName, 0.9001492563833832, namematch.KindPrefix),
			},
			bitExact: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := namematch.Rank(tc.query, false, tc.posters)
			if err != nil {
				t.Fatalf("Rank: %v", err)
			}
			checkCandidates(t, got, tc.want)
			if tc.bitExact {
				for i := range tc.want {
					if got[i].Score != tc.want[i].Score {
						t.Errorf("candidate %d score %v, want exactly %v", i, got[i].Score, tc.want[i].Score)
					}
				}
			}
		})
	}
}

// TestMatrixDeterministic ranks every fixture query over the main set
// (and the bytewise-tie poster) in shuffled poster and name orders,
// repeatedly: the result never changes.
func TestMatrixDeterministic(t *testing.T) {
	base := append(testkit.NameLookupMainSet.MatcherPosters(), testkit.NameLookupBytewiseTiePoster())
	rng := rand.New(rand.NewPCG(1, 2))
	for _, q := range testkit.NameLookupQueries {
		want, err := namematch.Rank(q, false, base)
		if err != nil {
			t.Fatalf("Rank(%q): %v", q, err)
		}
		for i := 0; i < 20; i++ {
			shuffled := make([]namematch.Poster, len(base))
			for k, p := range base {
				shuffled[k] = namematch.Poster{ID: p.ID, Names: slices.Clone(p.Names)}
				rng.Shuffle(len(shuffled[k].Names), func(a, b int) {
					shuffled[k].Names[a], shuffled[k].Names[b] = shuffled[k].Names[b], shuffled[k].Names[a]
				})
			}
			rng.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
			got, err := namematch.Rank(q, false, shuffled)
			if err != nil {
				t.Fatalf("Rank(%q) shuffled: %v", q, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Rank(%q) shuffle %d = %+v, want %+v", q, i, got, want)
			}
		}
	}
}

// TestMatrixDeterministicAcrossGoroutines ranks the SR-20 query mix over
// an input large enough to be scored on several goroutines (the fixture
// sets are far too small for that) and checks the result is identical
// whether Rank may use one goroutine or many.
func TestMatrixDeterministicAcrossGoroutines(t *testing.T) {
	posters, _ := multiWorkerPosters(t, 4)

	rank := func(procs int, q string) []namematch.Candidate {
		t.Helper()
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		got, err := namematch.Rank(q, false, posters)
		if err != nil {
			t.Fatalf("Rank(%q) at GOMAXPROCS %d: %v", q, procs, err)
		}
		return got
	}
	many := max(runtime.GOMAXPROCS(0), 4)
	for _, q := range testkit.PosterPerfLookupQueries {
		if q.Exact {
			continue
		}
		want := rank(1, q.Name)
		if len(want) == 0 {
			t.Fatalf("Rank(%q): no candidates; the comparison would be empty", q.Name)
		}
		if got := rank(many, q.Name); !reflect.DeepEqual(got, want) {
			t.Errorf("Rank(%q): %d candidates at GOMAXPROCS %d differ from the %d at GOMAXPROCS 1", q.Name, len(got), many, len(want))
		}
	}
}

// multiWorkerPosters returns the posters of a seeded SR-20 poster plan
// (testkit.PlanPosterPerfDataset), an input large enough for Rank to
// score on at least workers goroutines, and its distinct non-empty
// lookup forms in input order. It fails the test if the plan has too
// few distinct forms for that many goroutines.
func multiWorkerPosters(t *testing.T, workers int) ([]namematch.Poster, []string) {
	t.Helper()
	plan, err := testkit.PlanPosterPerfDataset(testkit.PosterPerfSeed, testkit.PosterPerfSizes{Posters: 2_000, Names: 10_000})
	if err != nil {
		t.Fatalf("PlanPosterPerfDataset: %v", err)
	}
	posters := plan.MatcherPosters()
	seen := map[string]bool{}
	var forms []string
	for _, p := range posters {
		for _, n := range p.Names {
			if n.LookupForm != "" && !seen[n.LookupForm] {
				seen[n.LookupForm] = true
				forms = append(forms, n.LookupForm)
			}
		}
	}
	if len(forms) < workers*namematch.MinFormsPerWorker {
		t.Fatalf("fixture: %d distinct lookup forms, want at least %d so scoring spreads over %d goroutines", len(forms), workers*namematch.MinFormsPerWorker, workers)
	}
	return posters, forms
}

func checkCandidates(t *testing.T, got, want []namematch.Candidate) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d candidates %+v, want %d %+v", len(got), got, len(want), want)
	}
	// The order first, by ID alone: a wrong order is reported without
	// the candidates' (possibly very long) names.
	gotIDs, wantIDs := make([]string, len(got)), make([]string, len(want))
	for i := range want {
		gotIDs[i], wantIDs[i] = got[i].PosterID, want[i].PosterID
	}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("candidate IDs in order %q, want %q", gotIDs, wantIDs)
	}
	for i := range want {
		g, w := got[i], want[i]
		gs, ws := g.Score, w.Score
		g.Score, w.Score = 0, 0
		if g != w || !sameScore(gs, ws) {
			t.Errorf("candidate %d = %+v score %v, want %+v score %v", i, g, gs, w, ws)
		}
	}
}
