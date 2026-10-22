package namematch

// The scoring table and the per-name scorer.

import (
	"math"
	"math/big"
	"math/bits"
	"strings"
)

// The default scoring table and threshold. These are the only
// tunable values; see the tuning rule in the package doc. Every value is
// in hundredths: scoring uses them as exact integers (PrefixBase*100 ==
// 90 and so on, checked at compile time below), so scores are exact
// fractions and the band edges come out exactly at the table's decimals.
const (
	// Threshold is the lowest score a candidate is returned at.
	Threshold = 0.30

	// ScoreExact: the query equals the name.
	ScoreExact = 1.00

	// Prefix: the name, or a token of it, starts with the query.
	// Score = PrefixBase + PrefixSpan × (query length ÷ length of the
	// string it starts).
	PrefixBase = 0.90
	PrefixSpan = 0.05

	// Substring: the name contains the query anywhere else.
	// Score = SubstringBase + SubstringSpan × (query length ÷ name length).
	SubstringBase = 0.80
	SubstringSpan = 0.05

	// Typo: a Damerau–Levenshtein distance d with 1 ≤ d ≤ the allowance.
	// Score = TypoBase − TypoStep × d.
	TypoBase = 0.75
	TypoStep = 0.05

	// TypoShortLen and TypoLongLen set the allowance from the shorter
	// string's code-point length: 0 below TypoShortLen, 1 below
	// TypoLongLen, 2 from TypoLongLen.
	TypoShortLen = 3
	TypoLongLen  = 6

	// Phonetic: a Double Metaphone code of the query equals a code of
	// the name or of a token of it. PhoneticPrimary when primary equals
	// primary, otherwise PhoneticOther.
	PhoneticPrimary = 0.60
	PhoneticOther   = 0.55

	// Ngram: NgramWeight × the Dice coefficient of the padded trigram
	// sets.
	NgramWeight = 0.50

	// MultiTokenCap caps the combined score of a multi-token query, so
	// only a whole-name exact match ever scores 1.
	MultiTokenCap = 0.95
)

// Kind is a match kind. Kinds are ordered: a higher kind is a better
// match, and for a one-token query its scores are all above every lower
// kind's.
type Kind int

// The match kinds, lowest first. KindNone means no match.
const (
	KindNone Kind = iota
	KindNgram
	KindPhonetic
	KindTypo
	KindSubstring
	KindPrefix
	KindExact
)

// String is the match_kind name ("" for KindNone).
func (k Kind) String() string {
	switch k {
	case KindNgram:
		return "ngram"
	case KindPhonetic:
		return "phonetic"
	case KindTypo:
		return "typo"
	case KindSubstring:
		return "substring"
	case KindPrefix:
		return "prefix"
	case KindExact:
		return "exact"
	default:
		return ""
	}
}

// MarshalText encodes a Kind as its match_kind name.
func (k Kind) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

// The table in exact hundredths. Converting an untyped constant to int64
// fails to compile unless it is an integer, so a table value that is not
// a whole number of hundredths cannot be introduced by accident.
const (
	threshold100       = int64(Threshold * 100)
	prefixBase100      = int64(PrefixBase * 100)
	prefixSpan100      = int64(PrefixSpan * 100)
	substringBase100   = int64(SubstringBase * 100)
	substringSpan100   = int64(SubstringSpan * 100)
	typoBase100        = int64(TypoBase * 100)
	typoStep100        = int64(TypoStep * 100)
	phoneticPrimary100 = int64(PhoneticPrimary * 100)
	phoneticOther100   = int64(PhoneticOther * 100)
	ngramWeight100     = int64(NgramWeight * 100)
	multiTokenCap100   = int64(MultiTokenCap * 100)
	scoreExact100      = int64(ScoreExact * 100)
)

// score is an exact non-negative score num/den in lowest terms, den > 0.
// Scores stay exact through every comparison that decides a match
// (between kinds, against the multi-token cap and the whole-query score,
// between names, against the threshold) and become a float64 only when
// reported, by one correctly rounded division; Rank's output order then
// compares those reported float64s (see Rank). A multi-token mean whose
// numerator or denominator does not fit int64 is held in r instead, and
// num and den are then unused; that takes many tokens of distinct lengths
// and does not happen for ordinary queries, but it is never allowed to
// overflow.
type score struct {
	num, den int64
	r        *big.Rat
}

var (
	scoreZero      = score{num: 0, den: 1}
	scoreExact     = ratio(scoreExact100, 100)
	scoreThreshold = ratio(threshold100, 100)
	scoreCap       = ratio(multiTokenCap100, 100)
)

// ratio is num/den in lowest terms; num ≥ 0, den > 0.
func ratio(num, den int64) score {
	g := gcd(num, den)
	return score{num: num / g, den: den / g}
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// fromBig is r as a score, held in int64s when both parts fit.
func fromBig(r *big.Rat) score {
	if r.Num().IsInt64() && r.Denom().IsInt64() {
		return score{num: r.Num().Int64(), den: r.Denom().Int64()}
	}
	return score{r: r}
}

func (a score) rat() *big.Rat {
	if a.r != nil {
		return a.r
	}
	return big.NewRat(a.num, a.den)
}

// mul is a·b for non-negative a and b, and false when it overflows int64.
func mul(a, b int64) (int64, bool) {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	return int64(lo), hi == 0 && lo <= math.MaxInt64
}

// add is a + b, exactly.
func (a score) add(b score) score {
	if a.r == nil && b.r == nil {
		g := gcd(a.den, b.den)
		ad, bd := a.den/g, b.den/g
		den, ok1 := mul(ad, b.den)
		x, ok2 := mul(a.num, bd)
		y, ok3 := mul(b.num, ad)
		if ok1 && ok2 && ok3 && x <= math.MaxInt64-y {
			return ratio(x+y, den)
		}
	}
	return fromBig(new(big.Rat).Add(a.rat(), b.rat()))
}

// div is a ÷ k for k > 0, exactly.
func (a score) div(k int64) score {
	if a.r == nil {
		g := gcd(a.num, k) // k > 0, so g > 0; num/g over den·k/g stays in lowest terms
		if den, ok := mul(a.den, k/g); ok {
			return score{num: a.num / g, den: den}
		}
	}
	return fromBig(new(big.Rat).Quo(a.rat(), big.NewRat(k, 1)))
}

// cmp compares a and b exactly: -1, 0 or +1.
func (a score) cmp(b score) int {
	if a.r == nil && b.r == nil {
		// Cross-multiply numerators and opposite denominators in 128 bits:
		// neither product overflows.
		h1, l1 := bits.Mul64(uint64(a.num), uint64(b.den))
		h2, l2 := bits.Mul64(uint64(b.num), uint64(a.den))
		if h1 != h2 {
			return cmpU(h1, h2)
		}
		return cmpU(l1, l2)
	}
	return a.rat().Cmp(b.rat())
}

func cmpU(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// float is the float64 nearest a: one correctly rounded division (both
// parts are exact in float64 up to 2^53), or big.Rat's nearest value
// beyond that. A score computed this way is the same float64 as the
// table's decimal at every band edge (a prefix of ratio 1 is exactly
// 0.95, a typo at distance 1 exactly 0.70).
func (a score) float() float64 {
	const exact = 1 << 53
	if a.r == nil && a.num <= exact && a.den <= exact {
		return float64(a.num) / float64(a.den)
	}
	f, _ := a.rat().Float64()
	return f
}

// bandScore is base + span × num/den with base and span in hundredths:
// exactly (base100·den + span100·num) / (100·den).
func bandScore(base100, span100 int64, num, den int) score {
	return ratio(base100*int64(den)+span100*int64(num), 100*int64(den))
}

// probe is a query string (the whole query or one query token) prepared
// for scoring: everything about it is computed once per call.
type probe struct {
	form               string
	runes              []rune
	n                  int
	primary, alternate string
	tri                []trigram
}

func newProbe(form string) probe {
	r := []rune(form)
	p, a := DoubleMetaphone(form)
	return probe{form: form, runes: r, n: len(r), primary: p, alternate: a, tri: trigrams(form)}
}

// prepared is a normalized query ready for scoring. tokens is nil for a
// one-token query.
type prepared struct {
	whole  probe
	tokens []probe
}

func newPrepared(form string) *prepared {
	q := &prepared{whole: newProbe(form)}
	if toks := tokens(form); len(toks) > 1 {
		q.tokens = make([]probe, len(toks))
		for i, t := range toks {
			q.tokens[i] = newProbe(t)
		}
	}
	return q
}

// target is one name's stored lookup form. Its parts are the form itself
// followed by its tokens when it has more than one ("t or a token of
// t"). Code-point runes, phonetic codes and trigrams are computed only
// when a score first needs them, and then shared by every query token.
// A target is reset for each form a scoring goroutine scores (see
// scoreForms), so its buffers (and the typo-distance work buffers) are
// allocated once per goroutine rather than once per name.
type target struct {
	form  string
	n     int
	parts []string
	partN []int

	runes   [][]rune // per part; valid where runesOK
	runesOK []bool
	codes   [][2]string // per part: primary, alternate; valid when codesOK
	codesOK bool
	tri     []trigram // of form; valid when triOK
	triOK   bool

	dl dlScratch
}

func newTarget(form string) *target {
	t := &target{}
	t.reset(form)
	return t
}

// reset makes t the target for form, keeping its buffers.
func (t *target) reset(form string) {
	t.form, t.n = form, codePointLen(form)
	t.parts = append(t.parts[:0], form)
	if strings.IndexByte(form, ' ') >= 0 {
		if t.parts = appendTokens(t.parts, form); len(t.parts) == 2 {
			t.parts = t.parts[:1] // one token: the form itself
		}
	}
	t.partN = append(t.partN[:0], t.n)
	for _, p := range t.parts[1:] {
		t.partN = append(t.partN, codePointLen(p))
	}
	for len(t.runes) < len(t.parts) {
		t.runes = append(t.runes, nil)
		t.runesOK = append(t.runesOK, false)
	}
	clear(t.runesOK)
	t.codesOK, t.triOK = false, false
}

func (t *target) partRunes(i int) []rune {
	if !t.runesOK[i] {
		r := t.runes[i][:0]
		for _, c := range t.parts[i] {
			r = append(r, c)
		}
		t.runes[i], t.runesOK[i] = r, true
	}
	return t.runes[i]
}

func (t *target) partCodes() [][2]string {
	if !t.codesOK {
		t.codes = t.codes[:0]
		for _, p := range t.parts {
			var c [2]string
			c[0], c[1] = DoubleMetaphone(p)
			t.codes = append(t.codes, c)
		}
		t.codesOK = true
	}
	return t.codes
}

func (t *target) trigrams() []trigram {
	if !t.triOK {
		t.tri = appendTrigrams(t.tri, t.form)
		t.triOK = true
	}
	return t.tri
}

// scoreOne scores one probe against one name by the table and
// returns the highest-scoring kind, or zero and KindNone. Kinds are tried
// from highest to lowest and the first that matches decides: the bands
// do not overlap, so no lower kind could score higher.
func scoreOne(p *probe, t *target) (score, Kind) {
	if p.form == t.form {
		return scoreExact, KindExact
	}

	// prefix: of the name or of one of its tokens; the highest wins.
	best, found := scoreZero, false
	for i, part := range t.parts {
		if strings.HasPrefix(part, p.form) {
			if s := bandScore(prefixBase100, prefixSpan100, p.n, t.partN[i]); !found || s.cmp(best) > 0 {
				best, found = s, true
			}
		}
	}
	if found {
		return best, KindPrefix
	}

	if strings.Contains(t.form, p.form) {
		return bandScore(substringBase100, substringSpan100, p.n, t.n), KindSubstring
	}

	// typo: the smallest distance within its allowance, against the name
	// or a token. The distance is at least the length difference, so a
	// pair whose lengths differ by more than the allowance is skipped
	// without computing it.
	bestD := 0
	for i := range t.parts {
		a := allowance(min(p.n, t.partN[i]))
		if a == 0 || abs(p.n-t.partN[i]) > a {
			continue
		}
		d := t.dl.damerauLevenshtein(p.runes, t.partRunes(i))
		if d >= 1 && d <= a && (bestD == 0 || d < bestD) {
			bestD = d
		}
	}
	if bestD > 0 {
		return bandScore(typoBase100, -typoStep100, bestD, 1), KindTypo
	}

	if s, ok := phoneticScore(p, t); ok {
		return s, KindPhonetic
	}

	if num, den := dice(p.tri, t.trigrams()); num > 0 {
		return bandScore(0, ngramWeight100, num, den), KindNgram
	}
	return scoreZero, KindNone
}

// phoneticScore is PhoneticPrimary when the probe's primary code equals
// the primary code of the name or of a token, PhoneticOther when any
// other pair of codes is equal, and false otherwise. An empty code never
// matches.
func phoneticScore(p *probe, t *target) (score, bool) {
	if p.primary == "" && p.alternate == "" {
		return scoreZero, false
	}
	other := false
	for _, c := range t.partCodes() {
		if p.primary != "" && p.primary == c[0] {
			return ratio(phoneticPrimary100, 100), true
		}
		for _, pc := range [2]string{p.primary, p.alternate} {
			if pc != "" && (pc == c[0] || pc == c[1]) {
				other = true
			}
		}
	}
	if other {
		return ratio(phoneticOther100, 100), true
	}
	return scoreZero, false
}

// scoreName is a name's score for a prepared query: the whole query's
// table score, or for a multi-token query the combined token score when
// that is strictly higher. The combined score exists only when every
// token scores above zero; it is the exact mean of the token scores,
// capped at MultiTokenCap, so it is always below ScoreExact. Its kind is
// the lowest token kind but never above KindPrefix: only a whole-name
// exact match is exact, and a token equal to the name is also a prefix
// of it at ratio 1.
func scoreName(q *prepared, t *target) (score, Kind) {
	s, k := scoreOne(&q.whole, t)
	if q.tokens == nil || k == KindExact {
		return s, k // the cap keeps a combined score below an exact match
	}
	sum, low := scoreZero, KindPrefix
	for i := range q.tokens {
		ts, tk := scoreOne(&q.tokens[i], t)
		if tk == KindNone {
			return s, k
		}
		sum = sum.add(ts)
		if tk < low {
			low = tk
		}
	}
	mean := sum.div(int64(len(q.tokens)))
	if mean.cmp(scoreCap) > 0 {
		mean = scoreCap
	}
	if mean.cmp(s) > 0 {
		return mean, low
	}
	return s, k
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
