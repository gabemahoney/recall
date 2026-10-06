package namematch

// Tokens, code-point lengths, the typo distance and allowance, and the
// padded-trigram Dice coefficient. Standard library only; every function
// works over code points.

import (
	"cmp"
	"slices"
	"strings"
	"unicode/utf8"
)

// codePointLen is the length of s in code points.
func codePointLen(s string) int { return utf8.RuneCountInString(s) }

// tokens returns the space-separated parts of a lookup form. A lookup
// form has no leading, trailing or repeated spaces, so strings.Split is
// exact; empty parts are dropped anyway so a malformed form never yields
// an empty token.
func tokens(form string) []string {
	parts := strings.Split(form, " ")
	out := parts[:0]
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// allowance is the largest typo distance allowed when the shorter of the
// two strings has n code points: 0 below TypoShortLen, 1 up to
// TypoLongLen-1, 2 from TypoLongLen.
func allowance(n int) int {
	switch {
	case n < TypoShortLen:
		return 0
	case n < TypoLongLen:
		return 1
	default:
		return 2
	}
}

// damerauLevenshtein is the true (unrestricted) Damerau–Levenshtein
// distance between a and b over code points: insertions, deletions,
// substitutions and transpositions of two adjacent characters each cost
// one, and a transposed pair may be edited further (unlike optimal string
// alignment). This is the Lowrance–Wagner dynamic program.
func damerauLevenshtein(a, b []rune) int {
	la, lb := len(a), len(b)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	inf := la + lb
	cols := lb + 2
	// d is (la+2) x (lb+2), row-major; row/column 0 hold the sentinel and
	// row/column 1 the empty-prefix distances.
	d := make([]int, (la+2)*cols)
	at := func(i, j int) *int { return &d[i*cols+j] }
	*at(0, 0) = inf
	for i := 0; i <= la; i++ {
		*at(i+1, 0) = inf
		*at(i+1, 1) = i
	}
	for j := 0; j <= lb; j++ {
		*at(0, j+1) = inf
		*at(1, j+1) = j
	}
	// lastRow holds, for each character of a seen so far, the last row
	// (1-based) of a in which it occurred; an unseen character means 0.
	// Names are short, so a linear scan beats a map.
	lastRow := make([]runeRow, 0, la)
	for i := 1; i <= la; i++ {
		lastCol := 0
		for j := 1; j <= lb; j++ {
			k := rowOf(lastRow, b[j-1])
			l := lastCol
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
				lastCol = j
			}
			best := *at(i, j) + cost // substitution or match
			if v := *at(i+1, j) + 1; v < best {
				best = v // insertion
			}
			if v := *at(i, j+1) + 1; v < best {
				best = v // deletion
			}
			if v := *at(k, l) + (i - k - 1) + 1 + (j - l - 1); v < best {
				best = v // transposition
			}
			*at(i+1, j+1) = best
		}
		lastRow = setRow(lastRow, a[i-1], i)
	}
	return *at(la+1, lb+1)
}

// runeRow records the last row in which a character occurred.
type runeRow struct {
	r   rune
	row int
}

func rowOf(rows []runeRow, r rune) int {
	for _, x := range rows {
		if x.r == r {
			return x.row
		}
	}
	return 0
}

func setRow(rows []runeRow, r rune, row int) []runeRow {
	for k := range rows {
		if rows[k].r == r {
			rows[k].row = row
			return rows
		}
	}
	return append(rows, runeRow{r, row})
}

// trigram is one character trigram, by code point.
type trigram [3]rune

// trigrams returns the sorted, de-duplicated set of character trigrams of
// s padded with two leading spaces and one trailing space.
func trigrams(s string) []trigram {
	out := make([]trigram, 0, len(s)+1)
	t := trigram{' ', ' ', 0}
	for _, r := range s {
		t[2] = r
		out = append(out, t)
		t = trigram{t[1], t[2], 0}
	}
	t[2] = ' '
	out = append(out, t)
	slices.SortFunc(out, compareTrigram)
	uniq := out[:0]
	for i, t := range out {
		if i == 0 || t != out[i-1] {
			uniq = append(uniq, t)
		}
	}
	return uniq
}

// compareTrigram orders trigrams by code point, first to last.
func compareTrigram(a, b trigram) int {
	for i := range a {
		if a[i] != b[i] {
			return cmp.Compare(a[i], b[i])
		}
	}
	return 0
}

// sharedTrigrams counts the trigrams common to two sorted, de-duplicated
// sets.
func sharedTrigrams(a, b []trigram) int {
	n, i, j := 0, 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			n++
			i++
			j++
		case compareTrigram(a[i], b[j]) < 0:
			i++
		default:
			j++
		}
	}
	return n
}

// dice returns the Dice coefficient of two trigram sets as the exact
// fraction num/den: twice the shared count over the sum of the set sizes.
// It is 1 (num == den) for identical sets and 0 (num == 0) when nothing
// is shared. The fraction is returned unevaluated so the ngram score can
// be formed as one exact division (see bandScore). den is never 0 for
// non-empty sets; two empty sets give 0/1.
func dice(a, b []trigram) (num, den int) {
	if len(a)+len(b) == 0 {
		return 0, 1
	}
	return 2 * sharedTrigrams(a, b), len(a) + len(b)
}
