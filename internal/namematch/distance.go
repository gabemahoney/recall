package namematch

// Tokens, code-point lengths, the typo distance and allowance, and the
// padded-trigram Dice coefficient. Standard library only; every function
// works over code points.

import (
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

// appendTokens appends the tokens of form, as tokens returns them, to
// dst without allocating beyond dst's growth.
func appendTokens(dst []string, form string) []string {
	for form != "" {
		i := strings.IndexByte(form, ' ')
		if i < 0 {
			return append(dst, form)
		}
		if i > 0 {
			dst = append(dst, form[:i])
		}
		form = form[i+1:]
	}
	return dst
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

// dlScratch holds the work buffers of damerauLevenshtein, so a scorer
// that computes many distances allocates them once.
type dlScratch struct {
	d       []int
	lastRow []runeRow
}

// damerauLevenshtein is the true (unrestricted) Damerau–Levenshtein
// distance between a and b over code points: insertions, deletions,
// substitutions and transpositions of two adjacent characters each cost
// one, and a transposed pair may be edited further (unlike optimal string
// alignment). This is the Lowrance–Wagner dynamic program. The buffers
// come from sc and are overwritten.
func (sc *dlScratch) damerauLevenshtein(a, b []rune) int {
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
	// row/column 1 the empty-prefix distances. Every cell read below is
	// written first (the border here, the interior row by row), so the
	// reused buffer needs no clearing.
	size := (la + 2) * cols
	if cap(sc.d) < size {
		sc.d = make([]int, size)
	}
	d := sc.d[:size]
	d[0] = inf
	for i := 0; i <= la; i++ {
		d[(i+1)*cols] = inf
		d[(i+1)*cols+1] = i
	}
	for j := 0; j <= lb; j++ {
		d[j+1] = inf
		d[cols+j+1] = j
	}
	// lastRow holds, for each character of a seen so far, the last row
	// (1-based) of a in which it occurred; an unseen character means 0.
	// Names are short, so a linear scan beats a map.
	lastRow := sc.lastRow[:0]
	for i := 1; i <= la; i++ {
		lastCol := 0
		ai := a[i-1]
		row, next := d[i*cols:], d[(i+1)*cols:]
		for j := 1; j <= lb; j++ {
			bj := b[j-1]
			k := rowOf(lastRow, bj)
			l := lastCol
			cost := 1
			if ai == bj {
				cost = 0
				lastCol = j
			}
			best := row[j] + cost // substitution or match
			if v := next[j] + 1; v < best {
				best = v // insertion
			}
			if v := row[j+1] + 1; v < best {
				best = v // deletion
			}
			if v := d[k*cols+l] + (i - k - 1) + 1 + (j - l - 1); v < best {
				best = v // transposition
			}
			next[j+1] = best
		}
		lastRow = setRow(lastRow, ai, i)
	}
	sc.lastRow = lastRow
	return d[(la+1)*cols+lb+1]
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

// trigram is one character trigram, its three code points packed
// first to last into 21 bits each (every code point, U+FFFD for an
// invalid byte included, is below 2^21), so trigrams compare as
// integers in code-point order, first to last.
type trigram uint64

func packTrigram(a, b, c rune) trigram {
	return trigram(uint64(a)<<42 | uint64(b)<<21 | uint64(c))
}

// trigrams returns the sorted, de-duplicated set of character trigrams of
// s padded with two leading spaces and one trailing space.
func trigrams(s string) []trigram {
	return appendTrigrams(nil, s)
}

// appendTrigrams appends the trigram set of s (as trigrams returns it)
// to dst[:0]'s backing array and returns it.
func appendTrigrams(dst []trigram, s string) []trigram {
	out := dst[:0]
	a, b := rune(' '), rune(' ')
	for _, r := range s {
		out = append(out, packTrigram(a, b, r))
		a, b = b, r
	}
	out = append(out, packTrigram(a, b, ' '))
	slices.Sort(out)
	return slices.Compact(out)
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
		case a[i] < b[j]:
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
