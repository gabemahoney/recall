// Package namenorm is the one implementation of poster-name
// normalization. It provides two forms of a name:
//
//   - Compare (SR-7.2): the form names are accrued and compared in.
//     Surrounding whitespace is trimmed and the result is Unicode NFC.
//     Case is preserved, so "Alice" and "alice" stay two names.
//   - Lookup (SR-8.6): the form name lookup matches on, applied alike
//     to every stored name and to every query, so the two always
//     agree.
//
// The store writes both forms on every accrued name, and the name
// lookup applies Lookup to its queries. No other package normalizes
// names; a second implementation would let stored rows and queries
// drift apart.
//
// It is a leaf: it imports only the standard library and
// golang.org/x/text. Matching, scoring, phonetic codes and trigrams
// are not here; they belong to the name lookup.
package namenorm

import (
	"strings"
	"unicode"

	"golang.org/x/text/cases"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

// Compare returns the SR-7.2 compare form of name: surrounding
// whitespace trimmed, then Unicode NFC, with case preserved. Two names
// are the same accrued name exactly when their compare forms are equal
// bytewise. An empty result means the name is empty (unknown) and is
// never accrued.
func Compare(name string) string {
	// Trim, normalize, and trim again: NFC never introduces
	// surrounding whitespace in practice, but the second trim makes
	// "the result has no surrounding whitespace" hold unconditionally.
	return strings.TrimSpace(norm.NFC.String(strings.TrimSpace(name)))
}

// Lookup returns the SR-8.6 lookup form of name, in this order:
//
//  1. Unicode compatibility normalization (NFKC);
//  2. case folding;
//  3. removal of combining accents (the string is decomposed, every
//     nonspacing mark (Unicode category Mn) is dropped, and the rest is
//     recomposed under NFKC);
//  4. trimming and collapsing every run of internal whitespace to one
//     space;
//  5. removal of one leading '@', then trimming again, so "@mike",
//     "@ mike" and " mike " all yield "mike".
//
// The result may be empty (for example for "@" or a name made only of
// combining marks). Callers apply it to the raw name or query text,
// never to a stored lookup form.
func Lookup(name string) string {
	s := norm.NFKC.String(name)
	s = cases.Fold().String(s)
	s = stripMarks(s)
	s = strings.Join(strings.Fields(s), " ")
	s = strings.TrimPrefix(s, "@")
	return strings.TrimSpace(s)
}

// stripMarks decomposes s, drops every nonspacing mark and recomposes
// the remainder under NFKC. A transform error cannot occur for a
// string input with these transformers; should one ever occur the
// input is returned recomposed without mark removal rather than
// dropped, so a name never vanishes from lookup.
func stripMarks(s string) string {
	t := transform.Chain(norm.NFD, runes.Remove(runes.In(unicode.Mn)), norm.NFKC)
	out, _, err := transform.String(t, s)
	if err != nil {
		return norm.NFKC.String(s)
	}
	return out
}
