// Package namematch is the SR-8.6 name matcher: it scores a name query
// against the accrued names of posters and ranks the posters. It is a
// pure, deterministic leaf that works on in-memory data only. Core's
// poster lookup, exact-mode poster resolution and the offline name eval
// all call Rank; none of them copies it.
//
// # The shared lookup form
//
// Queries are normalized with namenorm.Lookup, the one implementation of
// the SR-8.6 lookup form. Names are matched by the lookup form stored on
// their accrued-name row, which the caller supplies alongside the display
// name (Name.LookupForm). This package never normalizes a name itself:
// NFKC, case folding, accent removal, trimming, whitespace collapse and
// '@' removal all live in namenorm, so stored forms and queries always
// agree. Tokens are the space-separated parts of a lookup form, and every
// length, allowance and ratio is counted in code points, never bytes.
//
// # Per-call codes and trigrams
//
// Double Metaphone codes and padded character trigrams are computed per
// call, for the query once and for each distinct lookup form only when
// its score needs them (a form that matches a higher kind never computes
// a lower one, which cannot change a result because the bands do not
// overlap). Nothing is stored and nothing is kept between calls; there
// are no name embeddings and no nickname table.
//
// A name's score depends only on its stored lookup form and the query,
// so Rank scores each distinct lookup form once per call and gives that
// score to every name holding the form (accrued names share forms
// heavily: shared and repeated names, renames back). The distinct forms
// are scored on up to GOMAXPROCS goroutines, each reusing one set of
// work buffers (token, code-point, trigram and distance buffers) across
// the forms it scores; each score is written to its form's own slot and
// the posters are then merged in input order on the calling goroutine,
// so the result never depends on scheduling. A panic on a scoring
// goroutine is recovered there and raised again on the calling goroutine
// once every scoring goroutine has finished, so it reaches the caller's
// recover like any panic in Rank.
//
// # Algorithms and dependencies
//
//   - Double Metaphone (Lawrence Philips, 2000) is implemented in this
//     package from the published algorithm description, with the standard
//     maximum code length of four. No module is added for it, so go.mod
//     and go.sum gain nothing.
//   - The typo distance is the true (unrestricted) Damerau–Levenshtein
//     distance, not optimal string alignment: an adjacent transposition
//     counts as one edit, and further edits may touch transposed
//     characters.
//   - The n-gram similarity is the Dice coefficient of the two character
//     trigram sets, each string padded with two leading spaces and one
//     trailing space.
//
// Production imports are the standard library and internal/namenorm
// only.
//
// # Determinism
//
// Scores are exact fractions while they are computed and compared. The
// table is held in integer hundredths, so every table score is an exact
// fraction (a prefix is (90·L + 5·n) / (100·L), a typo (75 − 5·d) / 100,
// an n-gram 50·|shared| / (100·(|A| + |B|)), and so on); a multi-token
// combined score is the exact mean of its token fractions. Every
// comparison that decides a match — between kinds, against the
// multi-token cap and the whole-query score, between a poster's names,
// and against the threshold — is made on these exact fractions, so a
// score that equals a band edge, the cap or the threshold is treated as
// equal to it and none of these comparisons can flip with floating-point
// rounding. (For example a four-token query whose token scores are 0.10,
// 0.25, 0.70 and 0.15 has a combined score of exactly 0.30 and is
// returned.) A score becomes a float64 when reported, by one correctly
// rounded conversion, so it is the float64 nearest its exact value and a
// band edge reports as the table's decimal (a prefix of ratio 1 is 0.95,
// a typo at distance 1 is 0.70).
//
// The one place a float64 is compared is the final output order: posters
// are ordered by the reported float64 score descending, then poster ID
// ascending (bytewise). That is the order callers see and the order keyset
// paging on (score, poster ID) resumes by, so a page boundary never skips
// or repeats a poster on unchanged data. Correctly rounded conversion is
// monotone, so this order agrees with the exact order except that two
// different exact scores rounding to the same float64 are tied and
// ordered by poster ID. Ranking is independent of the input order.
//
// # Multi-token match kind
//
// A multi-token query's combined score, when it wins over the whole
// query's table score, is below 1 (it is capped at MultiTokenCap) and its
// match kind is the lowest kind among its tokens, but never higher than
// prefix: only the whole query equalling the whole name is exact. A token
// that equals a one-token name is a prefix of it at ratio 1, so for
// example "mike mike" against "mike" scores 0.95 with kind prefix.
//
// # Tuning rule
//
// The scoring table and the threshold (the constants in score.go) change
// only together with a recorded before-and-after name-eval run (the
// Epic 18 name eval), and the table-driven matrix next to this package
// changes in the same change.
package namematch
