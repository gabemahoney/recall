package testkit

// The name-lookup fixture (SR-8.6, SR-18.2, SR-18.4): the posters,
// name histories and lookup queries that the matcher's table-driven
// matrix (internal/namematch), the core lookup, its CLI and MCP
// surfaces and the offline name eval share. Read-only for every
// consumer: a test needing another case adds it here, with its
// hand-derived outcome.
//
// Scope: constants, four sub-fixtures, the crowd
// (NameLookupCrowdRecords), the sub-fixtures' in-memory form for the
// pure matcher (NameLookupSet.MatcherPosters), and a state-directory
// loader that writes the same posters through the JSONL connector
// (LoadNameLookupSet, PrepareNameLookupState). Exact mode, empty
// queries and pagination are the core operation's concern; the
// queries for them are here, the expectations live in those tests.
//
// # Identity
//
// Every poster is on instance NameLookupInstance (`work`) with a
// placeholder native ID (REQ-0): "U0EXAMPLEN" and two digits, and one
// lowercase "u0examplen" ID, so the bytewise ID order (the only
// tie-break) differs from both the name order and the case-insensitive
// ID order. Tests never type a name, query or ID: they use these
// constants. Every poster name (display form) is registered in the
// SR-10.1 deny-set (AllNameLookupNameLiterals), and so are the ID
// prefixes; short query fragments are not, but are constants all the
// same. Identifiers here name roles, never the person, because the
// deny-set matches identifiers in test files too.
//
// # Expected values
//
// Every expected score below is derived by hand from the SR-8.6 table,
// never by running the matcher: lookup forms by the SR-8.6
// normalization, lengths in code points, Double Metaphone codes from
// the published algorithm (primary/alternate, cut to 4), true
// Damerau–Levenshtein distances, and trigram sets padded with two
// leading spaces and one trailing space. "q" is the query's lookup
// form, "t" the name's.
//
// The table: exact 1.00; prefix 0.90 + 0.05 × |q| / |string it
// starts|; substring 0.80 + 0.05 × |q| / |t|; typo 0.75 − 0.05 × d,
// with 1 ≤ d ≤ the allowance of the shorter string (0 below 3, 1 for
// 3–5, 2 from 6); phonetic 0.60 primary = primary, otherwise 0.55;
// ngram 0.50 × Dice. Threshold 0.30. A multi-token query scores the
// exact mean of its tokens' best scores (all above zero), capped at
// 0.95, with the lowest token kind but never above prefix, when that is
// strictly higher than the whole query's score.

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/internal/namenorm"
)

// NameLookupInstance is the fixture's connector instance.
const NameLookupInstance = ConnectorsInstanceWork

// nameLookupNativePrefix starts every native ID but one; it is
// registered in the deny-set as a prefix, with its lowercase form.
const (
	nameLookupNativePrefix      = "U0EXAMPLEN"
	nameLookupNativePrefixLower = "u0examplen"
)

// ---------------------------------------------------------------------
// The kind ladder (main set): one query, one poster per kind
// ---------------------------------------------------------------------

// NameLookupQueryLadder is the ladder query. q = "annette", 7 code
// points, codes ANT/ANT, trigrams {"  a", " an", "ann", "nne", "net",
// "ett", "tte", "te "} (8). Each ladder poster matches it through a
// different kind; their IDs ascend from the lowest kind to the highest,
// so only the score puts them in kind order. Over the whole main set
// the query returns exactly the eight ladder posters from
// NameLookupLadderExactID down to NameLookupLadderNgramID: every other
// main-set name scores below 0.30 or nothing.
const NameLookupQueryLadder = "annette"

// Ladder native IDs, in ascending bytewise order.
const (
	NameLookupLadderBelowNative     = nameLookupNativePrefix + "01"
	NameLookupLadderNgramNative     = nameLookupNativePrefix + "02"
	NameLookupLadderAlternateNative = nameLookupNativePrefix + "03"
	NameLookupLadderPrimaryNative   = nameLookupNativePrefix + "04"
	NameLookupLadderTypo2Native     = nameLookupNativePrefix + "05"
	NameLookupLadderTypo1Native     = nameLookupNativePrefix + "06"
	NameLookupLadderSubstringNative = nameLookupNativePrefix + "07"
	NameLookupLadderPrefixNative    = nameLookupNativePrefix + "08"
	NameLookupLadderExactNative     = nameLookupNativePrefix + "09"
	NameLookupLadderBelowID         = NameLookupInstance + ":" + NameLookupLadderBelowNative
	NameLookupLadderNgramID         = NameLookupInstance + ":" + NameLookupLadderNgramNative
	NameLookupLadderAlternateID     = NameLookupInstance + ":" + NameLookupLadderAlternateNative
	NameLookupLadderPrimaryID       = NameLookupInstance + ":" + NameLookupLadderPrimaryNative
	NameLookupLadderTypo2ID         = NameLookupInstance + ":" + NameLookupLadderTypo2Native
	NameLookupLadderTypo1ID         = NameLookupInstance + ":" + NameLookupLadderTypo1Native
	NameLookupLadderSubstringID     = NameLookupInstance + ":" + NameLookupLadderSubstringNative
	NameLookupLadderPrefixID        = NameLookupInstance + ":" + NameLookupLadderPrefixNative
	NameLookupLadderExactID         = NameLookupInstance + ":" + NameLookupLadderExactNative
)

// Ladder names (each its poster's only, current name), with the
// ladder query's outcome.
const (
	// NameLookupLadderExactName: t = q. exact 1.00.
	NameLookupLadderExactName = "Annette"
	// NameLookupLadderPrefixName: t = "annette brisbois" (16); its token
	// "annette" starts with q at ratio 7/7 (the whole name only 7/16).
	// prefix 0.95, the highest prefix, still below exact.
	NameLookupLadderPrefixName = "Annette Brisbois"
	// NameLookupLadderSubstringName: t = "jeannette" (9) holds q at
	// index 2. substring 0.80 + 0.05 × 7/9 = 151/180 ≈ 0.838889.
	NameLookupLadderSubstringName = "Jeannette"
	// NameLookupLadderTypo1Name: t = "anette" (6), d = 1 (one n
	// deleted); shorter 6, allowance 2. typo 0.70.
	NameLookupLadderTypo1Name = "Anette"
	// NameLookupLadderTypo2Name: t = "lynette" (7), d = 2 (a→l, n→y);
	// shorter 7, allowance 2. typo 0.65. Codes LNT/LNT.
	NameLookupLadderTypo2Name = "Lynette"
	// NameLookupLadderPrimaryName: t = "anita" (5), codes ANT/ANT, the
	// query's primary. |7 − 5| = 2 exceeds the allowance 1 of the
	// shorter, so no typo. phonetic 0.60.
	NameLookupLadderPrimaryName = "Anita"
	// NameLookupLadderAlternateName: t = "janet" (5), codes JNT/ANT
	// (initial J also read as Y); the query's primary ANT equals the
	// alternate only. No typo (|7 − 5| = 2). phonetic 0.55.
	NameLookupLadderAlternateName = "Janet"
	// NameLookupLadderNgramName: t = "antoinette" (10), codes ANTN/ANTN
	// (no phonetic match), d = 3 above the allowance 2. Its 11 trigrams
	// share 6 with q ("  a", " an", "net", "ett", "tte", "te "): Dice
	// 12/19. ngram 6/19 ≈ 0.315789.
	NameLookupLadderNgramName = "Antoinette"
	// NameLookupLadderBelowName: t = "annabel" (7), codes ANPL/ANPL,
	// d = 4. 8 trigrams, 3 shared ("  a", " an", "ann"): Dice 6/16.
	// ngram 0.1875, below the threshold: never a candidate.
	NameLookupLadderBelowName = "Annabel"
)

// ---------------------------------------------------------------------
// Other main-set posters
// ---------------------------------------------------------------------

// Native IDs and poster IDs of the other main-set posters.
const (
	// NameLookupShortTokenNative has a three-letter first token, for
	// the typo allowance edges and the transposition.
	NameLookupShortTokenNative = nameLookupNativePrefix + "10"
	// NameLookupRenamedNative is renamed A→B→A: its past name is B.
	NameLookupRenamedNative = nameLookupNativePrefix + "11"
	// NameLookupNonASCIINative's first token has 5 code points but 6
	// bytes.
	NameLookupNonASCIINative = nameLookupNativePrefix + "12"
	// NameLookupNonLatinNative's name has no Latin letter: both Double
	// Metaphone codes empty.
	NameLookupNonLatinNative = nameLookupNativePrefix + "13"
	// NameLookupNgramAboveNative, NameLookupNgramBelowNative and
	// NameLookupNgramAtNative carry the n-gram threshold edges.
	NameLookupNgramAboveNative = nameLookupNativePrefix + "14"
	NameLookupNgramBelowNative = nameLookupNativePrefix + "15"
	NameLookupNgramAtNative    = nameLookupNativePrefix + "16"
	// NameLookupTieCurrentNative holds two names sharing a lookup form:
	// the current one and a more recent, bytewise-smaller author name.
	NameLookupTieCurrentNative = nameLookupNativePrefix + "17"
	// NameLookupTieRecentNative holds two past names sharing a lookup
	// form: the more recent one is bytewise larger.
	NameLookupTieRecentNative = nameLookupNativePrefix + "18"
	// NameLookupAuthorOnlyNative has no poster record: an author name
	// only, so no current name.
	NameLookupAuthorOnlyNative = nameLookupNativePrefix + "19"
	// NameLookupFormalNative carries a formal first name whose common
	// nickname shares nothing with it.
	NameLookupFormalNative = nameLookupNativePrefix + "20"
	// NameLookupSharedLowerNative and NameLookupSharedUpperNative share
	// one name. Bytewise the upper ID sorts first ('U' < 'u');
	// case-insensitively the lower one does ("21" < "22").
	NameLookupSharedLowerNative = nameLookupNativePrefixLower + "21"
	NameLookupSharedUpperNative = nameLookupNativePrefix + "22"

	NameLookupShortTokenID  = NameLookupInstance + ":" + NameLookupShortTokenNative
	NameLookupRenamedID     = NameLookupInstance + ":" + NameLookupRenamedNative
	NameLookupNonASCIIID    = NameLookupInstance + ":" + NameLookupNonASCIINative
	NameLookupNonLatinID    = NameLookupInstance + ":" + NameLookupNonLatinNative
	NameLookupNgramAboveID  = NameLookupInstance + ":" + NameLookupNgramAboveNative
	NameLookupNgramBelowID  = NameLookupInstance + ":" + NameLookupNgramBelowNative
	NameLookupNgramAtID     = NameLookupInstance + ":" + NameLookupNgramAtNative
	NameLookupTieCurrentID  = NameLookupInstance + ":" + NameLookupTieCurrentNative
	NameLookupTieRecentID   = NameLookupInstance + ":" + NameLookupTieRecentNative
	NameLookupAuthorOnlyID  = NameLookupInstance + ":" + NameLookupAuthorOnlyNative
	NameLookupFormalID      = NameLookupInstance + ":" + NameLookupFormalNative
	NameLookupSharedLowerID = NameLookupInstance + ":" + NameLookupSharedLowerNative
	NameLookupSharedUpperID = NameLookupInstance + ":" + NameLookupSharedUpperNative
)

// Names of the other main-set posters.
const (
	// NameLookupShortTokenName: t = "ida lindqvist" (13), tokens "ida"
	// (3, codes AT/AT) and "lindqvist" (9, LNTK/LNTK); whole-name codes
	// ATLN/ATLN. 14 trigrams.
	NameLookupShortTokenName = "Ida Lindqvist"
	// NameLookupRenamedCurrentName is A in A→B→A: current.
	// t = "marisol ferreira", tokens MRSL and FRR.
	NameLookupRenamedCurrentName = "Marisol Ferreira"
	// NameLookupRenamedPastName is B in A→B→A: a past name.
	// t = "marisol quintero" (16), tokens "marisol" (7, MRSL/MRSL) and
	// "quintero" (8, KNTR/KNTR); whole-name codes MRSL/MRSL. Its 17
	// trigrams: "  m", " ma", "mar", "ari", "ris", "iso", "sol", "ol ",
	// "l q", " qu", "qui", "uin", "int", "nte", "ter", "ero", "ro ".
	NameLookupRenamedPastName = "Marisol Quintero"
	// NameLookupNonASCIIName: t = "søren lykke" (11 code points), tokens
	// "søren" (5 code points, 6 bytes; codes SRN/SRN, 'ø' is not a
	// codeable letter) and "lykke" (LK/LK); whole-name codes SRNL. 12
	// trigrams.
	NameLookupNonASCIIName = "Søren Lykke"
	// NameLookupNonLatinName: t = "αθηνα παππα" (accents removed); no
	// A–Z letter, so every code is empty.
	NameLookupNonLatinName = "Αθηνά Παππά"
	// NameLookupNgramAboveName: t = "leonor" (6, LNR/LNR), 7 trigrams.
	NameLookupNgramAboveName = "Leonor"
	// NameLookupNgramBelowName: t = "leonora" (7, LNR/LNR), 8 trigrams.
	NameLookupNgramBelowName = "Leonora"
	// NameLookupNgramAtName: t = "belen" (5, PLN/PLN), trigrams {"  b",
	// " be", "bel", "ele", "len", "en "}.
	NameLookupNgramAtName = "Belén"
	// NameLookupTieCurrentName is the current name; its variant, a
	// later author name, shares the lookup form "delphine arceneaux"
	// and is bytewise smaller ('E' < 'e') and more recent.
	NameLookupTieCurrentName    = "Delphine Arceneaux"
	NameLookupTieCurrentVariant = "DELPHINE ARCENEAUX"
	// NameLookupTieRecentOlderName (a poster report) and
	// NameLookupTieRecentNewerName (a later author name) share the
	// lookup form "ines varga"; the newer is bytewise larger. A rename
	// to NameLookupTieRecentCurrentName (t = "ines halloran") follows,
	// so both are past names.
	NameLookupTieRecentOlderName   = "Ines Varga"
	NameLookupTieRecentNewerName   = "ines varga"
	NameLookupTieRecentCurrentName = "Ines Halloran"
	// NameLookupAuthorOnlyName: t = "renee" (accent removed), the
	// poster's only name, from a message's author_name.
	NameLookupAuthorOnlyName = "Renée"
	// NameLookupFormalName: t = "margaret" (MRKR/MRKR).
	NameLookupFormalName = "Margaret"
	// NameLookupSharedName is both shared posters' current name.
	NameLookupSharedName = "Wren Halloway"
)

// ---------------------------------------------------------------------
// Main-set queries, with their hand-derived outcomes
// ---------------------------------------------------------------------

// Normalization: each scores exact 1.00 against its name.
const (
	// NameLookupQueryCase against NameLookupLadderExactName: case folded.
	NameLookupQueryCase = "ANNETTE"
	// NameLookupQueryAt against NameLookupLadderExactName: a leading '@'
	// followed by whitespace is removed.
	NameLookupQueryAt = "@ Annette"
	// NameLookupQueryAccent against NameLookupAuthorOnlyName: the query's
	// and the name's accents (on different letters) are both removed,
	// "renee".
	NameLookupQueryAccent = "Rénee"
)

// One-token queries for the scoring table's edges.
const (
	// NameLookupQueryPrefixWhole against NameLookupLadderNgramName: q =
	// "anto" starts the one-token name (10). prefix 0.90 + 0.05 × 4/10
	// = 0.92.
	NameLookupQueryPrefixWhole = "anto"
	// NameLookupQueryPrefixToken against NameLookupLadderPrefixName: q =
	// "brisb" starts the token "brisbois" (8), not the name. prefix
	// 0.90 + 0.05 × 5/8 = 0.93125 (over the whole name it would be
	// 5/16).
	NameLookupQueryPrefixToken = "brisb"
	// NameLookupQuerySubstring against NameLookupLadderPrefixName: q =
	// "risbo" sits inside "brisbois", at no name or token start.
	// substring 0.80 + 0.05 × 5/16 = 0.815625 (the ratio is over the
	// whole name, 16; over the token it would be 5/8).
	NameLookupQuerySubstring = "risbo"
	// NameLookupQueryPrecedence against NameLookupLadderExactName: q =
	// "annett" matches as prefix (0.90 + 0.05 × 6/7 = 33/35 ≈ 0.942857),
	// typo (d = 1, 0.70), phonetic (ANT = ANT, 0.60) and ngram (Dice
	// 12/15, 0.40). Reports prefix 33/35.
	NameLookupQueryPrecedence = "annett"
	// NameLookupQueryTypoShort against NameLookupShortTokenName: q =
	// "ita", d = 1 to the token "ida" (d→t); shorter 3, allowance 1.
	// typo 0.70. (With no allowance at 3 it would fall to phonetic
	// AT = AT, 0.60.)
	NameLookupQueryTypoShort = "ita"
	// NameLookupQueryTypoBelowShort against NameLookupShortTokenName:
	// q = "ia", d = 1 to "ida", but the shorter has 2 code points:
	// allowance 0, no typo. Codes A/A match nothing; trigrams {"  i",
	// " ia", "ia "} share "  i" with the name's 14: Dice 2/17. ngram
	// 1/17 ≈ 0.058824, never a candidate.
	NameLookupQueryTypoBelowShort = "ia"
	// NameLookupQueryTransposition against NameLookupShortTokenName: q =
	// "iad" is "ida" with "da" transposed: Damerau–Levenshtein d = 1
	// (Levenshtein 2, beyond the allowance 1). typo 0.70. (Without the
	// transposition it would fall to phonetic AT = AT, 0.60.)
	NameLookupQueryTransposition = "iad"
	// NameLookupQueryTypoLong against NameLookupRenamedPastName: q =
	// "marsel" (6), d = 2 to the token "marisol" (insert i, e→o);
	// shorter 6, allowance 2. typo 0.65. (Codes MRSL = MRSL: with
	// allowance 1 at 6 it would be phonetic 0.60.)
	NameLookupQueryTypoLong = "marsel"
	// NameLookupQueryTypoDamerau against NameLookupRenamedPastName: q =
	// "miasol" (6) is the token "marisol" (7) with the r deleted and
	// then the now-adjacent "ai" transposed: true Damerau–Levenshtein
	// d = 2 (a single edit cannot turn 7 letters into "miasol"), shorter
	// 6, allowance 2: typo 0.65. Optimal string alignment, which never
	// edits between two transposed letters, gives 3 (as does plain
	// Levenshtein): beyond the allowance. "quintero" is |6 − 8| = 2 away
	// in length but d = 7; the whole name is 10 longer. Codes MSL match
	// neither MRSL nor KNTR; the 7 trigrams share "  m", "sol", "ol "
	// with the name's 17, Dice 6/24, so under optimal string alignment
	// it would be ngram 0.125, below the threshold.
	NameLookupQueryTypoDamerau = "miasol"
	// NameLookupQueryTypoShorterDecides against
	// NameLookupRenamedPastName: q = "marsl" (5), d = 2 to "marisol"
	// (7). The shorter (5) allows 1, so no typo (the longer would allow
	// 2: 0.65). Codes MRSL = MRSL: phonetic 0.60.
	NameLookupQueryTypoShorterDecides = "marsl"
	// NameLookupQueryTypoCodePoints against NameLookupNonASCIIName: q =
	// "sørat" (5 code points, 6 bytes), d = 2 to "søren" (a→e, t→n).
	// Five code points allow 1, so no typo (six bytes would allow 2:
	// 0.65). Codes SRT match nothing; 6 trigrams share "  s", " sø",
	// "sør" with the name's 12: Dice 6/18. ngram 1/6 ≈ 0.166667.
	NameLookupQueryTypoCodePoints = "sørat"
	// NameLookupQueryPhoneticToken against NameLookupNonASCIIName: q =
	// "licke", codes LK/LK = the token "lykke"'s primary (the whole
	// name's is SRNL). d = 2 to "lykke" exceeds the allowance 1.
	// phonetic 0.60.
	NameLookupQueryPhoneticToken = "licke"
	// NameLookupQueryPhoneticAlternate against
	// NameLookupLadderPrefixName: q = "janet", codes JNT/ANT; the
	// query's alternate ANT equals the token "annette"'s primary; its
	// primary JNT matches nothing. No typo (|5 − 7| = 2, |5 − 8| = 3).
	// phonetic 0.55.
	NameLookupQueryPhoneticAlternate = "janet"
	// NameLookupQueryEmptyCodes against NameLookupNonLatinName: q =
	// "δαφνη", empty codes like the name's; no shared trigram, no typo.
	// No match (0). Empty codes never match.
	NameLookupQueryEmptyCodes = "Δάφνη"
	// NameLookupQueryNgram: q = "leona" (codes LN/LN), trigrams {"  l",
	// " le", "leo", "eon", "ona", "na "}. Against
	// NameLookupNgramAboveName: 4 of 7 shared, Dice 8/13, d = 2 beyond
	// allowance 1: ngram 4/13 ≈ 0.307692, just above the threshold.
	// Against NameLookupNgramBelowName: 4 of 8 shared, Dice 8/14, d = 2:
	// ngram 2/7 ≈ 0.285714, just below.
	NameLookupQueryNgram = "leona"
	// NameLookupQueryNgramAt against NameLookupNgramAtName: q = "ben"
	// (PN/PN), trigrams {"  b", " be", "ben", "en "}: 3 shared, Dice
	// 6/10; d = 2 beyond allowance 1. ngram exactly 0.30: a candidate.
	NameLookupQueryNgramAt = "ben"
)

// Multi-token queries.
const (
	// NameLookupQueryMultiMean against NameLookupRenamedPastName: the
	// whole query is d = 1 from the name (typo 0.70); its tokens score
	// prefix 0.95 ("marisol", a whole token) and typo 0.70 ("quintro",
	// d = 1 to "quintero"). Combined mean 0.825, kind typo, wins.
	NameLookupQueryMultiMean = "marisol quintro"
	// NameLookupQueryMultiWeakToken against NameLookupRenamedPastName:
	// "quinn" scores only ngram against the name (3 of its 6 trigrams,
	// " qu", "qui", "uin": Dice 6/23, 3/23 ≈ 0.130435, below the
	// threshold but above zero); "marisol" prefix 0.95. Combined
	// (0.95 + 3/23)/2 = 497/920 ≈ 0.540217, kind ngram. The whole query
	// (codes KNMR; 10 of 14 trigrams shared, Dice 20/31) scores ngram
	// 10/31 ≈ 0.322581, so the combined score wins.
	NameLookupQueryMultiWeakToken = "quinn marisol"
	// NameLookupQueryMultiZeroToken against NameLookupRenamedPastName:
	// "zhou" scores zero (codes J; no shared trigram; no typo), so there
	// is no combined score. The whole query (codes JMRS; 7 of 13
	// trigrams shared, Dice 14/30) scores ngram 7/30 ≈ 0.233333, below
	// the threshold.
	NameLookupQueryMultiZeroToken = "zhou marisol"
	// NameLookupQueryMultiWholeWins against NameLookupNonASCIIName: the
	// whole query starts the name: prefix 0.90 + 0.05 × 10/11 = 52/55 ≈
	// 0.945455. Tokens: "søren" 0.95, "lykk" 0.90 + 0.05 × 4/5 = 0.94;
	// mean 0.945 is lower, so the whole query's score stands.
	NameLookupQueryMultiWholeWins = "søren lykk"
	// NameLookupQueryMultiCap against NameLookupLadderExactName: "annette"
	// is exact 1.00, "a" prefix 0.90 + 0.05 × 1/7; mean ≈ 0.953571,
	// capped to 0.95, kind prefix. The whole query is d = 2 from the
	// name (typo 0.65).
	NameLookupQueryMultiCap = "annette a"
	// NameLookupQueryMultiReordered against NameLookupLadderPrefixName:
	// each token equals a different token of the name (prefix 0.95
	// each, never exact); mean 0.95, kind prefix. The whole query's
	// codes PRSP equal the token "brisbois"'s (phonetic 0.60). 0.95.
	NameLookupQueryMultiReordered = "brisbois annette"
	// NameLookupQueryMultiRepeated against NameLookupLadderExactName:
	// each token equals the name (exact 1.00), so the mean is 1, capped
	// to 0.95; the kind is prefix, never exact (a token equal to a
	// one-token name is a prefix of it at ratio 1). The whole query (q =
	// "annette annette", codes ANTN, no typo: 15 against 7) shares all 8
	// of the name's trigrams out of its own 9 ("e a" extra): Dice 16/17,
	// ngram 8/17 ≈ 0.470588. 0.95 prefix.
	NameLookupQueryMultiRepeated = "annette annette"
	// NameLookupQueryMultiAtCap against NameLookupRenamedPastName: three
	// tokens, each equal to a name token, prefix 0.95 each (19/20); the
	// exact mean is 57/60 = 19/20, equal to the cap, so 0.95 prefix,
	// reported as the float64 0.95. (A float64 running sum
	// 0.95 + 0.95 + 0.95 = 2.8499999999999996, ÷ 3 =
	// 0.9499999999999998, falls just below.) The whole query (24 code
	// points, no typo; codes MRSL = the name's) scores phonetic 0.60.
	NameLookupQueryMultiAtCap = "marisol quintero marisol"
	// NameLookupQueryMultiAtThreshold against NameLookupMyccTargetName
	// (t = "mike", 4; 5 trigrams "  m", " mi", "mik", "ike", "ke "):
	// "mke" d = 1 (insert i), allowance 1: typo 0.70; "mimxmx" is 2
	// longer (no typo), codes MMKS, shares "  m", " mi" of its 7
	// trigrams: Dice 4/12, ngram 1/6; "xke" d = 2 beyond allowance 1,
	// codes SK, shares "ke " of 4: Dice 2/9, ngram 1/9; "mix" d = 2,
	// codes MKS, shares "  m", " mi" of 4: Dice 4/9, ngram 2/9. The
	// exact mean (7/10 + 1/6 + 1/9 + 2/9) / 4 = (7/10 + 1/2) / 4 = 3/10
	// is exactly the threshold: 0.30 ngram, a candidate. (A float64
	// running sum gives 0.29999999999999993, below it.) The whole query
	// (16 distinct trigrams, 3 shared) scores ngram 6/21 × 0.50 = 1/7.
	NameLookupQueryMultiAtThreshold = "mke mimxmx xke mix"
	// NameLookupQueryMultiTie against NameLookupLadderBelowName (t =
	// "annabel", codes ANPL/ANPL, 8 trigrams): the whole query's codes
	// are ANPL (cut to four after "annabel"), so it scores phonetic
	// 0.60; no typo (14 against 7). Tokens: "annabel" exact 1.00;
	// "annett" d = 4 (allowance 2), codes ANT, shares "  a", " an",
	// "ann" of its 7 trigrams: Dice 6/15, ngram 0.20. The mean
	// (1.00 + 0.20) / 2 = 0.60 ties the whole query's score, so the whole
	// query's kind stands: 0.60 phonetic (the combined score would be
	// ngram).
	NameLookupQueryMultiTie = "annabel annett"
)

// Poster-level queries.
const (
	// NameLookupQueryPastName against the renamed poster: the past name
	// scores prefix 0.95 (a whole token); the current name scores 0
	// (codes MRSL/FRR, no shared trigram). Matched: the past name, not
	// current; current name NameLookupRenamedCurrentName.
	NameLookupQueryPastName = "quintero"
	// NameLookupQueryExactPastName equals the renamed poster's past
	// name after normalization: an exact-mode query reaching a past
	// name.
	NameLookupQueryExactPastName = "marisol quintero"
	// NameLookupQueryAuthorOnly against the author-only poster: exact
	// 1.00, matched name not current, no current name.
	NameLookupQueryAuthorOnly = "renee"
	// NameLookupQueryShared against both shared posters: exact 1.00
	// each, NameLookupSharedUpperID first (bytewise).
	NameLookupQueryShared = "wren halloway"
	// NameLookupQueryTieCurrent against the tie-current poster: both
	// names prefix 0.95 (a whole token); the current name wins over the
	// more recent, bytewise-smaller variant.
	NameLookupQueryTieCurrent = "delphine"
	// NameLookupQueryTieRecent against the tie-recent poster: both past
	// names prefix 0.95; the current name scores 0. The more recent,
	// bytewise-larger NameLookupTieRecentNewerName wins.
	NameLookupQueryTieRecent = "varga"
	// NameLookupQueryTieBytewise against NameLookupBytewiseTiePoster:
	// both names prefix 0.95 with equal recency; the bytewise-smaller
	// NameLookupTieBytewiseName wins.
	NameLookupQueryTieBytewise = "brennan"
	// NameLookupQueryNickname against NameLookupFormalName: a common
	// nickname, codes PK/PK (the name's MRKR), no shared trigram, d
	// beyond the allowance. No match: there is no nickname table.
	NameLookupQueryNickname = "peggy"
)

// Queries empty after normalization (SR-8.6): each normalizes to the
// empty lookup form, so a fresh lookup with any of them is the one
// fixed empty-name error, raised before any read. They are not names:
// outside the SR-10.1 deny-set and outside NameLookupQueries (which
// holds only queries the matcher can rank).
const (
	// NameLookupEmptyQueryBlank is the empty string: present, so it
	// passes every binding's presence check and reaches the core.
	NameLookupEmptyQueryBlank = ""
	// NameLookupEmptyQueryWhitespace is whitespace only.
	NameLookupEmptyQueryWhitespace = " \t\n "
	// NameLookupEmptyQueryAt is a lone '@' (the stripped leading sigil).
	NameLookupEmptyQueryAt = "@"
	// NameLookupEmptyQueryAtSpaced is a lone '@' amid spaces.
	NameLookupEmptyQueryAtSpaced = "  @  "
	// NameLookupEmptyQueryWhitespaceAt is a lone '@' amid mixed
	// whitespace.
	NameLookupEmptyQueryWhitespaceAt = " \t@  "
	// NameLookupEmptyQueryMark is a lone combining acute accent, which
	// accent folding removes.
	NameLookupEmptyQueryMark = "́"
)

// NameLookupEmptyQueries are every query of the fixture that is empty
// after normalization.
var NameLookupEmptyQueries = []string{
	NameLookupEmptyQueryBlank,
	NameLookupEmptyQueryWhitespace,
	NameLookupEmptyQueryAt,
	NameLookupEmptyQueryAtSpaced,
	NameLookupEmptyQueryWhitespaceAt,
	NameLookupEmptyQueryMark,
}

// ---------------------------------------------------------------------
// The bytewise-tie poster (in memory only)
// ---------------------------------------------------------------------

// The bytewise-tie poster holds two names with the same lookup form
// ("orla brennan") and the same recency, neither current. Accrual gives
// every observation its own sequence number, so two names never share
// one in a store: this poster exists only in the in-memory form
// (NameLookupBytewiseTiePoster), for the last name tie-break.
const (
	NameLookupTieBytewiseNative  = nameLookupNativePrefix + "23"
	NameLookupTieBytewiseID      = NameLookupInstance + ":" + NameLookupTieBytewiseNative
	NameLookupTieBytewiseName    = "Orla Brennan"
	NameLookupTieBytewiseVariant = "orla brennan"
)

// NameLookupBytewiseTiePoster returns the bytewise-tie poster in the
// matcher's input form.
func NameLookupBytewiseTiePoster() namematch.Poster {
	const seq = 1
	return namematch.Poster{ID: NameLookupTieBytewiseID, Names: []namematch.Name{
		nameLookupName(NameLookupTieBytewiseVariant, seq, false),
		nameLookupName(NameLookupTieBytewiseName, seq, false),
	}}
}

// ---------------------------------------------------------------------
// The "mycc" set and the "Mike"+"Mick" set
// ---------------------------------------------------------------------

// NameLookupQueryMycc: q = "mycc", codes MK/MK (the double C before no
// E, I or H reads as one K).
const NameLookupQueryMycc = "mycc"

// Posters of the two small sets: NameLookupMyccSet (the "mycc" set)
// and NameLookupTwinSet (the "Mike"+"Mick" set, named by role because
// the deny-set matches identifiers). The target's ID sorts before the
// twin's, the opposite of their names' order.
const (
	NameLookupMyccTargetNative = nameLookupNativePrefix + "24"
	NameLookupMyccTwinNative   = nameLookupNativePrefix + "25"
	NameLookupMyccNearANative  = nameLookupNativePrefix + "26"
	NameLookupMyccNearBNative  = nameLookupNativePrefix + "27"
	NameLookupDemoNative       = nameLookupNativePrefix + "28"

	NameLookupMyccTargetID = NameLookupInstance + ":" + NameLookupMyccTargetNative
	NameLookupMyccTwinID   = NameLookupInstance + ":" + NameLookupMyccTwinNative
	NameLookupMyccNearAID  = NameLookupInstance + ":" + NameLookupMyccNearANative
	NameLookupMyccNearBID  = NameLookupInstance + ":" + NameLookupMyccNearBNative
	NameLookupDemoID       = NameLookupInstance + ":" + NameLookupDemoNative
)

// Names of the two small sets and their outcomes for
// NameLookupQueryMycc.
const (
	// NameLookupMyccTargetName: t = "mike", codes MK/MK = the query's
	// primary: phonetic 0.60. d = 3 (allowance 1): no typo. Trigrams
	// share only "  m": Dice 2/10, ngram 0.10. Score 0.60 phonetic.
	NameLookupMyccTargetName = "Mike"
	// NameLookupMyccTwinName: t = "mick", codes MK/MK: phonetic 0.60;
	// d = 2 (allowance 1): no typo.
	NameLookupMyccTwinName = "Mick"
	// NameLookupMyccNearAName: t = "mycroft", codes MKRF/MKRF (starts
	// with MK, is not MK). Not a prefix of the query; |4 − 7| = 3: no
	// typo. Trigrams share "  m", " my", "myc": Dice 6/13, ngram 3/13 ≈
	// 0.230769, below the threshold.
	NameLookupMyccNearAName = "Mycroft"
	// NameLookupMyccNearBName: t = "mackenzie", codes MKNS/MKNT (the K
	// makes Z read S/TS). Shares only "  m": ngram 1/15. Below.
	NameLookupMyccNearBName = "Mackenzie"
	// NameLookupDemoName: t = "elizabeth", codes ALSP/ALSP: no match for
	// the "mycc" query. NameLookupQueryDemo is inside it at index 1:
	// substring 0.80 + 0.05 × 3/9 = 49/60 ≈ 0.816667.
	NameLookupDemoName = "Elizabeth"
)

// NameLookupQueryDemo is the Epic demo's substring query.
const NameLookupQueryDemo = "liz"

// ---------------------------------------------------------------------
// Sub-fixtures
// ---------------------------------------------------------------------

// NameLookupObservation is one observation of a poster's name: a
// poster report (Report true), which accrues the name and makes it the
// current name, or a message's author name (Report false), which only
// accrues it (SR-7.2).
type NameLookupObservation struct {
	Native string
	Name   string
	Report bool
}

// NameLookupSet is a sub-fixture: its observations, in order. A poster
// exists once observed; names accrue in compare form; each observation
// takes the next sequence number.
type NameLookupSet struct {
	Name         string
	Observations []NameLookupObservation
}

func nameLookupReport(native, name string) NameLookupObservation {
	return NameLookupObservation{Native: native, Name: name, Report: true}
}

func nameLookupAuthor(native, name string) NameLookupObservation {
	return NameLookupObservation{Native: native, Name: name}
}

// NameLookupMainSet is the matrix set: the kind ladder and every other
// main-set poster (not the bytewise-tie poster, which no store can
// hold). Two orderings matter for the state-directory loader, which
// runs one cycle per observation: a cycle re-reports every poster a
// message observed in the previous cycle, observing its poster-record
// name again. So the tie-recent poster's author name is followed at
// once by its rename (the re-report then carries the new name), and
// the tie-current poster's later author name is the set's last
// observation (no cycle follows it).
var NameLookupMainSet = NameLookupSet{Name: "main", Observations: []NameLookupObservation{
	nameLookupReport(NameLookupLadderBelowNative, NameLookupLadderBelowName),
	nameLookupReport(NameLookupLadderNgramNative, NameLookupLadderNgramName),
	nameLookupReport(NameLookupLadderAlternateNative, NameLookupLadderAlternateName),
	nameLookupReport(NameLookupLadderPrimaryNative, NameLookupLadderPrimaryName),
	nameLookupReport(NameLookupLadderTypo2Native, NameLookupLadderTypo2Name),
	nameLookupReport(NameLookupLadderTypo1Native, NameLookupLadderTypo1Name),
	nameLookupReport(NameLookupLadderSubstringNative, NameLookupLadderSubstringName),
	nameLookupReport(NameLookupLadderPrefixNative, NameLookupLadderPrefixName),
	nameLookupReport(NameLookupLadderExactNative, NameLookupLadderExactName),
	nameLookupReport(NameLookupShortTokenNative, NameLookupShortTokenName),
	// A→B→A: A ends current, B is a past name.
	nameLookupReport(NameLookupRenamedNative, NameLookupRenamedCurrentName),
	nameLookupReport(NameLookupRenamedNative, NameLookupRenamedPastName),
	nameLookupReport(NameLookupRenamedNative, NameLookupRenamedCurrentName),
	nameLookupReport(NameLookupNonASCIINative, NameLookupNonASCIIName),
	nameLookupReport(NameLookupNonLatinNative, NameLookupNonLatinName),
	nameLookupReport(NameLookupNgramAboveNative, NameLookupNgramAboveName),
	nameLookupReport(NameLookupNgramBelowNative, NameLookupNgramBelowName),
	nameLookupReport(NameLookupNgramAtNative, NameLookupNgramAtName),
	nameLookupReport(NameLookupTieRecentNative, NameLookupTieRecentOlderName),
	nameLookupAuthor(NameLookupTieRecentNative, NameLookupTieRecentNewerName),
	nameLookupReport(NameLookupTieRecentNative, NameLookupTieRecentCurrentName),
	nameLookupAuthor(NameLookupAuthorOnlyNative, NameLookupAuthorOnlyName),
	nameLookupReport(NameLookupFormalNative, NameLookupFormalName),
	nameLookupReport(NameLookupSharedUpperNative, NameLookupSharedName),
	nameLookupReport(NameLookupSharedLowerNative, NameLookupSharedName),
	nameLookupReport(NameLookupTieCurrentNative, NameLookupTieCurrentName),
	nameLookupAuthor(NameLookupTieCurrentNative, NameLookupTieCurrentVariant),
}}

// NameLookupMyccSet holds the "mycc" target and two names whose codes
// start with MK without being MK. No name in it other than the target
// has a primary or alternate code equal to MK (codes documented beside
// each name), so the target is the only candidate for
// NameLookupQueryMycc.
var NameLookupMyccSet = NameLookupSet{Name: "mycc", Observations: []NameLookupObservation{
	nameLookupReport(NameLookupMyccTargetNative, NameLookupMyccTargetName),
	nameLookupReport(NameLookupMyccNearANative, NameLookupMyccNearAName),
	nameLookupReport(NameLookupMyccNearBNative, NameLookupMyccNearBName),
}}

// NameLookupTwinSet holds the "mycc" target and its twin, both
// coded MK, with IDs ordered opposite to their names, and the demo
// name. NameLookupQueryMycc returns the target and the twin at 0.60
// phonetic, target first by ID; NameLookupQueryDemo returns the demo
// name.
var NameLookupTwinSet = NameLookupSet{Name: "twin", Observations: []NameLookupObservation{
	nameLookupReport(NameLookupMyccTwinNative, NameLookupMyccTwinName),
	nameLookupReport(NameLookupMyccTargetNative, NameLookupMyccTargetName),
	nameLookupReport(NameLookupDemoNative, NameLookupDemoName),
}}

// ---------------------------------------------------------------------
// The float-tie set (two exact scores, one reported float64)
// ---------------------------------------------------------------------

// NameLookupQueryFloatTie: q = "a b c", three tokens of one code point.
const NameLookupQueryFloatTie = "a b c"

// The float-tie set's posters. The lower-scoring poster's ID sorts
// first, so ordering by the exact score and ordering by the reported
// float64 then the ID disagree.
const (
	NameLookupFloatTieLowerNative  = nameLookupNativePrefix + "29"
	NameLookupFloatTieHigherNative = nameLookupNativePrefix + "30"

	NameLookupFloatTieLowerID  = NameLookupInstance + ":" + NameLookupFloatTieLowerNative
	NameLookupFloatTieHigherID = NameLookupInstance + ":" + NameLookupFloatTieHigherNative
)

// nameLookupFloatTieName returns the float-tie name with token lengths
// l1, l2 and l3 (code points): "a", "b" and "c", each followed by
// length − 1 "z"s, joined by single spaces. It is lowercase ASCII, so it
// is its own compare and lookup form.
func nameLookupFloatTieName(l1, l2, l3 int) string {
	return "a" + strings.Repeat("z", l1-1) + " b" + strings.Repeat("z", l2-1) + " c" + strings.Repeat("z", l3-1)
}

// The float-tie names and their outcomes for NameLookupQueryFloatTie.
// Each query token is a prefix of its own name token only (every other
// name token starts with another letter and holds no query letter), so
// token i scores prefix 0.90 + 0.05 × 1/Li, and the combined score is
// the exact mean 0.90 + (1/60) × (1/L1 + 1/L2 + 1/L3): kind prefix,
// below the 0.95 cap. The whole query scores less (it is neither a
// prefix nor a substring of the name, no other kind reaches 0.90), so
// the mean is the score.
//
// Lower, lengths (265, 367, 407): exactly 2137824869/2374967100.
// Higher, lengths (267, 377, 391): exactly 2125666589/2361460140.
// Higher − Lower = 1/23368292251922475 ≈ 4.28e-17, under half the
// float64 spacing there (≈ 1.11e-16): both report the same float64,
// 0.9001492563833832. So the exact order puts the higher-ID poster
// first, while the reported order (score, then poster ID) puts the
// lower-ID poster first.
var (
	NameLookupFloatTieLowerName  = nameLookupFloatTieName(265, 367, 407)
	NameLookupFloatTieHigherName = nameLookupFloatTieName(267, 377, 391)
)

// NameLookupFloatTieSet holds the two float-tie posters, the
// higher-ID poster observed first. NameLookupQueryFloatTie returns
// both at the one reported score, kind prefix, lower ID first.
var NameLookupFloatTieSet = NameLookupSet{Name: "float-tie", Observations: []NameLookupObservation{
	nameLookupReport(NameLookupFloatTieHigherNative, NameLookupFloatTieHigherName),
	nameLookupReport(NameLookupFloatTieLowerNative, NameLookupFloatTieLowerName),
}}

// ---------------------------------------------------------------------
// The crowd (the k and max_total defaults)
// ---------------------------------------------------------------------

// The crowd is NameLookupCrowdCount posters on NameLookupInstance, all
// named NameLookupSharedName: more candidates than the default
// max_total, for the lookup's k and max_total defaults.
// NameLookupQueryShared matches every one exact 1.00, so the ranked
// list is NameLookupCrowdIDs, ascending bytewise. It is not a
// NameLookupSet (one poster record each, loaded in one cycle, for
// example by LoadPosterPagingSources) and not in NameLookupSets.
const (
	// nameLookupCrowdNativePrefix starts every crowd native ID; the
	// deny-set holds its prefix nameLookupNativePrefix.
	nameLookupCrowdNativePrefix = nameLookupNativePrefix + "C"
	// NameLookupCrowdCount is the number of crowd posters.
	NameLookupCrowdCount = 130
)

// NameLookupCrowdRecords are the crowd's source records after the
// header; NameLookupCrowdIDs are their poster IDs, ascending bytewise.
var NameLookupCrowdRecords, NameLookupCrowdIDs = func() ([]JSONLRecord, []string) {
	recs := make([]JSONLRecord, 0, NameLookupCrowdCount)
	ids := make([]string, 0, NameLookupCrowdCount)
	for i := 0; i < NameLookupCrowdCount; i++ {
		native := fmt.Sprintf("%s%03d", nameLookupCrowdNativePrefix, i)
		recs = append(recs, JSONLRecord{Kind: jsonl.KindPoster, ID: native, Name: NameLookupSharedName})
		ids = append(ids, NameLookupInstance+":"+native)
	}
	return recs, ids
}()

// NameLookupSets are the four sub-fixtures.
var NameLookupSets = []NameLookupSet{NameLookupMainSet, NameLookupMyccSet, NameLookupTwinSet, NameLookupFloatTieSet}

// NameLookupQueries are every lookup query of the fixture, for checks
// that run each one (for example in-memory against stored results).
var NameLookupQueries = []string{
	NameLookupQueryLadder,
	NameLookupQueryCase,
	NameLookupQueryAt,
	NameLookupQueryAccent,
	NameLookupQueryPrefixWhole,
	NameLookupQueryPrefixToken,
	NameLookupQuerySubstring,
	NameLookupQueryPrecedence,
	NameLookupQueryTypoShort,
	NameLookupQueryTypoBelowShort,
	NameLookupQueryTransposition,
	NameLookupQueryTypoLong,
	NameLookupQueryTypoDamerau,
	NameLookupQueryTypoShorterDecides,
	NameLookupQueryTypoCodePoints,
	NameLookupQueryPhoneticToken,
	NameLookupQueryPhoneticAlternate,
	NameLookupQueryEmptyCodes,
	NameLookupQueryNgram,
	NameLookupQueryNgramAt,
	NameLookupQueryMultiMean,
	NameLookupQueryMultiWeakToken,
	NameLookupQueryMultiZeroToken,
	NameLookupQueryMultiWholeWins,
	NameLookupQueryMultiCap,
	NameLookupQueryMultiReordered,
	NameLookupQueryMultiRepeated,
	NameLookupQueryMultiAtCap,
	NameLookupQueryMultiAtThreshold,
	NameLookupQueryMultiTie,
	NameLookupQueryPastName,
	NameLookupQueryExactPastName,
	NameLookupQueryAuthorOnly,
	NameLookupQueryShared,
	NameLookupQueryTieCurrent,
	NameLookupQueryTieRecent,
	NameLookupQueryTieBytewise,
	NameLookupQueryNickname,
	NameLookupQueryMycc,
	NameLookupQueryDemo,
	NameLookupQueryFloatTie,
}

// ---------------------------------------------------------------------
// In-memory form
// ---------------------------------------------------------------------

func nameLookupName(name string, seq int64, current bool) namematch.Name {
	display := namenorm.Compare(name)
	return namematch.Name{Display: display, LookupForm: namenorm.Lookup(display), LastSeenSeq: seq, IsCurrent: current}
}

// MatcherPosters returns the set in the matcher's input form, as
// accrual stores it: posters in first-observed order, each name in
// compare form with its lookup form computed by the shared
// normalization (namenorm), names in first-seen order, LastSeenSeq the
// position (from 1) of the name's last observation in the set, and the
// current name the name of the poster's last report. Sequence numbers
// are relative to the set: only their order within a poster matters.
// Every call returns fresh slices.
func (s NameLookupSet) MatcherPosters() []namematch.Poster {
	type acc struct {
		names   []namematch.Name
		current string
	}
	var order []string
	byNative := map[string]*acc{}
	for i, o := range s.Observations {
		a := byNative[o.Native]
		if a == nil {
			a = &acc{}
			byNative[o.Native] = a
			order = append(order, o.Native)
		}
		n := nameLookupName(o.Name, int64(i+1), false)
		if k := slices.IndexFunc(a.names, func(x namematch.Name) bool { return x.Display == n.Display }); k >= 0 {
			a.names[k].LastSeenSeq = n.LastSeenSeq
		} else {
			a.names = append(a.names, n)
		}
		if o.Report {
			a.current = n.Display
		}
	}
	out := make([]namematch.Poster, 0, len(order))
	for _, native := range order {
		a := byNative[native]
		for k := range a.names {
			a.names[k].IsCurrent = a.names[k].Display == a.current
		}
		out = append(out, namematch.Poster{ID: NameLookupInstance + ":" + native, Names: a.names})
	}
	return out
}

// MatcherPoster returns the set's poster with the given ID in the
// matcher's input form, failing tb when there is none.
func (s NameLookupSet) MatcherPoster(tb testing.TB, id string) namematch.Poster {
	tb.Helper()
	for _, p := range s.MatcherPosters() {
		if p.ID == id {
			return p
		}
	}
	tb.Fatalf("testkit: name-lookup set %q has no poster %q", s.Name, id)
	return namematch.Poster{}
}

// IDs returns the set's poster IDs, ascending bytewise.
func (s NameLookupSet) IDs() []string {
	ids := map[string]struct{}{}
	for _, o := range s.Observations {
		ids[NameLookupInstance+":"+o.Native] = struct{}{}
	}
	return slices.Sorted(maps.Keys(ids))
}

// ---------------------------------------------------------------------
// State-directory loader
// ---------------------------------------------------------------------

// The loader's conversation: every author-name observation is a
// message in it.
const (
	NameLookupConversation     = "C0EXAMPLEN01"
	NameLookupConversationName = "name-lookup-lobby"
	// nameLookupMessagePrefix starts every message ID; registered in the
	// deny-set as a prefix.
	nameLookupMessagePrefix = "M0NAMELOOKUP"
)

// record is observation i as a JSONL record: a poster record, or a
// message whose author_name is the name.
func (s NameLookupSet) record(i int) JSONLRecord {
	o := s.Observations[i]
	if o.Report {
		return JSONLRecord{Kind: jsonl.KindPoster, ID: o.Native, Name: o.Name}
	}
	return JSONLRecord{
		Kind:         jsonl.KindMessage,
		Conversation: NameLookupConversation,
		ID:           fmt.Sprintf("%s%03d", nameLookupMessagePrefix, i+1),
		Author:       o.Native,
		TS:           JSONLMessageTime(i + 1),
		Text:         fmt.Sprintf("name lookup observation %d", i+1),
		AuthorName:   o.Name,
	}
}

// LoadNameLookupSet writes the set into a test-owned state directory
// through the JSONL connector, in process on a test clock starting at
// ContractEpoch: a source holding the loader's conversation, one cycle,
// then for each observation in order the clock advances one second,
// its record is appended and one cycle runs. So a rename is a later
// poster record (A→B→A included), and last-seen order follows the
// observations, by sequence number and by clock. The store holds the
// same posters as s.MatcherPosters(): the same IDs, current names,
// names (compare and lookup forms) and per-poster recency order. It
// returns the open Handle (Load closes it at cleanup); further cycles
// change that state (see NameLookupMainSet). It fails tb on any error.
func LoadNameLookupSet(tb testing.TB, s NameLookupSet) *Handle {
	tb.Helper()
	clk := NewTestClock(ContractEpoch)
	h := Load(tb, Options{JSONL: &JSONLOptions{NoFile: true, Instance: NameLookupInstance, Clock: clk}})
	h.JSONL.RewriteSource(tb, RenderJSONLFile(jsonlConversation(NameLookupConversation, NameLookupConversationName, ingest.ConversationPublicChannel, nil)))
	nameLookupCycle(tb, h, s, "conversation")
	for i := range s.Observations {
		clk.Advance(time.Second)
		h.JSONL.Append(tb, s.record(i))
		nameLookupCycle(tb, h, s, fmt.Sprintf("observation %d", i+1))
	}
	return h
}

func nameLookupCycle(tb testing.TB, h *Handle, s NameLookupSet, step string) {
	tb.Helper()
	if rep := h.JSONL.Cycle(tb); rep.InstanceError != nil || rep.Aborted {
		tb.Fatalf("testkit.LoadNameLookupSet: set %q, %s: cycle error %v, aborted %v", s.Name, step, rep.InstanceError, rep.Aborted)
	}
}

// NameLookupState is a state directory holding one name-lookup set,
// with no serve running and its store closed.
type NameLookupState struct {
	StateDir string
	// Connectors makes StateDir a connector deployment of the set's
	// instance when passed to ServeOptions.Connectors or written into
	// it. Its source path does not exist, so a serve's cycles fail as
	// source_unavailable and change no poster: every read sees the
	// posters exactly as loaded.
	Connectors ConnectorsFixture
}

// PrepareNameLookupState loads s with LoadNameLookupSet and closes the
// store so the directory can be served. It fails tb on any error.
func PrepareNameLookupState(tb testing.TB, s NameLookupSet) NameLookupState {
	tb.Helper()
	h := LoadNameLookupSet(tb, s)
	if err := h.Close(); err != nil {
		tb.Fatalf("testkit.PrepareNameLookupState: set %q: close store: %v", s.Name, err)
	}
	return NameLookupState{
		StateDir:   h.StateDir,
		Connectors: ConnectorsSingle(filepath.Join(tb.TempDir(), NameLookupInstance+".jsonl")),
	}
}

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllNameLookupNameLiterals enumerates every poster name of the fixture
// (each display form, variants included) for the SR-10.1 deny-set.
// Query fragments are not listed.
var AllNameLookupNameLiterals = []string{
	NameLookupLadderExactName,
	NameLookupLadderPrefixName,
	NameLookupLadderSubstringName,
	NameLookupLadderTypo1Name,
	NameLookupLadderTypo2Name,
	NameLookupLadderPrimaryName,
	NameLookupLadderAlternateName,
	NameLookupLadderNgramName,
	NameLookupLadderBelowName,
	NameLookupShortTokenName,
	NameLookupRenamedCurrentName,
	NameLookupRenamedPastName,
	NameLookupNonASCIIName,
	NameLookupNonLatinName,
	NameLookupNgramAboveName,
	NameLookupNgramBelowName,
	NameLookupNgramAtName,
	NameLookupTieCurrentName,
	NameLookupTieCurrentVariant,
	NameLookupTieRecentOlderName,
	NameLookupTieRecentNewerName,
	NameLookupTieRecentCurrentName,
	NameLookupAuthorOnlyName,
	NameLookupFormalName,
	NameLookupSharedName,
	NameLookupTieBytewiseName,
	NameLookupTieBytewiseVariant,
	NameLookupMyccTargetName,
	NameLookupMyccTwinName,
	NameLookupMyccNearAName,
	NameLookupMyccNearBName,
	NameLookupDemoName,
	NameLookupFloatTieLowerName,
	NameLookupFloatTieHigherName,
}

// AllNameLookupIDLiterals enumerates the fixture's distinctive IDs for
// the deny-set: the native-ID prefix in both cases (it covers every
// poster ID by substring), the conversation ID and name, and the
// message-ID prefix. The instance name is generic and not listed.
var AllNameLookupIDLiterals = []string{
	nameLookupNativePrefix,
	nameLookupNativePrefixLower,
	NameLookupConversation,
	NameLookupConversationName,
	nameLookupMessagePrefix,
}
