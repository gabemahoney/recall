package namematch_test

// Scope: namematch.DoubleMetaphone against published reference vectors.
// Covers words whose primary and alternate codes differ, silent letters,
// initial-vowel handling, the standard maximum code length of 4, and
// inputs that produce empty codes. Scoring and ranking over these codes
// are covered by the matrix tests, not here.
//
// Vector source: Apache Commons Codec 1.22.1 (Apache License 2.0),
// src/test/java/org/apache/commons/codec/language/
//   - DoubleMetaphone2Test.java, TEST_DATA (word, primary, alternate),
//     extracted there from Stephen Woodbridge's PHP test program
//     https://swoodbridge.com/DoubleMetaPhone/surnames.txt;
//   - DoubleMetaphoneTest.java, testDoubleMetaphone (primary and
//     alternate of "jumped", "the", "over", "xenophobia") and testEmpty
//     ("", " " and "\t\n\r " have no code).
//
// The reference upper-cases its input, so the words are written here in
// the lower case of a lookup form. The reference publishes no non-Latin
// vector; its encoder codes only Latin letters and skips every other
// character without output (DoubleMetaphone.java, the default branch), so
// a word made only of non-Latin letters has empty codes there too.
//
// Every expected code is copied from the reference, never produced by
// running the implementation.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/namematch"
)

func TestDoubleMetaphoneReferenceVectors(t *testing.T) {
	cases := []struct {
		name               string
		word               string
		primary, alternate string
	}{
		// Primary and alternate differ.
		{"alternate/initial J as Y", "jumped", "JMPT", "AMPT"},
		{"alternate/TH as T", "the", "0", "T"},
		{"alternate/hard G before ER", "danger", "TNJR", "TNKR"},
		{"alternate/soft G before E", "agency", "AJNS", "AKNS"},
		{"alternate/final soft G", "garage", "KRJ", "KRK"},
		{"alternate/CH as K", "church", "XRX", "XRK"},
		{"alternate/GN with sounded G", "benign", "PNN", "PNKN"},
		{"alternate/CZ as X", "czerny", "SRN", "XRN"},
		{"alternate/initial W before vowel as F", "wasserman", "ASRM", "FSRM"},
		{"alternate/final W only in alternate", "arnow", "ARN", "ARNF"},
		{"alternate/GLI with silent G", "tagliaro", "TKLR", "TLR"},
		{"alternate/French final IER", "rogier", "RJ", "RJR"},
		{"alternate/French final S", "artois", "ART", "ARTS"},
		{"alternate/Spanish LL silent", "cabrillo", "KPRL", "KPR"},
		{"alternate/Spanish J as H", "bajador", "PJTR", "PHTR"},

		// Silent letters.
		{"silent/initial K and GH", "knight", "NT", "NT"},
		{"silent/initial W of WR", "wright", "RT", "RT"},
		{"silent/final GH", "hough", "H", "H"},
		{"silent/final B after UM", "thumb", "0M", "TM"},
		{"silent/S before L", "carlisle", "KRLL", "KRLL"},
		{"silent/French final EAUX", "breaux", "PR", "PR"},

		// Initial vowels: any initial vowel codes as A, later vowels not at all.
		{"initial vowel/I", "island", "ALNT", "ALNT"},
		{"initial vowel/U", "umbrella", "AMPR", "AMPR"},
		{"initial vowel/E", "edge", "AJ", "AJ"},
		{"initial vowel/O", "over", "AFR", "AFR"},
		{"initial vowel/Y", "yeoman", "AMN", "AMN"},
		{"initial vowel/A before CC", "accident", "AKST", "AKST"},
		{"initial consonant/X as S", "xenophobia", "SNFP", "SNFP"},

		// Codes are cut to the standard maximum length of 4.
		{"max length/both codes cut", "oppenheimer", "APNM", "APNM"},
		{"max length/cut after initial vowel", "automation", "ATMX", "ATMX"},
		{"max length/both cut, codes differ", "filipowicz", "FLPT", "FLPF"},
		{"max length/initial SUGAR", "sugarcane", "XKRK", "SKRK"},
		{"max length/Dutch SCH", "schermerhorn", "XRMR", "SKRM"},

		// No codeable letters: both codes are empty.
		{"empty/empty string", "", "", ""},
		{"empty/blank", " ", "", ""},
		{"empty/whitespace", "\t\n\r ", "", ""},
		{"empty/Cyrillic", "привет", "", ""},
		{"empty/Greek", "ελληνικά", "", ""},
		{"empty/Han", "東京", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			primary, alternate := namematch.DoubleMetaphone(tc.word)
			if primary != tc.primary || alternate != tc.alternate {
				t.Errorf("DoubleMetaphone(%q) = (%q, %q), want (%q, %q)",
					tc.word, primary, alternate, tc.primary, tc.alternate)
			}
		})
	}
}
