package namenorm_test

// Scope: the SR-8.6 lookup form (namenorm.Lookup), one named case per
// transformation, plus the inputs that normalize to empty. The SR-7.2
// compare form (namenorm.Compare) is not tested here: it is exercised
// through name accrual in internal/core/connector_posters_test.go.
// Every input and expected form comes from testkit contract constants.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/testkit"
)

func TestLookup_EachSR86Transformation(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"NFKC maps fullwidth compatibility characters to ASCII", testkit.ContractLookupInFullwidth, testkit.ContractLookupPlain},
		{"NFKC expands a ligature", testkit.ContractLookupInLigature, testkit.ContractLookupLigatureExpanded},
		{"case folding lowers upper case", testkit.ContractLookupInUpper, testkit.ContractLookupPlain},
		{"full case folding turns sharp s into ss", testkit.ContractLookupInSharpS, testkit.ContractLookupSharpSFolded},
		{"a precomposed accented letter loses its accent", testkit.ContractLookupInAccentComposed, testkit.ContractLookupPlain},
		{"a combining accent is removed", testkit.ContractLookupInAccentDecomposed, testkit.ContractLookupPlain},
		{"surrounding whitespace is trimmed", testkit.ContractLookupInPadded, testkit.ContractLookupPlain},
		{"internal whitespace collapses to one space", testkit.ContractLookupInInnerWhitespace, testkit.ContractLookupTwoTokens},
		{"one leading @ is removed", testkit.ContractLookupInAt, testkit.ContractLookupPlain},
		{"only one leading @ is removed; the second is kept", testkit.ContractLookupInDoubleAt, testkit.ContractLookupKeptAt},
		{"trimming is re-applied after the @ is removed", testkit.ContractLookupInAtSpace, testkit.ContractLookupPlain},
		{"all steps together on a display name", testkit.ContractNameAPadded, testkit.ContractLookupTwoTokens},
		{"already-normalized input is unchanged", testkit.ContractLookupPlain, testkit.ContractLookupPlain},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := namenorm.Lookup(tc.in); got != tc.want {
				t.Fatalf("Lookup(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestLookup_EmptyAfterNormalization(t *testing.T) {
	cases := []struct {
		name string
		in   string
	}{
		{"empty input", ""},
		{"a lone @ with surrounding spaces", testkit.ContractLookupInOnlyAt},
		{"only combining marks", testkit.ContractLookupInOnlyMarks},
		{"only whitespace, including an ideographic space", testkit.ContractLookupInOnlyWhitespace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := namenorm.Lookup(tc.in); got != "" {
				t.Fatalf("Lookup(%q) = %q, want empty", tc.in, got)
			}
		})
	}
}
