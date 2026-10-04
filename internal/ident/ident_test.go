package ident_test

// Tests: the SR-1 identifier rules in internal/ident — instance names
// (SR-1.1), poster IDs (SR-1.2), conversation references and JSONL
// external IDs (SR-1.3), the connector item mapping onto source, scope
// and author (SR-1.1, SR-1.4), and the package's stdlib-only leaf
// property. Every placeholder ID comes from testkit's connector-contract
// constants (SR-18.2).
//
// Not covered here: config-level instance errors (Epic 10) and the
// persisted tables keyed by these identifiers (internal/store
// schema_test.go).

import (
	"errors"
	"go/build"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit"
)

// sep is the identifier separator, spelled through the package so no
// case below hard-codes it.
const sep = ident.Separator

// checkErr fails unless err wraps want (nil want means no error).
func checkErr(t *testing.T, err, want error) {
	t.Helper()
	switch {
	case want == nil && err != nil:
		t.Fatalf("unexpected error: %v", err)
	case want != nil && !errors.Is(err, want):
		t.Fatalf("error = %v, want one wrapping %q", err, want)
	}
}

func TestValidateInstanceName(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  error
	}{
		{"one character", "a", nil},
		{"exactly the maximum length", strings.Repeat("a", ident.MaxInstanceNameLen), nil},
		{"placeholder instance", testkit.ContractInstance, nil},
		{"second placeholder instance", testkit.ContractInstanceOther, nil},
		{"hyphen underscore and digits", "a-b_9", nil},
		{"digits only", "0123456789", nil},
		{"hyphen only", "-", nil},
		{"underscore only", "_", nil},
		{"reserved name as a prefix", ident.ReservedInstanceName + "-2", nil},

		{"empty", "", ident.ErrInstanceEmpty},
		{"one over the maximum length", strings.Repeat("a", ident.MaxInstanceNameLen+1), ident.ErrInstanceTooLong},
		{"uppercase letter", "Work", ident.ErrInstanceChar},
		{"uppercase reserved name", strings.ToUpper(ident.ReservedInstanceName), ident.ErrInstanceChar},
		{"inner space", "wo rk", ident.ErrInstanceChar},
		{"leading tab", "\twork", ident.ErrInstanceChar},
		{"trailing newline", "work\n", ident.ErrInstanceChar},
		{"dot", "a.b", ident.ErrInstanceChar},
		{"slash", "a/b", ident.ErrInstanceChar},
		{"colon", "a" + sep + "b", ident.ErrInstanceChar},
		{"non-ASCII letter", "wörk", ident.ErrInstanceChar},
		{"reserved name", ident.ReservedInstanceName, ident.ErrInstanceReserved},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			checkErr(t, ident.ValidateInstanceName(tc.input), tc.want)
		})
	}
}

// TestParseRef covers SR-1.2 and SR-1.3 well-formedness. Poster IDs
// and conversation references share one form, so every case runs
// through both parsers.
func TestParseRef(t *testing.T) {
	inst := testkit.ContractInstance
	poster := testkit.ContractPosterNative
	cases := []struct {
		name       string
		input      string
		want       ident.Ref
		wantErr    error
		roundTrips bool
	}{
		{"poster ID", testkit.ContractPosterID,
			ident.Ref{Instance: inst, Native: poster}, nil, true},
		{"conversation reference", testkit.ContractConversationRef,
			ident.Ref{Instance: inst, Native: testkit.ContractConversationNative}, nil, true},
		{"native part containing a colon splits at the first colon",
			inst + sep + poster + sep + testkit.ContractBotNative,
			ident.Ref{Instance: inst, Native: poster + sep + testkit.ContractBotNative}, nil, true},
		{"native part starting with a colon",
			inst + sep + sep + poster,
			ident.Ref{Instance: inst, Native: sep + poster}, nil, true},
		{"native part of only a colon", inst + sep + sep,
			ident.Ref{Instance: inst, Native: sep}, nil, true},
		{"non-ASCII native part", inst + sep + "été",
			ident.Ref{Instance: inst, Native: "été"}, nil, true},
		{"literal replacement character U+FFFD is valid UTF-8", inst + sep + poster + "\uFFFD",
			ident.Ref{Instance: inst, Native: poster + "\uFFFD"}, nil, true},

		{"missing separator", poster, ident.Ref{}, ident.ErrMissingSeparator, false},
		{"empty string", "", ident.Ref{}, ident.ErrMissingSeparator, false},
		{"empty native part", inst + sep, ident.Ref{}, ident.ErrNativeEmpty, false},
		{"empty instance part", sep + poster, ident.Ref{}, ident.ErrInstanceEmpty, false},
		{"uppercase instance part", "Work" + sep + poster, ident.Ref{}, ident.ErrInstanceChar, false},
		{"instance part too long", strings.Repeat("a", ident.MaxInstanceNameLen+1) + sep + poster,
			ident.Ref{}, ident.ErrInstanceTooLong, false},
		{"reserved instance part", ident.ReservedInstanceName + sep + poster,
			ident.Ref{}, ident.ErrInstanceReserved, false},
		{"leading space before the instance", " " + testkit.ContractPosterID,
			ident.Ref{}, ident.ErrInstanceChar, false},
		{"space inside the native part", inst + sep + "U0 X", ident.Ref{}, ident.ErrNativeChar, false},
		{"trailing space after the native part", testkit.ContractPosterID + " ",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"tab in the native part", testkit.ContractPosterID + "\t", ident.Ref{}, ident.ErrNativeChar, false},
		{"newline in the native part", testkit.ContractPosterID + "\n", ident.Ref{}, ident.ErrNativeChar, false},
		{"NUL in the native part", testkit.ContractPosterID + "\x00", ident.Ref{}, ident.ErrNativeChar, false},
		{"DEL in the native part", testkit.ContractPosterID + "\x7f", ident.Ref{}, ident.ErrNativeChar, false},
		{"no-break space in the native part", testkit.ContractPosterID + "\u00a0",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"line separator in the native part", testkit.ContractPosterID + "\u2028",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"C1 control in the native part", testkit.ContractPosterID + "\u0085",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"zero-width space U+200B in the native part", testkit.ContractPosterID + "\u200B",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"byte order mark U+FEFF leading the native part", inst + sep + "\uFEFF" + poster,
			ident.Ref{}, ident.ErrNativeChar, false},
		{"word joiner U+2060 inside the native part", inst + sep + "U0\u2060X",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"invalid UTF-8 byte in the native part", testkit.ContractPosterID + "\xff",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"truncated multibyte sequence ending the native part", testkit.ContractPosterID + "\xe2\x82",
			ident.Ref{}, ident.ErrNativeChar, false},
		{"truncated multibyte sequence inside the native part", inst + sep + "U0\xc3X",
			ident.Ref{}, ident.ErrNativeChar, false},
	}
	parsers := []struct {
		name  string
		parse func(string) (ident.Ref, error)
	}{
		{"ParseRef", ident.ParseRef},
		{"ParsePosterID", ident.ParsePosterID},
		{"ParseConversationRef", ident.ParseConversationRef},
	}
	for _, p := range parsers {
		for _, tc := range cases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				got, err := p.parse(tc.input)
				checkErr(t, err, tc.wantErr)
				if got != tc.want {
					t.Fatalf("parsed %+v, want %+v", got, tc.want)
				}
				if tc.roundTrips && got.String() != tc.input {
					t.Fatalf("String() = %q, want the parsed input %q", got.String(), tc.input)
				}
			})
		}
	}
}

// TestComposeRef covers composition (NewRef, PosterID, ConversationRef)
// and compose-then-parse round trips.
func TestComposeRef(t *testing.T) {
	cases := []struct {
		name     string
		instance string
		native   string
		want     string
		wantErr  error
	}{
		{"poster", testkit.ContractInstance, testkit.ContractPosterNative, testkit.ContractPosterID, nil},
		{"bot poster", testkit.ContractInstance, testkit.ContractBotNative, testkit.ContractBotPosterID, nil},
		{"conversation", testkit.ContractInstance, testkit.ContractConversationNative, testkit.ContractConversationRef, nil},
		{"native containing a colon", testkit.ContractInstanceOther, testkit.ContractPosterNative + sep + testkit.ContractBotNative,
			testkit.ContractInstanceOther + sep + testkit.ContractPosterNative + sep + testkit.ContractBotNative, nil},

		{"empty instance", "", testkit.ContractPosterNative, "", ident.ErrInstanceEmpty},
		{"reserved instance", ident.ReservedInstanceName, testkit.ContractPosterNative, "", ident.ErrInstanceReserved},
		{"instance containing a colon", testkit.ContractInstance + sep, testkit.ContractPosterNative, "", ident.ErrInstanceChar},
		{"empty native", testkit.ContractInstance, "", "", ident.ErrNativeEmpty},
		{"native with whitespace", testkit.ContractInstance, testkit.ContractPosterNative + " ", "", ident.ErrNativeChar},
		{"native with a control character", testkit.ContractInstance, "\x1b" + testkit.ContractPosterNative, "", ident.ErrNativeChar},
	}
	composers := []struct {
		name    string
		compose func(instance, native string) (string, error)
	}{
		{"PosterID", ident.PosterID},
		{"ConversationRef", ident.ConversationRef},
		{"NewRef", func(i, n string) (string, error) {
			r, err := ident.NewRef(i, n)
			if err != nil {
				return "", err
			}
			return r.String(), nil
		}},
	}
	for _, c := range composers {
		for _, tc := range cases {
			t.Run(c.name+"/"+tc.name, func(t *testing.T) {
				got, err := c.compose(tc.instance, tc.native)
				checkErr(t, err, tc.wantErr)
				if got != tc.want {
					t.Fatalf("composed %q, want %q", got, tc.want)
				}
				if tc.wantErr != nil {
					return
				}
				back, err := ident.ParseRef(got)
				if err != nil {
					t.Fatalf("ParseRef(%q): %v", got, err)
				}
				if back.Instance != tc.instance || back.Native != tc.native {
					t.Fatalf("round trip parsed %+v, want instance %q native %q", back, tc.instance, tc.native)
				}
			})
		}
	}
}

// TestCompare covers SR-1.2's bytewise comparison: no case folding, no
// Unicode normalization, no numeric ordering.
func TestCompare(t *testing.T) {
	precomposed := testkit.ContractInstance + sep + "\u00e9"
	decomposed := testkit.ContractInstance + sep + "e\u0301"
	cases := []struct {
		name string
		a, b string
		want int
	}{
		{"identical", testkit.ContractPosterID, testkit.ContractPosterID, 0},
		{"case differs: uppercase sorts first", testkit.ContractPosterID, strings.ToLower(testkit.ContractPosterID), -1},
		{"case differs: reversed", strings.ToLower(testkit.ContractPosterID), testkit.ContractPosterID, 1},
		{"NFC and NFD forms are distinct", decomposed, precomposed, -1},
		{"digits compare as bytes, not numbers",
			testkit.ContractInstance + sep + "U10", testkit.ContractInstance + sep + "U9", -1},
		{"whole string compares, including the instance",
			testkit.ContractInstance + "-2" + sep + "x", testkit.ContractInstance + sep + "x", -1},
		{"two posters", testkit.ContractPosterID, testkit.ContractPosterIDOther, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ident.Compare(tc.a, tc.b); got != tc.want {
				t.Fatalf("Compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

// TestNativePredicates covers the native-part rule (SR-1.2: colon
// allowed) against the composable rule (SR-1.3: no colon).
func TestNativePredicates(t *testing.T) {
	cases := []struct {
		name           string
		input          string
		wantNative     error
		wantComposable error
	}{
		{"conversation ID", testkit.ContractConversationNative, nil, nil},
		{"message ID", testkit.ContractMessageNative, nil, nil},
		{"dotted timestamp-shaped ID", "1700000000.000100", nil, nil},
		{"contains a colon", testkit.ContractConversationNative + sep + testkit.ContractMessageNative, nil, ident.ErrNativeColon},
		{"only a colon", sep, nil, ident.ErrNativeColon},
		{"empty", "", ident.ErrNativeEmpty, ident.ErrNativeEmpty},
		{"whitespace", testkit.ContractMessageNative + " ", ident.ErrNativeChar, ident.ErrNativeChar},
		{"control character", testkit.ContractMessageNative + "\r", ident.ErrNativeChar, ident.ErrNativeChar},
		{"zero-width space U+200B", testkit.ContractMessageNative + "\u200B", ident.ErrNativeChar, ident.ErrNativeChar},
		{"byte order mark U+FEFF", "\uFEFF" + testkit.ContractMessageNative, ident.ErrNativeChar, ident.ErrNativeChar},
		{"word joiner U+2060", testkit.ContractMessageNative + "\u2060", ident.ErrNativeChar, ident.ErrNativeChar},
		{"invalid UTF-8 byte", testkit.ContractMessageNative + "\xff", ident.ErrNativeChar, ident.ErrNativeChar},
		{"truncated multibyte sequence", testkit.ContractMessageNative + "\xe2\x82", ident.ErrNativeChar, ident.ErrNativeChar},
		{"literal replacement character U+FFFD is valid UTF-8", testkit.ContractMessageNative + "\uFFFD", nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("ValidateNative", func(t *testing.T) {
				checkErr(t, ident.ValidateNative(tc.input), tc.wantNative)
			})
			t.Run("ValidateComposableNative", func(t *testing.T) {
				checkErr(t, ident.ValidateComposableNative(tc.input), tc.wantComposable)
			})
		})
	}
}

// TestExternalID covers JSONL external ID composition (SR-1.3).
func TestExternalID(t *testing.T) {
	conv, msg := testkit.ContractConversationNative, testkit.ContractMessageNative
	cases := []struct {
		name    string
		conv    string
		msg     string
		want    string
		wantErr error
	}{
		{"composes conversation then message", conv, msg, conv + sep + msg, nil},
		{"conversation ID with a colon", conv + sep, msg, "", ident.ErrNativeColon},
		{"message ID with a colon", conv, sep + msg, "", ident.ErrNativeColon},
		{"empty conversation ID", "", msg, "", ident.ErrNativeEmpty},
		{"empty message ID", conv, "", "", ident.ErrNativeEmpty},
		{"whitespace in the message ID", conv, msg + "\n", "", ident.ErrNativeChar},
		{"format character U+FEFF in the conversation ID", "\uFEFF" + conv, msg, "", ident.ErrNativeChar},
		{"zero-width space U+200B in the message ID", conv, msg + "\u200B", "", ident.ErrNativeChar},
		{"invalid UTF-8 byte in the conversation ID", conv + "\xff", msg, "", ident.ErrNativeChar},
		{"truncated multibyte sequence in the message ID", conv, msg + "\xe2\x82", "", ident.ErrNativeChar},
		{"literal replacement character U+FFFD is accepted", conv, msg + "\uFFFD", conv + sep + msg + "\uFFFD", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ident.ExternalID(tc.conv, tc.msg)
			checkErr(t, err, tc.wantErr)
			if got != tc.want {
				t.Fatalf("ExternalID = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestMapItem covers the connector item mapping: source is the
// instance, scope the conversation's native ID, author the poster ID.
func TestMapItem(t *testing.T) {
	inst := testkit.ContractInstance
	cases := []struct {
		name    string
		inst    string
		conv    string
		author  string
		want    ident.ItemFields
		wantErr error
	}{
		{"maps instance, conversation and author", inst, testkit.ContractConversationNative, testkit.ContractPosterNative,
			ident.ItemFields{Source: inst, Scope: testkit.ContractConversationNative, Author: testkit.ContractPosterID}, nil},
		{"bot author", inst, testkit.ContractConversationNativeOther, testkit.ContractBotNative,
			ident.ItemFields{Source: inst, Scope: testkit.ContractConversationNativeOther, Author: testkit.ContractBotPosterID}, nil},
		{"author native containing a colon", inst, testkit.ContractConversationNative, testkit.ContractPosterNative + sep + testkit.ContractBotNative,
			ident.ItemFields{Source: inst, Scope: testkit.ContractConversationNative,
				Author: testkit.ContractPosterID + sep + testkit.ContractBotNative}, nil},

		{"reserved instance", ident.ReservedInstanceName, testkit.ContractConversationNative, testkit.ContractPosterNative,
			ident.ItemFields{}, ident.ErrInstanceReserved},
		{"empty conversation", inst, "", testkit.ContractPosterNative, ident.ItemFields{}, ident.ErrNativeEmpty},
		{"whitespace in the conversation", inst, testkit.ContractConversationNative + " ", testkit.ContractPosterNative,
			ident.ItemFields{}, ident.ErrNativeChar},
		{"empty author", inst, testkit.ContractConversationNative, "", ident.ItemFields{}, ident.ErrNativeEmpty},
		{"control character in the author", inst, testkit.ContractConversationNative, testkit.ContractPosterNative + "\x00",
			ident.ItemFields{}, ident.ErrNativeChar},
		{"zero-width space U+200B in the conversation", inst, testkit.ContractConversationNative + "\u200B", testkit.ContractPosterNative,
			ident.ItemFields{}, ident.ErrNativeChar},
		{"word joiner U+2060 in the author", inst, testkit.ContractConversationNative, testkit.ContractPosterNative + "\u2060",
			ident.ItemFields{}, ident.ErrNativeChar},
		{"byte order mark U+FEFF in the author", inst, testkit.ContractConversationNative, "\uFEFF" + testkit.ContractPosterNative,
			ident.ItemFields{}, ident.ErrNativeChar},
		{"invalid UTF-8 byte in the conversation", inst, testkit.ContractConversationNative + "\xff", testkit.ContractPosterNative,
			ident.ItemFields{}, ident.ErrNativeChar},
		{"truncated multibyte sequence in the author", inst, testkit.ContractConversationNative, testkit.ContractPosterNative + "\xc3",
			ident.ItemFields{}, ident.ErrNativeChar},
		{"literal replacement character U+FFFD in the author is accepted", inst, testkit.ContractConversationNative, testkit.ContractPosterNative + "\uFFFD",
			ident.ItemFields{Source: inst, Scope: testkit.ContractConversationNative, Author: testkit.ContractPosterID + "\uFFFD"}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ident.MapItem(tc.inst, tc.conv, tc.author)
			checkErr(t, err, tc.wantErr)
			if got != tc.want {
				t.Fatalf("MapItem = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestErrorsDoNotEchoInput pins the package contract that a validation
// error never contains the rejected value (config loading relies on it,
// SR-3.4).
func TestErrorsDoNotEchoInput(t *testing.T) {
	bad := "Bad" + testkit.ContractPosterNative
	reserved := ident.ReservedInstanceName
	parsePoster := func(s string) error { _, err := ident.ParsePosterID(s); return err }
	checks := []struct {
		name     string
		rejected string
		err      error
	}{
		{"instance name", bad, ident.ValidateInstanceName(bad)},
		{"reserved instance name", reserved, ident.ValidateInstanceName(reserved)},
		{"reserved poster ID instance part", reserved, parsePoster(reserved + sep + testkit.ContractPosterNative)},
		{"poster ID instance part", bad, parsePoster(bad + sep + testkit.ContractBotNative)},
		{"poster ID native part", bad, parsePoster(testkit.ContractInstance + sep + bad + " ")},
		{"poster ID native part with a format character", bad, parsePoster(testkit.ContractInstance + sep + bad + "\u200B")},
		{"poster ID native part with invalid UTF-8", bad, parsePoster(testkit.ContractInstance + sep + bad + "\xff")},
		{"external ID", bad, func() error { _, err := ident.ExternalID(bad+sep, testkit.ContractMessageNative); return err }()},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			if c.err == nil {
				t.Fatal("expected a validation error")
			}
			if strings.Contains(c.err.Error(), c.rejected) {
				t.Fatalf("error %q echoes the rejected value", c.err)
			}
		})
	}
}

// TestStdlibOnly pins the leaf property: the production package imports
// only the standard library, so every layer may import it.
func TestStdlibOnly(t *testing.T) {
	pkg, err := build.Default.ImportDir(".", 0)
	if err != nil {
		t.Fatalf("ImportDir: %v", err)
	}
	if len(pkg.GoFiles) == 0 {
		t.Fatal("no production Go files found; the check would pass vacuously")
	}
	for _, imp := range pkg.Imports {
		first, _, _ := strings.Cut(imp, "/")
		if strings.Contains(first, ".") {
			t.Errorf("internal/ident imports non-stdlib package %q", imp)
		}
	}
}
