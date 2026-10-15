package topickey

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// UnicodeVersion is the Unicode version every data source the pipeline
// uses is pinned to. Folded keys are stored once and never recomputed,
// so data from any other version could split or join stored Topics.
const UnicodeVersion = "15.0.0"

// Rule texts, in the order the checks run. A refusal's text is
// "<param>: <rule text>". The core error catalogue references these
// constants and never holds a copy of them.
const (
	// RuleTextEmpty is the rule text of a key that is empty after
	// trimming White_Space.
	RuleTextEmpty = "empty after trimming whitespace"
	// RuleTextInvalidUTF8 is the rule text of a key that is not valid
	// UTF-8.
	RuleTextInvalidUTF8 = "not valid UTF-8"
	// RuleTextControlOrFormat is the rule text of a key holding a
	// character of general category Cc or Cf.
	RuleTextControlOrFormat = "contains a control or format character"
)

// Parameter labels callers pass to Parse. An alias is labelled by its
// position with AliasParam.
const (
	// ParamKey labels the key argument.
	ParamKey = "key"
	// ParamIntoKey labels the into_key argument.
	ParamIntoKey = "into_key"
	// ParamFromKey labels the from_key argument.
	ParamFromKey = "from_key"
)

// AliasParam returns the label of the alias at index i: "aliases[<i>]".
func AliasParam(i int) string {
	return "aliases[" + strconv.Itoa(i) + "]"
}

// Rule identifies which key rule a refused key broke.
type Rule int

// RuleNone is the verdict of a valid key: no rule broken.
const RuleNone Rule = 0

// The key rules, in the order the checks run.
const (
	// RuleEmpty: the key is empty after trimming White_Space.
	RuleEmpty Rule = iota + 1
	// RuleInvalidUTF8: the trimmed key is not valid UTF-8.
	RuleInvalidUTF8
	// RuleControlOrFormat: the trimmed key holds a Cc or Cf character.
	RuleControlOrFormat
)

// Text returns the rule's text: RuleTextEmpty, RuleTextInvalidUTF8 or
// RuleTextControlOrFormat. An unknown rule returns "".
func (r Rule) Text() string {
	switch r {
	case RuleEmpty:
		return RuleTextEmpty
	case RuleInvalidUTF8:
		return RuleTextInvalidUTF8
	case RuleControlOrFormat:
		return RuleTextControlOrFormat
	}
	return ""
}

// Error is the refusal of one key or alias. Callers tell the broken
// rule apart with errors.As and the Rule field, never by parsing the
// text. The text holds the caller's label and the rule text only,
// never any byte of the submitted key.
type Error struct {
	// Param is the label the caller passed to Parse.
	Param string
	// Rule is the first rule the key broke.
	Rule Rule
}

// Error returns "<param>: <rule text>".
func (e *Error) Error() string {
	return e.Param + ": " + e.Rule.Text()
}

// Key is an accepted key or alias.
type Key struct {
	// Written is the input with leading and trailing White_Space
	// trimmed, byte for byte, and nothing else changed.
	Written string
	// Folded is NFC of Written followed by full case folding. Two keys
	// are the same key exactly when their Folded forms are
	// byte-identical.
	Folded string
}

// Parse runs the key pipeline on one raw key or alias. param is the
// caller's label for it (ParamKey, ParamIntoKey, ParamFromKey or
// AliasParam(i)) and only appears in a refusal's text.
//
// Leading and trailing characters with the White_Space property are
// trimmed. The trimmed form is then checked, stopping at the first
// failure: empty, then not valid UTF-8, then holding a character of
// general category Cc or Cf. A refusal is an *Error. An accepted key's
// written form is the trimmed form and its folded form is NFC followed
// by full case folding (default, non-Turkic mappings).
//
// Parse is safe for concurrent use.
func Parse(param, raw string) (Key, error) {
	written := strings.TrimFunc(raw, isWhiteSpace)
	if rule := check(written); rule != 0 {
		return Key{}, &Error{Param: param, Rule: rule}
	}
	// A new Caser per call: a Caser is a stateful transformer and must
	// not be shared between goroutines.
	folded := cases.Fold().String(norm.NFC.String(written))
	return Key{Written: written, Folded: folded}, nil
}

// check returns the first rule the trimmed form s breaks, or 0.
func check(s string) Rule {
	if s == "" {
		return RuleEmpty
	}
	if !utf8.ValidString(s) {
		return RuleInvalidUTF8
	}
	for _, r := range s {
		if classify(r)&classControlOrFormat != 0 {
			return RuleControlOrFormat
		}
	}
	return 0
}

// isWhiteSpace reports whether r has the Unicode White_Space property.
// Invalid UTF-8 decodes to utf8.RuneError, which does not, so trimming
// stops at an invalid byte and never repairs it.
func isWhiteSpace(r rune) bool {
	return classify(r)&classWhiteSpace != 0
}

// Names of the Unicode data the pipeline uses, as reported in
// DataSource.Table.
const (
	// TableWhiteSpace is the White_Space property used by the trim.
	TableWhiteSpace = "White_Space"
	// TableCc is general category Cc used by the validity check.
	TableCc = "Cc"
	// TableCf is general category Cf used by the validity check.
	TableCf = "Cf"
	// TableNFC is the NFC normalization data used by folding.
	TableNFC = "NFC"
	// TableCaseFolding is the full case folding data used by folding.
	TableCaseFolding = "full case folding"
)

// DataSource is one piece of Unicode data the pipeline uses and the
// Unicode version its provider reports.
type DataSource struct {
	// Table names the data (one of the Table constants).
	Table string
	// Package is the import path of the Go package providing it.
	Package string
	// Version is the Unicode version that package reports for it.
	Version string
}

// DataSources returns every Unicode data source the pipeline uses,
// with the version each provider reports, so a guard can check each
// against UnicodeVersion. Any data source the pipeline adds joins this
// list. Each call returns a new slice.
func DataSources() []DataSource {
	return []DataSource{
		{Table: TableWhiteSpace, Package: "unicode", Version: unicode.Version},
		{Table: TableCc, Package: "unicode", Version: unicode.Version},
		{Table: TableCf, Package: "unicode", Version: unicode.Version},
		{Table: TableNFC, Package: "golang.org/x/text/unicode/norm", Version: norm.Version},
		{Table: TableCaseFolding, Package: "golang.org/x/text/cases", Version: cases.UnicodeVersion},
	}
}
