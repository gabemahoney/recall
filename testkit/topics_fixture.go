package testkit

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// The Topic key fixture (SR-17.4, part; SR-17.6): the one source of
// Topic key test literals. Every key input the key-pipeline test
// (internal/topickey) feeds in, and every outcome it expects, lives
// here, so no test file outside testkit holds a key literal.
//
// This file holds the key-pipeline part only:
//
//   - The SR-3.1 rule texts and the parameter labels callers pass.
//   - Placeholder keys built from the placeholder "Example Person"
//     (REQ-0, SR-0.1). No real person's name appears; non-name Unicode
//     examples such as the sharp-s street word are allowed.
//   - Fold-equal sets (TopicKeyFoldSets): members with one folded form.
//   - The accent pair, which stays two keys.
//   - Keys the pipeline keeps intact (TopicKeyKeptIntact).
//   - Refused keys with their expected rule (TopicKeyRefusedEmpty,
//     TopicKeyRefusedInvalidUTF8, TopicKeyRefusedControlOrFormat).
//   - The SR-3.2 golden table (TopicKeyGoldenTable).
//
// Later Epics add the rest of SR-17.4 to this file: aliases, values,
// query words, input-file contents, size builders, seeds and bulk
// builders. The raw MCP argument builders live in topic_raw_args.go. topics.yaml states live in
// topics_config_fixture.go and message results' topic_summary in
// topic_summary_fixture.go.
//
// Every expected written form, folded form and rule is worked out by
// hand from the Unicode 15.0.0 data (PropList.txt for White_Space,
// UnicodeData.txt for general categories Cc and Cf and the canonical
// decompositions, CaseFolding.txt status C and F for full case
// folding), never by calling internal/topickey. Every invisible,
// control, format or non-ASCII character, and every invalid byte, is
// written as an escape.
//
// The distinctive key spellings are registered in the SR-10.1 deny-set
// (AllTopicFixtureLiterals, see lint_test.go). Identifiers name roles,
// never a person or a fixture word, because the deny-set matches
// identifiers in test files too.

// ---------------------------------------------------------------------
// Rule texts and parameter labels (SR-3.1)
// ---------------------------------------------------------------------

// The SR-3.1 rule texts, in check order, as the SRD spells them. A
// refusal's text is "<label>: <rule text>".
const (
	TopicKeyRuleEmpty           = "empty after trimming whitespace"
	TopicKeyRuleInvalidUTF8     = "not valid UTF-8"
	TopicKeyRuleControlOrFormat = "contains a control or format character"
)

// The SR-3.1 parameter labels: the caller's key, into_key and from_key,
// and a sample alias label at index TopicKeyLabelAliasIndex.
const (
	TopicKeyLabelKey        = "key"
	TopicKeyLabelIntoKey    = "into_key"
	TopicKeyLabelFromKey    = "from_key"
	TopicKeyLabelAliasIndex = 3
	TopicKeyLabelAlias      = "aliases[3]"
)

// TopicKeyLabels lists every label the check-order test passes.
var TopicKeyLabels = []string{
	TopicKeyLabelKey,
	TopicKeyLabelIntoKey,
	TopicKeyLabelFromKey,
	TopicKeyLabelAlias,
}

// ---------------------------------------------------------------------
// Placeholder keys
// ---------------------------------------------------------------------

const (
	// TopicKeyPlaceholder is the placeholder key as typed.
	TopicKeyPlaceholder = "Example Person"
	// TopicKeyPlaceholderUpper is TopicKeyPlaceholder in upper case.
	TopicKeyPlaceholderUpper = "EXAMPLE PERSON"
	// TopicKeyPlaceholderLower is TopicKeyPlaceholder in lower case.
	TopicKeyPlaceholderLower = "example person"
	// TopicKeyPlaceholderFolded is the folded form of every casing
	// variant: ASCII letters fold to lower case.
	TopicKeyPlaceholderFolded = TopicKeyPlaceholderLower

	// TopicKeyAccented is the placeholder with a precomposed U+00F3
	// (small o with acute).
	TopicKeyAccented = "Example Pers\u00f3n"
	// TopicKeyAccentedDecomposed is TopicKeyAccented with o followed by
	// U+0301 (combining acute). NFC composes the pair to U+00F3.
	TopicKeyAccentedDecomposed = "Example Perso\u0301n"
	// TopicKeyAccentedUpper is TopicKeyAccented in upper case, with a
	// precomposed U+00D3, which folds to U+00F3.
	TopicKeyAccentedUpper = "EXAMPLE PERS\u00d3N"
	// TopicKeyAccentedUpperDecomposed is TopicKeyAccentedUpper with O
	// followed by U+0301. NFC composes it to U+00D3, which then folds to
	// U+00F3.
	TopicKeyAccentedUpperDecomposed = "EXAMPLE PERSO\u0301N"
	// TopicKeyAccentedFolded is the folded form of every accented
	// spelling: the accent stays.
	TopicKeyAccentedFolded = "example pers\u00f3n"

	// TopicKeySharpS is a street word with U+00DF (sharp s).
	TopicKeySharpS = "Stra\u00dfe"
	// TopicKeySharpSUpper is its conventional upper-case spelling.
	TopicKeySharpSUpper = "STRASSE"
	// TopicKeySharpSCapital uses U+1E9E (capital sharp s).
	TopicKeySharpSCapital = "STRA\u1e9eE"
	// TopicKeySharpSFolded is the folded form of all three: full case
	// folding maps U+00DF and U+1E9E to "ss" (CaseFolding.txt status F).
	TopicKeySharpSFolded = "strasse"
)

// The accent pair: an accented and an unaccented spelling of the
// placeholder. Accents are never stripped, so they fold to two keys.
const (
	TopicKeyAccentPairAccented   = TopicKeyAccented
	TopicKeyAccentPairUnaccented = TopicKeyPlaceholder
)

// ---------------------------------------------------------------------
// Fold-equal sets
// ---------------------------------------------------------------------

// TopicKeyMember is one input of a fold-equal set and its expected
// written form (the input with leading and trailing White_Space
// trimmed, nothing else changed).
type TopicKeyMember struct {
	Name    string
	Input   string
	Written string
}

// TopicKeyFoldSet is a named group of inputs that all fold to Folded.
// Members of different sets fold to different forms.
type TopicKeyFoldSet struct {
	Name    string
	Folded  string
	Members []TopicKeyMember
}

// TopicKeyFoldSets lists the fold-equal sets. The surrounding
// White_Space variants sit in the casing set because they fold to the
// same key; they differ in input and, for the casing ones, in written
// form.
var TopicKeyFoldSets = []TopicKeyFoldSet{
	{
		Name:   "casing and surrounding White_Space variants of the placeholder key share one folded form",
		Folded: TopicKeyPlaceholderFolded,
		Members: []TopicKeyMember{
			{"as typed", TopicKeyPlaceholder, TopicKeyPlaceholder},
			{"upper case", TopicKeyPlaceholderUpper, TopicKeyPlaceholderUpper},
			{"lower case", TopicKeyPlaceholderLower, TopicKeyPlaceholderLower},
			{"surrounding ASCII spaces are trimmed", " " + TopicKeyPlaceholderLower + " ", TopicKeyPlaceholderLower},
			{"a leading U+00A0 no-break space is trimmed", "\u00a0" + TopicKeyPlaceholder, TopicKeyPlaceholder},
			{"surrounding U+2003 em space and U+3000 ideographic space are trimmed", "\u2003" + TopicKeyPlaceholderUpper + "\u3000", TopicKeyPlaceholderUpper},
			{"surrounding U+1680, U+2028, U+205F and U+2029 are trimmed", "\u1680\u2028" + TopicKeyPlaceholder + "\u205f\u2029", TopicKeyPlaceholder},
			// Tab, line feed, carriage return, vertical tab and form feed
			// are both White_Space and Cc: trimmed at the ends.
			{"surrounding tab, newline and other White_Space controls are trimmed", "\t\n\v" + TopicKeyPlaceholder + "\f\r\n", TopicKeyPlaceholder},
			// U+0085 (next line) is both White_Space and Cc.
			{"surrounding U+0085 next line is trimmed", "\u0085" + TopicKeyPlaceholder + "\u0085", TopicKeyPlaceholder},
		},
	},
	{
		Name:   "sharp s and its double-s spellings share one folded form",
		Folded: TopicKeySharpSFolded,
		Members: []TopicKeyMember{
			{"with U+00DF sharp s", TopicKeySharpS, TopicKeySharpS},
			{"upper case with SS", TopicKeySharpSUpper, TopicKeySharpSUpper},
			{"with U+1E9E capital sharp s", TopicKeySharpSCapital, TopicKeySharpSCapital},
		},
	},
	{
		Name:   "precomposed and decomposed spellings of the accented placeholder share one folded form",
		Folded: TopicKeyAccentedFolded,
		Members: []TopicKeyMember{
			{"precomposed", TopicKeyAccented, TopicKeyAccented},
			// The written form keeps the decomposed spelling: NFC is
			// applied to the folded form only.
			{"decomposed, kept decomposed in the written form", TopicKeyAccentedDecomposed, TopicKeyAccentedDecomposed},
			{"upper case precomposed", TopicKeyAccentedUpper, TopicKeyAccentedUpper},
			{"upper case decomposed", TopicKeyAccentedUpperDecomposed, TopicKeyAccentedUpperDecomposed},
		},
	},
}

// ---------------------------------------------------------------------
// Accepted keys: kept intact, and the golden table (SR-3.2)
// ---------------------------------------------------------------------

// TopicKeyRow is one pipeline input and its expected outcome. An empty
// Rule means the key is accepted with Written and Folded; otherwise Rule
// is the rule text it is refused with and Written and Folded are empty.
type TopicKeyRow struct {
	Name    string
	Input   string
	Rule    string
	Written string
	Folded  string
}

// TopicKeyKeptIntact lists accepted keys whose written form is the
// input unchanged: internal space characters that are not Cc,
// punctuation and accents are never normalized away.
var TopicKeyKeptIntact = []TopicKeyRow{
	{Name: "two internal ASCII spaces are kept", Input: "Example  Person", Written: "Example  Person", Folded: "example  person"},
	// U+00A0 is White_Space but not Cc, so inside a key it stays.
	{Name: "an internal U+00A0 no-break space is kept", Input: "Example\u00a0Person", Written: "Example\u00a0Person", Folded: "example\u00a0person"},
	{Name: "an internal U+3000 ideographic space is kept", Input: "Example\u3000Person", Written: "Example\u3000Person", Folded: "example\u3000person"},
	{Name: "punctuation is kept", Input: "Example-Person, Ph.D. (#1)", Written: "Example-Person, Ph.D. (#1)", Folded: "example-person, ph.d. (#1)"},
	{Name: "a precomposed accent is kept", Input: TopicKeyAccented, Written: TopicKeyAccented, Folded: TopicKeyAccentedFolded},
	// NFC composes o + U+0301 to U+00F3 in the folded form only.
	{Name: "a decomposed accent is kept in the written form and composed in the folded form", Input: TopicKeyAccentedDecomposed, Written: TopicKeyAccentedDecomposed, Folded: TopicKeyAccentedFolded},
}

// TopicKeyGoldenTable is the SR-3.2 golden table: rows whose outcome
// depends on the Unicode 15.0.0 data and on folding being full,
// non-Turkic and applied after NFC.
var TopicKeyGoldenTable = []TopicKeyRow{
	// CaseFolding.txt: 00DF; F; 0073 0073. Simple folding has no entry
	// and would keep it.
	{Name: "U+00DF sharp s folds to ss under full folding", Input: "\u00df", Written: "\u00df", Folded: "ss"},
	// 1E9E; F; 0073 0073 (its simple mapping, status S, is U+00DF).
	{Name: "U+1E9E capital sharp s folds to ss under full folding", Input: "\u1e9e", Written: "\u1e9e", Folded: "ss"},
	// FB01; F; 0066 0069. The ligature has no simple folding.
	{Name: "U+FB01 fi ligature folds to fi under full folding", Input: "\ufb01", Written: "\ufb01", Folded: "fi"},
	// 0130; F; 0069 0307. The plain i mapping is status T (Turkic),
	// which is not used.
	{Name: "U+0130 capital I with dot above folds to i and U+0307 under non-Turkic folding", Input: "\u0130", Written: "\u0130", Folded: "i\u0307"},
	// 0049; C; 0069: non-Turkic folding maps I to i, never to U+0131.
	{Name: "capital I folds to i, not dotless i", Input: "I", Written: "I", Folded: "i"},
	// U+0131 has no CaseFolding.txt entry.
	{Name: "U+0131 dotless i folds to itself", Input: "\u0131", Written: "\u0131", Folded: "\u0131"},
	// 03A3; C; 03C3.
	{Name: "U+03A3 capital sigma folds to small sigma", Input: "\u03a3", Written: "\u03a3", Folded: "\u03c3"},
	// 03C2; C; 03C3.
	{Name: "U+03C2 final sigma folds to small sigma", Input: "\u03c2", Written: "\u03c2", Folded: "\u03c3"},
	{Name: "U+03C3 small sigma folds to itself", Input: "\u03c3", Written: "\u03c3", Folded: "\u03c3"},
	// Folding has no word-final context: a word-final capital sigma
	// folds to small sigma, never to final sigma.
	{Name: "a word ending in capital sigma folds its last letter to small sigma", Input: "\u039f\u0394\u039f\u03a3", Written: "\u039f\u0394\u039f\u03a3", Folded: "\u03bf\u03b4\u03bf\u03c3"},
	{Name: "a word ending in final sigma folds to the same key", Input: "\u03bf\u03b4\u03bf\u03c2", Written: "\u03bf\u03b4\u03bf\u03c2", Folded: "\u03bf\u03b4\u03bf\u03c3"},
	// 01F0; F; 006A 030C. Folding runs after NFC, so the result is
	// not recomposed to U+01F0.
	{Name: "U+01F0 j with caron folds to j and U+030C, not recomposed", Input: "\u01f0", Written: "\u01f0", Folded: "j\u030c"},
	// UnicodeData.txt: U+212B decomposes canonically to U+00C5, which
	// folds (00C5; C; 00E5) to U+00E5.
	{Name: "U+212B angstrom sign folds through NFC to U+00E5", Input: "\u212b", Written: "\u212b", Folded: "\u00e5"},
	// U+212A decomposes canonically to K, which folds to k.
	{Name: "U+212A kelvin sign folds through NFC to k", Input: "\u212a", Written: "\u212a", Folded: "k"},
	// U+180E was White_Space before Unicode 6.3; at 15.0.0 it is Cf
	// and not White_Space, so it is refused, not trimmed.
	{Name: "a leading U+180E mongolian vowel separator is refused, not trimmed", Input: "\u180e" + TopicKeyPlaceholder, Rule: TopicKeyRuleControlOrFormat},
	// Characters first assigned after Unicode 15.0.0 are unassigned
	// (Cn) in the 15.0.0 data: accepted and folded to themselves.
	// U+A7CB (capital rams horn, Unicode 16.0) is cased there and folds
	// to U+0264; at 15.0.0 it has no folding.
	{Name: "U+A7CB, assigned and cased after 15.0.0, folds to itself", Input: "\ua7cb", Written: "\ua7cb", Folded: "\ua7cb"},
	// U+10D50 (Garay capital letter, Unicode 16.0) folds to U+10D70
	// there; at 15.0.0 it has no folding.
	{Name: "U+10D50, assigned and cased after 15.0.0, folds to itself", Input: "\U00010d50", Written: "\U00010d50", Folded: "\U00010d50"},
	// U+2EBF0 is the first CJK Extension I ideograph (Unicode 15.1).
	{Name: "U+2EBF0, assigned in 15.1, folds to itself", Input: "\U0002ebf0", Written: "\U0002ebf0", Folded: "\U0002ebf0"},
}

// ---------------------------------------------------------------------
// Refused keys (SR-3.1 check order)
// ---------------------------------------------------------------------

// TopicKeyRefusal is a key the pipeline refuses and the rule text of
// the first rule it breaks.
type TopicKeyRefusal struct {
	Name  string
	Input string
	Rule  string
}

// TopicKeyRefusedEmpty lists keys that are empty after trimming. Those
// whose characters are also Cc report the empty text: trimming runs
// first, then the empty check.
var TopicKeyRefusedEmpty = []TopicKeyRefusal{
	{"the empty string", "", TopicKeyRuleEmpty},
	{"ASCII spaces only", "   ", TopicKeyRuleEmpty},
	{"non-ASCII White_Space only", "\u00a0\u3000\u2003\u1680", TopicKeyRuleEmpty},
	{"White_Space characters that are also Cc only, before the control check", "\t\n\v\f\r", TopicKeyRuleEmpty},
	{"U+0085 next line only, before the control check", "\u0085", TopicKeyRuleEmpty},
	{"mixed ASCII, non-ASCII and Cc White_Space only", " \u0085\t\u00a0\u2028 ", TopicKeyRuleEmpty},
}

// TopicKeyRefusedInvalidUTF8 lists keys whose trimmed form is not
// valid UTF-8. The UTF-8 check runs before the control check.
var TopicKeyRefusedInvalidUTF8 = []TopicKeyRefusal{
	{"a lone invalid byte", "\xff", TopicKeyRuleInvalidUTF8},
	{"a lead byte with a bad continuation byte", "\xc3\x28", TopicKeyRuleInvalidUTF8},
	{"an encoded surrogate", "\xed\xa0\x80", TopicKeyRuleInvalidUTF8},
	{"a truncated sequence after valid text", TopicKeyPlaceholder + "\xe2\x82", TopicKeyRuleInvalidUTF8},
	{"an invalid byte with U+0000, before the control check", "\x00\xff", TopicKeyRuleInvalidUTF8},
	{"an invalid byte with U+200B, before the format check", "\xff\u200b", TopicKeyRuleInvalidUTF8},
	{"an invalid byte with surrounding White_Space", " \u00a0\xff\u3000 ", TopicKeyRuleInvalidUTF8},
}

// TopicKeyRefusedControlOrFormat lists keys holding a character of
// general category Cc or Cf: U+0000 (Cc), U+200B zero width space,
// U+202E right-to-left override and U+FEFF byte order mark (all Cf) at
// the start, middle and end; the emoji zero-width-joiner sequence;
// White_Space controls inside a key; and leading Cf characters, which
// are not White_Space and so are not trimmed.
var TopicKeyRefusedControlOrFormat = topicKeyControlOrFormatRefusals()

func topicKeyControlOrFormatRefusals() []TopicKeyRefusal {
	var out []TopicKeyRefusal
	for _, c := range []struct{ name, char string }{
		{"U+0000", "\u0000"},
		{"U+200B zero width space", "\u200b"},
		{"U+202E right-to-left override", "\u202e"},
		{"U+FEFF byte order mark", "\ufeff"},
	} {
		out = append(out,
			TopicKeyRefusal{c.name + " at the start", c.char + TopicKeyPlaceholder, TopicKeyRuleControlOrFormat},
			TopicKeyRefusal{c.name + " in the middle", "Example" + c.char + " Person", TopicKeyRuleControlOrFormat},
			TopicKeyRefusal{c.name + " at the end", TopicKeyPlaceholder + c.char, TopicKeyRuleControlOrFormat},
		)
	}
	return append(out,
		// U+1F469 woman, U+200D zero width joiner (Cf), U+1F4BB laptop.
		TopicKeyRefusal{"an emoji zero-width-joiner sequence", "\U0001f469\u200d\U0001f4bb", TopicKeyRuleControlOrFormat},
		TopicKeyRefusal{"a tab inside the key", "Example\tPerson", TopicKeyRuleControlOrFormat},
		TopicKeyRefusal{"a newline inside the key", "Example\nPerson", TopicKeyRuleControlOrFormat},
		// U+0085 is White_Space and Cc: trimmed at the ends, refused
		// inside.
		TopicKeyRefusal{"U+0085 next line inside the key", "Example\u0085Person", TopicKeyRuleControlOrFormat},
		// U+200B is not White_Space, so a key of only U+200B is not
		// empty after trimming.
		TopicKeyRefusal{"U+200B alone is not trimmed to empty", "\u200b", TopicKeyRuleControlOrFormat},
		// U+00AD soft hyphen is Cf, not White_Space.
		TopicKeyRefusal{"a leading U+00AD soft hyphen is not trimmed", "\u00ad" + TopicKeyPlaceholder, TopicKeyRuleControlOrFormat},
		TopicKeyRefusal{"U+0000 with surrounding White_Space", " " + TopicKeyPlaceholder + "\u0000\u00a0", TopicKeyRuleControlOrFormat},
	)
}

// ---------------------------------------------------------------------
// Store-test placeholders (Epic 6a: internal/store topics_test.go)
// ---------------------------------------------------------------------
//
// The placeholders the Topic store's tests use for keys, values, hashes,
// derived vector keys, vectors and numbers, so no store test holds a
// key, value, owner, size or limit literal (SR-17.6). Owners are
// JSONLPosterID(JSONLBotOne) and JSONLBotTwo, models are
// UpgradeFakeModelIDAlpha and UpgradeFakeModelIDBeta, and limits are the
// store's exported constants.

// TopicStoreKeys are store-test keys in written and folded form. The
// folded form of each is its ASCII lower case, so it is known without
// any Unicode folding: the store takes both forms as inputs.
var TopicStoreKeys = [...]store.TopicSeedKey{
	{Written: TopicKeyPlaceholder, Folded: TopicKeyPlaceholderFolded},
	{Written: "Example Companion", Folded: "example companion"},
	{Written: "Example Sidekick", Folded: "example sidekick"},
}

// SR-16.2's full worst-case workloads. Limits are derived from the store/core;
// these named populations are never reduced by the acceptance test.
const (
	TopicLockValues            = int(TopicsConfigDefaultMaxValues)
	TopicLockMergeMany         = TopicLockValues - 1
	TopicLockMergeOne          = 1
	TopicLockSmallValueBytes   = 40
	TopicLockInlineAddValues   = core.TopicPerCallLimit / TopicLockInlineValueBytes
	TopicLockInlineValueBytes  = int(TopicsConfigDefaultMaxValueBytes)
	TopicLockEndValues         = store.TopicInlineVectorLimit
	TopicLockRounds            = TopicVectorSpaceReembedRounds
	TopicLockAliasBytes        = 3
	TopicLockAliasCount        = topicAliasFullOneByte * topicAliasFullOneByte * topicAliasFullOneByte
	TopicLockAliasPayloadBytes = TopicLockAliasCount * TopicLockAliasBytes
)

// TopicLockBulkAliases uses the existing full-key-set alphabet. Its Cartesian
// cube contains every one of the 314,432 folded-distinct three-byte keys.
func TopicLockBulkAliases() []string {
	chars := TopicAliasFullSetOf().Keys[:topicAliasFullOneByte]
	out := make([]string, 0, TopicLockAliasCount)
	for _, a := range chars {
		for _, b := range chars {
			for _, c := range chars {
				out = append(out, a+b+c)
			}
		}
	}
	return out
}

// TopicLockRemoveAliases names exactly the bulk count, including all aliases
// of the maximum-key Topic, but preserving its display key.
func TopicLockRemoveAliases() []string {
	out := slices.Clone(TopicAliasFullSetOf().Aliases)
	return append(out, TopicLockBulkAliases()[:TopicLockAliasCount-len(out)]...)
}

// TopicStoreValueMinSize is the least size TopicStoreValues builds: the
// width of its distinguishing prefix.
const TopicStoreValueMinSize = 12

// TopicStoreValues builds count values of exactly size bytes each,
// pairwise distinct by construction: value i starts with the fixed-width
// decimal i, padded with a filler byte. It holds no zero byte (the value
// table refuses one) and panics for a size below TopicStoreValueMinSize
// or a count above the prefix's range.
func TopicStoreValues(count, size int) [][]byte {
	const prefixDigits = 8
	if size < TopicStoreValueMinSize || count > 100_000_000 {
		panic(fmt.Sprintf("testkit.TopicStoreValues(%d, %d): out of range", count, size))
	}
	out := make([][]byte, count)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("val-%0*d", prefixDigits, i) + strings.Repeat("x", size-TopicStoreValueMinSize))
	}
	return out
}

// The store's single-transaction threshold counts (SR-8.2, SR-17.4).
// TopicStoreAtThreshold fits the store's row budget; TopicStoreOverThreshold
// exceeds it. Public input acceptance is independently bounded before
// deduplication, so oversized public lists are refusal cases. Successful core
// staging uses the read-bound fixture, not an over-threshold public call.
const (
	// TopicStoreBulkValueSize is the size of every bulk value
	// (TopicStoreBulkValues).
	TopicStoreBulkValueSize = 2 * TopicStoreValueMinSize
	// TopicStoreAtThreshold is the most distinct values a visible commit
	// carries.
	TopicStoreAtThreshold = store.TopicInlineAddValues
	// TopicStoreOverThreshold is the least distinct values that run staged.
	TopicStoreOverThreshold = store.TopicInlineAddValues + 1
	// TopicStoreRepeatedTail is how many items TopicStoreRepeatedItems
	// repeats past its distinct values.
	TopicStoreRepeatedTail = 5
)

// TopicStoreBulkValues builds count pairwise distinct values of
// TopicStoreBulkValueSize bytes.
func TopicStoreBulkValues(count int) [][]byte {
	return TopicStoreValues(count, TopicStoreBulkValueSize)
}

// Merge source counts surround the single-transaction live-value threshold.
const (
	// TopicMergeUnderLimit is one under the source live-value limit.
	TopicMergeUnderLimit = store.TopicInlineMergeValues - 1
	// TopicMergeAtLimit is exactly the source live-value limit.
	TopicMergeAtLimit = store.TopicInlineMergeValues
	// TopicMergeOverLimit requires staging by its live count alone.
	TopicMergeOverLimit = store.TopicInlineMergeValues + 1
	// TopicMergeCollapseAtBudget deletes exactly the row budget without models.
	TopicMergeCollapseAtBudget = store.TopicRowBudget / topicStoreRowsPerValue
	// TopicMergeCollapseOverBudget also exceeds the shared source/probe read bound.
	TopicMergeCollapseOverBudget = TopicMergeCollapseAtBudget + 1
	// TopicMergeDeferredCount requires several physical completion batches.
	TopicMergeDeferredCount = store.TopicRowBudget + 1
)

// TopicMergeCollapseSet returns differently ordered inputs sharing collapsed
// byte-identical values, and the expected merged order. Existing placeholders
// supply all bytes; no merge-specific corpus literals are introduced.
func TopicMergeCollapseSet(moved, collapsed int) (into, from, want [][]byte) {
	all := TopicStoreBulkValues(moved + collapsed + 1)
	into = append(into, all[len(all)-1])
	into = append(into, all[:collapsed]...)
	from = append(from, all[collapsed:len(all)-1]...)
	for i := collapsed - 1; i >= 0; i-- {
		from = append(from, all[i])
	}
	want = append(want, into...)
	want = append(want, all[collapsed:len(all)-1]...)
	return
}

// TopicStoreRepeatedItems builds an add's items that number more than the
// threshold and hold exactly TopicStoreAtThreshold distinct values: that
// many distinct values, then the first TopicStoreRepeatedTail of them again.
// This is store-threshold data; the unsplit public call exceeds the item bound.
func TopicStoreRepeatedItems() [][]byte {
	items := TopicStoreBulkValues(TopicStoreAtThreshold)
	return append(items, items[:TopicStoreRepeatedTail]...)
}

// The inline limit's named counts (SR-8.1, SR-17.4): without a current or
// listed model a value costs its value and value-index rows. The vector
// variants also count one possible current-model vector per value. Both
// families derive their thresholds from the store's exported limits.
const (
	// topicStoreRowsPerValue is the rows one value has when no model is
	// listed: its value row and its value-index row.
	topicStoreRowsPerValue = 2

	// TopicStoreRemoveInlineValues is the most values a remove's visible
	// commit deletes inline: their rows land exactly at the row budget.
	TopicStoreRemoveInlineValues = store.TopicRowBudget / topicStoreRowsPerValue
	// TopicStoreRemoveDeferredValues is one value over it: the commit deletes
	// no row and marks the values removed, leaving the rows to clean-up.
	TopicStoreRemoveDeferredValues = TopicStoreRemoveInlineValues + 1

	// TopicStoreDeleteInlineValues is the most stored values (live or removed
	// but not yet purged) a delete's visible commit deletes inline: their rows
	// land exactly at the row budget.
	TopicStoreDeleteInlineValues = store.TopicRowBudget / topicStoreRowsPerValue
	// TopicStoreDeleteDeferredValues is one stored value over it: the commit
	// deletes no value, index or vector row.
	TopicStoreDeleteDeferredValues = TopicStoreDeleteInlineValues + 1

	// TopicStoreRemoveVectorInlineValues is the largest inline remove with
	// one current model and no listed models: one possible vector per value,
	// plus its value and index rows, constrained by both exported limits.
	TopicStoreRemoveVectorInlineValues = min(store.TopicInlineVectorLimit, store.TopicRowBudget/(topicStoreRowsPerValue+1))
	// TopicStoreRemoveVectorDeferredValues is one value beyond that limit.
	TopicStoreRemoveVectorDeferredValues = TopicStoreRemoveVectorInlineValues + 1
	// TopicStoreDeleteVectorInlineValues is the largest inline delete with
	// one current model and no listed models, including every stored value.
	TopicStoreDeleteVectorInlineValues = TopicStoreRemoveVectorInlineValues
	// TopicStoreDeleteVectorDeferredValues is one value beyond that limit.
	TopicStoreDeleteVectorDeferredValues = TopicStoreDeleteVectorInlineValues + 1

	// Listed-model boundaries conservatively charge every possible vector,
	// including absent rows, as well as each value and lexical-index row.
	TopicStoreOneListedInlineValues   = min(store.TopicInlineVectorLimit/2, store.TopicRowBudget/(topicStoreRowsPerValue+2))
	TopicStoreOneListedDeferredValues = TopicStoreOneListedInlineValues + 1
	TopicStoreTwoListedInlineValues   = min(store.TopicInlineVectorLimit/3, store.TopicRowBudget/(topicStoreRowsPerValue+3))
	TopicStoreTwoListedDeferredValues = TopicStoreTwoListedInlineValues + 1
	TopicStoreOneListedPurgeValues    = min(store.TopicVectorCap/2, store.TopicRowBudget/(topicStoreRowsPerValue+2))
	TopicStoreTwoListedPurgeValues    = min(store.TopicVectorCap/3, store.TopicRowBudget/(topicStoreRowsPerValue+3))

	// TopicStoreRemoveUnderLimit is one under the remove staging threshold
	// (store.TopicInlineRemoveValues distinct values): a single-transaction
	// remove.
	TopicStoreRemoveUnderLimit = store.TopicInlineRemoveValues - 1
	// TopicStoreRemoveAtLimit is the most distinct values a single-transaction
	// remove carries: the remove staging threshold itself.
	TopicStoreRemoveAtLimit = store.TopicInlineRemoveValues
	// TopicStoreRemoveOverLimit is one over the remove staging threshold: the
	// remove needs staging.
	TopicStoreRemoveOverLimit = store.TopicInlineRemoveValues + 1
)

// TopicListedModelBoundary supplies the same conservative counts to remove,
// delete, merge-collapse and clean-up tests. Models are switched in this order;
// the last is current and the others are listed through production writes.
type TopicListedModelBoundary struct {
	Name                                      string
	Models                                    []string
	InlineValues, DeferredValues, PurgeValues int
}

func TopicListedModelBoundaries() []TopicListedModelBoundary {
	return []TopicListedModelBoundary{
		{"one listed", []string{UpgradeFakeModelIDAlpha, UpgradeFakeModelIDBeta}, TopicStoreOneListedInlineValues, TopicStoreOneListedDeferredValues, TopicStoreOneListedPurgeValues},
		{"two listed", []string{UpgradeFakeModelIDAlpha, UpgradeFakeModelIDBeta, UpgradeFakeModelIDGamma}, TopicStoreTwoListedInlineValues, TopicStoreTwoListedDeferredValues, TopicStoreTwoListedPurgeValues},
	}
}

// Values builds an inline boundary population or its first deferred neighbor.
func (b TopicListedModelBoundary) Values(deferred bool) [][]byte {
	n := b.InlineValues
	if deferred {
		n = b.DeferredValues
	}
	return TopicStoreBulkValues(n)
}

// TopicStoreCollision is a value set that reaches the read bound through hash
// collisions: Target is looked up by bytes, and Values (Target first, then
// others each seeded under Target's hash) holds one entry more than
// TopicValueReadBound, so a by-bytes lookup of Target reads past the bound.
// Seed it with SeedTopicHashCollisions.
type TopicStoreCollision struct {
	Target []byte
	Hash   int64
	Values [][]byte
}

// TopicStoreHashCollisions builds the collision set: TopicValueReadBound + 1
// pairwise distinct values, each beyond Target being Target's bytes followed
// by a distinct suffix.
func TopicStoreHashCollisions() TopicStoreCollision {
	target := []byte(TopicAddValueFirst)
	vals := [][]byte{target}
	for _, suffix := range TopicStoreValues(store.TopicValueReadBound, TopicStoreValueMinSize) {
		vals = append(vals, append(target[:len(target):len(target)], suffix...))
	}
	return TopicStoreCollision{Target: target, Hash: store.TopicValueHash(target), Values: vals}
}

const (
	// TopicStoreValueDiacritic is a value carrying a diacritic (U+00E7);
	// TopicStoreValueDiacriticQuery is its unaccented spelling, which the
	// value index's remove_diacritics 2 tokenizer matches.
	TopicStoreValueDiacritic      = "Fa\u00e7ade fixture entry"
	TopicStoreValueDiacriticQuery = "facade"

	// Phase numbers: the embedding state's current phase number a test
	// sets, and two first-outcome phase numbers a recorded seed names.
	TopicStoreStatePhase        = 7
	TopicStoreFirstOutcomePhase = 3
	TopicStoreOtherOutcomePhase = 5

	// TopicStoreModelWithColons is a model id holding the derived key
	// format's separator; TopicStoreModelLooksNumeric looks like a value
	// number.
	TopicStoreModelWithColons    = "model:with:colons"
	TopicStoreModelLooksNumeric  = "8:alpha"
	topicStoreGoldenValueAlpha   = "Example value alpha"
	topicStoreGoldenValueBeta    = "Example value beta"
	topicStoreGoldenValueFoobar  = "foobar"
	topicStoreGoldenValueOneByte = "a"
)

// TopicStoreHashGolden pins one value's bytes to its hash under the
// store's fixed 64-bit function (FNV-1a over the bytes, read as signed).
// The one-byte and "foobar" entries are the published FNV-1a 64-bit test
// vectors (0xaf63dc4c8601ec8c and 0x85944171f73967e8); the others were
// computed independently of the store.
type TopicStoreHashGolden struct {
	Name  string
	Value []byte
	Hash  int64
}

// TopicStoreHashGoldens is the golden table of value bytes to hash. Its
// values are pairwise distinct.
var TopicStoreHashGoldens = []TopicStoreHashGolden{
	{"one byte", []byte(topicStoreGoldenValueOneByte), -5808556873153909620},
	{"published vector", []byte(topicStoreGoldenValueFoobar), -8821353812377114648},
	{"placeholder alpha", []byte(topicStoreGoldenValueAlpha), 3959264153212903396},
	{"placeholder beta", []byte(topicStoreGoldenValueBeta), -150189660303919694},
	{"value with a diacritic", []byte(TopicStoreValueDiacritic), -2959408000353334933},
}

// TopicStoreKeyGolden pins a (value number, model) pair to its derived
// vector key: the value number in decimal, a colon, the model id.
type TopicStoreKeyGolden struct {
	Name        string
	ValueNumber int64
	Model       string
	Key         string
}

// TopicStoreKeyGoldens is the golden table of derived vector keys. The
// last three pairs hold the format's separator in the model id or look
// like a value number, and each still derives a key no other pair does.
var TopicStoreKeyGoldens = []TopicStoreKeyGolden{
	{"alpha", 1, UpgradeFakeModelIDAlpha, "1:recall-fake-upgrade-alpha"},
	{"beta", 42, UpgradeFakeModelIDBeta, "42:recall-fake-upgrade-beta"},
	{"same value, other model", 1, UpgradeFakeModelIDBeta, "1:recall-fake-upgrade-beta"},
	{"model with separators", 7, TopicStoreModelWithColons, "7:model:with:colons"},
	{"model that looks like a value number", 7, TopicStoreModelLooksNumeric, "7:8:alpha"},
	{"value number the model looks like", 78, "alpha", "78:alpha"},
}

// TopicStoreVector builds a vector of store.EmbeddingDim floats that
// differs for every seed: its first component is the seed itself (exact
// for seeds below 2^24) and the rest follow from it.
func TopicStoreVector(seed int) []float32 {
	v := make([]float32, store.EmbeddingDim)
	for j := range v {
		v[j] = float32(seed) + float32(j)/store.EmbeddingDim
	}
	return v
}

// ---------------------------------------------------------------------
// Owner lease placeholders (Epic 6a: RECALL_TOPIC_LEASE_TTL_MS)
// ---------------------------------------------------------------------

// TopicStoreShortLeasePeriod is the short lease period a seam test sets
// through store.TopicLeaseTTLEnvVar. It is a whole number of milliseconds
// and divisible by three, so the renewal and sweep intervals (a third of
// it) are exact, and it differs from store.TopicLeasePeriod.
const TopicStoreShortLeasePeriod = 900 * time.Millisecond

// TopicStoreLeaseIntervalDivisor is how many of the lease period's thirds
// the renewal and sweep intervals are: each is the period divided by it.
const TopicStoreLeaseIntervalDivisor = 3

// TopicStoreLeaseTTLValue is d as the seam's value: whole milliseconds in
// base 10.
func TopicStoreLeaseTTLValue(d time.Duration) string {
	return strconv.FormatInt(d.Milliseconds(), 10)
}

// TopicStoreLeaseTTLMaxMs is the greatest seam value the store accepts: the
// period, times the expiry-ahead bound's periods plus one, must be a valid
// duration. One more reads as unset.
const TopicStoreLeaseTTLMaxMs = math.MaxInt64 / int64(time.Millisecond) / (store.TopicLeaseExpiryAheadFactor + 1)

// TopicStoreLeaseTTLInvalid lists seam values the store reads as unset: not
// a whole number in base 10 (empty, text, a fraction, a unit, hexadecimal,
// padded), zero, negative, and too large to be a duration.
var TopicStoreLeaseTTLInvalid = []struct{ Name, Value string }{
	{"empty", ""},
	{"text", "soon"},
	{"a fraction", "1.5"},
	{"a duration unit", "900ms"},
	{"hexadecimal", "0x384"},
	{"padded with a space", " 900"},
	{"zero", "0"},
	{"negative", "-900"},
	{"one past the greatest valid value", strconv.FormatInt(TopicStoreLeaseTTLMaxMs+1, 10)},
	{"beyond 64 bits", "99999999999999999999"},
}

// ---------------------------------------------------------------------
// Read-order fixtures (Epic 7: get, list and owners)
// ---------------------------------------------------------------------

// TopicReadOrderKeys are four store-test keys in the order list reads them:
// ascending folded form, bytewise (which is code-point order). The written
// byte order differs: "Example Zebra" sorts before every other written key
// (upper-case Z, 0x5A, before lower-case a, 0x61) yet folds last of the
// ASCII keys, and the multi-byte key (U+00C9 folds to U+00E9, both encoded as
// 0xC3 then a second byte) folds after them all. Each folded form is its
// lower case, worked out by hand (CaseFolding.txt: 00C9; C; 00E9).
var TopicReadOrderKeys = [...]store.TopicSeedKey{
	{Written: "Example apple", Folded: "example apple"},
	{Written: "Example banana", Folded: "example banana"},
	{Written: "Example Zebra", Folded: "example zebra"},
	{Written: "Example \u00c9clair", Folded: "example \u00e9clair"},
}

// TopicReadOrderKeyWritten returns the written forms of TopicReadOrderKeys,
// in the same (read) order, for a call through core.
func TopicReadOrderKeyWritten() []string {
	out := make([]string, len(TopicReadOrderKeys))
	for i, k := range TopicReadOrderKeys {
		out[i] = k.Written
	}
	return out
}

// The page results' JSON keys in SR-5.9's order, each the whole object.
var (
	// TopicGetResultKeys: a found get page. A page of a Topic with no
	// alias still holds `aliases` (empty).
	TopicGetResultKeys = []string{"found", "display_key", "aliases", "results", "has_more", "more_beyond_budget"}
	// TopicGetNotFoundKeys: a get of a Topic the owner does not hold.
	TopicGetNotFoundKeys = []string{"found", "results", "has_more", "more_beyond_budget"}
	// TopicGetValueKeys: one get value.
	TopicGetValueKeys = []string{"value"}
	// TopicListResultKeys: a list page.
	TopicListResultKeys = []string{"results", "usage", "has_more", "more_beyond_budget"}
	// TopicListRowKeys: one Topic of a list page.
	TopicListRowKeys = []string{"display_key", "aliases", "values"}
	// TopicOwnersResultKeys: an owners page.
	TopicOwnersResultKeys = []string{"results", "has_more", "more_beyond_budget"}
	// TopicOwnerRowKeys: one owner of an owners page.
	TopicOwnerRowKeys = []string{"owner", "topics", "values_used", "bytes_used"}
	// TopicSearchAcrossResultKeys: a search page across Topics (no `found`).
	TopicSearchAcrossResultKeys = []string{"results", "has_more", "more_beyond_budget"}
	// TopicSearchWithinResultKeys: a search page within one Topic, found or
	// not (the same keys, `found` first).
	TopicSearchWithinResultKeys = []string{"found", "results", "has_more", "more_beyond_budget"}
	// TopicSearchAcrossRowKeys: one result across Topics; TopicSearchWithinRowKeys
	// one within a Topic (no `display_key`).
	TopicSearchAcrossRowKeys = []string{"value", "score", "display_key"}
	TopicSearchWithinRowKeys = []string{"value", "score"}
)

// TopicMarkupKey and TopicMarkupValue hold the three characters Go's JSON
// encoder escapes unless told not to (<, > and &), for the encoder's
// literal-text rule.
const (
	TopicMarkupKey   = "Example <key> & Co"
	TopicMarkupValue = "Example <b>value</b> & more"
)

// topicOwnerNativePrefix starts every native ID TopicOwnerIdentityOf builds.
const topicOwnerNativePrefix = "U0EXAMPLEOWNER"

// topicOwnerOtherInstance is the second instance TopicOwnerIdentityOf uses;
// the first is JSONLInstance. It sorts before it.
const topicOwnerOtherInstance = "side"

// TopicOwnerIdentityOf returns the i-th (from 0) distinct, well-formed
// placeholder poster ID: even i on JSONLInstance, odd i on a second instance,
// the native ID a fixed prefix then the decimal i+1. Decimal suffixes sort
// bytewise differently from numerically (suffix 10 before 2), and the second
// instance sorts before the first.
func TopicOwnerIdentityOf(i int) string {
	instance := JSONLInstance
	if i%2 == 1 {
		instance = topicOwnerOtherInstance
	}
	return instance + ident.Separator + topicOwnerNativePrefix + strconv.Itoa(i+1)
}

// TopicOwnerIdentities returns TopicOwnerIdentityOf(0) to (n-1) in ascending
// bytewise order, the order owners reads them. From n = 10 up, that order
// differs from index order.
func TopicOwnerIdentities(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = TopicOwnerIdentityOf(i)
	}
	sort.Strings(out)
	return out
}

// ---------------------------------------------------------------------
// Search fixtures (Epic 3: lexical Topic search in the store and core)
// ---------------------------------------------------------------------
//
// One world for the search tests, seeded through core add (TopicSearchSeeds)
// or the store's seed. Every query word is a placeholder animal word that no
// other fixture uses. Every expected result set and order is worked out by
// hand from the seed's text, never by calling the search.

// The placeholder query words. A value holds them as plain tokens.
const (
	TopicSearchWordA = "kestrel"
	TopicSearchWordB = "quokka"
	TopicSearchWordC = "marmoset"
	// TopicSearchWordD is held only by the tie set's values.
	TopicSearchWordD = "narwhal"
	// TopicSearchWordE is held only by the over-budget seed's values.
	TopicSearchWordE = "pangolin"

	// TopicSearchMultiTokenWord is one query word of two tokens (it tokenizes
	// to the phrase "kestrel quokka"); TopicSearchMultiTokenReversed is the
	// same two tokens in the other order.
	TopicSearchMultiTokenWord     = TopicSearchWordA + "-" + TopicSearchWordB
	TopicSearchMultiTokenReversed = TopicSearchWordB + "-" + TopicSearchWordA

	// TopicSearchAccentQuery matches TopicKeyAccented ("Persón") through the
	// tokenizer's diacritic removal, in any casing (TopicSearchAccentQueryUpper).
	TopicSearchAccentQuery      = "person"
	TopicSearchAccentQueryUpper = "PERSON"
	// TopicSearchSharpSQuery is the double-s spelling of TopicKeySharpS, which
	// the tokenizer does not match to the sharp s; TopicSearchSharpSLower is
	// the sharp s itself in lower case, which does.
	TopicSearchSharpSQuery = TopicKeySharpSFolded
	TopicSearchSharpSLower = "straße"

	// TopicSearchDigitsWord is a digits-only word: a token, not tokenless.
	TopicSearchDigitsWord  = "2024"
	TopicSearchDigitsValue = "harvest " + TopicSearchDigitsWord
)

// The tokenless query words: words FTS5's own tokenizer turns into no token.
// Each is one whitespace-free word.
const (
	// TopicSearchTokenlessPunct is punctuation only.
	TopicSearchTokenlessPunct = "---"
	// TopicSearchTokenlessEmoji is one emoji (U+1F600).
	TopicSearchTokenlessEmoji = "\U0001f600"
	// TopicSearchTokenlessZWJ is the emoji zero-width-joiner sequence of
	// TopicKeyRefusedControlOrFormat.
	TopicSearchTokenlessZWJ = "\U0001f469‍\U0001f4bb"
)

// TopicSearchTokenlessWords lists every tokenless word.
var TopicSearchTokenlessWords = []string{
	TopicSearchTokenlessPunct, TopicSearchTokenlessEmoji, TopicSearchTokenlessZWJ,
}

// TopicSearchTokenlessOnlyText is a query whose words are all tokenless.
const TopicSearchTokenlessOnlyText = TopicSearchTokenlessPunct + " " + TopicSearchTokenlessEmoji

// The world's keys. None holds a query word except the two that name one.
const (
	// TopicSearchKeyHarbor holds no query word.
	TopicSearchKeyHarbor = "Example harbor"
	// TopicSearchKeyMeadow holds TopicSearchWordC.
	TopicSearchKeyMeadow = "Example meadow " + TopicSearchWordC
	// TopicSearchKeyKestrel holds TopicSearchWordA.
	TopicSearchKeyKestrel = "Example " + TopicSearchWordA
	// TopicSearchKeyOrchard holds no query word.
	TopicSearchKeyOrchard = "Example orchard"
)

// The world's values. The first three words of each decide its score: every
// value of the same Topic with the same token count and word counts scores
// alike.
const (
	topicSearchValueNest      = TopicSearchWordA + " " + TopicSearchWordB + " nest"
	topicSearchValueAlone     = TopicSearchWordA + " alone here"
	topicSearchValueOther     = TopicSearchWordB + " alone there"
	topicSearchValueRoams     = TopicSearchWordC + " roams free"
	topicSearchValueRepeated  = TopicSearchWordA + " " + TopicSearchWordA + " " + TopicSearchWordA
	topicSearchValueZone      = TopicSearchWordA + " zone"
	topicSearchValueFiller    = "plain filler"
	topicSearchValueBurrow    = TopicSearchWordB + " burrow"
	topicSearchValueTieFirst  = TopicSearchWordD + " 01"
	topicSearchValueTieSecond = TopicSearchWordD + " 02"
)

// TopicSearchValueRoams is held by two Topics of the world, one whose key
// holds TopicSearchWordC and one whose key does not.
const TopicSearchValueRoams = topicSearchValueRoams

// TopicSearchHit is one expected result: a value and its Topic's display key.
type TopicSearchHit struct {
	DisplayKey string
	Value      string
}

// TopicSearchSeeds is the world, seeded in order: four Topics with the
// words, keys and values above, then the tie set (TopicSearchTieSeeds).
func TopicSearchSeeds() []TopicCoreSeed {
	v := func(ss ...string) [][]byte {
		out := make([][]byte, len(ss))
		for i, s := range ss {
			out[i] = []byte(s)
		}
		return out
	}
	world := []TopicCoreSeed{
		{Key: TopicSearchKeyHarbor, Values: v(topicSearchValueNest, topicSearchValueAlone, topicSearchValueOther, topicSearchValueRoams, topicSearchValueRepeated)},
		{Key: TopicSearchKeyMeadow, Values: v(topicSearchValueZone, topicSearchValueFiller, topicSearchValueRoams)},
		{Key: TopicSearchKeyKestrel, Values: v(topicSearchValueBurrow, topicSearchValueFiller)},
		{Key: TopicSearchKeyOrchard, Values: v(TopicKeyAccented, TopicKeySharpS, TopicSearchDigitsValue)},
	}
	return append(world, TopicSearchTieSeeds()...)
}

// TopicSearchCase is a query over the world and the values it matches,
// unordered, each with its Topic's display key. Key, when set, limits the
// search to that Topic and the hits' keys are that Topic's.
type TopicSearchCase struct {
	Name string
	Text string
	Key  string
	Want []TopicSearchHit
}

// TopicSearchCases are queries over TopicSearchSeeds, each with its hand-worked
// result set, over all Topics unless a key is named.
var TopicSearchCases = []TopicSearchCase{
	{Name: "two words held by one value", Text: TopicSearchWordA + " " + TopicSearchWordB, Want: []TopicSearchHit{
		{TopicSearchKeyHarbor, topicSearchValueNest},
		// The key holds the first word and the value the second.
		{TopicSearchKeyKestrel, topicSearchValueBurrow},
	}},
	{Name: "one word held by values and a key", Text: TopicSearchWordA, Want: []TopicSearchHit{
		{TopicSearchKeyHarbor, topicSearchValueNest},
		{TopicSearchKeyHarbor, topicSearchValueAlone},
		{TopicSearchKeyHarbor, topicSearchValueRepeated},
		{TopicSearchKeyMeadow, topicSearchValueZone},
		{TopicSearchKeyKestrel, topicSearchValueBurrow},
		{TopicSearchKeyKestrel, topicSearchValueFiller},
	}},
	{Name: "a word only a key holds returns every value of that Topic and a value of another Topic", Text: TopicSearchWordC, Want: []TopicSearchHit{
		{TopicSearchKeyHarbor, topicSearchValueRoams},
		{TopicSearchKeyMeadow, topicSearchValueZone},
		{TopicSearchKeyMeadow, topicSearchValueFiller},
		{TopicSearchKeyMeadow, topicSearchValueRoams},
	}},
	{Name: "a key-only word within its Topic", Text: TopicSearchWordC, Key: TopicSearchKeyMeadow, Want: []TopicSearchHit{
		{TopicSearchKeyMeadow, topicSearchValueZone},
		{TopicSearchKeyMeadow, topicSearchValueFiller},
		{TopicSearchKeyMeadow, topicSearchValueRoams},
	}},
	{Name: "a key-only word within a Topic whose key lacks it", Text: TopicSearchWordC, Key: TopicSearchKeyHarbor, Want: []TopicSearchHit{
		{TopicSearchKeyHarbor, topicSearchValueRoams},
	}},
	{Name: "one word in the value and one in the key", Text: TopicSearchWordA + " " + TopicSearchWordC, Want: []TopicSearchHit{
		{TopicSearchKeyMeadow, topicSearchValueZone},
	}},
	{Name: "a multi-token word matches inside one row", Text: TopicSearchMultiTokenWord, Want: []TopicSearchHit{
		{TopicSearchKeyHarbor, topicSearchValueNest},
	}},
	{Name: "a multi-token word never spans the key and the value", Text: TopicSearchMultiTokenReversed},
	{Name: "a word held by no value or key", Text: TopicSearchWordE},
	{Name: "an accented value is found by the unaccented word, in any casing", Text: TopicSearchAccentQuery, Want: []TopicSearchHit{
		{TopicSearchKeyOrchard, TopicKeyAccented},
	}},
	{Name: "upper case matches as lower case does", Text: TopicSearchAccentQueryUpper, Want: []TopicSearchHit{
		{TopicSearchKeyOrchard, TopicKeyAccented},
	}},
	{Name: "the double-s spelling does not find the sharp s", Text: TopicSearchSharpSQuery},
	{Name: "the sharp s finds itself, in any casing", Text: TopicSearchSharpSLower, Want: []TopicSearchHit{
		{TopicSearchKeyOrchard, TopicKeySharpS},
	}},
	{Name: "a digits-only word is a token", Text: TopicSearchDigitsWord, Want: []TopicSearchHit{
		{TopicSearchKeyOrchard, TopicSearchDigitsValue},
	}},
}

// TopicSearchAdditivity pins the score of a value to its parts: Bytes is held
// by a Topic whose key lacks Text (WithoutKey) and by one whose key holds it
// (WithKey), whose other value KeyOnly (which lacks Text) scores the key
// document's score alone. So the score of Bytes under WithKey is its score
// under WithoutKey plus the score of KeyOnly there.
var TopicSearchAdditivity = struct {
	Text       string
	Bytes      string
	KeyOnly    string
	WithoutKey string
	WithKey    string
}{
	Text: TopicSearchWordC, Bytes: topicSearchValueRoams, KeyOnly: topicSearchValueFiller,
	WithoutKey: TopicSearchKeyHarbor, WithKey: TopicSearchKeyMeadow,
}

// TopicSearchHigherIsBetter: for Text, Better outscores Worse (both of three
// tokens, the first holding the word three times, the other once), in
// Topic Key.
var TopicSearchHigherIsBetter = struct {
	Text, Key, Better, Worse string
}{TopicSearchWordA, TopicSearchKeyHarbor, topicSearchValueRepeated, topicSearchValueAlone}

// TopicSearchTieHits are the tie set's values in SR-6.5 order for the query
// TopicSearchWordD: every one has the same score (the same two-token value
// text, the keys holding no query word), so the order is the folded display
// key code-point order (TopicReadOrderKeys: apple, banana, Zebra, Eclair,
// where the written order puts Zebra first), then the position (the order
// the values were added).
var TopicSearchTieHits = topicSearchTieHits()

func topicSearchTieHits() []TopicSearchHit {
	var out []TopicSearchHit
	for _, k := range TopicReadOrderKeys {
		for _, v := range []string{topicSearchValueTieFirst, topicSearchValueTieSecond} {
			out = append(out, TopicSearchHit{k.Written, v})
		}
	}
	return out
}

// TopicSearchTieSeeds are the tie set's Topics: one per TopicReadOrderKeys
// key, in the written-key order of TopicReadOrderKeyWritten, each holding the
// same two values.
func TopicSearchTieSeeds() []TopicCoreSeed {
	var out []TopicCoreSeed
	for _, k := range TopicReadOrderKeys {
		out = append(out, TopicCoreSeed{Key: k.Written, Values: [][]byte{[]byte(topicSearchValueTieFirst), []byte(topicSearchValueTieSecond)}})
	}
	return out
}

// TopicSearchTieValues are the tie set's two values, in add order.
func TopicSearchTieValues() [][]byte {
	return [][]byte{[]byte(topicSearchValueTieFirst), []byte(topicSearchValueTieSecond)}
}

// TopicSearchBulkValues returns count distinct values that each hold word as
// their first token and a distinct second token, so all have the same length
// in tokens and the same score for word.
func TopicSearchBulkValues(word string, count int) [][]byte {
	out := make([][]byte, count)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("%s %08d", word, i))
	}
	return out
}

// TopicSearchOverBudgetCount is how many values the over-budget seed holds:
// more than a default chain's budget (core.DefaultMaxTotal) delivers.
const TopicSearchOverBudgetCount = core.DefaultMaxTotal + 5

// TopicSearchOverBudgetSeeds is one Topic of key holding
// TopicSearchOverBudgetCount values that all match TopicSearchWordE, added in
// calls of at most TopicStoreAtThreshold values.
func TopicSearchOverBudgetSeeds(key string) []TopicCoreSeed {
	values := TopicSearchBulkValues(TopicSearchWordE, TopicSearchOverBudgetCount)
	var out []TopicCoreSeed
	for len(values) > 0 {
		m := min(len(values), core.TopicPerCallItemLimit)
		out = append(out, TopicCoreSeed{Key: key, Values: values[:m]})
		values = values[m:]
	}
	return out
}

// TopicSearchScoreScenario is the score-equality scenario: a Topic whose key
// holds no query word and whose values (Values) are also, one per message, the
// only messages of a clean message corpus (TopicSearchScoreCorpus), so
// message lexical search and Topic search rank the same rows under the same
// statistics and every query's scores are equal.
var TopicSearchScoreScenario = struct {
	Key     string
	Values  []string
	Queries []string
}{
	Key: TopicSearchKeyHarbor,
	Values: []string{
		topicSearchValueNest, topicSearchValueAlone, topicSearchValueOther, topicSearchValueRepeated,
		TopicSearchWordA + " " + TopicSearchWordC + " " + TopicSearchWordB + " roams free",
		topicSearchValueFiller + " entry",
	},
	Queries: []string{
		TopicSearchWordA,
		TopicSearchWordB,
		TopicSearchWordA + " " + TopicSearchWordB,
	},
}

// TopicSearchScoreSeeds is the scenario's Topic as a core seed.
func TopicSearchScoreSeeds() []TopicCoreSeed {
	var vals [][]byte
	for _, v := range TopicSearchScoreScenario.Values {
		vals = append(vals, []byte(v))
	}
	return []TopicCoreSeed{{Key: TopicSearchScoreScenario.Key, Values: vals}}
}

// TopicSearchScoreCorpus is the scenario's message corpus as JSONL source
// bytes: one poster, one channel and one message per value, in order.
func TopicSearchScoreCorpus() []byte {
	recs := []JSONLRecord{
		jsonlPosterBotOne,
		jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, []string{JSONLBotOne}),
	}
	for i, v := range TopicSearchScoreScenario.Values {
		recs = append(recs, jsonlMessage(JSONLChannelOne, JSONLScratchMessageID(i+1), JSONLBotOne, i+1, v))
	}
	b := append([]byte(JSONLHeaderLine(jsonl.FormatVersion)), '\n')
	return append(b, RenderJSONLRecords(recs...)...)
}

// TopicSearchSizeCase is a search text of Size bytes (the bound, or one
// over): ASCII, or escape-heavy, every byte a double quote, which JSON
// escapes to two bytes.
type TopicSearchSizeCase struct {
	Name        string
	Text        string
	Size        int
	EscapeHeavy bool
}

// TopicSearchSizeCases are the texts of exactly core.TopicEmbeddingBound bytes
// and of one byte more, each ASCII and escape-heavy.
func TopicSearchSizeCases() []TopicSearchSizeCase {
	var out []TopicSearchSizeCase
	for _, n := range []struct {
		name string
		size int
	}{{"at the bound", core.TopicEmbeddingBound}, {"one byte over the bound", core.TopicEmbeddingBound + 1}} {
		out = append(out,
			TopicSearchSizeCase{Name: n.name + ", ASCII", Text: strings.Repeat("a", n.size), Size: n.size},
			TopicSearchSizeCase{Name: n.name + ", escape-heavy", Text: strings.Repeat(`"`, n.size), Size: n.size, EscapeHeavy: true},
		)
	}
	return out
}

// TopicSearchWantTooLarge is the refusal of a semantic or hybrid text of n
// bytes: the bound, from core, and n are its only numbers.
func TopicSearchWantTooLarge(n int) string {
	return fmt.Sprintf("text: %d bytes exceeds the %d-byte limit for semantic and hybrid search", n, core.TopicEmbeddingBound)
}

// The search texts of the catalogue, as the PRD spells them.
const (
	TopicSearchWantTextRequired    = "text: required; use recall topic get or recall_topic_get to retrieve a Topic in full"
	TopicSearchWantTextInvalidUTF8 = "text: not valid UTF-8"
	TopicSearchWantEmbedderDown    = "embedding backend unavailable"
)

// TopicSearchTextInvalidUTF8 is a text that is not valid UTF-8.
const TopicSearchTextInvalidUTF8 = "\xff\xfe"

// TopicSearchTextBlank is a text of whitespace only.
const TopicSearchTextBlank = " \t 　 "

// TopicSearchBadMode is a mode that is not a Topic search mode and the
// refusal of it: the mode Go-quoted, the one submitted token the text holds.
type TopicSearchBadMode struct {
	Name string
	Mode string
	Want string
}

// TopicSearchBadModes lists refused modes: the message-search mode "browse",
// the empty mode, and a mode with a double quote and a control byte.
var TopicSearchBadModes = []TopicSearchBadMode{
	{"browse, a message-search mode", "browse", `mode "browse": not a Topic search mode (want one of: lexical, semantic, hybrid)`},
	{"a supplied empty mode", "", `mode "": not a Topic search mode (want one of: lexical, semantic, hybrid)`},
	{"a double quote and a control byte", "le\"x\x07i", `mode "le\"x\ai": not a Topic search mode (want one of: lexical, semantic, hybrid)`},
	{"another casing", "Lexical", `mode "Lexical": not a Topic search mode (want one of: lexical, semantic, hybrid)`},
}

// The identity matrix's and the isolation script's per-owner search data:
// owner index i (0-based, in TopicUsageSeeds order) holds one Topic whose
// one value carries TopicSearchWordA and a marker no other owner's value
// holds, so a search that reached another owner's data shows.

// TopicSearchOwnerKey is the key of owner i's one Topic.
func TopicSearchOwnerKey(i int) string { return TopicAddKeys(i + 1)[0] }

// TopicSearchOwnerMarker is the word only owner i's value holds.
func TopicSearchOwnerMarker(i int) string { return "marker" + strconv.Itoa(i+1) }

// TopicSearchOwnerValue is owner i's one value.
func TopicSearchOwnerValue(i int) string {
	return TopicSearchWordA + " " + TopicSearchOwnerMarker(i)
}

// TopicSearchOwnerSeeds is what owner i holds: the one Topic and value.
func TopicSearchOwnerSeeds(i int) []TopicCoreSeed {
	return []TopicCoreSeed{{Key: TopicSearchOwnerKey(i), Values: [][]byte{[]byte(TopicSearchOwnerValue(i))}}}
}

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllTopicFixtureLiterals enumerates this file's distinctive key
// spellings for the SR-10.1 deny-set: the placeholder spellings, the
// accented spellings and the sharp-s street word's spellings. Never a
// lone character, an invisible character, an escape-only string, a
// rule text, a parameter label or a short common word.
var AllTopicFixtureLiterals = []string{
	TopicCleanupMergeKeys[0].Written,
	TopicCleanupMergeKeys[1].Written,
	TopicCleanupMergeKeys[2].Written,
	TopicCleanupMergeKeys[3].Written,
	TopicCleanupMergeKeys[4].Written,
	TopicCleanupMergeKeys[5].Written,
	TopicKeyPlaceholder,
	TopicKeyPlaceholderUpper,
	TopicKeyPlaceholderLower,
	TopicKeyAccented,
	TopicKeyAccentedDecomposed,
	TopicKeyAccentedUpper,
	TopicKeyAccentedUpperDecomposed,
	TopicKeyAccentedFolded,
	TopicKeySharpS,
	TopicKeySharpSUpper,
	TopicKeySharpSCapital,
	TopicStoreKeys[1].Written,
	TopicStoreKeys[2].Written,
	TopicStoreValueDiacritic,
	topicStoreGoldenValueAlpha,
	topicStoreGoldenValueBeta,
	TopicAddValueThird,
	TopicReadOrderKeys[0].Written,
	TopicReadOrderKeys[1].Written,
	TopicReadOrderKeys[2].Written,
	TopicReadOrderKeys[3].Written,
	TopicReadOrderKeys[0].Folded,
	TopicReadOrderKeys[1].Folded,
	TopicReadOrderKeys[2].Folded,
	TopicReadOrderKeys[3].Folded,
	topicOwnerNativePrefix,
	TopicMarkupKey,
	// The search world: the query words (distinct animal words), the keys,
	// the values and the bulk-value prefix. The tokenless words, the digits
	// word and the generic value texts are left out: short or common.
	TopicSearchWordA,
	TopicSearchWordB,
	TopicSearchWordC,
	TopicSearchWordD,
	TopicSearchWordE,
	TopicSearchKeyHarbor,
	TopicSearchKeyMeadow,
	TopicSearchKeyKestrel,
	TopicSearchKeyOrchard,
	topicSearchValueNest,
	topicSearchValueRoams,
	// The alias world: the alias keys, their search words and the value.
	TopicAliasWombat,
	TopicAliasPlatypus,
	TopicAliasCapybara,
	TopicAliasWombatUpper,
	TopicAliasPadded,
	TopicAliasPlatypusUpper,
	TopicAliasWordWombat,
	TopicAliasWordPlatypus,
	TopicAliasWordCapybara,
	TopicAliasValue,
}

// TopicMergeBound is CE-18's pair of independently legal Topics.
type TopicMergeBound struct {
	IntoKeys, FromKeys []string
	Value              []byte
	Size               int64
}

// TopicMergeBoundScenario computes the accepted boundary or refused variant
// from the key bytes, separators, largest value and the shared overhead.
func TopicMergeBoundScenario(accepted bool) TopicMergeBound {
	const keyCount = 8
	intoTotal, fromTotal := 2000, 1900
	if accepted {
		fromTotal = 1825
	}
	keys := func(prefix string, total int) []string {
		out := make([]string, keyCount)
		for i := range out {
			n := total / keyCount
			if i < total%keyCount {
				n++
			}
			head := prefix + strconv.Itoa(i)
			out[i] = head + strings.Repeat("x", n-len(head))
		}
		return out
	}
	sc := TopicMergeBound{IntoKeys: keys("Merge Destination ", intoTotal), FromKeys: keys("Merge Source ", fromTotal), Value: TopicAddValueOfSize(0, int(TopicsConfigDefaults().MaxValueBytes))}
	for _, k := range append(append([]string{}, sc.IntoKeys...), sc.FromKeys...) {
		sc.Size += int64(len(k))
	}
	sc.Size += int64(len(sc.IntoKeys)+len(sc.FromKeys)-1) + int64(len(sc.Value)) + core.TopicEmbeddingOverhead
	return sc
}

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, strconv.Itoa(TopicLockAliasCount), strconv.Itoa(TopicLockAliasPayloadBytes))
	for _, accepted := range []bool{false, true} {
		sc := TopicMergeBoundScenario(accepted)
		AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, sc.IntoKeys...)
		AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, sc.FromKeys...)
	}
}

// TopicLogMarker returns distinct text for privacy tests, separate from keys,
// aliases and query words. Owner markers use the existing poster-ID generator.
func TopicLogMarker(tb testing.TB) string {
	tb.Helper()
	var b [24]byte
	if _, err := rand.Read(b[:]); err != nil {
		tb.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// TopicLoggingSuccessScript exercises all operations in a deterministic order.
// Repeat it on independent deployments to compare mutable responses exactly.
func TopicLoggingSuccessScript(value string, admin bool) []TopicRequest {
	key, from, alias := TopicKeyPlaceholder, TopicKeyAccented, TopicMarkupKey
	add := func(k string) TopicRequest {
		return TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg(k), Values: []string{value}}
	}
	search := func(k *string) TopicRequest {
		return TopicRequest{Op: TopicOpSearch, Key: k, Text: TopicTextArg(TopicSearchWordA), Mode: TopicModeArg(core.TopicSearchModeLexical)}
	}
	script := []TopicRequest{
		{Op: TopicOpUsage}, add(key), add(from),
		TopicAliasReq(TopicOpAliasAdd, key, alias, alias),
		{Op: TopicOpGet, Key: TopicKeyArg(key)},
		{Op: TopicOpList}, search(nil), search(TopicKeyArg(key)),
		TopicAliasReq(TopicOpAliasRemove, key, alias, alias),
		{Op: TopicOpRemove, Key: TopicKeyArg(key), Values: []string{value, value}},
		add(key), TopicMergeReq(key, from),
		{Op: TopicOpDelete, Key: TopicKeyArg(key)},
		TopicAliasReq(TopicOpAliasAdd, key, alias, alias),
		TopicAliasReq(TopicOpAliasRemove, key, alias, alias),
	}
	if admin {
		script = append(script, TopicRequest{Op: TopicOpOwners})
	}
	for i := range script {
		script[i].Intent = TopicIntentArg(TopicKeyPlaceholder)
		if admin && script[i].Op != TopicOpOwners {
			script[i].Owner = TopicOwnerArg(RosterBotFresh.Poster)
		}
	}
	return script
}

// TopicLoggingBaseRequest supplies valid inputs with no persisted-state needs.
func TopicLoggingBaseRequest(op TopicOp) TopicRequest {
	r := TopicRequest{Op: op}
	switch op {
	case TopicOpAdd, TopicOpRemove:
		r.Key = TopicKeyArg(TopicKeyPlaceholder)
		r.Values = []string{TopicAddValueFirst}
	case TopicOpGet, TopicOpDelete:
		r.Key = TopicKeyArg(TopicKeyPlaceholder)
	case TopicOpAliasAdd, TopicOpAliasRemove:
		r = TopicAliasReq(op, TopicKeyPlaceholder, TopicAliasWombat)
	case TopicOpMerge:
		r = TopicMergeReq(TopicKeyPlaceholder, TopicAliasWombat)
	case TopicOpSearch:
		r.Text = TopicTextArg(TopicSearchWordA)
		r.Mode = TopicModeArg(core.TopicSearchModeLexical)
	}
	return r
}

// TopicWorkerBoundCase gives a legal population and the first call's size.
type TopicWorkerBoundCase struct {
	Name        string
	Values      []string
	FirstInputs int
}

// TopicWorkerBounds straddles the input bound, the exact byte bound and
// its next byte, and the maximum legal embedding-text size (B minus 62).
// All populations keep distinct values and preserve the supplied order.
func TopicWorkerBounds() []TopicWorkerBoundCase {
	maxText := core.TopicEmbeddingBound - core.TopicEmbeddingOverhead + 2
	overhead := len(TopicStoreKeys[0].Written) + 2
	sized := func(n, size int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = string(TopicAddValueOfSize(i, size-overhead))
		}
		return out
	}
	exactN := worker.TopicEmbedMaxBytes/maxText + 1
	exact := sized(exactN, worker.TopicEmbedMaxBytes/exactN)
	exact[len(exact)-1] = string(TopicAddValueOfSize(exactN-1, worker.TopicEmbedMaxBytes-(exactN-1)*(worker.TopicEmbedMaxBytes/exactN)-overhead))
	over := append([]string(nil), exact...)
	over[len(over)-1] += "x"
	return []TopicWorkerBoundCase{
		{"at input bound", stringsFromTopicBytes(TopicStoreBulkValues(worker.TopicEmbedMaxInputs)), worker.TopicEmbedMaxInputs},
		{"over input bound", stringsFromTopicBytes(TopicStoreBulkValues(worker.TopicEmbedMaxInputs + 1)), worker.TopicEmbedMaxInputs},
		{"at byte bound", exact, exactN},
		{"over byte bound", over, exactN - 1},
		{"maximum legal texts", sized(worker.TopicEmbedMaxBytes/maxText+1, maxText), worker.TopicEmbedMaxBytes / maxText},
	}
}

// TopicWorkerFailureValues holds ordinary batch mates around one injected
// value. The fake's exported injection names double as distinctive markers.
func TopicWorkerFailureValues(charged bool) []string {
	marker := fake.EnvFakeRefuseMarker
	if charged {
		marker = fake.EnvFakeChargedFailureMarker
	}
	return []string{TopicAddValueFirst, marker, TopicAddValueSecond}
}

// TopicWorkerInputLimit lies strictly between an ordinary input and the
// over-limit input; both TEI and the in-process fake accept it.
var TopicWorkerInputLimit = len(TopicStoreKeys[0].Written) + 2 + len(TopicAddValueFirst) + 1
var TopicWorkerOverLimitValue = string(TopicAddValueOfSize(0, TopicWorkerInputLimit*2))

// The failed HTTP input still has a real lexical match, proving hybrid
// keeps its lexical-only member beside worker-produced semantic matches.
var TopicWorkerOverLimitLexicalValue = TopicWorkerOverLimitValue + " " + TopicSemanticQuery

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, fake.EnvFakeRefuseMarker, fake.EnvFakeChargedFailureMarker, TopicWorkerOverLimitValue, TopicWorkerOverLimitLexicalValue)
}

func stringsFromTopicBytes(values [][]byte) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}

// TopicKeyChangeAliases drives successive changes before a worker round,
// proving that re-embedding coalesces to the final ordered key set.
var TopicKeyChangeAliases = []string{"Example Alias First", "Example Alias Second", "Example Alias Third"}

// TopicKeyChangeRefusedAlias refuses re-embedding while leaving the old
// value and its previously accepted embedding text untouched.
const TopicKeyChangeRefusedAlias = "Example Alias " + fake.EnvFakeRefuseMarker

// TopicKeyChangePopulation leaves awaiting values after the first batch.
const TopicKeyChangePopulation = worker.TopicEmbedMaxInputs + 1

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicKeyChangeAliases...)
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicKeyChangeRefusedAlias)
}

// TopicSearchAllHits is the exact live membership once the search world's
// pending values have drained. Ordering and scores remain search assertions.
func TopicSearchAllHits() []TopicSearchHit {
	var out []TopicSearchHit
	for _, seed := range TopicSearchSeeds() {
		for _, value := range seed.Values {
			out = append(out, TopicSearchHit{DisplayKey: seed.Key, Value: string(value)})
		}
	}
	return out
}

// Smallest populations that exercise vector-space reclamation. The removal
// stride keeps one value in four, leaving every older chunk nonempty.
const (
	TopicVectorSpaceJustOverChunk = store.TopicChunkSlots + 1
	TopicVectorSpaceRemovalStride = 4
	TopicVectorSpaceSeveralChunks = (TopicVectorSpaceRemovalStride-1)*store.TopicChunkSlots + 1
	TopicVectorSpaceReembedRounds = TopicVectorSpaceRemovalStride
	// Leave enough real compaction batches to overlap fresh CLI process startup.
	TopicVectorSpaceCLIReadPopulation = 2*TopicVectorSpaceRemovalStride*store.TopicChunkSlots + 1
	// Generous CPU-load allowance for normally subsecond CLI reads during reclaim.
	TopicVectorSpaceCLIReadBound = 10 * time.Second
)

// TopicVectorSpaceRemoveIndex removes three in every four values.
func TopicVectorSpaceRemoveIndex(index int) bool { return index%TopicVectorSpaceRemovalStride != 0 }

// TopicVectorSpaceMessage is a canonical message placeholder for proving
// Topic reclamation leaves independently churned message vectors untouched.
func TopicVectorSpaceMessage(index int) coretype.Item {
	return coretype.Item{Source: JSONLInstance, Scope: JSONLChannelOne,
		ExternalID: JSONLScratchMessageID(index + 1), Timestamp: TopicStoreClockBase,
		Author: JSONLBotOne, Text: "Example vector-space message " + strconv.Itoa(index)}
}

// TopicReadBoundMutationValues is a small permitted mutation split across
// collision buckets: their combined reads exceed one transaction's bound.
const TopicReadBoundMutationValues = 2
