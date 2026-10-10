package testkit

// The topics.yaml fixture family (SR-4.1, SR-4.4, SR-17.4, SR-17.6):
// every topics.yaml state a test needs, rendered from constants, so no
// test file outside testkit holds YAML, a key name, a cap value, a size
// or a limit. A TopicsConfigFixture is written into a state directory
// with Write or WriteTo. Each fixture records its outcome: the caps the
// loader yields for a valid variant (Want), or the problem kind, schema
// key and line it reports for an invalid one, and the planted values no
// error text may contain.
//
// Contents:
//
//   - The documented file name, keys, defaults and bound (the
//     TopicsConfigKey*, TopicsConfigDefault* and
//     TopicsDocumentedEmbedding* constants). Tests pin internal/config
//     and internal/core against them; every computed size below uses
//     core's own constants instead.
//   - Valid variants: TopicsConfigAbsent, TopicsConfigEmpty,
//     TopicsConfigWhitespaceOnly, TopicsConfigCommentsOnly,
//     TopicsConfigNullDocument, TopicsConfigWith (a TopicsCapsSpec; only
//     the keys it sets are written), TopicsConfigOnlyKey,
//     TopicsConfigAllPlanted, TopicsConfigSignedPositive and
//     TopicsConfigInt64Max.
//   - Invalid variants, one per SR-4.1 class in precedence order (a
//     repeated key and a root that is not a mapping each have their
//     own), TopicsConfigInvalidSumOverflow, and
//     AllTopicsConfigInvalidFixtures listing them in that order.
//   - Named spellings, each with its outcome:
//     TopicsConfigWrongTypeSpellings, TopicsConfigEmptyValueSpellings,
//     TopicsConfigNotPositiveSpellings, TopicsConfigTooLargeSpellings and
//     TopicsConfigUnparsableSpellings.
//   - Precedence variants (TopicsConfigPrecedenceFixtures: each class
//     over every lower class that can share a file with it), problems of
//     one class at two positions (TopicsConfigSameClassFixtures), and
//     the sum rule's cases (TopicsConfigSumRuleFixtures: both key orders,
//     unset keys at their defaults, the exact boundary, a single term
//     above B, and an overflowing sum).
//   - The CE-15 cap-setting scenarios (TopicsConfigCE15Scenarios),
//     computed from core.TopicEmbeddingBound, core.TopicEmbeddingOverhead
//     and the documented max_key_bytes default. SR-17.4 lists these under
//     topics_fixture.go; they live here so this family is complete in
//     one file.
//   - TopicsConfigEnvNames: environment-variable spellings of each key,
//     for the test that caps never come from the environment.
//
// The planted distinctive values (a stem every planted name carries,
// and the distinctive numbers) are registered in the SR-10.1 deny-set
// (AllTopicsConfigFixtureLiterals, see lint_test.go). Every value is a
// host-neutral placeholder (REQ-0).

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// ---------------------------------------------------------------------
// Documented names, defaults and the bound (SR-4.1, SR-4.4)
// ---------------------------------------------------------------------

// TopicsConfigFileName is the documented file name at the
// state-directory root.
const TopicsConfigFileName = "topics.yaml"

// The documented keys, in the SR-4.1 table's order.
const (
	TopicsConfigKeyMaxTopics       = "max_topics"
	TopicsConfigKeyMaxValues       = "max_values"
	TopicsConfigKeyMaxStorageBytes = "max_storage_bytes"
	TopicsConfigKeyMaxValueBytes   = "max_value_bytes"
	TopicsConfigKeyMaxKeyBytes     = "max_key_bytes"
)

// The documented defaults (SR-4.1).
const (
	TopicsConfigDefaultMaxTopics       int64 = 100
	TopicsConfigDefaultMaxValues       int64 = 25000
	TopicsConfigDefaultMaxStorageBytes int64 = 26214400
	TopicsConfigDefaultMaxValueBytes   int64 = 4096
	TopicsConfigDefaultMaxKeyBytes     int64 = 256
)

// TopicsDocumentedEmbeddingBound and TopicsDocumentedEmbeddingOverhead
// are SR-4.4's documented B and overhead. They exist only so a test can
// pin core's constants to the documented values; every size this family
// computes uses core.TopicEmbeddingBound and core.TopicEmbeddingOverhead.
const (
	TopicsDocumentedEmbeddingBound    = 8000
	TopicsDocumentedEmbeddingOverhead = 64
)

// XDGDataHomeEnvVar is the variable the default state directory is
// resolved under, for path tests that cover the default resolution.
const XDGDataHomeEnvVar = xdgDataHomeEnvVar

// TopicsConfigKeys returns the documented keys in the SR-4.1 table's
// order.
func TopicsConfigKeys() []string {
	return []string{
		TopicsConfigKeyMaxTopics,
		TopicsConfigKeyMaxValues,
		TopicsConfigKeyMaxStorageBytes,
		TopicsConfigKeyMaxValueBytes,
		TopicsConfigKeyMaxKeyBytes,
	}
}

// TopicsConfigEnvNames returns environment-variable names that spell
// key: the key itself, upper-cased, and upper-cased under recall's
// RECALL_ prefix. Caps never come from any of them.
func TopicsConfigEnvNames(key string) []string {
	upper := strings.ToUpper(key)
	return []string{key, upper, "RECALL_" + upper}
}

// ---------------------------------------------------------------------
// Caps
// ---------------------------------------------------------------------

// TopicsCaps is the five effective caps of a loaded file.
type TopicsCaps struct {
	MaxTopics       int64
	MaxValues       int64
	MaxStorageBytes int64
	MaxValueBytes   int64
	MaxKeyBytes     int64
}

// TopicsConfigDefaults returns the documented defaults.
func TopicsConfigDefaults() TopicsCaps {
	return TopicsCaps{
		MaxTopics:       TopicsConfigDefaultMaxTopics,
		MaxValues:       TopicsConfigDefaultMaxValues,
		MaxStorageBytes: TopicsConfigDefaultMaxStorageBytes,
		MaxValueBytes:   TopicsConfigDefaultMaxValueBytes,
		MaxKeyBytes:     TopicsConfigDefaultMaxKeyBytes,
	}
}

// TopicsCapsOf returns the caps a loaded config holds, for comparison
// with a fixture's Want.
func TopicsCapsOf(c config.TopicsConfig) TopicsCaps {
	return TopicsCaps{
		MaxTopics:       c.MaxTopics,
		MaxValues:       c.MaxValues,
		MaxStorageBytes: c.MaxStorageBytes,
		MaxValueBytes:   c.MaxValueBytes,
		MaxKeyBytes:     c.MaxKeyBytes,
	}
}

// Cap returns the cap key names; it panics on any other key.
func (c TopicsCaps) Cap(key string) int64 {
	return *c.field(key)
}

// With returns c with the cap key names set to n; it panics on any
// other key.
func (c TopicsCaps) With(key string, n int64) TopicsCaps {
	*c.field(key) = n
	return c
}

func (c *TopicsCaps) field(key string) *int64 {
	switch key {
	case TopicsConfigKeyMaxTopics:
		return &c.MaxTopics
	case TopicsConfigKeyMaxValues:
		return &c.MaxValues
	case TopicsConfigKeyMaxStorageBytes:
		return &c.MaxStorageBytes
	case TopicsConfigKeyMaxValueBytes:
		return &c.MaxValueBytes
	case TopicsConfigKeyMaxKeyBytes:
		return &c.MaxKeyBytes
	}
	panic(fmt.Sprintf("testkit: not a topics.yaml key: %q", key))
}

// TopicsCapsSpec is a valid topics.yaml to render: each non-nil cap is
// written, in the documented key order, as a plain decimal; a nil cap
// is left out, so the loader gives it its default.
type TopicsCapsSpec struct {
	MaxTopics       *int64
	MaxValues       *int64
	MaxStorageBytes *int64
	MaxValueBytes   *int64
	MaxKeyBytes     *int64
}

// TopicsCap returns a pointer to n, for a TopicsCapsSpec field.
func TopicsCap(n int64) *int64 { return &n }

// set returns the spec's caps by key, in the documented order, nil
// where unset.
func (s TopicsCapsSpec) set() []*int64 {
	return []*int64{s.MaxTopics, s.MaxValues, s.MaxStorageBytes, s.MaxValueBytes, s.MaxKeyBytes}
}

// Render returns the file's bytes.
func (s TopicsCapsSpec) Render() []byte {
	var b strings.Builder
	for i, key := range TopicsConfigKeys() {
		if n := s.set()[i]; n != nil {
			b.WriteString(topicsKV(key, strconv.FormatInt(*n, 10)) + "\n")
		}
	}
	return []byte(b.String())
}

// Effective returns the caps the loader yields for the spec: the set
// caps, and the documented default for each unset one.
func (s TopicsCapsSpec) Effective() TopicsCaps {
	caps := TopicsConfigDefaults()
	for i, key := range TopicsConfigKeys() {
		if n := s.set()[i]; n != nil {
			caps = caps.With(key, *n)
		}
	}
	return caps
}

// ---------------------------------------------------------------------
// The fixture
// ---------------------------------------------------------------------

// TopicsConfigFixture is one topics.yaml state of a state directory and
// the outcome the loader gives for it.
type TopicsConfigFixture struct {
	// Name identifies the variant, for subtest names.
	Name string

	// Absent means no topics.yaml: WriteTo removes any file there.
	Absent bool

	// Directory means topics.yaml is a directory, so the file cannot
	// be read (config.TopicsConfigFileUnreadable).
	Directory bool

	// Data is the file's bytes when neither Absent nor Directory.
	Data []byte

	// Want is the caps the loader yields for a valid variant; zero for
	// an invalid one.
	Want TopicsCaps

	// Problem is the problem kind the loader reports; zero for a valid
	// variant.
	Problem config.TopicsConfigProblem

	// Key is the schema key the loader reports with Problem; empty when
	// none applies.
	Key string

	// Line is the 1-based line the loader reports with Problem; 0 when
	// none applies.
	Line int

	// Planted lists distinctive values in Data that no error text may
	// contain.
	Planted []string
}

// Valid reports whether the loader accepts the fixture.
func (f TopicsConfigFixture) Valid() bool { return f.Problem == 0 }

// WriteTo puts the fixture into stateDir at config.TopicsConfigPath,
// replacing whatever is there: the file is written atomically, or
// removed (Absent), or replaced by an empty directory (Directory).
func (f TopicsConfigFixture) WriteTo(stateDir string) error {
	path := config.TopicsConfigPath(stateDir)
	if err := os.RemoveAll(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("testkit: remove %q: %w", path, err)
	}
	switch {
	case f.Absent:
		return nil
	case f.Directory:
		if err := os.Mkdir(path, 0o700); err != nil {
			return fmt.Errorf("testkit: create directory %q: %w", path, err)
		}
		return nil
	}
	if err := WriteFileAtomic(path, f.Data, 0o600); err != nil {
		return fmt.Errorf("testkit: write %q: %w", path, err)
	}
	return nil
}

// Write is WriteTo, failing tb on an error.
func (f TopicsConfigFixture) Write(tb testing.TB, stateDir string) {
	tb.Helper()
	if err := f.WriteTo(stateDir); err != nil {
		tb.Fatalf("testkit: topics config fixture %q: %v", f.Name, err)
	}
}

// ---------------------------------------------------------------------
// Planted values
// ---------------------------------------------------------------------

// topicsPlantStem starts every planted name. It is registered in the
// deny-set, so it covers every name built on it.
const topicsPlantStem = "gnomon"

// Planted names.
const (
	// TopicsPlantUnknownKey is a root key the schema does not list.
	TopicsPlantUnknownKey = topicsPlantStem + "_cap"
	// TopicsPlantOtherUnknownKey is a second unknown root key.
	TopicsPlantOtherUnknownKey = topicsPlantStem + "_limit"
	// TopicsPlantNestedKey is a key inside a cap's (mapping) value.
	TopicsPlantNestedKey = topicsPlantStem + "_inner"
	// TopicsPlantScalarRoot is a root that is a string, not a mapping.
	TopicsPlantScalarRoot = topicsPlantStem + "-root"
	// TopicsPlantUnterminated opens a double-quoted scalar that never
	// closes.
	TopicsPlantUnterminated = topicsPlantStem + "-unterminated"
	// TopicsPlantComment is the text of the comments-only variant.
	TopicsPlantComment = topicsPlantStem + " comment"
)

// Planted numbers. The five caps are valid together (the two byte caps
// within the sum rule), and each differs from its default. The 5-digit
// ones and TopicsPlantHugeDecimal are in the deny-set; the two byte
// caps, which the sum rule keeps to 4 digits, are not, because a 4-digit
// string turns up by chance in timestamps and IDs.
const (
	TopicsPlantMaxTopics       int64 = 48271
	TopicsPlantMaxValues       int64 = 69317
	TopicsPlantMaxStorageBytes int64 = 27183
	TopicsPlantMaxValueBytes   int64 = 4733
	TopicsPlantMaxKeyBytes     int64 = 1583

	// TopicsPlantDigits are the digits every wrong-type spelling is
	// built on.
	TopicsPlantDigits = "16180"

	// TopicsPlantHugeDecimal is a decimal beyond the unsigned 64-bit
	// range.
	TopicsPlantHugeDecimal = "57721566490153286060651209008240243"
)

// TopicsConfigPlantedCaps returns the five planted caps.
func TopicsConfigPlantedCaps() TopicsCaps {
	return TopicsCaps{
		MaxTopics:       TopicsPlantMaxTopics,
		MaxValues:       TopicsPlantMaxValues,
		MaxStorageBytes: TopicsPlantMaxStorageBytes,
		MaxValueBytes:   TopicsPlantMaxValueBytes,
		MaxKeyBytes:     TopicsPlantMaxKeyBytes,
	}
}

// AllTopicsConfigFixtureLiterals enumerates the distinctive planted
// literals for the SR-10.1 deny-set: the stem every planted name
// carries and the distinctive planted numbers.
var AllTopicsConfigFixtureLiterals = []string{
	topicsPlantStem,
	strconv.FormatInt(TopicsPlantMaxTopics, 10),
	strconv.FormatInt(TopicsPlantMaxValues, 10),
	strconv.FormatInt(TopicsPlantMaxStorageBytes, 10),
	TopicsPlantDigits,
	TopicsPlantHugeDecimal,
}

// ---------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------

// topicsLine is one line of a rendered file. at marks the line the
// loader reports the fixture's problem at.
type topicsLine struct {
	text string
	at   bool
}

// topicsLn is a line; topicsLnAt is the line the problem is reported
// at.
func topicsLn(text string) topicsLine   { return topicsLine{text: text} }
func topicsLnAt(text string) topicsLine { return topicsLine{text: text, at: true} }

// topicsKV renders a root line `key: value`, or `key:` for an empty
// value.
func topicsKV(key, value string) string {
	if value == "" {
		return key + ":"
	}
	return key + ": " + value
}

// topicsInt renders a whole number.
func topicsInt(n int64) string { return strconv.FormatInt(n, 10) }

// topicsDoc renders lines, each ended by a newline, and returns the
// 1-based number of the marked line (0 when none is marked).
func topicsDoc(lines ...topicsLine) ([]byte, int) {
	var b strings.Builder
	at := 0
	for i, l := range lines {
		b.WriteString(l.text + "\n")
		if l.at {
			at = i + 1
		}
	}
	return []byte(b.String()), at
}

// topicsValid is a valid variant rendered from lines.
func topicsValid(name string, want TopicsCaps, lines ...topicsLine) TopicsConfigFixture {
	data, _ := topicsDoc(lines...)
	return TopicsConfigFixture{Name: name, Data: data, Want: want}
}

// topicsInvalid is an invalid variant rendered from lines; its line is
// the marked one.
func topicsInvalid(name string, problem config.TopicsConfigProblem, key string, planted []string, lines ...topicsLine) TopicsConfigFixture {
	data, at := topicsDoc(lines...)
	return TopicsConfigFixture{Name: name, Data: data, Problem: problem, Key: key, Line: at, Planted: planted}
}

// topicsPlanted lists the decimal forms of planted numbers.
func topicsPlanted(ns ...int64) []string {
	out := make([]string, 0, len(ns))
	for _, n := range ns {
		out = append(out, topicsInt(n))
	}
	return out
}

// Derived sizes. B and the overhead are core's; the key and value
// defaults are the documented ones.
const (
	// topicsOverBound is a single term above B.
	topicsOverBound int64 = core.TopicEmbeddingBound + 1
	// topicsLargestValueBytes is the largest max_value_bytes valid
	// beside the default max_key_bytes (256 + 7,680).
	topicsLargestValueBytes = core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - TopicsConfigDefaultMaxKeyBytes
	// topicsLargestKeyBytes is the largest max_key_bytes valid beside
	// the default max_value_bytes.
	topicsLargestKeyBytes = core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - TopicsConfigDefaultMaxValueBytes
	// topicsValueBytesWithoutOverhead is a max_value_bytes over B
	// beside the default max_key_bytes even without the overhead
	// (256 + 7,745).
	topicsValueBytesWithoutOverhead = core.TopicEmbeddingBound - TopicsConfigDefaultMaxKeyBytes + 1
	// topicsHalfOverflow is a byte cap within the signed 64-bit range
	// whose double is not: two of them overflow a plain int64 sum.
	topicsHalfOverflow int64 = 1 << 62
)

// Whole-number spellings at the signed 64-bit edge.
var (
	// topicsInt64MaxPlusOne is the largest signed 64-bit integer plus
	// one.
	topicsInt64MaxPlusOne = strconv.FormatUint(uint64(math.MaxInt64)+1, 10)
	// topicsBelowInt64Min is one below the smallest signed 64-bit
	// integer.
	topicsBelowInt64Min = "-" + strconv.FormatUint(uint64(math.MaxInt64)+2, 10)
)

// ---------------------------------------------------------------------
// Valid variants
// ---------------------------------------------------------------------

// TopicsConfigAbsent is no topics.yaml: every default.
func TopicsConfigAbsent() TopicsConfigFixture {
	return TopicsConfigFixture{Name: "absent", Absent: true, Want: TopicsConfigDefaults()}
}

// TopicsConfigEmpty is a present, empty file: every default.
func TopicsConfigEmpty() TopicsConfigFixture {
	return TopicsConfigFixture{Name: "empty", Data: []byte{}, Want: TopicsConfigDefaults()}
}

// TopicsConfigWhitespaceOnly is a file of spaces and blank lines: every
// default.
func TopicsConfigWhitespaceOnly() TopicsConfigFixture {
	return topicsValid("whitespace-only", TopicsConfigDefaults(), topicsLn("   "), topicsLn(""), topicsLn("  "))
}

// TopicsConfigCommentsOnly is a file of comments: every default.
func TopicsConfigCommentsOnly() TopicsConfigFixture {
	return topicsValid("comments-only", TopicsConfigDefaults(),
		topicsLn("# "+TopicsPlantComment), topicsLn(""), topicsLn("  # "+topicsKV(TopicsConfigKeyMaxTopics, topicsInt(TopicsPlantMaxTopics))))
}

// TopicsConfigNullDocument is a file holding only a YAML null: every
// default.
func TopicsConfigNullDocument() TopicsConfigFixture {
	return topicsValid("null-document", TopicsConfigDefaults(), topicsLn("null"))
}

// TopicsConfigWith is a valid file writing only the caps spec sets.
func TopicsConfigWith(spec TopicsCapsSpec) TopicsConfigFixture {
	var set []string
	for i, key := range TopicsConfigKeys() {
		if spec.set()[i] != nil {
			set = append(set, key)
		}
	}
	name := "with-" + strings.Join(set, "+")
	if len(set) == 0 {
		name = "with-nothing"
	}
	return TopicsConfigFixture{Name: name, Data: spec.Render(), Want: spec.Effective()}
}

// topicsSpecOf returns a spec setting every cap of caps.
func topicsSpecOf(caps TopicsCaps) TopicsCapsSpec {
	return TopicsCapsSpec{
		MaxTopics:       TopicsCap(caps.MaxTopics),
		MaxValues:       TopicsCap(caps.MaxValues),
		MaxStorageBytes: TopicsCap(caps.MaxStorageBytes),
		MaxValueBytes:   TopicsCap(caps.MaxValueBytes),
		MaxKeyBytes:     TopicsCap(caps.MaxKeyBytes),
	}
}

// TopicsConfigAllPlanted sets all five caps to their planted values.
func TopicsConfigAllPlanted() TopicsConfigFixture {
	f := TopicsConfigWith(topicsSpecOf(TopicsConfigPlantedCaps()))
	f.Name = "all-five-keys"
	return f
}

// TopicsConfigOnlyKey sets key alone, to its planted value; every other
// cap keeps its default.
func TopicsConfigOnlyKey(key string) TopicsConfigFixture {
	n := TopicsConfigPlantedCaps().Cap(key)
	return topicsValid("only-"+key, TopicsConfigDefaults().With(key, n), topicsLn(topicsKV(key, topicsInt(n))))
}

// TopicsConfigSignedPositive writes max_topics with a leading '+'.
func TopicsConfigSignedPositive() TopicsConfigFixture {
	return topicsValid("signed-positive", TopicsConfigDefaults().With(TopicsConfigKeyMaxTopics, TopicsPlantMaxTopics),
		topicsLn(topicsKV(TopicsConfigKeyMaxTopics, "+"+topicsInt(TopicsPlantMaxTopics))))
}

// TopicsConfigInt64Max sets max_storage_bytes, a cap outside the sum
// rule, to the largest signed 64-bit integer.
func TopicsConfigInt64Max() TopicsConfigFixture {
	return topicsValid("int64-max", TopicsConfigDefaults().With(TopicsConfigKeyMaxStorageBytes, math.MaxInt64),
		topicsLn(topicsKV(TopicsConfigKeyMaxStorageBytes, topicsInt(math.MaxInt64))))
}

// AllTopicsConfigValidFixtures returns every valid variant: the empty
// forms, each key alone, all five keys, the signed and int64-max
// spellings, the sum rule's valid boundary cases and the CE-15 valid
// scenarios.
func AllTopicsConfigValidFixtures() []TopicsConfigFixture {
	out := []TopicsConfigFixture{
		TopicsConfigAbsent(),
		TopicsConfigEmpty(),
		TopicsConfigWhitespaceOnly(),
		TopicsConfigCommentsOnly(),
		TopicsConfigNullDocument(),
		TopicsConfigWith(TopicsCapsSpec{}),
	}
	for _, key := range TopicsConfigKeys() {
		out = append(out, TopicsConfigOnlyKey(key))
	}
	out = append(out, TopicsConfigAllPlanted(), TopicsConfigSignedPositive(), TopicsConfigInt64Max())
	for _, f := range append(TopicsConfigSumRuleFixtures(), TopicsConfigCE15Scenarios()...) {
		if f.Valid() {
			out = append(out, f)
		}
	}
	return out
}

// ---------------------------------------------------------------------
// Invalid variants, one per class (SR-4.1)
// ---------------------------------------------------------------------

// topicsValidLine is a valid max_topics line, so an invalid variant
// holds valid content beside its problem.
func topicsValidLine() topicsLine {
	return topicsLn(topicsKV(TopicsConfigKeyMaxTopics, topicsInt(TopicsPlantMaxTopics)))
}

// TopicsConfigInvalidUnreadable is a topics.yaml that is a directory.
func TopicsConfigInvalidUnreadable() TopicsConfigFixture {
	return TopicsConfigFixture{Name: "unreadable", Directory: true, Problem: config.TopicsConfigFileUnreadable}
}

// TopicsConfigInvalidUnparsable has a double-quoted value that never
// closes.
func TopicsConfigInvalidUnparsable() TopicsConfigFixture {
	return topicsInvalid("unparsable", config.TopicsConfigUnparsable, "",
		[]string{TopicsPlantUnterminated, topicsInt(TopicsPlantMaxTopics)},
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValues, `"`+TopicsPlantUnterminated)))
}

// TopicsConfigInvalidRepeatedKey sets max_topics twice: not parsable,
// at the repeat's line, with no key.
func TopicsConfigInvalidRepeatedKey() TopicsConfigFixture {
	return topicsInvalid("repeated-key", config.TopicsConfigUnparsable, "",
		topicsPlanted(TopicsPlantMaxTopics, TopicsPlantMaxValues),
		topicsValidLine(),
		topicsLn(topicsKV(TopicsConfigKeyMaxValues, topicsInt(TopicsPlantMaxValues))),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxTopics, topicsInt(TopicsPlantMaxValues))))
}

// TopicsConfigInvalidUnknownKey has a root key the schema does not
// list: reported by line, never by name.
func TopicsConfigInvalidUnknownKey() TopicsConfigFixture {
	return topicsInvalid("unknown-key", config.TopicsConfigUnknownKey, "",
		[]string{TopicsPlantUnknownKey, topicsInt(TopicsPlantMaxValues)},
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsPlantUnknownKey, topicsInt(TopicsPlantMaxValues))))
}

// TopicsConfigInvalidRootNotMapping has a list as its root.
func TopicsConfigInvalidRootNotMapping() TopicsConfigFixture {
	return topicsInvalid("root-not-a-mapping", config.TopicsConfigWrongType, "",
		[]string{TopicsPlantDigits},
		topicsLnAt("- "+TopicsPlantDigits), topicsLn("- "+TopicsPlantDigits))
}

// TopicsConfigInvalidWrongType has a float max_values.
func TopicsConfigInvalidWrongType() TopicsConfigFixture {
	return topicsInvalid("wrong-type", config.TopicsConfigWrongType, TopicsConfigKeyMaxValues,
		[]string{TopicsPlantDigits},
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValues, TopicsPlantDigits+".5")))
}

// TopicsConfigInvalidEmptyValue has max_values with no value.
func TopicsConfigInvalidEmptyValue() TopicsConfigFixture {
	return topicsInvalid("empty-value", config.TopicsConfigEmptyValue, TopicsConfigKeyMaxValues,
		topicsPlanted(TopicsPlantMaxTopics),
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValues, "")))
}

// TopicsConfigInvalidTooLarge has a max_storage_bytes beyond the
// unsigned 64-bit range.
func TopicsConfigInvalidTooLarge() TopicsConfigFixture {
	return topicsInvalid("too-large", config.TopicsConfigTooLarge, TopicsConfigKeyMaxStorageBytes,
		[]string{TopicsPlantHugeDecimal, topicsInt(TopicsPlantMaxTopics)},
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxStorageBytes, TopicsPlantHugeDecimal)))
}

// TopicsConfigInvalidNotPositive has a negative max_values.
func TopicsConfigInvalidNotPositive() TopicsConfigFixture {
	return topicsInvalid("not-positive", config.TopicsConfigNotPositive, TopicsConfigKeyMaxValues,
		topicsPlanted(TopicsPlantMaxValues, TopicsPlantMaxTopics),
		topicsValidLine(),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValues, "-"+topicsInt(TopicsPlantMaxValues))))
}

// TopicsConfigInvalidOverEmbeddingBound sets the planted max_key_bytes
// and a max_value_bytes one byte over the bound beside it: the sum
// rule, at max_value_bytes's line (the later of the two), with no key.
func TopicsConfigInvalidOverEmbeddingBound() TopicsConfigFixture {
	over := core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - TopicsPlantMaxKeyBytes + 1
	return topicsInvalid("over-embedding-bound", config.TopicsConfigOverEmbeddingBound, "",
		topicsPlanted(TopicsPlantMaxTopics),
		topicsValidLine(),
		topicsLn(topicsKV(TopicsConfigKeyMaxKeyBytes, topicsInt(TopicsPlantMaxKeyBytes))),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValueBytes, topicsInt(over))))
}

// TopicsConfigInvalidSumOverflow sets both byte caps within the signed
// 64-bit range but with a sum outside it, so only an overflow-safe sum
// reports the sum rule.
func TopicsConfigInvalidSumOverflow() TopicsConfigFixture {
	return topicsInvalid("sum-overflow", config.TopicsConfigOverEmbeddingBound, "", nil,
		topicsLn(topicsKV(TopicsConfigKeyMaxValueBytes, topicsInt(topicsHalfOverflow))),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxKeyBytes, topicsInt(topicsHalfOverflow))))
}

// AllTopicsConfigInvalidFixtures returns one variant per SR-4.1 class
// (a repeated key and a root that is not a mapping each with their
// own), and the overflowing sum, in precedence order.
func AllTopicsConfigInvalidFixtures() []TopicsConfigFixture {
	return []TopicsConfigFixture{
		TopicsConfigInvalidUnreadable(),
		TopicsConfigInvalidUnparsable(),
		TopicsConfigInvalidRepeatedKey(),
		TopicsConfigInvalidUnknownKey(),
		TopicsConfigInvalidRootNotMapping(),
		TopicsConfigInvalidWrongType(),
		TopicsConfigInvalidEmptyValue(),
		TopicsConfigInvalidTooLarge(),
		TopicsConfigInvalidNotPositive(),
		TopicsConfigInvalidOverEmbeddingBound(),
		TopicsConfigInvalidSumOverflow(),
	}
}

// ---------------------------------------------------------------------
// Named spellings
// ---------------------------------------------------------------------

// topicsSpelling is a file whose second line sets key to value, after a
// valid line; the problem is at the value's line.
func topicsSpelling(name string, problem config.TopicsConfigProblem, key, value string, planted ...string) TopicsConfigFixture {
	return topicsInvalid(name, problem, key, append(planted, topicsInt(TopicsPlantMaxTopics)),
		topicsValidLine(), topicsLnAt(topicsKV(key, value)))
}

// topicsSpellingKey rotates the spellings over the four keys after
// max_topics (which holds the valid line), so every key is reported.
func topicsSpellingKey(i int) string {
	keys := TopicsConfigKeys()[1:]
	return keys[i%len(keys)]
}

// TopicsConfigWrongTypeSpellings returns a cap spelled in each way that
// is not a whole number, and a root that is a list or a scalar. Each is
// value of the wrong type, at the value's line.
func TopicsConfigWrongTypeSpellings() []TopicsConfigFixture {
	d := TopicsPlantDigits
	values := []struct{ name, value string }{
		{"quoted-number", strconv.Quote(d)},
		{"single-quoted-number", "'" + d + "'"},
		{"quoted-negative", strconv.Quote("-" + d)},
		{"float", d + ".0"},
		{"exponent", d + "e3"},
		{"hex", "0x" + d},
		{"negative-hex", "-0x" + d},
		{"octal", "0o1617"},
		{"binary", "0b1011"},
		{"underscored", d[:2] + "_" + d[2:]},
		{"leading-zero", "0" + d},
		{"double-zero", "00"},
		{"tagged-integer", "!!int " + d},
		{"boolean", strconv.FormatBool(true)},
		{"infinity", ".inf"},
		{"flow-list", "[" + d + "]"},
		{"flow-mapping", "{" + topicsKV(TopicsPlantNestedKey, d) + "}"},
	}
	out := make([]TopicsConfigFixture, 0, len(values)+4)
	for i, v := range values {
		var planted []string
		for _, p := range []string{d, TopicsPlantNestedKey} {
			if strings.Contains(v.value, p) {
				planted = append(planted, p)
			}
		}
		out = append(out, topicsSpelling("wrong-type-"+v.name, config.TopicsConfigWrongType, topicsSpellingKey(i), v.value, planted...))
	}
	// Block forms: the line the value starts on is reported (a block
	// list's or mapping's first entry, a block scalar's indicator).
	out = append(out,
		topicsInvalid("wrong-type-block-list", config.TopicsConfigWrongType, TopicsConfigKeyMaxValues,
			[]string{d, topicsInt(TopicsPlantMaxTopics)},
			topicsValidLine(), topicsLn(topicsKV(TopicsConfigKeyMaxValues, "")), topicsLnAt("  - "+d)),
		topicsInvalid("wrong-type-block-scalar", config.TopicsConfigWrongType, TopicsConfigKeyMaxStorageBytes,
			[]string{d, topicsInt(TopicsPlantMaxTopics)},
			topicsValidLine(), topicsLnAt(topicsKV(TopicsConfigKeyMaxStorageBytes, "|-")), topicsLn("  "+d)),
		topicsInvalid("wrong-type-block-mapping", config.TopicsConfigWrongType, TopicsConfigKeyMaxKeyBytes,
			[]string{TopicsPlantNestedKey, d, topicsInt(TopicsPlantMaxTopics)},
			topicsValidLine(), topicsLn(topicsKV(TopicsConfigKeyMaxKeyBytes, "")), topicsLnAt("  "+topicsKV(TopicsPlantNestedKey, d))),
		topicsInvalid("wrong-type-list-root", config.TopicsConfigWrongType, "",
			[]string{d}, topicsLn("# "+TopicsPlantComment), topicsLnAt("- "+topicsKV(TopicsConfigKeyMaxTopics, d))),
		topicsInvalid("wrong-type-scalar-root", config.TopicsConfigWrongType, "",
			[]string{TopicsPlantScalarRoot}, topicsLnAt(TopicsPlantScalarRoot)),
	)
	return out
}

// TopicsConfigEmptyValueSpellings returns a cap with no value in each
// spelling: a bare key, null, ~, an empty and a blank quoted string,
// and a null on the line after the key. Each is empty value, at the
// key's line.
func TopicsConfigEmptyValueSpellings() []TopicsConfigFixture {
	values := []struct{ name, value string }{
		{"bare-key", ""},
		{"null", "null"},
		{"tilde", "~"},
		{"quoted-empty", `""`},
		{"single-quoted-empty", "''"},
		{"quoted-blank", strconv.Quote("   ")},
	}
	out := make([]TopicsConfigFixture, 0, len(values)+1)
	for i, v := range values {
		out = append(out, topicsSpelling("empty-value-"+v.name, config.TopicsConfigEmptyValue, topicsSpellingKey(i), v.value))
	}
	out = append(out, topicsInvalid("empty-value-null-next-line", config.TopicsConfigEmptyValue, TopicsConfigKeyMaxStorageBytes,
		topicsPlanted(TopicsPlantMaxTopics),
		topicsValidLine(), topicsLnAt(topicsKV(TopicsConfigKeyMaxStorageBytes, "")), topicsLn("  null")))
	return out
}

// TopicsConfigNotPositiveSpellings returns a cap at or below zero in
// each spelling: zero, signed zeros, a negative, the smallest signed
// 64-bit integer, and negatives below the signed and unsigned 64-bit
// ranges. Each is not positive, at the value's line, whatever its size.
func TopicsConfigNotPositiveSpellings() []TopicsConfigFixture {
	values := []struct{ name, value string }{
		{"zero", "0"},
		{"minus-zero", "-0"},
		{"plus-zero", "+0"},
		{"negative", "-" + topicsInt(TopicsPlantMaxValues)},
		{"int64-min", topicsInt(math.MinInt64)},
		{"below-int64-min", topicsBelowInt64Min},
		{"negative-huge", "-" + TopicsPlantHugeDecimal},
	}
	out := make([]TopicsConfigFixture, 0, len(values))
	for i, v := range values {
		out = append(out, topicsSpelling("not-positive-"+v.name, config.TopicsConfigNotPositive, topicsSpellingKey(i), v.value,
			strings.TrimLeft(v.value, "+-")))
	}
	// Leave out the planted "0": every line number holds digits.
	for i := range out[:3] {
		out[i].Planted = topicsPlanted(TopicsPlantMaxTopics)
	}
	return out
}

// TopicsConfigTooLargeSpellings returns a whole number above the
// largest signed 64-bit integer: one above it, signed and unsigned,
// and a decimal beyond the unsigned 64-bit range. Each is whole number
// too large, at the value's line.
func TopicsConfigTooLargeSpellings() []TopicsConfigFixture {
	return []TopicsConfigFixture{
		topicsSpelling("too-large-int64-max-plus-one", config.TopicsConfigTooLarge, TopicsConfigKeyMaxValues, topicsInt64MaxPlusOne, topicsInt64MaxPlusOne),
		topicsSpelling("too-large-signed-int64-max-plus-one", config.TopicsConfigTooLarge, TopicsConfigKeyMaxValueBytes, "+"+topicsInt64MaxPlusOne, topicsInt64MaxPlusOne),
		topicsSpelling("too-large-beyond-uint64", config.TopicsConfigTooLarge, TopicsConfigKeyMaxKeyBytes, TopicsPlantHugeDecimal, TopicsPlantHugeDecimal),
	}
}

// TopicsConfigUnparsableSpellings returns the files that are not one
// YAML document: a second document (at its "---" line), a key repeated
// inside a cap's mapping value (reported with the cap's key, at the
// repeat's line), and bytes that are not UTF-8 (no line: the parser
// names none, so the error line has no parenthetical).
func TopicsConfigUnparsableSpellings() []TopicsConfigFixture {
	return []TopicsConfigFixture{
		topicsInvalid("unparsable-two-documents", config.TopicsConfigUnparsable, "",
			topicsPlanted(TopicsPlantMaxTopics, TopicsPlantMaxValues),
			topicsValidLine(), topicsLnAt("---"), topicsLn(topicsKV(TopicsConfigKeyMaxValues, topicsInt(TopicsPlantMaxValues)))),
		topicsInvalid("unparsable-repeated-nested-key", config.TopicsConfigUnparsable, TopicsConfigKeyMaxValues,
			[]string{TopicsPlantNestedKey, TopicsPlantDigits},
			topicsLn(topicsKV(TopicsConfigKeyMaxValues, "")),
			topicsLn("  "+topicsKV(TopicsPlantNestedKey, TopicsPlantDigits)),
			topicsLnAt("  "+topicsKV(TopicsPlantNestedKey, TopicsPlantDigits))),
		topicsInvalid("unparsable-not-utf8", config.TopicsConfigUnparsable, "",
			topicsPlanted(TopicsPlantMaxTopics),
			topicsValidLine(), topicsLn(topicsKV(TopicsConfigKeyMaxValues, "\xff\xfe"))),
	}
}

// ---------------------------------------------------------------------
// Precedence
// ---------------------------------------------------------------------

// Lines of each class at a cap, for the precedence variants. Each
// class's line comes last in its file, after every lower class, so
// position alone would pick a lower one.
func topicsWrongTypeLine(key string) topicsLine {
	return topicsLn(topicsKV(key, strconv.FormatBool(true)))
}
func topicsEmptyLine(key string) topicsLine { return topicsLn(topicsKV(key, "")) }
func topicsTooLargeLine(key string) topicsLine {
	return topicsLn(topicsKV(key, TopicsPlantHugeDecimal))
}
func topicsNotPositiveLine(key string) topicsLine { return topicsLn(topicsKV(key, "0")) }

// topicsSumBreakingLine sets max_value_bytes above B, which breaks the
// sum rule if nothing else is wrong.
func topicsSumBreakingLine() topicsLine {
	return topicsLn(topicsKV(TopicsConfigKeyMaxValueBytes, topicsInt(topicsOverBound)))
}

// topicsMarked returns l as the reported line.
func topicsMarked(l topicsLine) topicsLine { l.at = true; return l }

// TopicsConfigPrecedenceFixtures returns, for each class from not
// parsable down to not positive, a file that also holds every lower
// class that can share a file with it, the higher class last. Each
// reports the higher class. (An unreadable file holds nothing else,
// and the sum rule is the lowest class.)
func TopicsConfigPrecedenceFixtures() []TopicsConfigFixture {
	planted := []string{TopicsPlantHugeDecimal}
	return []TopicsConfigFixture{
		topicsInvalid("repeated-key-over-every-lower-class", config.TopicsConfigUnparsable, "",
			append(planted, TopicsPlantUnknownKey, TopicsPlantDigits),
			topicsWrongTypeLine(TopicsConfigKeyMaxTopics),
			topicsEmptyLine(TopicsConfigKeyMaxValues),
			topicsTooLargeLine(TopicsConfigKeyMaxStorageBytes),
			topicsNotPositiveLine(TopicsConfigKeyMaxKeyBytes),
			topicsSumBreakingLine(),
			topicsLn(topicsKV(TopicsPlantUnknownKey, TopicsPlantDigits)),
			topicsLnAt(topicsKV(TopicsConfigKeyMaxValues, TopicsPlantDigits))),
		topicsInvalid("unknown-key-over-every-lower-class", config.TopicsConfigUnknownKey, "",
			append(planted, TopicsPlantUnknownKey, TopicsPlantDigits),
			topicsWrongTypeLine(TopicsConfigKeyMaxTopics),
			topicsEmptyLine(TopicsConfigKeyMaxValues),
			topicsTooLargeLine(TopicsConfigKeyMaxStorageBytes),
			topicsNotPositiveLine(TopicsConfigKeyMaxKeyBytes),
			topicsSumBreakingLine(),
			topicsLnAt(topicsKV(TopicsPlantUnknownKey, TopicsPlantDigits))),
		topicsInvalid("wrong-type-over-every-lower-class", config.TopicsConfigWrongType, TopicsConfigKeyMaxTopics,
			planted,
			topicsEmptyLine(TopicsConfigKeyMaxValues),
			topicsTooLargeLine(TopicsConfigKeyMaxStorageBytes),
			topicsNotPositiveLine(TopicsConfigKeyMaxKeyBytes),
			topicsSumBreakingLine(),
			topicsMarked(topicsWrongTypeLine(TopicsConfigKeyMaxTopics))),
		topicsInvalid("empty-value-over-every-lower-class", config.TopicsConfigEmptyValue, TopicsConfigKeyMaxValues,
			planted,
			topicsTooLargeLine(TopicsConfigKeyMaxStorageBytes),
			topicsNotPositiveLine(TopicsConfigKeyMaxKeyBytes),
			topicsSumBreakingLine(),
			topicsMarked(topicsEmptyLine(TopicsConfigKeyMaxValues))),
		topicsInvalid("too-large-over-every-lower-class", config.TopicsConfigTooLarge, TopicsConfigKeyMaxStorageBytes,
			planted,
			topicsNotPositiveLine(TopicsConfigKeyMaxKeyBytes),
			topicsSumBreakingLine(),
			topicsMarked(topicsTooLargeLine(TopicsConfigKeyMaxStorageBytes))),
		topicsInvalid("not-positive-over-sum-rule", config.TopicsConfigNotPositive, TopicsConfigKeyMaxTopics,
			nil,
			topicsSumBreakingLine(),
			topicsMarked(topicsNotPositiveLine(TopicsConfigKeyMaxTopics))),
	}
}

// TopicsConfigSameClassFixtures returns files with two problems of one
// class at different positions. Each reports the earlier one, whatever
// the schema order of the keys: by line, then, on one line, by column.
func TopicsConfigSameClassFixtures() []TopicsConfigFixture {
	return []TopicsConfigFixture{
		topicsInvalid("two-wrong-types-earlier-line", config.TopicsConfigWrongType, TopicsConfigKeyMaxKeyBytes, nil,
			topicsMarked(topicsWrongTypeLine(TopicsConfigKeyMaxKeyBytes)),
			topicsWrongTypeLine(TopicsConfigKeyMaxTopics)),
		topicsInvalid("two-wrong-types-one-line", config.TopicsConfigWrongType, TopicsConfigKeyMaxStorageBytes, nil,
			topicsLnAt("{"+topicsKV(TopicsConfigKeyMaxStorageBytes, strconv.FormatBool(true))+", "+
				topicsKV(TopicsConfigKeyMaxTopics, strconv.FormatBool(false))+"}")),
		topicsInvalid("two-unknown-keys-earlier-line", config.TopicsConfigUnknownKey, "",
			[]string{TopicsPlantUnknownKey, TopicsPlantOtherUnknownKey, TopicsPlantDigits},
			topicsValidLine(),
			topicsLnAt(topicsKV(TopicsPlantOtherUnknownKey, TopicsPlantDigits)),
			topicsLn(topicsKV(TopicsPlantUnknownKey, TopicsPlantDigits))),
		topicsInvalid("two-empty-values-earlier-line", config.TopicsConfigEmptyValue, TopicsConfigKeyMaxValueBytes, nil,
			topicsLn("# "+TopicsPlantComment),
			topicsMarked(topicsEmptyLine(TopicsConfigKeyMaxValueBytes)),
			topicsEmptyLine(TopicsConfigKeyMaxValues)),
		topicsInvalid("two-too-large-earlier-line", config.TopicsConfigTooLarge, TopicsConfigKeyMaxValues,
			[]string{TopicsPlantHugeDecimal},
			topicsMarked(topicsTooLargeLine(TopicsConfigKeyMaxValues)),
			topicsTooLargeLine(TopicsConfigKeyMaxTopics)),
		topicsInvalid("two-not-positive-earlier-line", config.TopicsConfigNotPositive, TopicsConfigKeyMaxValueBytes,
			topicsPlanted(TopicsPlantMaxValues),
			topicsLnAt(topicsKV(TopicsConfigKeyMaxValueBytes, "-"+topicsInt(TopicsPlantMaxValues))),
			topicsNotPositiveLine(TopicsConfigKeyMaxTopics)),
	}
}

// ---------------------------------------------------------------------
// The sum rule (SR-4.1 class 8, SR-4.4)
// ---------------------------------------------------------------------

// TopicsConfigSumRuleFixtures returns the sum rule's cases. Invalid
// ones report the sum rule with no key, at the line of whichever byte
// cap the file sets later:
//
//   - one byte over with max_key_bytes first, and with max_value_bytes
//     first (the later key's line either way);
//   - each byte cap set alone one byte over beside the other's default
//     (the unset cap counts at its default), and the same cap at the
//     exact boundary (valid);
//   - a single term above B beside the other cap's default, for each
//     cap;
//   - max_value_bytes at the largest signed 64-bit integer beside the
//     default max_key_bytes;
//   - both caps within the signed 64-bit range with a sum outside it
//     (TopicsConfigInvalidSumOverflow).
func TopicsConfigSumRuleFixtures() []TopicsConfigFixture {
	sum := func(name string, lines ...topicsLine) TopicsConfigFixture {
		return topicsInvalid(name, config.TopicsConfigOverEmbeddingBound, "", topicsPlanted(TopicsPlantMaxTopics), lines...)
	}
	keyLine := func(n int64) topicsLine { return topicsLn(topicsKV(TopicsConfigKeyMaxKeyBytes, topicsInt(n))) }
	valueLine := func(n int64) topicsLine { return topicsLn(topicsKV(TopicsConfigKeyMaxValueBytes, topicsInt(n))) }
	defaults := TopicsConfigDefaults()
	return []TopicsConfigFixture{
		sum("sum-key-then-value", keyLine(TopicsConfigDefaultMaxKeyBytes), topicsValidLine(), topicsMarked(valueLine(topicsLargestValueBytes+1))),
		sum("sum-value-then-key", valueLine(topicsLargestValueBytes+1), topicsValidLine(), topicsMarked(keyLine(TopicsConfigDefaultMaxKeyBytes))),
		sum("sum-value-alone-one-over", topicsValidLine(), topicsMarked(valueLine(topicsLargestValueBytes+1))),
		topicsValid("sum-value-alone-at-bound", defaults.With(TopicsConfigKeyMaxValueBytes, topicsLargestValueBytes),
			valueLine(topicsLargestValueBytes)),
		sum("sum-key-alone-one-over", topicsValidLine(), topicsMarked(keyLine(topicsLargestKeyBytes+1))),
		topicsValid("sum-key-alone-at-bound", defaults.With(TopicsConfigKeyMaxKeyBytes, topicsLargestKeyBytes),
			keyLine(topicsLargestKeyBytes)),
		sum("sum-key-above-bound-alone", topicsValidLine(), topicsMarked(keyLine(topicsOverBound))),
		sum("sum-value-above-bound-alone", topicsValidLine(), topicsMarked(valueLine(topicsOverBound))),
		sum("sum-value-int64-max", topicsValidLine(), topicsMarked(valueLine(math.MaxInt64))),
		TopicsConfigInvalidSumOverflow(),
	}
}

// ---------------------------------------------------------------------
// CE-15 cap-setting scenarios
// ---------------------------------------------------------------------

// TopicsConfigCE15DefaultCaps writes every cap at its documented
// default: valid.
func TopicsConfigCE15DefaultCaps() TopicsConfigFixture {
	f := TopicsConfigWith(topicsSpecOf(TopicsConfigDefaults()))
	f.Name = "ce15-default-caps"
	return f
}

// topicsCE15ByteCaps writes the default max_key_bytes and then
// valueBytes; an invalid one breaks the sum rule at the second line.
func topicsCE15ByteCaps(name string, valueBytes int64, valid bool) TopicsConfigFixture {
	lines := []topicsLine{
		topicsLn(topicsKV(TopicsConfigKeyMaxKeyBytes, topicsInt(TopicsConfigDefaultMaxKeyBytes))),
		topicsLnAt(topicsKV(TopicsConfigKeyMaxValueBytes, topicsInt(valueBytes))),
	}
	if valid {
		return topicsValid(name, TopicsConfigDefaults().With(TopicsConfigKeyMaxValueBytes, valueBytes), lines...)
	}
	return topicsInvalid(name, config.TopicsConfigOverEmbeddingBound, "", nil, lines...)
}

// TopicsConfigCE15LargestValueBytes is the largest valid max_value_bytes
// beside the default max_key_bytes (256 + 7,680): valid.
func TopicsConfigCE15LargestValueBytes() TopicsConfigFixture {
	return topicsCE15ByteCaps("ce15-largest-value-bytes", topicsLargestValueBytes, true)
}

// TopicsConfigCE15OneByteOver is one byte over it (256 + 7,681): the sum
// rule.
func TopicsConfigCE15OneByteOver() TopicsConfigFixture {
	return topicsCE15ByteCaps("ce15-one-byte-over", topicsLargestValueBytes+1, false)
}

// TopicsConfigCE15OverWithoutOverhead is over the bound even without
// the overhead (256 + 7,745): the sum rule.
func TopicsConfigCE15OverWithoutOverhead() TopicsConfigFixture {
	return topicsCE15ByteCaps("ce15-over-without-overhead", topicsValueBytesWithoutOverhead, false)
}

// TopicsConfigCE15NonPositive is a file holding only max_topics at 0:
// not positive, key max_topics, line 1 (the sprint demo's file).
func TopicsConfigCE15NonPositive() TopicsConfigFixture {
	return topicsInvalid("ce15-non-positive", config.TopicsConfigNotPositive, TopicsConfigKeyMaxTopics, nil,
		topicsMarked(topicsNotPositiveLine(TopicsConfigKeyMaxTopics)))
}

// TopicsConfigCE15Scenarios returns the CE-15 cap-setting scenarios:
// the default caps, 256 + 7,680 (valid), 256 + 7,681, 256 + 7,745 and a
// non-positive cap (invalid).
func TopicsConfigCE15Scenarios() []TopicsConfigFixture {
	return []TopicsConfigFixture{
		TopicsConfigCE15DefaultCaps(),
		TopicsConfigCE15LargestValueBytes(),
		TopicsConfigCE15OneByteOver(),
		TopicsConfigCE15OverWithoutOverhead(),
		TopicsConfigCE15NonPositive(),
	}
}
