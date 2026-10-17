package testkit

// The Topic add fixtures (Epic 6b; SR-17.4, part; SR-17.6): the one source of
// add test literals outside the store-test placeholders in topics_fixture.go.
// No test file outside testkit holds a key, alias, value, owner, size or limit
// literal for add; the SRD's figures and texts are spelled only by the pin test
// topic_add_texts_test.go.
//
//   - Placeholder values (REQ-0): "Example value ..." text, never a real
//     person's text.
//   - Value-rule refusals (TopicAddValueRefusals): items with the tier-5
//     rule and the 0-based position the lowest failure reports.
//   - Size builders: keys, values and per-call item lists of an exact size,
//     built from core's and the store's exported constants.
//   - Valid value cases (TopicAddValidValueCases): whitespace-only values,
//     surrounding whitespace and embedded control characters.
//   - Per-call-limit cases (TopicAddCallLimitCases): at the limit, one byte
//     over with duplicates counted, several times over, and just under it in
//     escape-heavy text whose JSON encoding is several times its bytes.
//   - The embedding-bound scenario (TopicAddBypass): PRD CE-16's figures, a
//     Topic whose key is long enough that a value passing its caps still
//     passes the bound only when it is small enough, and the direct config a
//     Topic the call creates needs.
//   - Lowered-cap scenarios (TopicAddLoweredTopicCap, ...ValueCap) and the
//     default Topic cap's key set (TopicAddDefaultCapKeys).
//   - Seeding through core add (SeedTopicsThroughCore, ...StateDir), so a test
//     seeds real owners with their indexes.
//   - TopicsCaps.Config: caps as a config.TopicsConfig without the loader.
//   - SeedTopicReadBoundBucket: a Topic whose by-bytes lookup of one value
//     passes the read bound.
//   - SeedTopicHashCollisions: the same for a whole set of values colliding
//     under one hash (TopicStoreHashCollisions), as remove's lookup reads it.
//
// Identifiers name roles, never a fixture word: the deny-set matches
// identifiers in test files too (AllTopicFixtureLiterals).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// Placeholder add values, pairwise distinct. The first two are the store
// goldens' placeholders.
const (
	TopicAddValueFirst  = topicStoreGoldenValueAlpha
	TopicAddValueSecond = topicStoreGoldenValueBeta
	TopicAddValueThird  = "Example value gamma"
)

// Prefixes for run-time values a test makes distinctive by appending a random
// suffix (the acceptance package's topicRuntimeValue); each ends in a space.
const (
	TopicValuePrefixAbsent      = "absent "
	TopicValuePrefixNeverStored = "never stored "
	TopicValuePrefixFourth      = "fourth "
	TopicValuePrefixKept        = "kept "
)

// TopicMistypedBotOneOwner is one character off bot A's identity: well-formed,
// and nobody's.
var TopicMistypedBotOneOwner = TopicUsageBotOne.Owner + "X"

// TopicAddResultKeys are the add result's keys in SR-5.2's order: the whole
// object, nothing else.
var TopicAddResultKeys = []string{"created", "outcomes"}

// topicAddFiller is a byte used to pad builders' output: valid UTF-8,
// not a control character, and a letter so it reads as text.
const topicAddFiller = 'x'

// CoreTopicValues feeds items into a fresh accumulator, one whole item
// each, and returns it as an add request's values.
func CoreTopicValues(items ...[]byte) *core.TopicValueInput {
	in := &core.TopicValueInput{}
	for _, it := range items {
		in.AddItem(it)
	}
	return in
}

// CoreTopicStrings is CoreTopicValues over strings.
func CoreTopicStrings(items ...string) *core.TopicValueInput {
	in := &core.TopicValueInput{}
	for _, it := range items {
		in.AddItem([]byte(it))
	}
	return in
}

// CoreTopicAddRequest is an add request by caller for key (supplied, the
// empty string included) with items.
func CoreTopicAddRequest(caller core.CallerDeclaration, key string, items ...[]byte) core.TopicAddRequest {
	return core.TopicAddRequest{
		TopicRequest: core.TopicRequest{Caller: caller},
		Key:          key, KeySupplied: true,
		Values: CoreTopicValues(items...),
	}
}

// CoreTopicRemoveRequest is a remove request by caller for key (supplied, the
// empty string included) with items.
func CoreTopicRemoveRequest(caller core.CallerDeclaration, key string, items ...[]byte) core.TopicRemoveRequest {
	return core.TopicRemoveRequest{
		TopicRequest: core.TopicRequest{Caller: caller},
		Key:          key, KeySupplied: true,
		Values: CoreTopicValues(items...),
	}
}

// CoreTopicDeleteRequest is a delete request by caller for key (supplied, the
// empty string included).
func CoreTopicDeleteRequest(caller core.CallerDeclaration, key string) core.TopicDeleteRequest {
	return core.TopicDeleteRequest{
		TopicRequest: core.TopicRequest{Caller: caller},
		Key:          key, KeySupplied: true,
	}
}

// TopicAddBytes returns the strings as byte items.
func TopicAddBytes(items ...string) [][]byte {
	out := make([][]byte, len(items))
	for i, s := range items {
		out[i] = []byte(s)
	}
	return out
}

// TopicAddValueRefusal is a list of items whose lowest-position failure is
// the value rule Rule at Pos (tier 5, SR-3.4).
type TopicAddValueRefusal struct {
	Name  string
	Items [][]byte
	Pos   int64
	Rule  core.TopicValueRule
}

// TopicAddValueRefusals lists the value-rule refusals: each rule alone, at
// the first position and after valid values; invalid UTF-8 in every form
// (a stray byte, a truncated sequence, an overlong form, a surrogate); the
// order of rules within one item (invalid UTF-8 outranks U+0000, and a
// zero-length item is empty, never invalid); and the lowest position
// winning over a later item of an earlier-ranked rule. Every invalid byte
// is written as an escape.
func TopicAddValueRefusals() []TopicAddValueRefusal {
	ok, ok2 := []byte(TopicAddValueFirst), []byte(TopicAddValueSecond)
	return []TopicAddValueRefusal{
		{"empty alone", [][]byte{{}}, 0, core.TopicValueEmpty},
		{"empty after a valid value", [][]byte{ok, {}}, 1, core.TopicValueEmpty},
		{"a stray invalid byte", [][]byte{ok, []byte("a\xffb")}, 1, core.TopicValueInvalidUTF8},
		{"a truncated multi-byte sequence", [][]byte{[]byte("a\xe2\x82")}, 0, core.TopicValueInvalidUTF8},
		{"an overlong form", [][]byte{ok, ok2, []byte("\xc0\xaf")}, 2, core.TopicValueInvalidUTF8},
		{"an encoded surrogate", [][]byte{[]byte("\xed\xa0\x80")}, 0, core.TopicValueInvalidUTF8},
		{"U+0000 inside a value", [][]byte{ok, []byte("a\x00b")}, 1, core.TopicValueHasNUL},
		{"U+0000 alone is not empty", [][]byte{[]byte("\x00")}, 0, core.TopicValueHasNUL},
		{"invalid UTF-8 outranks U+0000 in one value", [][]byte{[]byte("a\x00\xff")}, 0, core.TopicValueInvalidUTF8},
		{"the lowest position wins over a later empty", [][]byte{ok, []byte("a\x00b"), {}}, 1, core.TopicValueHasNUL},
		{"the lowest position wins over a later invalid value", [][]byte{{}, []byte("\xff")}, 0, core.TopicValueEmpty},
	}
}

// TopicAddKeyOfSize returns a valid key of exactly n bytes (n at least the
// placeholder key's size): the placeholder key, then padding letters.
func TopicAddKeyOfSize(n int) string {
	if n < len(TopicKeyPlaceholder) {
		panic(fmt.Sprintf("testkit.TopicAddKeyOfSize(%d): below the placeholder key's size", n))
	}
	return TopicKeyPlaceholder + strings.Repeat(string(rune(topicAddFiller)), n-len(TopicKeyPlaceholder))
}

// TopicAddValueOfSize returns a value of exactly size bytes, distinct for
// every index i (see TopicStoreValues; size at least TopicStoreValueMinSize).
func TopicAddValueOfSize(i, size int) []byte {
	return TopicStoreValues(i+1, size)[i]
}

// TopicAddRepeated returns times copies of one item of size bytes, for a
// call whose duplicates count toward the per-call limit.
func TopicAddRepeated(size, times int) [][]byte {
	item := []byte(strings.Repeat(string(rune(topicAddFiller)), size))
	out := make([][]byte, times)
	for i := range out {
		out[i] = item
	}
	return out
}

// TopicAddStream describes a generated input of many newline-free items,
// far over the per-call limit, for a reader that repeats Pattern until Total
// bytes (Items copies of it, separator included) have been produced.
type TopicAddStream struct {
	// Pattern is one item followed by its NUL separator.
	Pattern []byte
	// Items is how many copies of Pattern the input holds.
	Items int64
	// ItemSize is the size of one item, separator excluded.
	ItemSize int
	// Bytes is the input's full length: len(Pattern) * Items.
	Bytes int64
}

// TopicAddLargeStream returns the large generated input: about 122 times the
// per-call limit in valid items, so a streaming reader is counted to its true
// total without any buffer holding it.
func TopicAddLargeStream() TopicAddStream {
	const (
		itemSize = 1000
		items    = 128 * 1024
	)
	pattern := append(bytes.Repeat([]byte{topicAddFiller}, itemSize), 0)
	return TopicAddStream{Pattern: pattern, Items: items, ItemSize: itemSize, Bytes: int64(len(pattern)) * items}
}

// TopicAddSplitBytes returns parts valid items whose sizes sum to total.
func TopicAddSplitBytes(total int64, parts int) [][]byte {
	out := make([][]byte, parts)
	each := total / int64(parts)
	rest := total
	for i := range out {
		n := each
		if i == parts-1 {
			n = rest
		}
		out[i] = []byte(strings.Repeat(string(rune(topicAddFiller)), int(n)))
		rest -= n
	}
	return out
}

// Config returns the caps as a Topics config, without the loader's
// validation: a test of a check the loader would keep from running (a
// Topic the call creates, whose key and value sizes pass their own caps and
// not the embedding bound) builds its config here.
func (c TopicsCaps) Config() config.TopicsConfig {
	return config.TopicsConfig{
		MaxTopics: c.MaxTopics, MaxValues: c.MaxValues, MaxStorageBytes: c.MaxStorageBytes,
		MaxValueBytes: c.MaxValueBytes, MaxKeyBytes: c.MaxKeyBytes,
	}
}

// The figures of PRD CE-16 (embedding-bound bypass): a Topic is created
// under key and value caps of 4,096 and 1,024 with a 4,000-byte key and a
// 1,000-byte first value, then the caps become 256 and 7,000.
const (
	topicAddBypassCreateKeyCap   = 4096
	topicAddBypassCreateValueCap = 1024
	topicAddBypassKeySize        = 4000
	topicAddBypassFirstSize      = 1000
	topicAddBypassAddKeyCap      = 256
	topicAddBypassAddValueCap    = 7000
	topicAddBypassRefusedSize    = 4500
	topicAddBypassAcceptedSize   = 3000
	topicAddBypassAliasSize      = 10
)

// TopicAddBypass is the embedding-bound scenario (PRD CE-16): a Topic is
// created under caps that pass the loader's bound rule with a long key, then
// a later call, under other caps that also pass it, adds a value that passes
// the value-size cap but not the bound, because the existing Topic's key is
// long.
type TopicAddBypass struct {
	// KeySize is the long key's size; Key is the key.
	KeySize int
	Key     string

	// FirstSize is the size of the first value, stored when the Topic is
	// created.
	FirstSize int

	// CreateCaps are the caps the long Topic is created under; AddCaps the
	// caps of the later calls. Both are loader-valid.
	CreateCaps, AddCaps TopicsCaps

	// RefusedSize is a value the bound refuses and RefusedBound the size the
	// bound error reports for it (the value, the key and the overhead);
	// AcceptedSize is a value the bound accepts.
	RefusedSize  int
	RefusedBound int64
	AcceptedSize int

	// FitSize is the largest value that passes the bound with the long key;
	// OverSize is one more, which fails it, and OverBound the size reported
	// for OverSize.
	FitSize, OverSize int
	OverBound         int64

	// The alias part (PRD CE-16): Alias is a key of AliasSize bytes added to
	// the long Topic after the caps change (it passes AddCaps' key cap). With
	// it a value of AliasFitSize bytes added through it passes the bound and
	// one of AliasOverSize bytes fails it, reporting AliasOverBound. Sizes are
	// computed from core's bound and overhead, never written.
	Alias          string
	AliasSize      int
	AliasFitSize   int
	AliasOverSize  int
	AliasOverBound int64
}

// TopicAddBypassScenario returns the scenario; the reported sizes are
// derived from core's bound and overhead.
func TopicAddBypassScenario() TopicAddBypass {
	const keySize = topicAddBypassKeySize
	fit := core.TopicEmbeddingBound - keySize - core.TopicEmbeddingOverhead
	defaults := TopicsConfigDefaults()
	aliasFit := fit - 1 - topicAddBypassAliasSize
	return TopicAddBypass{
		Alias: TopicAliasKeysOfSize(1, topicAddBypassAliasSize)[0], AliasSize: topicAddBypassAliasSize,
		AliasFitSize: aliasFit, AliasOverSize: aliasFit + 1,
		AliasOverBound: int64(aliasFit + 1 + keySize + 1 + topicAddBypassAliasSize + core.TopicEmbeddingOverhead),
		KeySize:        keySize, Key: TopicAddKeyOfSize(keySize),
		FirstSize: topicAddBypassFirstSize,
		CreateCaps: defaults.
			With(TopicsConfigKeyMaxKeyBytes, topicAddBypassCreateKeyCap).
			With(TopicsConfigKeyMaxValueBytes, topicAddBypassCreateValueCap),
		AddCaps: defaults.
			With(TopicsConfigKeyMaxKeyBytes, topicAddBypassAddKeyCap).
			With(TopicsConfigKeyMaxValueBytes, topicAddBypassAddValueCap),
		RefusedSize:  topicAddBypassRefusedSize,
		RefusedBound: int64(topicAddBypassRefusedSize + keySize + core.TopicEmbeddingOverhead),
		AcceptedSize: topicAddBypassAcceptedSize,
		FitSize:      fit, OverSize: fit + 1,
		OverBound: int64(fit + 1 + keySize + core.TopicEmbeddingOverhead),
	}
}

// TopicAddCreatedBound returns the caps (a direct config, not loader-valid)
// and the sizes of a call that creates a Topic whose value passes its own
// caps and fails the bound against the new key: the key of KeySize bytes,
// the value of OverSize.
func TopicAddCreatedBound() (caps TopicsCaps, scenario TopicAddBypass) {
	scenario = TopicAddBypassScenario()
	caps = TopicsConfigDefaults().
		With(TopicsConfigKeyMaxKeyBytes, int64(scenario.KeySize)).
		With(TopicsConfigKeyMaxValueBytes, int64(scenario.OverSize))
	return caps, scenario
}

// SeedTopicReadBoundBucket seeds owner's Topic of key with one value of
// bytes plus enough other values stored under its hash that a by-bytes
// lookup of value reads one entry more than the read bound, so a
// single-transaction add of it must stage. With extra 0 the bucket holds
// exactly the read bound's entries, which a lookup still reads.
func SeedTopicReadBoundBucket(tb testing.TB, s *store.Store, owner string, key store.TopicSeedKey, value []byte, extra int) {
	tb.Helper()
	hash := store.TopicValueHash(value)
	vals := []store.TopicSeedValue{{Bytes: value}}
	for _, v := range TopicStoreValues(store.TopicValueReadBound-1+extra, TopicStoreValueMinSize) {
		vals = append(vals, store.TopicSeedValue{Bytes: append(value[:len(value):len(value)], v...), Hash: &hash})
	}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: owner, Keys: []store.TopicSeedKey{key}, Values: vals,
	}); err != nil {
		tb.Fatalf("seed the read-bound bucket: %v", err)
	}
}

// SeedTopicHashCollisions seeds owner's Topic of key with the collision set:
// Target under its own hash and every other value under Target's hash, so a
// by-bytes lookup of Target reads one entry more than the read bound.
func SeedTopicHashCollisions(tb testing.TB, s *store.Store, owner string, key store.TopicSeedKey, c TopicStoreCollision) {
	tb.Helper()
	vals := make([]store.TopicSeedValue, len(c.Values))
	for i, v := range c.Values {
		vals[i] = store.TopicSeedValue{Bytes: v}
		if i > 0 {
			hash := c.Hash
			vals[i].Hash = &hash
		}
	}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: owner, Keys: []store.TopicSeedKey{key}, Values: vals,
	}); err != nil {
		tb.Fatalf("seed the hash-collision set: %v", err)
	}
}

// TopicAddCapKeys are three distinct keys for tests of the Topic cap and
// of Topics side by side.
func TopicAddCapKeys() [3]string {
	return [3]string{TopicStoreKeys[0].Written, TopicStoreKeys[1].Written, TopicStoreKeys[2].Written}
}

// TopicAddValueCase is a valid value (SR-3.4: only an empty value, invalid
// UTF-8 and U+0000 are refused) and its form with surrounding White_Space
// trimmed. Trimmed is nil when no distinct trimmed form can be added: the
// value is whitespace only (its trimmed form is empty) or has nothing at its
// ends to trim.
type TopicAddValueCase struct {
	Name    string
	Value   []byte
	Trimmed []byte
}

// TopicAddValidValueCases lists values an add accepts and keeps byte for
// byte: whitespace-only values, values with surrounding whitespace (ASCII
// and non-ASCII) and values with embedded control characters other than
// U+0000. Every value, and every trimmed form, is distinct from the others.
func TopicAddValidValueCases() []TopicAddValueCase {
	first, second, third := TopicAddValueFirst, TopicAddValueSecond, TopicAddValueThird
	return []TopicAddValueCase{
		{"ASCII spaces only", []byte("   "), nil},
		{"non-ASCII White_Space only", []byte(" 　 "), nil},
		{"tab, newline and carriage return only", []byte("\t\n\r"), nil},
		{"surrounding ASCII spaces", []byte(" " + first + " "), []byte(first)},
		{"surrounding non-ASCII White_Space", []byte(" " + second + "　"), []byte(second)},
		{"a trailing newline", []byte(third + "\n"), []byte(third)},
		{"an embedded bell", []byte(first + "\x07" + second), nil},
		{"an embedded escape", []byte("\x1b[0m" + third), nil},
		{"a trailing delete", []byte(second + "\x7f"), nil},
	}
}

// topicAddCallParts is how many items the per-call-limit cases split the
// limit into: well under the single-transaction add's distinct-value limit,
// so every other check passes and the add runs in one transaction.
const topicAddCallParts = 256

// TopicAddCallLimit holds independent raw-byte and supplied-item boundary
// cases. Both limits count every item as received, duplicates included; tier-5
// validation of every item precedes bytes, count and per-item/embedding checks.
type TopicAddCallLimit struct {
	// Distinct holds topicAddCallParts distinct values totalling exactly the
	// limit.
	Distinct [][]byte

	// ItemAt and ItemOver surround the supplied-item bound; ItemRepeatedAt
	// and ItemRepeatedOver do so with duplicates. KiBAt proves count-boundary
	// acceptance below the byte bound, subject to the applicable owner caps.
	ItemAt, ItemOver, ItemRepeatedAt, ItemRepeatedOver, KiBAt [][]byte

	// Repeated holds one value, repeated, totalling exactly the limit;
	// RepeatedOutcomes are the outcomes of adding it to a new Topic.
	Repeated         [][]byte
	RepeatedOutcomes []string

	// OverByOne is Repeated and one more byte, in a new item: the limit plus
	// one, with duplicates counted. OverByOneTotal is that total.
	OverByOne      [][]byte
	OverByOneTotal int64

	// FarOver repeats Repeated's value to several times the limit;
	// FarOverTotal is its true total.
	FarOver      [][]byte
	FarOverTotal int64

	// EscapeHeavy holds distinct values, each made of bytes JSON must escape,
	// totalling one byte under the limit: its JSON encoding is several times
	// the limit, and the call is within it.
	EscapeHeavy [][]byte
}

// TopicAddCallLimitCases returns the cases, sized from core's limit.
func TopicAddCallLimitCases() TopicAddCallLimit {
	const limit, parts = core.TopicPerCallLimit, topicAddCallParts
	if limit%parts != 0 {
		panic("testkit.TopicAddCallLimitCases: the per-call limit is not a multiple of the item count")
	}
	each := limit / parts
	repeated := TopicAddRepeated(each, parts)
	outcomes := make([]string, parts)
	outcomes[0] = core.TopicOutcomeAdded
	for i := 1; i < parts; i++ {
		outcomes[i] = core.TopicOutcomeDuplicateInCall
	}
	far := TopicAddRepeated(each, 4*parts)
	return TopicAddCallLimit{
		Distinct:         TopicStoreValues(parts, each),
		ItemAt:           TopicStoreBulkValues(core.TopicPerCallItemLimit),
		ItemOver:         TopicStoreBulkValues(core.TopicPerCallItemLimit + 1),
		ItemRepeatedAt:   TopicAddRepeated(TopicStoreValueMinSize, core.TopicPerCallItemLimit),
		ItemRepeatedOver: TopicAddRepeated(TopicStoreValueMinSize, core.TopicPerCallItemLimit+1),
		KiBAt:            TopicStoreValues(core.TopicPerCallItemLimit, 1<<10),
		Repeated:         repeated,
		RepeatedOutcomes: outcomes,
		OverByOne:        append(slices.Clone(repeated), TopicAddSplitBytes(1, 1)...),
		OverByOneTotal:   limit + 1,
		FarOver:          far,
		FarOverTotal:     int64(len(far)) * int64(each),
		EscapeHeavy:      TopicAddEscapeHeavyItems(limit-1, parts),
	}
}

// topicAddEscapeByte is a byte JSON escapes to six: a control character that
// is neither U+0000 nor White_Space.
const topicAddEscapeByte = 0x01

// TopicAddEscapeHeavyValue returns a value of exactly size bytes (at least
// TopicStoreValueMinSize), distinct for every i, whose JSON encoding is about
// six times its bytes: the distinguishing prefix, then escaped control
// characters. It is valid (U+0000 is the only control character refused).
func TopicAddEscapeHeavyValue(i, size int) []byte {
	prefix := TopicAddValueOfSize(i, TopicStoreValueMinSize)
	return append(prefix, bytes.Repeat([]byte{topicAddEscapeByte}, size-TopicStoreValueMinSize)...)
}

// TopicAddEscapeHeavyItems returns parts distinct escape-heavy values whose
// sizes sum to total, as even as they can be (the first total%parts items
// are one byte longer).
func TopicAddEscapeHeavyItems(total int64, parts int) [][]byte {
	out := make([][]byte, parts)
	each, extra := int(total/int64(parts)), int(total%int64(parts))
	for i := range out {
		n := each
		if i < extra {
			n++
		}
		out[i] = TopicAddEscapeHeavyValue(i, n)
	}
	return out
}

// TopicAddEncodedSize is the size of items as a JSON array of strings, the
// way a call carrying them encodes them.
func TopicAddEncodedSize(items [][]byte) int {
	strs := make([]string, len(items))
	for i, it := range items {
		strs[i] = string(it)
	}
	b, err := json.Marshal(strs)
	if err != nil {
		panic(fmt.Sprintf("testkit.TopicAddEncodedSize: %v", err))
	}
	return len(b)
}

// TopicAddLongerText returns a value longer than text and built from it, so
// an error test can plant its distinctive text in a value that trips a size
// cap set to the text's length.
func TopicAddLongerText(text string) []byte {
	return []byte(text + text)
}

// TopicAddOverLimitOfText returns items, each built from text and as large
// as the default value-size cap allows, whose total is over the per-call
// limit, and that total.
func TopicAddOverLimitOfText(text string) (items [][]byte, total int64) {
	unit := []byte(strings.Repeat(text, int(TopicsConfigDefaults().MaxValueBytes)/len(text)+1))
	items = make([][]byte, core.TopicPerCallLimit/len(unit)+2)
	for i := range items {
		items[i] = unit
	}
	return items, int64(len(items) * len(unit))
}

// The figures the parameterized error texts' tests put in the frames: a
// position, a size and a limit, all different.
const (
	TopicAddFigurePosition = 7
	TopicAddFigureSize     = 1234
	TopicAddFigureLimit    = 99
)

// TopicAddKeys returns n distinct valid keys that stay distinct once folded:
// the placeholder key with a decimal number.
func TopicAddKeys(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s %04d", TopicKeyPlaceholder, i)
	}
	return out
}

// TopicAddDefaultCapKeys returns as many distinct keys as the default Topic
// cap, plus one: the first MaxTopics fill an owner to the cap and the last
// is the Topic that does not fit.
func TopicAddDefaultCapKeys() []string {
	return TopicAddKeys(int(TopicsConfigDefaults().MaxTopics) + 1)
}

// TopicAddLowered is a lowered cap and Limit+1 distinct keys: Limit of them
// reach the cap and the last passes it.
type TopicAddLowered struct {
	Limit int64
	Caps  TopicsCaps
	Keys  []string
}

// loweredTopicAddLimits are the lowered Topic cap and value cap.
const (
	loweredTopicAddTopicLimit = 2
	loweredTopicAddValueLimit = 3
)

// TopicAddLoweredTopicCap lowers the Topic cap.
func TopicAddLoweredTopicCap() TopicAddLowered {
	return TopicAddLowered{
		Limit: loweredTopicAddTopicLimit,
		Caps:  TopicsConfigDefaults().With(TopicsConfigKeyMaxTopics, loweredTopicAddTopicLimit),
		Keys:  TopicAddKeys(loweredTopicAddTopicLimit + 1),
	}
}

// TopicAddLoweredValueCap lowers the value cap.
func TopicAddLoweredValueCap() TopicAddLowered {
	return TopicAddLowered{
		Limit: loweredTopicAddValueLimit,
		Caps:  TopicsConfigDefaults().With(TopicsConfigKeyMaxValues, loweredTopicAddValueLimit),
		Keys:  TopicAddKeys(loweredTopicAddValueLimit + 1),
	}
}

// TopicCoreSeed is one Topic to seed: its key and its values.
type TopicCoreSeed struct {
	Key    string
	Values [][]byte
}

// TopicCoreSeedsOfKeys returns one seed per key, each holding one value, all
// distinct.
func TopicCoreSeedsOfKeys(keys []string) []TopicCoreSeed {
	out := make([]TopicCoreSeed, len(keys))
	for i, k := range keys {
		out[i] = TopicCoreSeed{Key: k, Values: [][]byte{TopicAddValueOfSize(i, TopicStoreValueMinSize)}}
	}
	return out
}

// topicCoreSeedRequest is seed as an add by admin for owner.
func topicCoreSeedRequest(admin, owner string, seed TopicCoreSeed) core.TopicAddRequest {
	req := CoreTopicAddRequest(core.DeclareCaller(admin), seed.Key, seed.Values...)
	req.Owner, req.OwnerSupplied = owner, true
	return req
}

// checkTopicCoreSeed fails tb unless the add of seed was accepted and stored
// every value (the seeds' values are distinct, in a new or an existing Topic).
func checkTopicCoreSeed(tb testing.TB, seed TopicCoreSeed, res core.TopicAddResult, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatalf("seed a Topic through core add: %v", err)
	}
	for i, o := range res.Outcomes {
		if o != core.TopicOutcomeAdded {
			tb.Fatalf("seed a Topic through core add: value %d reported %q, want %q", i, o, core.TopicOutcomeAdded)
		}
	}
	if len(res.Outcomes) != len(seed.Values) {
		tb.Fatalf("seed a Topic through core add: %d outcomes for %d values", len(res.Outcomes), len(seed.Values))
	}
}

// SeedTopicsThroughCore creates owner's Topics and values through core's add
// over the open store s, as admin (the admin secret, with d the deployment
// that accepts it): the owner record, its two indexes and every row are
// the ones a real add writes. opts apply to every call (caps, for
// instance). It is for acceptance and unit setup, such as filling an owner
// to its Topic cap. Fails tb on any refusal.
func SeedTopicsThroughCore(tb testing.TB, s *store.Store, d core.Deployment, admin, owner string, seeds []TopicCoreSeed, opts ...core.TopicOption) {
	tb.Helper()
	opts = append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)
	for _, seed := range seeds {
		if len(seed.Values) == 0 {
			tb.Fatal("Topic core seed must contain values")
		}
		for _, batch := range TopicValueBatches(seed.Values) {
			part := TopicCoreSeed{Key: seed.Key, Values: batch}
			res, err := core.TopicAdd(context.Background(), s, topicCoreSeedRequest(admin, owner, part), opts...)
			checkTopicCoreSeed(tb, part, res, err)
		}
	}
}

// SeedTopicsThroughCoreStateDir is SeedTopicsThroughCore over the state
// directory's database, the way the CLI adds: each call opens and closes its
// own store handle, so it can run before serve starts.
func SeedTopicsThroughCoreStateDir(tb testing.TB, stateDir string, d core.Deployment, admin, owner string, seeds []TopicCoreSeed, opts ...core.TopicOption) {
	tb.Helper()
	opts = append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)
	for _, seed := range seeds {
		if len(seed.Values) == 0 {
			tb.Fatal("Topic core seed must contain values")
		}
		for _, batch := range TopicValueBatches(seed.Values) {
			part := TopicCoreSeed{Key: seed.Key, Values: batch}
			res, err := core.TopicAddStateDir(context.Background(), stateDir, topicCoreSeedRequest(admin, owner, part), opts...)
			checkTopicCoreSeed(tb, part, res, err)
		}
	}
}

// SeedTopicReadBoundSplit seeds owner's Topic of key with each of values and,
// under each one's hash, enough other values that the buckets together pass
// the read bound while each alone stays within it: a single-transaction add
// of the requested values must stage, and staged add/remove checks read them
// in smaller snapshots. Keep the requested list within both public input
// bounds and provide at least two requested buckets. Optional absent requested
// values get populated collision buckets without their own value row, so an
// accepted add makes a real mutation. The returned complete seed is in visible
// position order, with present requested values first.
func SeedTopicReadBoundSplit(tb testing.TB, s *store.Store, owner string, key store.TopicSeedKey, values [][]byte, absent ...[]byte) [][]byte {
	tb.Helper()
	requested := slices.Concat(values, absent)
	if len(requested) < 2 {
		tb.Fatal("split read-bound seed needs at least two requested buckets")
	}
	pad := TopicStoreValues(store.TopicValueReadBound/len(requested)+1, TopicStoreValueMinSize)
	var seed []store.TopicSeedValue
	for _, value := range values {
		seed = append(seed, store.TopicSeedValue{Bytes: value})
	}
	for bucket, value := range requested {
		hash := store.TopicValueHash(value)
		for _, p := range pad {
			seed = append(seed, store.TopicSeedValue{Bytes: append(TopicAddValueOfSize(bucket, TopicStoreValueMinSize), p...), Hash: &hash})
		}
	}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
		Owner: owner, Keys: []store.TopicSeedKey{key}, Values: seed,
	}); err != nil {
		tb.Fatalf("seed the split read-bound buckets: %v", err)
	}
	all := make([][]byte, len(seed))
	for i, v := range seed {
		all[i] = v.Bytes
	}
	return all
}

// TopicInputFileCase is one input-file content (a --values-file or standard
// input) with the items SR-5.1's splitting rule gives it: split on U+0000,
// one trailing U+0000 dropped, bytes exact.
type TopicInputFileCase struct {
	Name    string
	Content []byte
	// Items are the expected items, 0-based, in order.
	Items []string
	// WantText is the refusal an add of Items gets (an empty item, or none
	// at all); empty when Items are distinct valid values that all store.
	WantText string
}

// TopicInputFileCases lists the contents the splitting rule distinguishes:
// empty, no U+0000, a trailing U+0000, a doubled U+0000, a single U+0000,
// items with CR, LF and trailing whitespace kept, and a leading U+0000.
func TopicInputFileCases() []TopicInputFileCase {
	first, second, third := TopicAddValueFirst, TopicAddValueSecond, TopicAddValueThird
	empty := func(i int64) string { return core.TopicValueError(i, core.TopicValueEmpty).Error() }
	return []TopicInputFileCase{
		{Name: "empty content", Content: []byte{}, Items: nil, WantText: core.ErrTopicValuesNoneGiven.Error()},
		{Name: "no U+0000 is one item", Content: []byte(first), Items: []string{first}},
		{Name: "a trailing U+0000 ends the last item", Content: []byte(first + "\x00"), Items: []string{first}},
		{Name: "U+0000 separates items", Content: []byte(first + "\x00" + second + "\x00" + third), Items: []string{first, second, third}},
		{Name: "a doubled U+0000 makes an empty item", Content: []byte(first + "\x00\x00"), Items: []string{first, ""}, WantText: empty(1)},
		{Name: "a doubled U+0000 between items", Content: []byte(first + "\x00\x00" + second), Items: []string{first, "", second}, WantText: empty(1)},
		{Name: "a single U+0000 is one empty item", Content: []byte("\x00"), Items: []string{""}, WantText: empty(0)},
		{Name: "a leading U+0000 makes an empty first item", Content: []byte("\x00" + first), Items: []string{"", first}, WantText: empty(0)},
		{Name: "CR, LF and trailing whitespace are kept", Content: []byte(first + "\r\n\x00" + second + " \t\n"), Items: []string{first + "\r\n", second + " \t\n"}},
	}
}

// TopicAddedOutcomes returns n outcomes, each TopicOutcomeAdded.
func TopicAddedOutcomes(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = core.TopicOutcomeAdded
	}
	return out
}

// TopicRemoveResultKeys and TopicDeleteResultKeys are the remove and delete
// results' keys in SR-5.2's order: the whole of each result.
var (
	TopicRemoveResultKeys = []string{"found", "deleted", "outcomes"}
	TopicDeleteResultKeys = []string{"found", "values_removed"}
)

// TopicRemovedOutcomes returns n outcomes, each TopicOutcomeRemoved.
func TopicRemovedOutcomes(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = core.TopicOutcomeRemoved
	}
	return out
}

// TopicNotPresentOutcomes returns n outcomes, each TopicOutcomeNotPresent.
func TopicNotPresentOutcomes(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = core.TopicOutcomeNotPresent
	}
	return out
}

// TopicValueBatches splits successful setup into explicit independently atomic
// calls satisfying both public bounds. It does not provide a staging proof.
func TopicValueBatches(values [][]byte) [][][]byte {
	var out [][][]byte
	for len(values) > 0 {
		n, total := 0, 0
		for n < len(values) && n < core.TopicPerCallItemLimit && total+len(values[n]) <= core.TopicPerCallLimit {
			total += len(values[n])
			n++
		}
		if n == 0 {
			panic("testkit.TopicValueBatches: one value exceeds the byte bound")
		}
		out = append(out, values[:n])
		values = values[n:]
	}
	return out
}
