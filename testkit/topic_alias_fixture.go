package testkit

// Fixtures for the Topic alias add and alias remove (Epic 4, Task t2.f43.fz.tt):
// alias keys and their search words, request builders, the embedding-bound
// scenario, the read helpers that observe a Topic's key version, key rows and
// key document, and the character alphabet of the streaming validator's
// fuzz-style table. Test files hold no literal (SR-17.6), so every key, size
// and figure they use comes from here or from core's and the store's
// constants.

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// The alias keys of the alias tests, each with a distinct search word that no
// other fixture key, value or word holds, and an upper-case spelling that
// folds equal.
const (
	TopicAliasWombat   = "Example Wombat"
	TopicAliasPlatypus = "Example Platypus"
	TopicAliasCapybara = "Example Capybara"

	// TopicAliasWombatUpper folds equal to TopicAliasWombat.
	TopicAliasWombatUpper = "EXAMPLE WOMBAT"
	// TopicAliasPlatypusUpper folds equal to TopicAliasPlatypus.
	TopicAliasPlatypusUpper = "EXAMPLE PLATYPUS"

	// TopicAliasPadded is TopicAliasWombat with non-ASCII White_Space (no-break
	// space, em space) around it: the key is the trimmed text.
	TopicAliasPadded = "\u00a0\u2003" + TopicAliasWombat + "\u2003\u00a0"

	// The search words: one per alias.
	TopicAliasWordWombat   = "wombat"
	TopicAliasWordPlatypus = "platypus"
	TopicAliasWordCapybara = "capybara"
)

// TopicAliasResultKeys are the alias add and alias remove results' keys in
// SR-5.2's order: the whole object, nothing else.
var TopicAliasResultKeys = []string{"found", "outcomes"}

// TopicAliasPaddedAddress surrounds a caller-provided alias with non-ASCII
// White_Space, for AM-2 addressing through every key-taking operation.
func TopicAliasPaddedAddress(alias string) string {
	return "\u00a0\u2003" + alias + "\u2003\u00a0"
}

// TopicAliasValue is the one value the alias tests' Topics hold, so the
// Topic's value rows are the same before and after every key change and a
// search has a value to return.
const TopicAliasValue = "alias fixture value"

// CoreTopicAliases feeds items into a fresh alias-mode accumulator, one whole
// item each, and returns it as an alias request's aliases.
func CoreTopicAliases(items ...string) *core.TopicValueInput {
	in := core.NewTopicAliasInput()
	for _, it := range items {
		in.AddItem([]byte(it))
	}
	return in
}

// CoreTopicAliasAddRequest is an alias add request by caller for key (supplied,
// the empty string included) with aliases.
func CoreTopicAliasAddRequest(caller core.CallerDeclaration, key string, aliases ...string) core.TopicAliasAddRequest {
	return core.TopicAliasAddRequest{
		TopicRequest: core.TopicRequest{Caller: caller},
		Key:          key, KeySupplied: true,
		Aliases: CoreTopicAliases(aliases...),
	}
}

// CoreTopicAliasRemoveRequest is an alias remove request by caller for key
// with keys (the `aliases` parameter).
func CoreTopicAliasRemoveRequest(caller core.CallerDeclaration, key string, keys ...string) core.TopicAliasRemoveRequest {
	return core.TopicAliasRemoveRequest{
		TopicRequest: core.TopicRequest{Caller: caller},
		Key:          key, KeySupplied: true,
		Aliases: CoreTopicAliases(keys...),
	}
}

// TopicAliasKeys returns n distinct short keys that stay distinct once
// folded and are none of the other fixtures' keys: decimal numbers, so a
// set of TopicInlineAliasKeys of them stays within the embedding bound.
// Public calls still obey core.TopicPerCallItemLimit; use explicit chunks for
// larger successful setup and retain unsplit lists only as refusal cases.
func TopicAliasKeys(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = strconv.Itoa(i)
	}
	return out
}

// TopicAliasOfSize returns a valid key of exactly n bytes (n at least the
// wombat alias's size) that folds apart from every other fixture key: the
// wombat alias, then padding letters.
func TopicAliasOfSize(n int) string {
	if n < len(TopicAliasWombat) {
		panic(fmt.Sprintf("testkit.TopicAliasOfSize(%d): below the wombat alias's size", n))
	}
	return TopicAliasWombat + strings.Repeat(string(rune(topicAddFiller)), n-len(TopicAliasWombat))
}

// TopicAliasKeysOfSize returns count distinct keys of exactly size bytes each
// (size at least the digits of count-1), distinct by folded form: the number
// of the key, then padding letters. They are none of the other alias fixtures'
// keys.
func TopicAliasKeysOfSize(count, size int) []string {
	out := make([]string, count)
	for i := range out {
		n := strconv.Itoa(i)
		if len(n) > size {
			panic(fmt.Sprintf("testkit.TopicAliasKeysOfSize(%d, %d): below the digits of the last key", count, size))
		}
		out[i] = n + strings.Repeat(string(rune(topicAddFiller)), size-len(n))
	}
	return out
}

// The sizes of the alias-bound scenario (CE-17): the Topic holds
// topicAliasBoundKeys keys of topicAliasBoundKeySize bytes each, and the other
// Topic's long key is topicAliasConflictSize bytes.
const (
	topicAliasBoundKeys    = 15
	topicAliasBoundKeySize = 240
	topicAliasConflictSize = 200
)

// TopicAliasBound is the alias add's embedding-bound scenario (SR-4.4, CE-17),
// under the default caps: the Topic Key holds Keys (Key first, then Aliases;
// KeySize bytes with the separators) and one value of ValueSize bytes (the
// default value cap, its largest), so the alias FitAlias brings the size (the
// largest value, the key size after the call and the overhead) to exactly the
// bound, FitSize, and OverAlias, one byte longer, to OverSize, one over. Each
// is meant for its own copy of the Topic. LongKey is another Topic's key, long
// enough that the bound would be passed if it were counted.
type TopicAliasBound struct {
	Key       string
	Aliases   []string
	Keys      []string
	KeySize   int64
	ValueSize int
	Caps      TopicsCaps
	FitAlias  string
	OverAlias string
	FitSize   int64
	OverSize  int64
	LongKey   string
}

// TopicAliasBoundScenario returns the scenario, its sizes derived from core's
// bound and overhead and the default caps.
func TopicAliasBoundScenario() TopicAliasBound {
	caps := TopicsConfigDefaults()
	keys := TopicAliasKeysOfSize(topicAliasBoundKeys, topicAliasBoundKeySize)
	keySize := int64(topicAliasBoundKeys*topicAliasBoundKeySize + topicAliasBoundKeys - 1)
	value := int(caps.MaxValueBytes)
	fit := core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - value - int(keySize) - 1
	boundSize := func(alias string) int64 {
		return int64(value) + keySize + 1 + int64(len(alias)) + core.TopicEmbeddingOverhead
	}
	fitAlias, overAlias := TopicAliasOfSize(fit), TopicAliasOfSize(fit+1)
	return TopicAliasBound{
		Key: keys[0], Aliases: keys[1:], Keys: keys, KeySize: keySize,
		ValueSize: value, Caps: caps,
		FitAlias: fitAlias, OverAlias: overAlias,
		FitSize: boundSize(fitAlias), OverSize: boundSize(overAlias),
		LongKey: TopicAliasOfSize(topicAliasConflictSize),
	}
}

// The full key set's sizes (SR-8.1): the one-byte keys one distinct folded
// form each, then two-byte keys.
const (
	topicAliasFullOneByte = 68
	topicAliasFullTwoByte = 2600
)

// TopicAliasFullSet is the 2,668-key Topic (SR-8.1, CE-17's bound at its
// edge): Display (one byte) and Aliases (the other 2,667), distinct by folded
// form, every one a valid key, 68 of one byte and 2,600 of two, with Value, a
// one-byte value. Batches cut Aliases into calls of at most
// core.TopicPerCallItemLimit. Extra is one more valid key, free; OverSize the
// size an alias add of it reports against the bound (the value, the key size
// after the call and the overhead).
type TopicAliasFullSet struct {
	Display  string
	Aliases  []string
	Keys     []string
	Batches  [][]string
	Value    []byte
	KeySize  int64
	Extra    string
	OverSize int64
}

// TopicAliasFullSetOf returns the set.
func TopicAliasFullSetOf() TopicAliasFullSet {
	// The folded-distinct printable ASCII characters: every printable
	// non-space character that is not an upper-case letter (those fold to
	// their lower-case).
	var chars []string
	for c := '!'; c <= '~'; c++ {
		if c < 'A' || c > 'Z' {
			chars = append(chars, string(c))
		}
	}
	if len(chars) != topicAliasFullOneByte {
		panic(fmt.Sprintf("testkit.TopicAliasFullSetOf: %d one-byte characters, want %d", len(chars), topicAliasFullOneByte))
	}
	keys := slices.Clone(chars)
	var bytesSum int64 = topicAliasFullOneByte
	var extra string
	for _, a := range chars {
		for _, b := range chars {
			switch n := len(keys) - topicAliasFullOneByte; {
			case n < topicAliasFullTwoByte:
				keys = append(keys, a+b)
				bytesSum += 2
			case extra == "":
				extra = a + b
			}
		}
	}
	set := TopicAliasFullSet{
		Display: keys[0], Aliases: keys[1:], Keys: keys, Value: []byte{topicAddFiller},
		KeySize: bytesSum + int64(len(keys)-1), Extra: extra,
	}
	set.OverSize = int64(len(set.Value)) + set.KeySize + 1 + int64(len(extra)) + core.TopicEmbeddingOverhead
	for rest := set.Aliases; len(rest) > 0; {
		n := min(len(rest), core.TopicPerCallItemLimit)
		set.Batches, rest = append(set.Batches, rest[:n]), rest[n:]
	}
	return set
}

// TopicAliasCallLimit holds independent supplied-item and raw-byte cases.
// ItemAt/ItemOver use distinct keys; RepeatedAt/RepeatedOver count duplicates.
// Both exceeds both limits, proving byte-before-count precedence.
// Over passes the byte limit
// by exactly one byte (two aliases, the second one byte longer than half the
// limit) with true total OverTotal, and Far is four aliases of half the limit,
// far over, with total FarTotal.
type TopicAliasCallLimit struct {
	ItemAt, ItemOver, RepeatedAt, RepeatedOver []string
	Both                                       []string
	BothTotal                                  int64
	Over                                       []string
	OverTotal                                  int64
	Far                                        []string
	FarTotal                                   int64
}

// TopicAliasCallLimitCases returns the per-call limit lists, built from
// core's limit with TopicAliasOfSize.
func TopicAliasCallLimitCases() TopicAliasCallLimit {
	half := core.TopicPerCallLimit / 2
	over := []string{TopicAliasOfSize(half), TopicAliasOfSize(half + 1)}
	far := slices.Repeat([]string{TopicAliasOfSize(half)}, 4)
	both := append(slices.Clone(over), slices.Repeat([]string{TopicAliasPlatypus}, core.TopicPerCallItemLimit-1)...)
	return TopicAliasCallLimit{
		Both: both, BothTotal: int64(len(over[0]) + len(over[1]) + (core.TopicPerCallItemLimit-1)*len(TopicAliasPlatypus)),
		ItemAt: TopicAliasKeys(core.TopicPerCallItemLimit), ItemOver: TopicAliasKeys(core.TopicPerCallItemLimit + 1),
		RepeatedAt: slices.Repeat([]string{TopicAliasPlatypus}, core.TopicPerCallItemLimit), RepeatedOver: slices.Repeat([]string{TopicAliasPlatypus}, core.TopicPerCallItemLimit+1),
		Over: over, OverTotal: int64(len(over[0]) + len(over[1])),
		Far: far, FarTotal: int64(4 * len(far[0])),
	}
}

// TopicAliasPair is one alias pair of CE-23: an alias add that two refusals
// could report, the config it runs under, and the one error the tiers' order
// says it gets. It runs against the bound scenario's Topic, in an owner that
// also has a Topic keyed TopicAliasWombat (the other Topic) holding
// TopicAliasBound.LongKey, so Wombat and LongKey are keys of another Topic.
type TopicAliasPair struct {
	Name    string
	Aliases []string
	Caps    TopicsCaps
	Want    *core.TopicError
}

// TopicAliasPairs returns the pairs, each named for what it combines. None
// reports the storage cap, so no error needs the owner's usage.
func TopicAliasPairs() []TopicAliasPair {
	sc := TopicAliasBoundScenario()
	other := TopicAliasWombat
	keyCap := sc.Caps.With(TopicsConfigKeyMaxKeyBytes, int64(len(sc.FitAlias)))
	lowKeyCap := sc.Caps.With(TopicsConfigKeyMaxKeyBytes, int64(len(sc.LongKey)-1))
	storageTiny := sc.Caps.With(TopicsConfigKeyMaxStorageBytes, topicAliasTinyStorage)
	tooLarge := func(pos int64, alias string, caps TopicsCaps) *core.TopicError {
		return core.TopicAliasTooLargeError(pos, int64(len(alias)), caps.MaxKeyBytes)
	}
	countItems := slices.Repeat([]string{sc.OverAlias}, core.TopicPerCallItemLimit+1)
	countItems[0] = other
	return []TopicAliasPair{
		{"count before key, embedding, conflict and storage", countItems, storageTiny.With(TopicsConfigKeyMaxKeyBytes, 1), core.TopicAliasesOverItemLimitError(int64(len(countItems)))},

		{"an oversized alias beside a conflicting alias", []string{other, sc.OverAlias}, keyCap, tooLarge(1, sc.OverAlias, keyCap)},
		{"a conflicting alias in a call that would also break the storage cap", []string{other, sc.FitAlias}, storageTiny, core.TopicAliasConflictError(0)},
		{"an oversized alias in a call that would also break the bound", []string{sc.OverAlias}, keyCap, tooLarge(0, sc.OverAlias, keyCap)},
		{"aliases that alone break the bound beside a conflicting alias", []string{sc.OverAlias, other}, sc.Caps, core.TopicAliasesBoundError(sc.OverSize)},
		{"a call that breaks the bound only if its conflicting alias is counted", []string{sc.LongKey, sc.FitAlias}, sc.Caps, core.TopicAliasConflictError(0)},
		{"a call whose only alias is over a lowered key cap and a key of another Topic", []string{sc.LongKey}, lowKeyCap, core.TopicAliasConflictError(0)},
	}
}

// The internal store alias-add probe threshold and the counts either side
// of it. These exceed the public supplied-item bound: public calls at those
// counts are refusal cases. Accepted staged alias checks use the read-bound
// fixture below; both threshold counts derive from the store's constant.
const (
	// TopicAliasAtThreshold is the most distinct folded aliases a single-transaction
	// alias add takes (SR-8.2).
	TopicAliasAtThreshold = store.TopicInlineAliasKeys
	// TopicAliasOverThreshold is the least distinct folded aliases that make an
	// alias add staged (SR-8.2).
	TopicAliasOverThreshold = store.TopicInlineAliasKeys + 1
)

// TopicAliasRouteKeySize is the size in bytes of the fresh aliases of a route's
// call (TopicAliasRouteItems), and TopicAliasRouteBigKeySize of the larger ones
// that bring the call over the embedding bound (SR-4.4).
const (
	TopicAliasRouteKeySize    = 4
	TopicAliasRouteBigKeySize = 8
)

// TopicAliasRouteItems returns the items of an alias add of ownKey's Topic that
// names exactly distinct distinct folded keys (SR-8.2), whatever route it takes
// to the store: ownKey in upper case first (a key of the Topic already), then
// distinct-1 fresh aliases of size bytes, then two repeats of fresh ones, one
// of them in upper case (more items than distinct keys, all folding to ones
// already in the call). distinct is at least 3.
func TopicAliasRouteItems(ownKey string, distinct, size int) []string {
	fresh := TopicAliasKeysOfSize(distinct-1, size)
	items := make([]string, 0, distinct+2)
	items = append(items, strings.ToUpper(ownKey))
	items = append(items, fresh...)
	return append(items, fresh[0], strings.ToUpper(fresh[1]))
}

// TopicAliasRouteOutcomes returns the outcomes of TopicAliasRouteItems with
// distinct distinct keys against a Topic of ownKey with no other key (SR-5.2):
// already_key, then added for each fresh alias, then duplicate_in_call twice.
func TopicAliasRouteOutcomes(distinct int) []string {
	out := []string{core.TopicOutcomeAlreadyKey}
	out = append(out, slices.Repeat([]string{core.TopicOutcomeAdded}, distinct-1)...)
	return append(out, core.TopicOutcomeDuplicateInCall, core.TopicOutcomeDuplicateInCall)
}

// TopicAliasRepeated is an alias list of more items than the single-transaction
// threshold whose distinct folded forms stay within it (SR-8.2): Distinct
// distinct keys (TopicAliasAtThreshold), then repeats of them by exact copy and
// by upper-case spelling, so Items has more than Distinct entries. This is a
// store-threshold fixture; its unsplit public call exceeds the item bound.
type TopicAliasRepeated struct {
	Items    []string
	Distinct int
}

// TopicAliasRepeatedItems returns the list, over TopicAliasAtThreshold fresh
// keys of TopicAliasRouteKeySize bytes.
func TopicAliasRepeatedItems() TopicAliasRepeated {
	keys := TopicAliasKeysOfSize(TopicAliasAtThreshold, TopicAliasRouteKeySize)
	items := slices.Clone(keys)
	items = append(items, strings.ToUpper(keys[0]), keys[1], strings.ToUpper(keys[len(keys)-1]))
	return TopicAliasRepeated{Items: items, Distinct: len(keys)}
}

// TopicAliasRefusal is an alias add that the checks refuse (SR-7), built to
// compare permitted inline and read-bound staged routes: the same call at
// each permitted distinct count gets the same error. Oversized public lists
// receive the earlier count-limit error instead.
type TopicAliasRefusal struct {
	Name  string
	Items []string
	Caps  TopicsCaps
	// Want is the one error the call gets, given the owner's storage bytes in use
	// before it.
	Want func(used int64) *core.TopicError
}

// The call positions the refusals place their special keys at: fresh aliases'
// positions, clear of the two that the call repeats.
const (
	topicAliasRefusalAt  = 10
	topicAliasRefusalAt2 = 20
	topicAliasRefusalAt3 = 30
)

// TopicAliasRefusals returns the error-order cases (SR-7's tiers: the key cap
// by lowest position, then the bound, tier 8's conflict, tier 9's storage cap)
// for a call of distinct distinct keys against ownKey's Topic, which holds the
// alias fixture's value and no other key, in an owner whose other Topic is
// keyed TopicAliasWombat. distinct is at least 40.
func TopicAliasRefusals(ownKey string, distinct int) []TopicAliasRefusal {
	with := func(size int, at map[int]string) []string {
		items := TopicAliasRouteItems(ownKey, distinct, size)
		for pos, k := range at {
			items[pos] = k
		}
		return items
	}
	caps := TopicsConfigDefaults()
	keyCap := int64(len(TopicAliasWombat))
	small, large := TopicAliasOfSize(int(keyCap)+1), TopicAliasOfSize(int(keyCap)+2)
	newCount := int64(distinct - 2) // the fresh aliases, one of them replaced by another Topic's key
	// The bound case's fresh aliases are the least size that breaks the bound
	// (at least TopicAliasRouteBigKeySize), so a call of few keys breaks it too.
	fixed := int64(len(TopicAliasValue)) + int64(len(ownKey)) + core.TopicEmbeddingOverhead
	bigSize := max(int64(TopicAliasRouteBigKeySize), (core.TopicEmbeddingBound-fixed-newCount)/newCount+1)
	boundSize := fixed + newCount*bigSize + newCount
	return []TopicAliasRefusal{
		{"a key over the cap, lowest position, before a conflicting alias",
			with(TopicAliasRouteKeySize, map[int]string{topicAliasRefusalAt: TopicAliasWombat, topicAliasRefusalAt2: small, topicAliasRefusalAt3: large}),
			caps.With(TopicsConfigKeyMaxKeyBytes, keyCap),
			func(int64) *core.TopicError {
				return core.TopicAliasTooLargeError(topicAliasRefusalAt2, int64(len(small)), keyCap)
			}},
		{"the bound before a conflicting alias",
			with(int(bigSize), map[int]string{topicAliasRefusalAt: TopicAliasWombat}), caps,
			func(int64) *core.TopicError { return core.TopicAliasesBoundError(boundSize) }},
		{"a conflicting alias before the storage cap",
			with(TopicAliasRouteKeySize, map[int]string{topicAliasRefusalAt: TopicAliasWombatUpper}),
			caps.With(TopicsConfigKeyMaxStorageBytes, topicAliasTinyStorage),
			func(int64) *core.TopicError { return core.TopicAliasConflictError(topicAliasRefusalAt) }},
		{"the storage cap",
			with(TopicAliasRouteKeySize, nil), caps.With(TopicsConfigKeyMaxStorageBytes, topicAliasTinyStorage),
			func(used int64) *core.TopicError { return core.TopicCapStorageError(used, topicAliasTinyStorage) }},
	}
}

// The read-bound scenario's sizes (SR-8.2, SR-17.4): dead values of two lengths,
// both above the live value's, so the largest-live-value walk crosses a length
// boundary, resuming in the middle of one length and then entering the next.
const (
	topicAliasDeadLarge = 64
	topicAliasDeadMid   = 32
)

// TopicAliasReadBound is the read-bound scenario's Topic (SR-8.2, Resolution 61):
// one live value, Live, below DeadLarge and DeadMid, each a list of removed
// values, together more than store.TopicValueReadBound of them, so the largest
// live value cannot be found within one transaction's reads. A permitted
// alias add with a free key stages and finds it through the continued walk's
// next read snapshot.
type TopicAliasReadBound struct {
	Live      []byte
	DeadLarge [][]byte
	DeadMid   [][]byte
}

// SeedTopicAliasReadBound seeds owner's Topic of key with the scenario: the live
// value (TopicAliasValue) and the dead values, which are then removed through
// two direct store calls above half the inline remove capacity. These are
// store setup, independent of the public supplied-item limit; their rows are
// marked removed and kept (not purged) and the owner's counters stay
// consistent. An optional live value preserves an existing caller fixture;
// an existing Topic is extended without seeding its live value again.
func SeedTopicAliasReadBound(tb testing.TB, s *store.Store, owner, key string, live ...[]byte) TopicAliasReadBound {
	tb.Helper()
	k, err := topickey.Parse(topickey.ParamKey, key)
	if err != nil {
		tb.Fatalf("testkit.SeedTopicAliasReadBound: %v", err)
	}
	half := store.TopicValueReadBound * 3 / 4
	if half <= store.TopicInlineRemoveValues/2 || half > store.TopicInlineRemoveValues || 2*half <= store.TopicValueReadBound {
		tb.Fatalf("testkit.SeedTopicAliasReadBound: %d dead values per length no longer defer the purge and pass the read bound", half)
	}
	sc := TopicAliasReadBound{
		Live:      []byte(TopicAliasValue),
		DeadLarge: TopicStoreValues(half, topicAliasDeadLarge),
		DeadMid:   TopicStoreValues(half, topicAliasDeadMid),
	}
	if len(live) > 0 {
		sc.Live = live[0]
	}
	seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{{Written: k.Written, Folded: k.Folded}}}
	page, err := s.ReadTopicGet(context.Background(), store.TopicGetQuery{Owner: owner, FoldedKey: k.Folded, AfterPosition: -1, Limit: 1})
	if err != nil {
		tb.Fatal(err)
	}
	if !page.Found {
		seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: sc.Live})
	}
	for _, dead := range [][][]byte{sc.DeadLarge, sc.DeadMid} {
		for _, v := range dead {
			seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: v})
		}
	}
	ctx := context.Background()
	if _, err := s.TestOnlySeedTopicValues(ctx, seed); err != nil {
		tb.Fatalf("testkit.SeedTopicAliasReadBound: seed: %v", err)
	}
	for _, dead := range [][][]byte{sc.DeadLarge, sc.DeadMid} {
		res, err := s.RemoveTopicValues(ctx, store.TopicRemoveRequest{Owner: owner, FoldedKey: k.Folded, Values: dead})
		if err != nil || !res.Found || res.Deleted || slices.Contains(res.Removed, false) {
			tb.Fatalf("testkit.SeedTopicAliasReadBound: remove %d dead values = (%+v, %v)", len(dead), res, err)
		}
	}
	return sc
}

// TopicKeyState is a Topic's key state as the store holds it: its key version,
// its key rows in place order and its key document.
type TopicKeyState struct {
	// Version is the Topic's key version.
	Version int64
	// Written are the written forms of the key rows, ascending by place;
	// Places are their places.
	Written []string
	Places  []int64
	// Document is the Topic's row in its owner's key index, "" when it has none.
	Document string
	// HasDocument reports a document row exists.
	HasDocument bool
}

// ReadTopicKeyState reads the key state of owner's live Topic that has key, by
// raw SQL on s's database. It fails tb when the Topic does not exist.
func ReadTopicKeyState(tb testing.TB, s *store.Store, owner, key string) TopicKeyState {
	tb.Helper()
	k, err := topickey.Parse(topickey.ParamKey, key)
	if err != nil {
		tb.Fatalf("testkit.ReadTopicKeyState: %v", err)
	}
	ctx := context.Background()
	db := s.DB()
	var ownerID, topicID, version int64
	if err := db.QueryRowContext(ctx, `SELECT o.owner_id, k.topic_id, t.key_version
		FROM topic_owners o JOIN topic_keys k ON k.owner_id = o.owner_id
		JOIN topics t ON t.topic_id = k.topic_id
		WHERE o.owner = ? AND k.folded = ? AND t.state = 'live'`, owner, k.Folded).Scan(&ownerID, &topicID, &version); err != nil {
		tb.Fatalf("testkit.ReadTopicKeyState: the Topic: %v", err)
	}
	st := TopicKeyState{Version: version}
	rows, err := db.QueryContext(ctx, `SELECT written, place FROM topic_keys WHERE topic_id = ? ORDER BY place`, topicID)
	if err != nil {
		tb.Fatalf("testkit.ReadTopicKeyState: key rows: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var w string
		var p int64
		if err := rows.Scan(&w, &p); err != nil {
			tb.Fatalf("testkit.ReadTopicKeyState: scan: %v", err)
		}
		st.Written, st.Places = append(st.Written, w), append(st.Places, p)
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("testkit.ReadTopicKeyState: key rows: %v", err)
	}
	var n int64
	index := "topic_key_fts_" + strconv.FormatInt(ownerID, 10)
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+index+` WHERE rowid = ?`, topicID).Scan(&n); err != nil {
		tb.Fatalf("testkit.ReadTopicKeyState: document: %v", err)
	}
	if st.HasDocument = n == 1; st.HasDocument {
		if err := db.QueryRowContext(ctx, `SELECT text FROM `+index+` WHERE rowid = ?`, topicID).Scan(&st.Document); err != nil {
			tb.Fatalf("testkit.ReadTopicKeyState: document text: %v", err)
		}
	}
	return st
}

// TopicKeyVersionCounter reads the one key-version counter.
func TopicKeyVersionCounter(tb testing.TB, s *store.Store) int64 {
	tb.Helper()
	var v int64
	if err := s.DB().QueryRowContext(context.Background(), `SELECT last_value FROM topic_key_version_counter WHERE id = 1`).Scan(&v); err != nil {
		tb.Fatalf("testkit.TopicKeyVersionCounter: %v", err)
	}
	return v
}

// TopicValueRowsOf returns a snapshot of every value row stored under
// owner's live Topic that has key (number, position, bytes, marks and hash),
// ascending by number, for a test that proves a key change left the value
// rows untouched.
func TopicValueRowsOf(tb testing.TB, s *store.Store, owner, key string) []string {
	tb.Helper()
	k, err := topickey.Parse(topickey.ParamKey, key)
	if err != nil {
		tb.Fatalf("testkit.TopicValueRowsOf: %v", err)
	}
	rows, err := s.DB().QueryContext(context.Background(), `SELECT v.value_number, v.position, v.bytes, v.removed, v.collapsed, v.hash
		FROM topic_values v JOIN topic_keys k ON k.topic_id = v.topic_id
		JOIN topic_owners o ON o.owner_id = k.owner_id
		WHERE o.owner = ? AND k.folded = ? ORDER BY v.value_number`, owner, k.Folded)
	if err != nil {
		tb.Fatalf("testkit.TopicValueRowsOf: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var number, position, removed, collapsed, hash int64
		var b []byte
		if err := rows.Scan(&number, &position, &b, &removed, &collapsed, &hash); err != nil {
			tb.Fatalf("testkit.TopicValueRowsOf: scan: %v", err)
		}
		out = append(out, fmt.Sprintf("%d/%d/%x/%d/%d/%d", number, position, b, removed, collapsed, hash))
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("testkit.TopicValueRowsOf: %v", err)
	}
	return out
}

// TopicKeyStreamAlphabet is the characters the streaming validator's
// fuzz-style table builds its inputs from: content and ASCII space; Cc and
// White_Space characters (tab, U+0085 next line); non-Cc White_Space (no-break
// space, em space); Cf (U+200B); an invalid byte, a lone lead byte and a
// truncated three-byte sequence; a two-byte letter, an emoji and an emoji
// joiner sequence's parts. Every ordering of up to TopicKeyStreamLength of
// them is an input.
var TopicKeyStreamAlphabet = []string{
	"a", " ", "\t", "\u0085", " ", " ", "​", "\u0000",
	"\xff", "\xc3", "\xe2\x82", "é", "\U0001f469", "‍",
}

// TopicKeyStreamLength is the most characters of a fuzz-style input.
const TopicKeyStreamLength = 4

// TopicKeyStreamInputs returns every string of up to TopicKeyStreamLength
// characters of TopicKeyStreamAlphabet, the empty string first.
func TopicKeyStreamInputs() []string {
	out := []string{""}
	layer := []string{""}
	for n := 0; n < TopicKeyStreamLength; n++ {
		var next []string
		for _, s := range layer {
			for _, c := range TopicKeyStreamAlphabet {
				next = append(next, s+c)
			}
		}
		out = append(out, next...)
		layer = next
	}
	return out
}

// TopicKeyStreamLarge describes the large input of the constant-memory test:
// Chunk repeated Repeats times (a valid key), followed by Tail, which makes
// the whole refused with Rule.
type TopicKeyStreamLarge struct {
	Chunk   []byte
	Repeats int
	Tail    string
	Rule    string
}

// TopicKeyStreamLargeInput returns the large input: about 8 MiB of a valid
// key, then a Cf character in the last chunk.
func TopicKeyStreamLargeInput() TopicKeyStreamLarge {
	const chunk, repeats = 1 << 16, 1 << 7
	return TopicKeyStreamLarge{
		Chunk:   []byte(strings.Repeat(string(rune(topicAddFiller)), chunk)),
		Repeats: repeats,
		Tail:    "​",
		Rule:    TopicKeyRuleControlOrFormat,
	}
}

// topicAliasTinyStorage is the storage cap of the cases that need the cap
// broken by any owner holding a Topic: the smallest cap the config accepts
// (a cap must be positive).
const topicAliasTinyStorage = 1

// TopicAliasTinyStorage is the smallest valid storage cap, below any seeded
// alias test Topic, for boundary tests that must reach the storage refusal.
const TopicAliasTinyStorage = topicAliasTinyStorage
