package testkit

// Fixtures of the alias operations' cap, size and bound scenarios (PRD CE-1 to
// CE-3, CE-5 to CE-7, CE-9, CE-10, CE-12, CE-13, CE-16 and AM-16; Epic 10, Task
// t2.f43.fz.mb): the figures every acceptance test of topics_caps_test.go uses
// for alias add and alias remove. Test files hold no key, alias, value, size
// or limit literal (SR-17.6), so each size and refusal comes from here or from
// core's constructors and constants.

import (
	"encoding/json"
	"slices"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topickey"
)

// The sizes of the alias cap scenarios.
const (
	topicAliasCapAliasSize = 8
	topicAliasCapKeyCap    = 40
	topicAliasRaceSize     = 16
	topicAliasRaceFit      = 5
	topicAliasRacePairs    = 6
)

// TopicAliasBadText is an alias that breaks a key rule: Name says which, Alias
// is the text and Rule the rule it breaks.
type TopicAliasBadText struct {
	Name  string
	Alias string
	// Err is the refusal an alias of this text gets at position Pos of a call.
	Err func(pos int64) *core.TopicError
}

// TopicAliasBadTexts returns the invalid alias texts every CLI argument can
// carry (the raw-byte and U+0000 cases are KV-4's and KV-5's): one holding a
// Cf character, and one empty after trimming.
func TopicAliasBadTexts() []TopicAliasBadText {
	return []TopicAliasBadText{
		{"a zero width space inside", "Example​ Wombat", func(pos int64) *core.TopicError {
			return core.TopicAliasError(pos, topickey.RuleControlOrFormat)
		}},
		{"only non-ASCII white space", " 　", func(pos int64) *core.TopicError {
			return core.TopicAliasError(pos, topickey.RuleEmpty)
		}},
	}
}

// TopicAliasStorage is the storage-cap scenario (CE-1, CE-9, CE-10): a Topic of
// Key and Value, an alias Held that is added first, an alias Refused of the
// same size (so it passes exactly when Held's bytes are free), and an alias
// Smaller of one byte less (which passes one byte sooner).
type TopicAliasStorage struct {
	Key, Value string
	Held       string
	Refused    string
	Smaller    string
}

// TopicAliasStorageScenario returns the scenario.
func TopicAliasStorageScenario() TopicAliasStorage {
	same := TopicAliasKeysOfSize(2, topicAliasCapAliasSize)
	return TopicAliasStorage{
		Key: TopicAddKeys(1)[0], Value: TopicAddValueFirst,
		Held: same[0], Refused: same[1],
		Smaller: TopicAliasKeysOfSize(1, topicAliasCapAliasSize-1)[0],
	}
}

// TopicAliasKeyCap is the key-size cap scenario (CE-5, CE-7, AM-16): Caps lower
// the key cap to Cap; Fit is an alias of exactly Cap bytes, Over one of one byte
// more (OverSize), and Other a short fresh alias, all distinct by folded form.
type TopicAliasKeyCap struct {
	Caps     TopicsCaps
	Cap      int64
	Fit      string
	Over     string
	OverSize int64
	Other    string
}

// TopicAliasKeyCapScenario returns the scenario.
func TopicAliasKeyCapScenario() TopicAliasKeyCap {
	return TopicAliasKeyCap{
		Caps: TopicsConfigDefaults().With(TopicsConfigKeyMaxKeyBytes, topicAliasCapKeyCap),
		Cap:  topicAliasCapKeyCap,
		Fit:  TopicAliasOfSize(topicAliasCapKeyCap), Over: TopicAliasOfSize(topicAliasCapKeyCap + 1),
		OverSize: topicAliasCapKeyCap + 1,
		Other:    TopicAliasKeysOfSize(1, topicAliasCapAliasSize)[0],
	}
}

// TopicAliasStorageRace is the concurrent storage-cap scenario (CE-12): one
// Topic of Key and Value exists, then Requests (alias adds and value adds, each
// of one distinct item of CallBytes bytes, interleaved) all run at once under
// Caps, whose storage cap holds the Topic and exactly Fit of the calls. Every
// call that does not fit gets Refusal, which is the same whatever the order:
// a call is refused only when the owner already holds the cap's bytes.
type TopicAliasStorageRace struct {
	Caps      TopicsCaps
	Key       string
	Value     string
	Requests  []TopicRequest
	Fit       int
	CallBytes int64
	Refusal   *core.TopicError
}

// TopicAliasStorageRaceScenario returns the scenario.
func TopicAliasStorageRaceScenario() TopicAliasStorageRace {
	key, value := TopicAddKeys(1)[0], TopicAddValueFirst
	aliases := TopicAliasKeysOfSize(topicAliasRacePairs, topicAliasRaceSize)
	var reqs []TopicRequest
	for i, a := range aliases {
		reqs = append(reqs,
			TopicAliasReq(TopicOpAliasAdd, key, a),
			TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg(key), Values: []string{string(TopicAddValueOfSize(i+1, topicAliasRaceSize))}})
	}
	limit := int64(len(key)+len(value)) + topicAliasRaceFit*topicAliasRaceSize
	return TopicAliasStorageRace{
		Caps: TopicsConfigDefaults().With(TopicsConfigKeyMaxStorageBytes, limit),
		Key:  key, Value: value,
		Requests: reqs, Fit: topicAliasRaceFit, CallBytes: topicAliasRaceSize,
		Refusal: core.TopicCapStorageError(limit, limit),
	}
}

// TopicAliasBoundRace is the concurrent bound scenario (CE-13): the Topic of
// Bound.Keys holding Small, a large value Large that fits the bound alone, and
// the alias Bound.OverAlias that fits alone; together they pass it by one
// byte, reporting Bound.OverSize either way.
type TopicAliasBoundRace struct {
	Bound TopicAliasBound
	Small string
	Large string
	// AddRefusal is the refusal the large value's add gets when the alias add
	// came first, and AliasRefusal the alias add's when the add came first.
	AddRefusal   *core.TopicError
	AliasRefusal *core.TopicError
}

// TopicAliasBoundRaceScenario returns the scenario.
func TopicAliasBoundRaceScenario() TopicAliasBoundRace {
	b := TopicAliasBoundScenario()
	return TopicAliasBoundRace{
		Bound: b, Small: TopicAliasValue, Large: string(TopicAddValueOfSize(0, b.ValueSize)),
		AddRefusal:   core.TopicValueBoundError(0, b.OverSize),
		AliasRefusal: core.TopicAliasesBoundError(b.OverSize),
	}
}

// TopicAliasKeysSize is the size of a Topic's key set as the embedding bound
// counts it (SR-4.4): the bytes of the display key and every alias, plus one
// separator per alias.
func TopicAliasKeysSize(displayKey string, aliases []string) int64 {
	n := int64(len(displayKey))
	for _, a := range aliases {
		n += int64(len(a)) + 1
	}
	return n
}

// TopicWithinBound reports whether a value of valueBytes bytes in a Topic whose
// keys total keysSize bytes is within the embedding bound.
func TopicWithinBound(valueBytes int, keysSize int64) bool {
	return int64(valueBytes)+keysSize+core.TopicEmbeddingOverhead <= core.TopicEmbeddingBound
}

// TopicAliasListWithout returns aliases without the entries equal to drop.
func TopicAliasListWithout(aliases []string, drop ...string) []string {
	out := make([]string, 0, len(aliases))
	for _, a := range aliases {
		if !slices.Contains(drop, a) {
			out = append(out, a)
		}
	}
	return out
}

// The alias operations' CLI table lines and `--json` keys (SD-3): the first
// line says whether the key named one of the owner's Topics, then the header
// and one row per position, which are the add's (TopicAddTableHeader).
const (
	TopicAliasTableFoundYes = "found: yes"
	TopicAliasTableFoundNo  = "found: no"
	TopicAliasTableHeader   = TopicAddTableHeader
)

// TopicRawArgsAliasBytes returns the exact arguments of an alias add or alias
// remove of aliases (nil leaves out `aliases`) to key, each string's bytes sent
// as they are: the quote, the backslash and every byte below U+0020 escaped,
// invalid UTF-8 untouched.
func TopicRawArgsAliasBytes(key string, aliases []string) json.RawMessage {
	var bodies []string
	if aliases != nil {
		bodies = make([]string, len(aliases))
		for i, a := range aliases {
			bodies[i] = topicRawJSONBody(a)
		}
	}
	return TopicRawArgsAlias(topicRawJSONBody(key), bodies)
}

// TopicAliasRefusalOfRule returns the tier-5 refusal of the alias at position
// pos that breaks the key rule whose text is rule (one of the TopicKeyRule*
// constants, which the refused-key fixtures carry).
func TopicAliasRefusalOfRule(pos int64, rule string) *core.TopicError {
	for _, r := range []topickey.Rule{topickey.RuleEmpty, topickey.RuleInvalidUTF8, topickey.RuleControlOrFormat} {
		if rule == r.Text() {
			return core.TopicAliasError(pos, r)
		}
	}
	return nil
}
