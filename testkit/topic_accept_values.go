package testkit

// Helpers for the acceptance tests of Topic keys, values and input forms
// (Epic 6b, Task t2.f43.m5.ce; PRD KV-4, KV-5). They sit apart from
// topic_raw_args.go and topic_add_fixture.go so they are only this lane's.
//
//   - TopicRawArgsAddBytes: the exact argument bytes of an add whose key and
//     values are given as Go strings, invalid UTF-8 and U+0000 included. A
//     Go map cannot carry them over MCP (encoding/json repairs invalid UTF-8,
//     and the CLI's argv cannot hold U+0000), so the tests that need both send
//     these bytes through RunMCPTopicRaw.
//   - TopicRawAddCLIRequests: the CLI request equivalent to each failing
//     TopicRawAddCases payload, with the bytes the payload decodes to written
//     out by hand (an unpaired surrogate decodes to the generalized UTF-8 form
//     of its code point: three bytes beginning 0xED).

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// topicRawJSONBody returns s as the bytes between a JSON string's quotes:
// the quote, the backslash and every byte below U+0020 as an escape, every
// other byte (invalid UTF-8 included) unchanged.
func topicRawJSONBody(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\' || c < 0x20:
			b.WriteString(fmt.Sprintf("\\u%04x", c))
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// TopicRawArgsAddBytes returns the exact arguments of an add of values (nil
// leaves out `values`) to key, each string's bytes sent as they are.
func TopicRawArgsAddBytes(key string, values []string) json.RawMessage {
	var bodies []string
	if values != nil {
		bodies = make([]string, len(values))
		for i, v := range values {
			bodies[i] = topicRawJSONBody(v)
		}
	}
	return TopicRawArgsAdd(topicRawJSONBody(key), bodies)
}

// TopicRawAddCLIRequests maps the Name of each TopicRawAddCases entry that
// carries a payload to the CLI request whose argv holds the bytes the payload
// decodes to. The payload that stores valid text maps to the request of the
// same stored text.
func TopicRawAddCLIRequests() map[string]TopicRequest {
	add := func(key string, values ...string) TopicRequest {
		return TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg(key), Values: values}
	}
	key := TopicKeyPlaceholder
	return map[string]TopicRequest{
		"valid escapes":                     add(key, "a\n\t\"\\/b", "xéy", "\U0001F600"),
		"invalid bytes in the key":          add("a\xff\xfeb", TopicAddValueFirst),
		"a lone high surrogate in the key":  add("x\xed\xa0\x80y", TopicAddValueFirst),
		"a lone low surrogate in the key":   add("x\xed\xb0\x80y", TopicAddValueFirst),
		"invalid bytes in the second value": add(key, TopicAddValueFirst, "a\xff\xfeb"),
		"invalid bytes in the third value":  add(key, TopicAddValueFirst, TopicAddValueSecond, "a\xc0\xafb"),
		"a lone high surrogate in a value":  add(key, TopicAddValueFirst, "x\xed\xa0\x80y"),
		"a lone low surrogate in a value":   add(key, "x\xed\xb0\x80y"),
		"a reversed pair in a value":        add(key, "\xed\xb8\x80\xed\xa0\xbd"),
	}
}

// TopicsConfigOfCaps is the valid topics.yaml that writes every cap of caps,
// so a test sets a lowered or raised cap set from one TopicsCaps value.
func TopicsConfigOfCaps(caps TopicsCaps) TopicsConfigFixture {
	f := TopicsConfigWith(topicsSpecOf(caps))
	f.Name = "caps-of-a-scenario"
	return f
}

// The message-side scripts of the Topic durability and separation tests
// (PRD EA-16, SP-1, SP-2): two new messages in channel one by the human (a
// member), then an edit of the first and a delete of the second. A Topic row
// shares no table with them, so none of these may touch one.
const (
	topicSeparationMsgFirst  = jsonlMessagePrefix + "91"
	topicSeparationMsgSecond = jsonlMessagePrefix + "92"

	// TopicSeparationTextFirst and ...Second are the new messages' texts and
	// TopicSeparationTextEdited the first's text after the edit; a lexical
	// query for the first finds it.
	TopicSeparationTextFirst  = "Example release planning notes for the standup"
	TopicSeparationTextSecond = "Example follow up about the migration checklist"
	// TopicSeparationTextEdited is the edit's text.
	TopicSeparationTextEdited = "Example release planning notes revised after review"
)

// TopicSeparationScriptNew adds the two messages.
var TopicSeparationScriptNew = JSONLScript{Name: "topic-separation-new", Records: []JSONLRecord{
	jsonlMessage(JSONLChannelOne, topicSeparationMsgFirst, JSONLHuman, 31, TopicSeparationTextFirst),
	jsonlMessage(JSONLChannelOne, topicSeparationMsgSecond, JSONLHuman, 32, TopicSeparationTextSecond),
}}

// TopicSeparationScriptEditDelete edits the first message and deletes the
// second.
var TopicSeparationScriptEditDelete = JSONLScript{Name: "topic-separation-edit-delete", Records: []JSONLRecord{
	{Kind: jsonl.KindEdit, Conversation: JSONLChannelOne, ID: topicSeparationMsgFirst, Text: TopicSeparationTextEdited},
	{Kind: jsonl.KindDelete, Conversation: JSONLChannelOne, ID: topicSeparationMsgSecond},
}}

// The sizes of the lowered-size-cap scenario (PRD CE-11): a Topic created
// under the default caps with a key and a first value over the lowered caps
// the scenario then sets.
const (
	topicSizeScenarioKeySize   = 100
	topicSizeScenarioFirstSize = 200
	topicSizeScenarioKeyCap    = 60
	topicSizeScenarioValueCap  = 120
)

// TopicSizeScenario is the lowered-size-cap scenario: Key and FirstValue are
// accepted under the default caps and are over Caps' key and value caps.
type TopicSizeScenario struct {
	// Key and FirstValue are the Topic created under the default caps.
	Key, FirstValue string

	// Caps lowers the key and value size caps below the sizes of Key and
	// FirstValue (the other caps are the defaults).
	Caps TopicsCaps

	// FitValue is a new value of exactly the lowered value cap, OverValue one
	// of one byte more and OverSize its size.
	FitValue, OverValue string
	OverSize            int64

	// FitKey is a new key of exactly the lowered key cap, OverKey one of one
	// byte more and OverKeySize its size.
	FitKey, OverKey string
	OverKeySize     int64
}

// TopicSizeScenarioOf returns the scenario.
func TopicSizeScenarioOf() TopicSizeScenario {
	caps := TopicsConfigDefaults().
		With(TopicsConfigKeyMaxKeyBytes, topicSizeScenarioKeyCap).
		With(TopicsConfigKeyMaxValueBytes, topicSizeScenarioValueCap)
	return TopicSizeScenario{
		Key:         TopicAddKeyOfSize(topicSizeScenarioKeySize),
		FirstValue:  string(TopicAddValueOfSize(0, topicSizeScenarioFirstSize)),
		Caps:        caps,
		FitValue:    string(TopicAddValueOfSize(1, topicSizeScenarioValueCap)),
		OverValue:   string(TopicAddValueOfSize(2, topicSizeScenarioValueCap+1)),
		OverSize:    topicSizeScenarioValueCap + 1,
		FitKey:      TopicAddKeyOfSize(topicSizeScenarioKeyCap),
		OverKey:     TopicAddKeyOfSize(topicSizeScenarioKeyCap + 1),
		OverKeySize: topicSizeScenarioKeyCap + 1,
	}
}

// The add table's fixed text (`recall topic add` without --json): the created
// line, then a header over one row per call position.
const (
	TopicAddTableCreatedYes = "created: yes"
	TopicAddTableCreatedNo  = "created: no"
	TopicAddTableHeader     = "POSITION OUTCOME"
)

// The figures of the concurrent-add scenarios (PRD CE-4, CE-12): a cap the
// calls reach and more distinct adds than fit.
const (
	topicRaceTopicCap = 6
	topicRaceValueCap = 5
	topicRaceCalls    = 12
)

// TopicRaceScenario is a cap that more concurrent adds than fit race for: the
// caps to run under, one add per call (each distinct from the others), the
// refusal every call that does not fit must get and the number of values and
// of Topics that end up stored (the figure the cap limits, and the other one
// it implies).
type TopicRaceScenario struct {
	Caps      TopicsCaps
	Requests  []TopicRequest
	Refusal   *core.TopicError
	FitValues int64
	FitTopics int64
}

func topicRaceRequests(keys []string, values [][]string) []TopicRequest {
	out := make([]TopicRequest, len(keys))
	for i := range out {
		out[i] = TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg(keys[i]), Values: values[i]}
	}
	return out
}

// TopicRaceTopics races distinct new keys, one value each, for the Topic cap.
func TopicRaceTopics() TopicRaceScenario {
	keys := TopicAddKeys(topicRaceCalls)
	values := make([][]string, len(keys))
	for i := range values {
		values[i] = []string{TopicAddValueFirst}
	}
	return TopicRaceScenario{
		Caps:      TopicsConfigDefaults().With(TopicsConfigKeyMaxTopics, topicRaceTopicCap),
		Requests:  topicRaceRequests(keys, values),
		Refusal:   core.TopicCapTopicsError(topicRaceTopicCap, topicRaceTopicCap),
		FitValues: topicRaceTopicCap,
		FitTopics: topicRaceTopicCap,
	}
}

// topicRaceOneTopic is calls adds of one distinct value each, all to one key.
func topicRaceOneTopic() (key string, requests []TopicRequest) {
	key = TopicAddKeys(1)[0]
	keys := make([]string, topicRaceCalls)
	values := make([][]string, topicRaceCalls)
	for i := range keys {
		keys[i] = key
		values[i] = []string{string(TopicAddValueOfSize(i, TopicStoreValueMinSize))}
	}
	return key, topicRaceRequests(keys, values)
}

// TopicRaceValues races distinct values into one Topic for the value cap.
func TopicRaceValues() TopicRaceScenario {
	_, reqs := topicRaceOneTopic()
	return TopicRaceScenario{
		Caps:      TopicsConfigDefaults().With(TopicsConfigKeyMaxValues, topicRaceValueCap),
		Requests:  reqs,
		Refusal:   core.TopicCapValuesError(topicRaceValueCap, topicRaceValueCap),
		FitValues: topicRaceValueCap,
		FitTopics: 1,
	}
}

// TopicRaceStorage races the same adds for a storage cap that holds the key
// and topicRaceValueCap values exactly.
func TopicRaceStorage() TopicRaceScenario {
	key, reqs := topicRaceOneTopic()
	limit := int64(len(key) + topicRaceValueCap*len(reqs[0].Values[0]))
	return TopicRaceScenario{
		Caps:      TopicsConfigDefaults().With(TopicsConfigKeyMaxStorageBytes, limit),
		Requests:  reqs,
		Refusal:   core.TopicCapStorageError(limit, limit),
		FitValues: topicRaceValueCap,
		FitTopics: 1,
	}
}
