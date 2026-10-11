package testkit

// Helpers for the acceptance tests of Topic search over raw MCP arguments
// (Epic 9, Task t2.f43.6i.uz; PRD SR-14.4's text rule). They sit apart from
// topic_raw_args.go so they are only this lane's.
//
//   - TopicRawArgsSearch: the exact argument bytes of a search whose text is
//     given as the bytes between its quotes, with the mode beside it.
//   - TopicRawSearchCases: raw text payloads (valid escapes, invalid UTF-8,
//     unpaired surrogate escapes) and what core must make of each.
//   - TopicRawSearchCLIRequests: the CLI request equivalent to each case,
//     with the decoded bytes written out by hand (an unpaired surrogate
//     decodes to the generalized UTF-8 form of its code point: three bytes
//     beginning 0xED).

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/gabemahoney/recall/internal/core"
)

// TopicRawArgsSearch returns an argument object holding `text` as the exact
// bytes between its quotes and, when mode is not empty, a `mode`.
func TopicRawArgsSearch(textBody, mode string) json.RawMessage {
	out := `{"` + string(TopicParamText) + `":"` + textBody + `"`
	if mode != "" {
		out += `,"` + string(TopicParamMode) + `":` + strconv.Quote(mode)
	}
	return json.RawMessage(out + "}")
}

// TopicRawSearchCase is one raw search payload and the refusal text it must
// get; WantText is empty when the text is valid and the lexical search
// succeeds.
type TopicRawSearchCase struct {
	Name     string
	Args     json.RawMessage
	WantText string
}

// TopicRawSearchCases is the raw-decoding table for search: valid escapes (a
// surrogate pair and a BMP escape included) beside a lexical mode, then
// invalid UTF-8 bytes, a lone high and a lone low surrogate escape and a
// reversed pair in the text, each refused whatever the mode.
func TopicRawSearchCases() []TopicRawSearchCase {
	invalid := core.ErrTopicTextInvalidUTF8.Error()
	pair := rawUEsc("d83d") + rawUEsc("de00")
	lexical := core.TopicSearchModeLexical
	return []TopicRawSearchCase{
		{Name: "valid escapes", Args: TopicRawArgsSearch(`a\n\t\"\\\/b`+rawUEsc("00e9")+pair, lexical)},
		{Name: "invalid bytes", Args: TopicRawArgsSearch("a\xff\xfeb", lexical), WantText: invalid},
		{Name: "invalid bytes in the default mode", Args: TopicRawArgsSearch("a\xc0\xafb", ""), WantText: invalid},
		{Name: "a lone high surrogate", Args: TopicRawArgsSearch("x"+rawUEsc("d800")+"y", lexical), WantText: invalid},
		{Name: "a lone low surrogate", Args: TopicRawArgsSearch("x"+rawUEsc("dc00")+"y", lexical), WantText: invalid},
		{Name: "a reversed pair", Args: TopicRawArgsSearch(rawUEsc("de00")+rawUEsc("d83d"), lexical), WantText: invalid},
	}
}

// TopicRawSearchCLIRequests maps the Name of each TopicRawSearchCases entry
// to the CLI request whose argv holds the bytes the payload decodes to.
func TopicRawSearchCLIRequests() map[string]TopicRequest {
	lexical := TopicModeArg(core.TopicSearchModeLexical)
	req := func(text string, mode *string) TopicRequest {
		return TopicRequest{Op: TopicOpSearch, Text: TopicTextArg(text), Mode: mode}
	}
	return map[string]TopicRequest{
		"valid escapes":                     req("a\n\t\"\\/bé\U0001F600", lexical),
		"invalid bytes":                     req("a\xff\xfeb", lexical),
		"invalid bytes in the default mode": req("a\xc0\xafb", nil),
		"a lone high surrogate":             req("x\xed\xa0\x80y", lexical),
		"a lone low surrogate":              req("x\xed\xb0\x80y", lexical),
		"a reversed pair":                   req("\xed\xb8\x80\xed\xa0\xbd", lexical),
	}
}

// The message-corpus item of the search separation test (PRD SP-1, search
// part): one new message in channel one by the human (a member), holding the
// first two search words and a marker no Topic value holds. A message search
// for the words finds it and a Topic search for them never does.
const (
	topicSearchSeparationMsg = jsonlMessagePrefix + "93"

	// TopicSearchSeparationMarker is the word only the message holds.
	TopicSearchSeparationMarker = "lighthouse"
)

// TopicSearchSeparationText is the message's text.
const TopicSearchSeparationText = TopicSearchWordA + " " + TopicSearchWordB + " " + TopicSearchSeparationMarker + " keeper"

// TopicSearchSeparationScript adds the message.
var TopicSearchSeparationScript = JSONLScript{Name: "topic-search-separation", Records: []JSONLRecord{
	jsonlMessage(JSONLChannelOne, topicSearchSeparationMsg, JSONLHuman, 33, TopicSearchSeparationText),
}}

// TopicStoreValueWord is the word every value TopicStoreValues makes holds
// (and so every bulk and read value): a lexical search of it matches each of
// them, and no other word of the fixtures.
func TopicStoreValueWord() string {
	v := string(TopicStoreValues(1, TopicStoreValueMinSize)[0])
	word, _, _ := strings.Cut(v, "-")
	return word
}

// TopicAddValueSharedWord is the word the first two placeholder add values
// (TopicAddValueFirst and TopicAddValueSecond) share and no key of the
// fixtures holds: a lexical search of it finds both and nothing else.
func TopicAddValueSharedWord() string {
	first, second := strings.Fields(TopicAddValueFirst), strings.Fields(TopicAddValueSecond)
	for _, w := range first {
		if slices.Contains(second, w) && !strings.Contains(TopicKeyPlaceholder, w) {
			return w
		}
	}
	panic("testkit.TopicAddValueSharedWord: the placeholder values share no word")
}
