package testkit

// Raw MCP argument builders for the Topic tools (SR-14.4, SR-17.4;
// PRD SD-2 and KV-5): payloads a Go map cannot carry, because
// encoding/json repairs invalid UTF-8 and lone surrogates on the way out.
// Each is the exact argument bytes of one call, sent unmodified by
// RunMCPTopicRaw. They live here, apart from Epic 2's topics_fixture.go,
// and no test file spells one inline (SR-17.6).
//
// Every escape is built by rawUEsc and every invalid byte is written as an
// escape in this file; the expected decoded bytes are worked out by hand
// from RFC 8259 (the string escapes) and the generalized UTF-8 form of a
// surrogate code point (three bytes beginning 0xED), never by calling the
// decoder under test.

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topickey"
)

// topicMCPWireArgs keeps the request's types and presence while quoting strings
// byte for byte. encoding/json's ordinary string encoder repairs invalid UTF-8
// before the server can validate it; RawMessage carries these bytes through the
// SDK transport to the real Topic decoder. Use the same parameter table as the
// ordinary mapping, including input-file items after positional items.
func topicMCPWireArgs(req TopicRequest) (json.RawMessage, error) {
	args, err := topicMCPArgs(req)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	b.WriteByte('{')
	first := true
	writeString := func(s string) {
		b.WriteByte('"')
		b.WriteString(topicRawJSONBody(s))
		b.WriteByte('"')
	}
	for _, p := range TopicParamSpellings {
		v, ok := args[string(p.MCP)]
		if !ok {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		writeString(string(p.MCP))
		b.WriteByte(':')
		switch v := v.(type) {
		case string:
			writeString(v)
		case []string:
			b.WriteByte('[')
			for i, s := range v {
				if i > 0 {
					b.WriteByte(',')
				}
				writeString(s)
			}
			b.WriteByte(']')
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			b.Write(raw)
		}
	}
	b.WriteByte('}')
	return json.RawMessage(b.String()), nil
}

// TopicRawOwnerCase is one raw argument payload carrying `owner`, with
// the exact bytes the Topic handler must hand the closure and whether the
// property counts as supplied.
type TopicRawOwnerCase struct {
	// Name labels the case in a subtest.
	Name string
	// Args are the exact argument bytes.
	Args json.RawMessage
	// Want is the owner's decoded bytes; Supplied reports whether the
	// property was present (the empty string included).
	Want     string
	Supplied bool
	// Malformed reports whether Want is not a well-formed caller identity
	// by construction (it holds invalid UTF-8 or a surrogate), so an admin
	// naming it is refused as malformed.
	Malformed bool
}

// TopicRawArgsOwner returns an argument object whose only member is
// `owner` with body as the exact bytes between the string's quotes.
func TopicRawArgsOwner(body string) json.RawMessage {
	return json.RawMessage(`{"` + string(TopicParamOwner) + `":"` + body + `"}`)
}

// rawUEsc returns the six-character JSON escape for the UTF-16 code unit
// whose four hex digits are hex. The escape is assembled here so this file
// never holds one in a literal.
func rawUEsc(hex string) string { return "\\" + "u" + hex }

// TopicRawOwnerCases is the raw-decoding table: valid escapes, a
// BMP escape, the b, f and r control escapes, a surrogate pair, unpaired
// high and low surrogate escapes, a high surrogate followed by a
// non-surrogate escape, a reversed pair, raw
// invalid UTF-8, the empty owner and the absent owner.
var TopicRawOwnerCases = []TopicRawOwnerCase{
	{Name: "plain", Args: TopicRawArgsOwner(`ab`), Want: "ab", Supplied: true},
	{Name: "escapes", Args: TopicRawArgsOwner(`ab\n\t\"\\\/c`), Want: "ab\n\t\"\\/c", Supplied: true},
	{Name: "surrogate pair", Args: TopicRawArgsOwner(rawUEsc("d83d") + rawUEsc("de00")), Want: "\U0001F600", Supplied: true},
	{Name: "BMP escape", Args: TopicRawArgsOwner("x" + rawUEsc("00e9") + "y"), Want: "x\xc3\xa9y", Supplied: true},
	{Name: "control escapes", Args: TopicRawArgsOwner(`a\b\f\rb`), Want: "a\b\f\rb", Supplied: true},
	{Name: "lone high", Args: TopicRawArgsOwner("x" + rawUEsc("d800") + "y"), Want: "x\xed\xa0\x80y", Supplied: true, Malformed: true},
	{Name: "lone low", Args: TopicRawArgsOwner("x" + rawUEsc("dc00") + "y"), Want: "x\xed\xb0\x80y", Supplied: true, Malformed: true},
	{Name: "high then plain escape", Args: TopicRawArgsOwner(rawUEsc("d800") + rawUEsc("0041")), Want: "\xed\xa0\x80A", Supplied: true, Malformed: true},
	{Name: "reversed pair", Args: TopicRawArgsOwner(rawUEsc("de00") + rawUEsc("d83d")), Want: "\xed\xb8\x80\xed\xa0\xbd", Supplied: true, Malformed: true},
	{Name: "invalid bytes", Args: TopicRawArgsOwner("a\xff\xfeb"), Want: "a\xff\xfeb", Supplied: true, Malformed: true},
	{Name: "empty", Args: TopicRawArgsOwner(``), Want: "", Supplied: true},
	{Name: "absent", Args: json.RawMessage(`{}`), Want: "", Supplied: false},
}

// TopicRawNonObjectArgs are argument payloads that are valid JSON but not
// an object, keyed by label; each is a tier-1 schema rejection.
var TopicRawNonObjectArgs = map[string]json.RawMessage{
	"array":  json.RawMessage(`[1]`),
	"string": json.RawMessage(strconv.Quote("x")),
	"number": json.RawMessage(`7`),
	"bool":   json.RawMessage(`true`),
}

// TopicRawArgsUnknownProperty returns an argument object whose only member
// is a property no Topic tool declares, with a string value.
func TopicRawArgsUnknownProperty(name, value string) json.RawMessage {
	return json.RawMessage(`{` + strconv.Quote(name) + `:` + strconv.Quote(value) + `}`)
}

// TopicRawArgsOwnerThenUnknown returns an argument object whose first member
// is a well-typed `owner` and whose second is a property no Topic tool
// declares, both with string values.
func TopicRawArgsOwnerThenUnknown(owner, name, value string) json.RawMessage {
	return json.RawMessage(`{` + strconv.Quote(string(TopicParamOwner)) + `:` + strconv.Quote(owner) + `,` + strconv.Quote(name) + `:` + strconv.Quote(value) + `}`)
}

// TopicRawArgsOwnerWrongType returns an argument object whose only member is
// `owner` holding a number, a tier-1 wrong-type rejection.
func TopicRawArgsOwnerWrongType() json.RawMessage {
	return json.RawMessage(`{` + strconv.Quote(string(TopicParamOwner)) + `:7}`)
}

// TopicRedactedRawInput returns the raw_input a Topic schema rejection row
// holds for an object argument: the property names in order, each value
// core.CallerPlaceholder (SR-13.3).
func TopicRedactedRawInput(names ...string) string {
	ph := strconv.Quote(core.CallerPlaceholder)
	out := "{"
	for i, n := range names {
		if i > 0 {
			out += ","
		}
		out += strconv.Quote(n) + ":" + ph
	}
	return out + "}"
}

// TopicRedactedRawInputNonObject returns the raw_input a row holds when the
// arguments are not an object: the placeholder alone, as a JSON string.
func TopicRedactedRawInputNonObject() string {
	return strconv.Quote(core.CallerPlaceholder)
}

// ---------------------------------------------------------------------
// recall_topic_add (SR-14.4)
// ---------------------------------------------------------------------

// TopicRawArgsAdd returns an argument object holding `key` and a `values`
// array, each as the exact bytes between a string's quotes. A nil
// valueBodies leaves out `values`; an empty non-nil one is an empty array.
func TopicRawArgsAdd(keyBody string, valueBodies []string) json.RawMessage {
	out := `{"` + string(TopicParamKey) + `":"` + keyBody + `"`
	if valueBodies != nil {
		out += `,"` + string(TopicParamValues) + `":[`
		for i, b := range valueBodies {
			if i > 0 {
				out += ","
			}
			out += `"` + b + `"`
		}
		out += "]"
	}
	return json.RawMessage(out + "}")
}

// TopicRawAddCase is one raw add payload and what core must make of it: the
// refusal text for a payload carrying invalid UTF-8 (a raw invalid byte or
// an unpaired surrogate escape, which decodes to the generalized UTF-8
// bytes of the code point and so is invalid UTF-8 too), or the outcomes of
// storing valid text.
type TopicRawAddCase struct {
	Name string
	Args json.RawMessage
	// WantText is the refusal's text; empty when the add succeeds.
	WantText string
	// WantOutcomes are the outcomes of a successful add to a new Topic.
	WantOutcomes []string
}

// TopicRawAddCases is the raw-decoding table for add: valid escapes in the
// key and in values (a surrogate pair and a BMP escape included), invalid
// UTF-8 bytes in the key and in a value at a position after valid ones, and
// a lone high and a lone low surrogate escape in the key and in a value.
func TopicRawAddCases() []TopicRawAddCase {
	key := TopicKeyPlaceholder
	keyInvalid := core.ErrTopicKeyInvalidUTF8.Error()
	valueInvalid := func(i int64) string { return core.TopicValueError(i, core.TopicValueInvalidUTF8).Error() }
	pair := rawUEsc("d83d") + rawUEsc("de00")
	return []TopicRawAddCase{
		{Name: "valid escapes", Args: TopicRawArgsAdd(key, []string{`a\n\t\"\\\/b`, "x" + rawUEsc("00e9") + "y", pair}),
			WantOutcomes: []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded, core.TopicOutcomeAdded}},
		{Name: "invalid bytes in the key", Args: TopicRawArgsAdd("a\xff\xfeb", []string{TopicAddValueFirst}), WantText: keyInvalid},
		{Name: "a lone high surrogate in the key", Args: TopicRawArgsAdd("x"+rawUEsc("d800")+"y", []string{TopicAddValueFirst}), WantText: keyInvalid},
		{Name: "a lone low surrogate in the key", Args: TopicRawArgsAdd("x"+rawUEsc("dc00")+"y", []string{TopicAddValueFirst}), WantText: keyInvalid},
		{Name: "invalid bytes in the second value", Args: TopicRawArgsAdd(key, []string{TopicAddValueFirst, "a\xff\xfeb"}), WantText: valueInvalid(1)},
		{Name: "invalid bytes in the third value", Args: TopicRawArgsAdd(key, []string{TopicAddValueFirst, TopicAddValueSecond, "a\xc0\xafb"}), WantText: valueInvalid(2)},
		{Name: "a lone high surrogate in a value", Args: TopicRawArgsAdd(key, []string{TopicAddValueFirst, "x" + rawUEsc("d800") + "y"}), WantText: valueInvalid(1)},
		{Name: "a lone low surrogate in a value", Args: TopicRawArgsAdd(key, []string{"x" + rawUEsc("dc00") + "y"}), WantText: valueInvalid(0)},
		{Name: "a reversed pair in a value", Args: TopicRawArgsAdd(key, []string{rawUEsc("de00") + rawUEsc("d83d")}), WantText: valueInvalid(0)},
	}
}

// ---------------------------------------------------------------------
// recall_topic_remove and recall_topic_delete (SR-14.4)
// ---------------------------------------------------------------------

// TopicRawArgsRemove returns an argument object holding `key` and a `values`
// array as the exact bytes between each string's quotes: remove's arguments
// are add's, so it is TopicRawArgsAdd.
func TopicRawArgsRemove(keyBody string, valueBodies []string) json.RawMessage {
	return TopicRawArgsAdd(keyBody, valueBodies)
}

// TopicRawArgsDelete returns an argument object whose only member is `key`,
// keyBody being the exact bytes between its quotes.
func TopicRawArgsDelete(keyBody string) json.RawMessage {
	return json.RawMessage(`{"` + string(TopicParamKey) + `":"` + keyBody + `"}`)
}

// TopicRawRemoveCases is the raw-decoding table for remove: add's cases with
// the same payloads and refusal texts. A payload that is valid text reaches a
// Topic the owner does not have, so each position is not_present.
func TopicRawRemoveCases() []TopicRawAddCase {
	cases := TopicRawAddCases()
	for i := range cases {
		if cases[i].WantText != "" {
			continue
		}
		for j := range cases[i].WantOutcomes {
			cases[i].WantOutcomes[j] = core.TopicOutcomeNotPresent
		}
	}
	return cases
}

// TopicRawDeleteCases is the raw-decoding table for delete: valid escapes in
// the key (a Topic the owner does not have: found false, so no text) and the
// invalid-UTF-8 keys of add's table, with the same refusal text.
func TopicRawDeleteCases() []TopicRawAddCase {
	pair := rawUEsc("d83d") + rawUEsc("de00")
	keyInvalid := core.ErrTopicKeyInvalidUTF8.Error()
	return []TopicRawAddCase{
		{Name: "valid escapes in the key", Args: TopicRawArgsDelete(`a\"\\\/b` + rawUEsc("00e9") + pair)},
		{Name: "invalid bytes in the key", Args: TopicRawArgsDelete("a\xff\xfeb"), WantText: keyInvalid},
		{Name: "a lone high surrogate in the key", Args: TopicRawArgsDelete("x" + rawUEsc("d800") + "y"), WantText: keyInvalid},
		{Name: "a lone low surrogate in the key", Args: TopicRawArgsDelete("x" + rawUEsc("dc00") + "y"), WantText: keyInvalid},
	}
}

// ---------------------------------------------------------------------
// recall_topic_alias_add and recall_topic_alias_remove (SR-14.4)
// ---------------------------------------------------------------------

// TopicRawArgsAlias returns an argument object holding `key` and an `aliases`
// array, each as the exact bytes between a string's quotes. A nil aliasBodies
// leaves out `aliases`; an empty non-nil one is an empty array.
func TopicRawArgsAlias(keyBody string, aliasBodies []string) json.RawMessage {
	out := `{"` + string(TopicParamKey) + `":"` + keyBody + `"`
	if aliasBodies != nil {
		out += `,"` + string(TopicParamAliases) + `":[`
		for i, b := range aliasBodies {
			if i > 0 {
				out += ","
			}
			out += `"` + b + `"`
		}
		out += "]"
	}
	return json.RawMessage(out + "}")
}

// TopicRawAliasCase is one raw alias payload that refuses (KV-5): the exact
// MCP argument bytes, the CLI request whose argv holds the bytes the payload
// decodes to, and the one refusal text both get.
type TopicRawAliasCase struct {
	Name     string
	Args     json.RawMessage
	CLI      TopicRequest
	WantText string
}

// TopicRawAliasCases is the raw-decoding table for an alias operation op:
// invalid UTF-8 bytes in the second alias, and a lone high and a lone low
// surrogate escape in it. A lone surrogate decodes to the generalized UTF-8
// bytes of its code point, which are invalid UTF-8 too, so every case gets the
// text of the invalid bytes at position 1; the key is valid and names no
// Topic, so nothing but the refusal is possible.
func TopicRawAliasCases(op TopicOp) []TopicRawAliasCase {
	key := TopicKeyPlaceholder
	want := core.TopicAliasError(1, topickey.RuleInvalidUTF8).Error()
	row := func(name, body, decoded string) TopicRawAliasCase {
		return TopicRawAliasCase{
			Name: name, WantText: want,
			Args: TopicRawArgsAlias(key, []string{TopicAliasWombat, body}),
			CLI:  TopicAliasReq(op, key, TopicAliasWombat, decoded),
		}
	}
	return []TopicRawAliasCase{
		row("invalid bytes in the second alias", "a\xff\xfeb", "a\xff\xfeb"),
		row("a lone high surrogate in the second alias", "x"+rawUEsc("d800")+"y", "x\xed\xa0\x80y"),
		row("a lone low surrogate in the second alias", "x"+rawUEsc("dc00")+"y", "x\xed\xb0\x80y"),
	}
}

// TopicRawArgsOf preserves the same ordered input assembly for a bridge call
// as the CLI and direct HTTP runners.
func TopicRawArgsOf(req TopicRequest) json.RawMessage {
	raw, err := topicMCPWireArgs(req)
	if err != nil {
		panic(err)
	}
	return raw
}
