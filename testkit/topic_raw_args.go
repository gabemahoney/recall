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

	"github.com/gabemahoney/recall/internal/core"
)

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
