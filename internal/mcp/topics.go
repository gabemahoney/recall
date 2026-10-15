package mcp

// The MCP binding of the Topic operations (SR-14.3, SR-14.4, SR-14.6,
// SR-7.2 to SR-7.4, SR-13.2, SR-13.3; Resolutions 8, 29, 32, 35 and 38).
// Design: docs/architecture/topics.md.
//
// # Raw, unrepaired argument decoding
//
// Topic handlers decode every string argument from the raw argument
// bytes, without repair, so that the MCP surface and the CLI reject the
// same bytes the same way (core gives the same tier-5 error, at the same
// position, for the same bytes):
//
//   - invalid UTF-8 bytes inside a string pass through as received;
//   - an unpaired surrogate escape (\ud800 to \udfff not completing a
//     pair) decodes to its generalized UTF-8 bytes, three bytes beginning
//     0xED;
//   - every other escape, a valid surrogate pair included, decodes as
//     encoding/json decodes it;
//   - U+FFFD is never introduced.
//
// encoding/json repairs both cases (invalid bytes and lone surrogates
// become U+FFFD), so it cannot be used for a Topic string value. The
// scanner below reads the object's members itself and reports, for each,
// its decoded name, its JSON kind and, for a string, its exact decoded
// bytes. A property is supplied whenever it is present, the empty string
// included (SR-5.1).
//
// The decoder runs after the Topic schema check has accepted the payload
// (schemaValidator in Topic mode, below), so a failure here is a
// programmer error and never produces caller-visible text holding
// argument bytes.
//
// An array-of-string property (values, and the like) is decoded the same
// way, element by element, with the same string decoder: its elements
// keep their order, and an element is exact bytes, unrepaired. An array
// holding an element that is not a string is the wrong type.
//
// # The Topic schema mode
//
// A Topic tool's schemaValidator carries its properties in documented
// order (topicProperty) and decides each violation from the argument
// object's structure, never from the schema library's prose, which can
// quote values: a property of a different JSON type is the wrong type,
// a property not in the schema is an unknown property. With several
// violations the choice is deterministic: documented properties in
// their documented order, then unknown ones in their order in the
// object. Texts are fixed: "<tool>: invalid arguments: <property>:
// <violation>", the property named and no value ever included.
// Arguments that do not decode to an object get one fixed text with no
// argument content. The mcp_schema row keeps the argument object's
// property names and replaces every value with core.CallerPlaceholder
// (the placeholder alone when the arguments are not an object). Topic
// handlers have no pre-closure raise site, so no mcp_handler row is
// ever written for a Topic tool, and the dispatch middleware records
// only unregistered names, so a registered Topic tool never gets an
// mcp_dispatch row.
//
// # Errors and availability
//
// A Topic error from tier 2 down renders bare: its catalogue text, with
// no tool-name prefix and no request_id line. Any other closure error
// renders as the tier-2 text, never its own prose. The caller's
// declaration comes only from the request header (callerFrom). Serve's
// Topic closures consult only the database probe (cmd/recall/serve.go),
// so this package has no availability notion for Topic calls.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// TopicUsageFunc is the Topic usage closure the assembler binds
// (cmd/recall/serve.go): core.TopicUsage over the open store with serve's
// start-time deployment, admin secret and Topics config, and only the
// database probe. It returns the usage result, or a *core.TopicError of
// the earliest tier that applies. It carries no availability or ingest
// gate.
type TopicUsageFunc func(ctx context.Context, req core.TopicRequest) (core.TopicUsageResult, error)

// topicUsageToolName is the wire name of the Topic usage tool.
const topicUsageToolName = "recall_topic_usage"

// topicUsageInputSchema is recall_topic_usage's hand-written schema:
// types only, no required, enum, length or format (SR-14.3). The
// properties are in documented order.
const topicUsageInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "owner":  {"type": "string"},
    "intent": {"type": "string"}
  }
}`

// TopicAddFunc is the Topic add closure the assembler binds
// (cmd/recall/serve.go): core.TopicAdd over the open store with serve's
// start-time deployment, admin secret and Topics config, and only the
// database probe. It returns the add result, or a *core.TopicError of the
// earliest tier that applies. It carries no availability or ingest gate,
// and the call's context reaches core unchanged.
type TopicAddFunc func(ctx context.Context, req core.TopicAddRequest) (core.TopicAddResult, error)

// topicAddToolName is the wire name of the Topic add tool.
const topicAddToolName = "recall_topic_add"

// topicAddInputSchema is recall_topic_add's hand-written schema: types
// only, no required, enum, length or format (SR-14.3). The properties are
// in documented order.
const topicAddInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "key":    {"type": "string"},
    "values": {"type": "array", "items": {"type": "string"}},
    "owner":  {"type": "string"},
    "intent": {"type": "string"}
  }
}`

// TopicRemoveFunc is the Topic remove closure the assembler binds
// (cmd/recall/serve.go): core.TopicRemove over the open store with serve's
// start-time deployment, admin secret and Topics config, and only the
// database probe. It returns the remove result, or a *core.TopicError of the
// earliest tier that applies. It carries no availability or ingest gate, and
// the call's context reaches core unchanged, so a client that goes away
// during a staged remove abandons its stage.
type TopicRemoveFunc func(ctx context.Context, req core.TopicRemoveRequest) (core.TopicRemoveResult, error)

// TopicDeleteFunc is the Topic delete closure (see TopicRemoveFunc).
type TopicDeleteFunc func(ctx context.Context, req core.TopicDeleteRequest) (core.TopicDeleteResult, error)

// The wire names of the Topic remove and delete tools.
const (
	topicRemoveToolName = "recall_topic_remove"
	topicDeleteToolName = "recall_topic_delete"
)

// topicRemoveInputSchema is recall_topic_remove's hand-written schema: add's
// (types only, properties in documented order).
const topicRemoveInputSchema = topicAddInputSchema

// topicDeleteInputSchema is recall_topic_delete's hand-written schema: types
// only, properties in documented order.
const topicDeleteInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "key":    {"type": "string"},
    "owner":  {"type": "string"},
    "intent": {"type": "string"}
  }
}`

// TopicAliasAddFunc is the Topic alias add closure the assembler binds
// (cmd/recall/serve.go): core.TopicAliasAdd over the open store with serve's
// start-time deployment, admin secret and Topics config, and only the
// database probe (no availability, ingest or embedder gate). The call's
// context reaches core unchanged, so a client that goes away during a staged
// alias add abandons its stage.
type TopicAliasAddFunc func(ctx context.Context, req core.TopicAliasAddRequest) (core.TopicAliasAddResult, error)

// TopicAliasRemoveFunc is the Topic alias remove closure (see
// TopicAliasAddFunc).
type TopicAliasRemoveFunc func(ctx context.Context, req core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error)

// The wire names of the Topic alias tools.
const (
	topicAliasAddToolName    = "recall_topic_alias_add"
	topicAliasRemoveToolName = "recall_topic_alias_remove"
)

// topicAliasInputSchema is recall_topic_alias_add's and
// recall_topic_alias_remove's hand-written schema: types only, properties in
// documented order.
const topicAliasInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "key":     {"type": "string"},
    "aliases": {"type": "array", "items": {"type": "string"}},
    "owner":   {"type": "string"},
    "intent":  {"type": "string"}
  }
}`

// TopicMergeFunc binds core.TopicMerge over serve's store, deployment,
// Topics config and database probe. It receives the request context unchanged
// so cancellation abandons a staged merge; no message gate participates.
type TopicMergeFunc func(ctx context.Context, req core.TopicMergeRequest) (core.TopicMergeResult, error)

const topicMergeToolName = "recall_topic_merge"

// topicMergeInputSchema declares types only, in documented parameter order.
// Presence, key validity and owner targeting are core's checks.
const topicMergeInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "into_key": {"type": "string"},
    "from_key": {"type": "string"},
    "owner":    {"type": "string"},
    "intent":   {"type": "string"}
  }
}`

// TopicGetFunc is the Topic get closure the assembler binds
// (cmd/recall/serve.go): core.TopicGet over the open store with serve's
// start-time deployment, admin secret and Topics config, and only the
// database probe. It returns the get page, or a *core.TopicError of the
// earliest tier that applies. It carries no availability or ingest gate.
type TopicGetFunc func(ctx context.Context, req core.TopicGetRequest) (core.TopicGetResult, error)

// TopicListFunc is the Topic list closure (see TopicGetFunc).
type TopicListFunc func(ctx context.Context, req core.TopicListRequest) (core.TopicListResult, error)

// TopicOwnersFunc is the Topic owners closure (see TopicGetFunc).
type TopicOwnersFunc func(ctx context.Context, req core.TopicOwnersRequest) (core.TopicOwnersResult, error)

// The wire names of the Topic read tools.
const (
	topicGetToolName    = "recall_topic_get"
	topicListToolName   = "recall_topic_list"
	topicOwnersToolName = "recall_topic_owners"
)

// topicGetInputSchema is recall_topic_get's hand-written schema: types
// only, no required, enum, length or format (SR-14.3). The properties are
// in documented order.
const topicGetInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "key":       {"type": "string"},
    "k":         {"type": "integer"},
    "max_total": {"type": "integer"},
    "cursor":    {"type": "string"},
    "owner":     {"type": "string"},
    "intent":    {"type": "string"}
  }
}`

// topicListInputSchema is recall_topic_list's, and topicOwnersInputSchema
// is recall_topic_owners's: get's without key.
const topicListInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "k":         {"type": "integer"},
    "max_total": {"type": "integer"},
    "cursor":    {"type": "string"},
    "owner":     {"type": "string"},
    "intent":    {"type": "string"}
  }
}`

const topicOwnersInputSchema = topicListInputSchema

// TopicSearchFunc is the Topic search closure (see TopicGetFunc). It
// resolves no embedder: tier 6 is core's.
type TopicSearchFunc func(ctx context.Context, req core.TopicSearchRequest) (core.TopicSearchResult, error)

// topicSearchToolName is the wire name of the Topic search tool, a read.
const topicSearchToolName = "recall_topic_search"

// topicSearchInputSchema is recall_topic_search's hand-written schema:
// types only, no required, enum, length or format (SR-14.3). The properties
// are in documented order.
const topicSearchInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "text":      {"type": "string"},
    "key":       {"type": "string"},
    "mode":      {"type": "string"},
    "k":         {"type": "integer"},
    "max_total": {"type": "integer"},
    "cursor":    {"type": "string"},
    "owner":     {"type": "string"},
    "intent":    {"type": "string"}
  }
}`

// topicKind is the JSON type of an argument member's value.
type topicKind string

const (
	topicKindString topicKind = "string"
	topicKindNumber topicKind = "number"
	// topicKindInteger is a property kind only: the member of a JSON
	// number whose text is a signed 64-bit integer (see topicProperty.accepts).
	topicKindInteger topicKind = "integer"
	topicKindBoolean topicKind = "boolean"
	topicKindNull    topicKind = "null"
	topicKindObject  topicKind = "object"
	topicKindArray   topicKind = "array"
)

// topicProperty is one documented property of a Topic tool's schema: its
// name and JSON type.
type topicProperty struct {
	name string
	kind topicKind
	// elem is the element type of an array property ("" for any other).
	elem topicKind
}

// want is the type named in a wrong-type violation.
func (p topicProperty) want() string {
	if p.elem != "" {
		return string(p.kind) + " of " + string(p.elem)
	}
	return string(p.kind)
}

// accepts reports whether a member of JSON kind got has the property's
// type: an integer property takes a JSON number (whether its text is a
// signed 64-bit integer is checked after the type, see validateTopic).
func (p topicProperty) accepts(got topicKind) bool {
	if p.kind == topicKindInteger {
		return got == topicKindNumber
	}
	return got == p.kind
}

// topicUsageProperties are recall_topic_usage's properties in documented
// order (SR-5.1). mustResolveTopicSchema checks them against the schema.
var topicUsageProperties = []topicProperty{
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicAddProperties are recall_topic_add's properties in documented
// order (SR-5.1).
var topicAddProperties = []topicProperty{
	{name: "key", kind: topicKindString},
	{name: "values", kind: topicKindArray, elem: topicKindString},
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicAliasProperties are the alias tools' properties in documented order
// (SR-5.1).
var topicAliasProperties = []topicProperty{
	{name: "key", kind: topicKindString},
	{name: "aliases", kind: topicKindArray, elem: topicKindString},
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicMergeProperties are merge's properties in documented order.
var topicMergeProperties = []topicProperty{
	{name: "into_key", kind: topicKindString},
	{name: "from_key", kind: topicKindString},
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicDeleteProperties are recall_topic_delete's properties in documented
// order (SR-5.1).
var topicDeleteProperties = []topicProperty{
	{name: "key", kind: topicKindString},
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicPagingProperties are the paging and common properties get, list
// and owners share, in documented order.
var topicPagingProperties = []topicProperty{
	{name: "k", kind: topicKindInteger},
	{name: "max_total", kind: topicKindInteger},
	{name: "cursor", kind: topicKindString},
	{name: "owner", kind: topicKindString},
	{name: "intent", kind: topicKindString},
}

// topicGetProperties are recall_topic_get's properties in documented
// order: key first.
var topicGetProperties = append([]topicProperty{{name: "key", kind: topicKindString}}, topicPagingProperties...)

// topicSearchProperties are recall_topic_search's properties in documented
// order: text, key and mode, then the paging and common properties.
var topicSearchProperties = append([]topicProperty{
	{name: "text", kind: topicKindString},
	{name: "key", kind: topicKindString},
	{name: "mode", kind: topicKindString},
}, topicPagingProperties...)

// topicMember is one member of an argument object, in object order.
type topicMember struct {
	name []byte
	kind topicKind
	// str is the exact decoded bytes of a string value (see the file
	// comment); nil for any other kind.
	str []byte
	// num is the exact text of a number value; nil for any other kind.
	num []byte
	// items are the exact decoded bytes of an array's elements, in order;
	// nil for any other kind. badItems reports an element that is not a
	// string.
	items    [][]byte
	badItems bool
}

// topicArgs is a decoded Topic argument object.
type topicArgs struct {
	members []topicMember
}

// decodeTopicArgs reads a raw argument object. Absent or empty arguments
// (and a JSON null, as for every tool) are the empty object. Anything
// that is not a well-formed JSON object is an error.
func decodeTopicArgs(raw json.RawMessage) (topicArgs, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return topicArgs{}, nil
	}
	sc := topicScanner{b: raw}
	members, ok := sc.object()
	if !ok {
		return topicArgs{}, errNotTopicObject
	}
	sc.space()
	if sc.i != len(sc.b) {
		return topicArgs{}, errNotTopicObject
	}
	return topicArgs{members: members}, nil
}

// errNotTopicObject carries no argument content.
var errNotTopicObject = errors.New("mcp: Topic arguments are not a JSON object")

// str returns a string property's exact decoded bytes and whether it was
// supplied (present, the empty string included). A repeated property
// takes its last occurrence, as encoding/json does.
func (a topicArgs) str(name string) (string, bool) {
	var (
		out   string
		found bool
	)
	for _, m := range a.members {
		if string(m.name) == name && m.kind == topicKindString {
			out, found = string(m.str), true
		}
	}
	return out, found
}

// int64 returns an integer property's value and whether it was supplied
// as a number that is a signed 64-bit integer. The text is parsed exactly,
// so the largest value is accepted without loss. A repeated property takes
// its last occurrence.
func (a topicArgs) int64(name string) (int64, bool) {
	var (
		out   int64
		found bool
	)
	for _, m := range a.members {
		if string(m.name) == name && m.kind == topicKindNumber {
			if n, err := strconv.ParseInt(string(m.num), 10, 64); err == nil {
				out, found = n, true
			}
		}
	}
	return out, found
}

// strs returns an array-of-string property's exact decoded elements, in
// order, and whether it was supplied as an array of strings (an empty
// array included). A repeated property takes its last occurrence.
func (a topicArgs) strs(name string) ([][]byte, bool) {
	var (
		out   [][]byte
		found bool
	)
	for _, m := range a.members {
		if string(m.name) == name && m.kind == topicKindArray && !m.badItems {
			out, found = m.items, true
		}
	}
	return out, found
}

// topicScanner is a minimal JSON reader over one argument object.
type topicScanner struct {
	b []byte
	i int
}

func (s *topicScanner) space() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\n', '\r':
			s.i++
		default:
			return
		}
	}
}

// object reads one JSON object at the cursor.
func (s *topicScanner) object() ([]topicMember, bool) {
	s.space()
	if s.i >= len(s.b) || s.b[s.i] != '{' {
		return nil, false
	}
	s.i++
	members := []topicMember{}
	s.space()
	if s.i < len(s.b) && s.b[s.i] == '}' {
		s.i++
		return members, true
	}
	for {
		s.space()
		name, ok := s.str()
		if !ok {
			return nil, false
		}
		s.space()
		if s.i >= len(s.b) || s.b[s.i] != ':' {
			return nil, false
		}
		s.i++
		m, ok := s.value()
		if !ok {
			return nil, false
		}
		m.name = name
		members = append(members, m)
		s.space()
		if s.i >= len(s.b) {
			return nil, false
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case '}':
			s.i++
			return members, true
		default:
			return nil, false
		}
	}
}

// value reads one value, decoding it only when it is a string.
func (s *topicScanner) value() (topicMember, bool) {
	s.space()
	if s.i >= len(s.b) {
		return topicMember{}, false
	}
	switch c := s.b[s.i]; {
	case c == '"':
		str, ok := s.str()
		return topicMember{kind: topicKindString, str: str}, ok
	case c == '{':
		return topicMember{kind: topicKindObject}, s.skipContainer('{', '}')
	case c == '[':
		return s.array()
	case c == 't':
		return topicMember{kind: topicKindBoolean}, s.literal("true")
	case c == 'f':
		return topicMember{kind: topicKindBoolean}, s.literal("false")
	case c == 'n':
		return topicMember{kind: topicKindNull}, s.literal("null")
	case c == '-' || (c >= '0' && c <= '9'):
		start := s.i
		for s.i < len(s.b) && strings.IndexByte("+-.eE0123456789", s.b[s.i]) >= 0 {
			s.i++
		}
		return topicMember{kind: topicKindNumber, num: s.b[start:s.i]}, s.i > start
	}
	return topicMember{}, false
}

// array reads one JSON array at the cursor, decoding the elements that
// are strings and noting any that is not.
func (s *topicScanner) array() (topicMember, bool) {
	m := topicMember{kind: topicKindArray, items: [][]byte{}}
	s.i++ // the '['
	s.space()
	if s.i < len(s.b) && s.b[s.i] == ']' {
		s.i++
		return m, true
	}
	for {
		e, ok := s.value()
		if !ok {
			return topicMember{}, false
		}
		if e.kind == topicKindString {
			m.items = append(m.items, e.str)
		} else {
			m.badItems = true
		}
		s.space()
		if s.i >= len(s.b) {
			return topicMember{}, false
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case ']':
			s.i++
			return m, true
		default:
			return topicMember{}, false
		}
	}
}

func (s *topicScanner) literal(lit string) bool {
	if !bytes.HasPrefix(s.b[s.i:], []byte(lit)) {
		return false
	}
	s.i += len(lit)
	return true
}

// skipContainer skips a balanced object or array, string aware.
func (s *topicScanner) skipContainer(open, closer byte) bool {
	depth := 0
	for s.i < len(s.b) {
		switch c := s.b[s.i]; c {
		case '"':
			if _, ok := s.str(); !ok {
				return false
			}
			continue
		case open:
			depth++
		case closer:
			depth--
			if depth == 0 {
				s.i++
				return true
			}
		}
		s.i++
	}
	return false
}

// str reads one JSON string at the cursor and returns its decoded bytes
// (see the file comment). A raw control character below U+0020, a bad
// escape or an unterminated string is a failure.
func (s *topicScanner) str() ([]byte, bool) {
	if s.i >= len(s.b) || s.b[s.i] != '"' {
		return nil, false
	}
	s.i++
	out := []byte{}
	for s.i < len(s.b) {
		c := s.b[s.i]
		switch {
		case c == '"':
			s.i++
			return out, true
		case c < 0x20:
			return nil, false
		case c != '\\':
			out = append(out, c)
			s.i++
			continue
		}
		s.i++
		if s.i >= len(s.b) {
			return nil, false
		}
		e := s.b[s.i]
		s.i++
		switch e {
		case '"', '\\', '/':
			out = append(out, e)
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			r, ok := s.hex4()
			if !ok {
				return nil, false
			}
			if r >= 0xD800 && r <= 0xDBFF {
				// A high surrogate pairs only with an immediately
				// following low-surrogate escape.
				if s.i+1 < len(s.b) && s.b[s.i] == '\\' && s.b[s.i+1] == 'u' {
					save := s.i
					s.i += 2
					if r2, ok := s.hex4(); ok && r2 >= 0xDC00 && r2 <= 0xDFFF {
						r = 0x10000 + (r-0xD800)<<10 + (r2 - 0xDC00)
						out = utf8.AppendRune(out, r)
						continue
					}
					s.i = save
				}
			}
			if r >= 0xD800 && r <= 0xDFFF {
				// Unpaired surrogate: its generalized UTF-8 bytes.
				out = append(out, 0xE0|byte(r>>12), 0x80|byte(r>>6)&0x3F, 0x80|byte(r)&0x3F)
				continue
			}
			out = utf8.AppendRune(out, r)
		default:
			return nil, false
		}
	}
	return nil, false
}

// hex4 reads four hex digits at the cursor.
func (s *topicScanner) hex4() (rune, bool) {
	if s.i+4 > len(s.b) {
		return 0, false
	}
	v, err := strconv.ParseUint(string(s.b[s.i:s.i+4]), 16, 32)
	if err != nil {
		return 0, false
	}
	s.i += 4
	return rune(v), true
}

// mustResolveTopicSchema resolves a Topic tool's hand-written schema and
// arms its validator's Topic mode with the properties in documented
// order. The list must agree with the schema (same names, same types,
// additionalProperties false); a disagreement is a programmer error in
// this package's own constants, so it panics at construction.
func mustResolveTopicSchema(toolName, schema string, props []topicProperty) schemaValidator {
	v := mustResolveSchema(toolName, schema)
	var decl struct {
		Properties map[string]struct {
			Type  string
			Items struct{ Type string }
		} `json:"properties"`
		AdditionalProperties *bool `json:"additionalProperties"`
	}
	if err := json.Unmarshal([]byte(schema), &decl); err != nil {
		panic(fmt.Sprintf("mcp: %s input schema: %v", toolName, err))
	}
	if decl.AdditionalProperties == nil || *decl.AdditionalProperties || len(decl.Properties) != len(props) {
		panic(fmt.Sprintf("mcp: %s input schema disagrees with its Topic property list", toolName))
	}
	for _, p := range props {
		if d, ok := decl.Properties[p.name]; !ok || d.Type != string(p.kind) || (p.elem != "" && d.Items.Type != string(p.elem)) {
			panic(fmt.Sprintf("mcp: %s input schema disagrees with its Topic property list", toolName))
		}
	}
	v.topic = props
	return v
}

// topicNotInt64Text is the fixed violation for a number property whose
// text is not a signed 64-bit integer (a fraction, an exponent or a value
// out of range). It quotes no value.
const topicNotInt64Text = "not a signed 64-bit integer"

// topicNotObjectText is the fixed text for arguments that do not decode
// to an object; it holds no argument content.
const topicNotObjectText = "arguments must be a JSON object"

// validateTopic is schemaValidator.validate's Topic mode (see the file
// comment): one violation, decided from the object's structure, in a
// fixed text, recorded through the same funnel as every other schema
// rejection with a redacted row.
func (v schemaValidator) validateTopic(args json.RawMessage, reject func(rawArgs json.RawMessage, msg string) *sdk.CallToolResult) *sdk.CallToolResult {
	text := func(violation string) string {
		return v.toolName + ": invalid arguments: " + violation
	}
	decoded, err := decodeTopicArgs(args)
	if err != nil {
		return reject(redactedTopicRow(nil, false), text(topicNotObjectText))
	}
	for _, p := range v.topic {
		var (
			got topicKind
			bad bool
			num []byte
		)
		for _, m := range decoded.members {
			if string(m.name) == p.name {
				got, bad, num = m.kind, m.badItems, m.num
			}
		}
		if got != "" && !p.accepts(got) || bad {
			return reject(redactedTopicRow(decoded.members, true), text(fmt.Sprintf("%s: wrong type (want %s)", p.name, p.want())))
		}
		if p.kind == topicKindInteger && got != "" {
			if _, err := strconv.ParseInt(string(num), 10, 64); err != nil {
				return reject(redactedTopicRow(decoded.members, true), text(p.name+": "+topicNotInt64Text))
			}
		}
	}
	for _, m := range decoded.members {
		known := false
		for _, p := range v.topic {
			if string(m.name) == p.name {
				known = true
				break
			}
		}
		if !known {
			return reject(redactedTopicRow(decoded.members, true), text(fmt.Sprintf("%s: unknown property", strconv.Quote(string(m.name)))))
		}
	}
	return nil
}

// redactedTopicRow builds an mcp_schema row's arguments for a Topic
// tool: the object's property names, in object order, each value
// replaced by core.CallerPlaceholder; or the placeholder alone when the
// arguments are not an object.
func redactedTopicRow(members []topicMember, isObject bool) json.RawMessage {
	ph, _ := json.Marshal(core.CallerPlaceholder)
	if !isObject {
		return ph
	}
	var b strings.Builder
	b.WriteByte('{')
	seen := map[string]bool{}
	for _, m := range members {
		if seen[string(m.name)] {
			continue
		}
		seen[string(m.name)] = true
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(string(m.name))
		b.Write(k)
		b.WriteByte(':')
		b.Write(ph)
	}
	b.WriteByte('}')
	return json.RawMessage(b.String())
}

// handleTopicUsage serves one recall_topic_usage call: raw decoding of
// owner and intent with their supplied flags, the caller from the request
// header, the closure, then render. The Topic schema check has already
// accepted the payload's shape.
func handleTopicUsage(ctx context.Context, req *sdk.CallToolRequest, fn TopicUsageFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		// Unreachable after the schema check; never echo arguments.
		return toolError(topicUsageToolName + ": " + internalErrorText), nil
	}
	treq := core.TopicRequest{Caller: callerFrom(req)}
	treq.Owner, treq.OwnerSupplied = args.str("owner")
	treq.Intent, treq.IntentSupplied = args.str("intent")

	res, err := fn(ctx, treq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicUsageToolName, res)
}

// handleTopicAdd serves one recall_topic_add call: raw decoding of key,
// values, owner and intent with their supplied flags, the caller from the
// request header, the closure with the call's context unchanged, then
// render. The values feed core's accumulator in order, so positions and
// every value rule are core's. The Topic schema check has already
// accepted the payload's shape.
func handleTopicAdd(ctx context.Context, req *sdk.CallToolRequest, fn TopicAddFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		// Unreachable after the schema check; never echo arguments.
		return toolError(topicAddToolName + ": " + internalErrorText), nil
	}
	areq := core.TopicAddRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	areq.Key, areq.KeySupplied = args.str("key")
	areq.Owner, areq.OwnerSupplied = args.str("owner")
	areq.Intent, areq.IntentSupplied = args.str("intent")
	items, _ := args.strs("values")
	areq.Values = &core.TopicValueInput{}
	for _, it := range items {
		areq.Values.AddItem(it)
	}

	res, err := fn(ctx, areq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicAddToolName, res)
}

// handleTopicRemove serves one recall_topic_remove call (see handleTopicAdd):
// key, values, owner and intent decode raw, the values feed core's
// accumulator in order, and the closure gets the call's context unchanged.
func handleTopicRemove(ctx context.Context, req *sdk.CallToolRequest, fn TopicRemoveFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		// Unreachable after the schema check; never echo arguments.
		return toolError(topicRemoveToolName + ": " + internalErrorText), nil
	}
	rreq := core.TopicRemoveRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	rreq.Key, rreq.KeySupplied = args.str("key")
	rreq.Owner, rreq.OwnerSupplied = args.str("owner")
	rreq.Intent, rreq.IntentSupplied = args.str("intent")
	items, _ := args.strs("values")
	rreq.Values = &core.TopicValueInput{}
	for _, it := range items {
		rreq.Values.AddItem(it)
	}

	res, err := fn(ctx, rreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicRemoveToolName, res)
}

// handleTopicAliasAdd serves one recall_topic_alias_add call (see
// handleTopicAdd): key, aliases, owner and intent decode raw, the aliases feed
// core's alias-mode accumulator in order, and the closure gets the call's
// context unchanged.
func handleTopicAliasAdd(ctx context.Context, req *sdk.CallToolRequest, fn TopicAliasAddFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		// Unreachable after the schema check; never echo arguments.
		return toolError(topicAliasAddToolName + ": " + internalErrorText), nil
	}
	areq := core.TopicAliasAddRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	areq.Key, areq.KeySupplied = args.str("key")
	areq.Owner, areq.OwnerSupplied = args.str("owner")
	areq.Intent, areq.IntentSupplied = args.str("intent")
	items, supplied := args.strs("aliases")
	areq.AliasesSupplied = supplied
	areq.Aliases = core.NewTopicAliasInput()
	for _, it := range items {
		areq.Aliases.AddItem(it)
	}

	res, err := fn(ctx, areq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicAliasAddToolName, res)
}

// handleTopicAliasRemove serves one recall_topic_alias_remove call (see
// handleTopicAliasAdd).
func handleTopicAliasRemove(ctx context.Context, req *sdk.CallToolRequest, fn TopicAliasRemoveFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicAliasRemoveToolName + ": " + internalErrorText), nil
	}
	rreq := core.TopicAliasRemoveRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	rreq.Key, rreq.KeySupplied = args.str("key")
	rreq.Owner, rreq.OwnerSupplied = args.str("owner")
	rreq.Intent, rreq.IntentSupplied = args.str("intent")
	items, supplied := args.strs("aliases")
	rreq.AliasesSupplied = supplied
	rreq.Aliases = core.NewTopicAliasInput()
	for _, it := range items {
		rreq.Aliases.AddItem(it)
	}

	res, err := fn(ctx, rreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicAliasRemoveToolName, res)
}

// handleTopicMerge decodes every string unrepaired with its presence flag,
// passes through the request context and uses the shared Topic renderer.
func handleTopicMerge(ctx context.Context, req *sdk.CallToolRequest, fn TopicMergeFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicMergeToolName + ": " + internalErrorText), nil
	}
	mreq := core.TopicMergeRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	mreq.IntoKey, mreq.IntoKeySupplied = args.str("into_key")
	mreq.FromKey, mreq.FromKeySupplied = args.str("from_key")
	mreq.Owner, mreq.OwnerSupplied = args.str("owner")
	mreq.Intent, mreq.IntentSupplied = args.str("intent")
	res, err := fn(ctx, mreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicMergeToolName, res)
}

// handleTopicDelete serves one recall_topic_delete call (see handleTopicAdd).
func handleTopicDelete(ctx context.Context, req *sdk.CallToolRequest, fn TopicDeleteFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicDeleteToolName + ": " + internalErrorText), nil
	}
	dreq := core.TopicDeleteRequest{TopicRequest: core.TopicRequest{Caller: callerFrom(req)}}
	dreq.Key, dreq.KeySupplied = args.str("key")
	dreq.Owner, dreq.OwnerSupplied = args.str("owner")
	dreq.Intent, dreq.IntentSupplied = args.str("intent")

	res, err := fn(ctx, dreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicDeleteToolName, res)
}

// topicPageFrom decodes the paging and common properties get, list and
// owners share, each with its supplied flag, from the raw arguments. The
// schema check has already accepted each integer as a signed 64-bit value.
func topicPageFrom(args topicArgs, req *sdk.CallToolRequest) (core.TopicRequest, core.TopicPageParams) {
	treq := core.TopicRequest{Caller: callerFrom(req)}
	treq.Owner, treq.OwnerSupplied = args.str("owner")
	treq.Intent, treq.IntentSupplied = args.str("intent")
	var pg core.TopicPageParams
	pg.K, pg.KSupplied = args.int64("k")
	pg.MaxTotal, pg.MaxTotalSupplied = args.int64("max_total")
	pg.Cursor, pg.CursorSupplied = args.str("cursor")
	return treq, pg
}

// handleTopicGet serves one recall_topic_get call (see handleTopicUsage).
func handleTopicGet(ctx context.Context, req *sdk.CallToolRequest, fn TopicGetFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicGetToolName + ": " + internalErrorText), nil
	}
	greq := core.TopicGetRequest{}
	greq.TopicRequest, greq.TopicPageParams = topicPageFrom(args, req)
	greq.Key, greq.KeySupplied = args.str("key")
	res, err := fn(ctx, greq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicGetToolName, res)
}

// handleTopicList serves one recall_topic_list call.
func handleTopicList(ctx context.Context, req *sdk.CallToolRequest, fn TopicListFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicListToolName + ": " + internalErrorText), nil
	}
	lreq := core.TopicListRequest{}
	lreq.TopicRequest, lreq.TopicPageParams = topicPageFrom(args, req)
	res, err := fn(ctx, lreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicListToolName, res)
}

// handleTopicOwners serves one recall_topic_owners call.
func handleTopicOwners(ctx context.Context, req *sdk.CallToolRequest, fn TopicOwnersFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicOwnersToolName + ": " + internalErrorText), nil
	}
	oreq := core.TopicOwnersRequest{}
	oreq.TopicRequest, oreq.TopicPageParams = topicPageFrom(args, req)
	res, err := fn(ctx, oreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicOwnersToolName, res)
}

// handleTopicSearch serves one recall_topic_search call (see
// handleTopicUsage): text, key and mode decode raw, unrepaired, beside the
// paging and common properties.
func handleTopicSearch(ctx context.Context, req *sdk.CallToolRequest, fn TopicSearchFunc) (*sdk.CallToolResult, error) {
	args, err := decodeTopicArgs(req.Params.Arguments)
	if err != nil {
		return toolError(topicSearchToolName + ": " + internalErrorText), nil
	}
	sreq := core.TopicSearchRequest{}
	sreq.TopicRequest, sreq.TopicPageParams = topicPageFrom(args, req)
	sreq.Text, sreq.TextSupplied = args.str("text")
	sreq.Key, sreq.KeySupplied = args.str("key")
	sreq.Mode, sreq.ModeSupplied = args.str("mode")
	res, err := fn(ctx, sreq)
	if err != nil {
		return renderTopicError(err), nil
	}
	return renderTopicResult(topicSearchToolName, res)
}

// renderTopicError renders a closure error: a Topic error as its bare
// catalogue text, anything else as the tier-2 text, never its own prose.
func renderTopicError(err error) *sdk.CallToolResult {
	var te *core.TopicError
	if errors.As(err, &te) {
		return toolError(te.Error())
	}
	return toolError(core.TopicTextDatabaseUnavailable)
}

// renderTopicResult marshals a Topic result once, through core's encoder,
// and attaches it as the one TextContent and as structured content. The
// structured content is the encoder's bytes (a json.RawMessage), not the
// result value: the SDK marshals a value itself with HTML escaping, which
// would make a get value holding <, > or & differ from the text and from
// the CLI's --json.
func renderTopicResult(toolName string, res core.TopicResult) (*sdk.CallToolResult, error) {
	buf, err := core.EncodeTopicResult(res)
	if err != nil {
		return toolError(toolName + ": " + internalErrorText), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: json.RawMessage(buf),
	}, nil
}
