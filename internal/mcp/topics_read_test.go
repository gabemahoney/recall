package mcp

// Scope: the binding of recall_topic_get, recall_topic_list and
// recall_topic_owners and recall_topic_search in topics.go (SR-5.9, SR-7.4, SR-13.3, SR-14.3,
// SR-14.4, SR-14.6, SR-15.2; PRD SD-2, SD-4 and SP-4, MCP part), through the
// real in-process server and, for the caller header and the bytes, a
// loopback Streamable HTTP server. The four tools share one table
// (topicReadTools) because they share one decoder; get and search have `key`,
// and search alone has `text` and `mode`. The
// shared Topic helpers (callToolRawArgs, uEsc, startTopicHTTP) are
// topics_schema_test.go's.
//
//   - The advertised schema (documented properties, types only,
//     additionalProperties false, no required, enum, length or format) and
//     the advertised description (core's, byte for byte).
//   - The schema error texts, among them the integer texts: a wrong type, a
//     fraction, an exponent and an over-range value for k and max_total; no
//     value in any text and no closure run on a rejection.
//   - Integer decoding: the largest and smallest signed 64-bit integers
//     reach the closure exactly; every property's supplied flag.
//   - Raw decoding of text, key, mode, cursor, owner and intent: unpaired surrogates and
//     invalid UTF-8 arrive as their bytes, never U+FFFD.
//   - Rendering: a Topic error bare, a plain error as the tier-2 text, a
//     success as one text content equal to core's encoding (a value holding
//     <, > and & left literal) with structured content that decodes to the
//     text's value.
//   - A Deps without a read closure panics at construction.
//   - The caller comes from the principal header, never an argument.
//
// Recorded rows are schema_rejection_recording_test.go's and
// handler_rejection_recording_test.go's; the Go-error invariants are
// invariants_test.go's; the request-end behaviour is requestend_test.go's.
// This package cannot import testkit.

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// readSeen is the one request a read tool's closure received, flattened.
type readSeen struct {
	key, owner, intent, cursor             string
	keySup, ownerSup, intentSup, cursorSup bool
	text, mode                             string
	textSup, modeSup                       bool
	k, maxTotal                            int64
	kSup, maxTotalSup                      bool
	caller                                 core.CallerDeclaration
}

func seenOf(page core.TopicPageParams, req core.TopicRequest) readSeen {
	return readSeen{
		owner: req.Owner, ownerSup: req.OwnerSupplied, intent: req.Intent, intentSup: req.IntentSupplied,
		cursor: page.Cursor, cursorSup: page.CursorSupplied,
		k: page.K, kSup: page.KSupplied, maxTotal: page.MaxTotal, maxTotalSup: page.MaxTotalSupplied,
		caller: req.Caller,
	}
}

// topicReadTool describes one read tool for the shared table.
type topicReadTool struct {
	name string
	// description is core's text for the tool.
	description string
	// props are the documented properties and their JSON types.
	props map[string]string
	// seen returns the requests the tool's closure received, flattened.
	seen func(rec *enforcementDeps) []readSeen
	// setErr and setResult install the tool's closure result.
	setErr    func(rec *enforcementDeps, err error)
	setResult func(rec *enforcementDeps, res core.TopicResult)
	// decode decodes an encoded result into the tool's result type.
	decode func(raw []byte) (any, error)
	// panicOn makes the closure panic on its first call.
	panicOn func(rec *enforcementDeps, fn func())
}

func pagingProps() map[string]string {
	return map[string]string{"k": "integer", "max_total": "integer", "cursor": "string", "owner": "string", "intent": "string"}
}

var topicReadTools = []topicReadTool{
	{
		name:        topicGetToolName,
		description: core.TopicGetDescription(),
		props: func() map[string]string {
			p := pagingProps()
			p["key"] = "string"
			return p
		}(),
		seen: func(rec *enforcementDeps) []readSeen {
			var out []readSeen
			for _, r := range rec.topicGetReqs {
				s := seenOf(r.TopicPageParams, r.TopicRequest)
				s.key, s.keySup = r.Key, r.KeySupplied
				out = append(out, s)
			}
			return out
		},
		setErr: func(rec *enforcementDeps, err error) {
			rec.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
				return core.TopicGetResult{}, err
			}
		},
		setResult: func(rec *enforcementDeps, res core.TopicResult) {
			rec.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
				return res.(core.TopicGetResult), nil
			}
		},
		decode: func(raw []byte) (any, error) {
			var v core.TopicGetResult
			return v, json.Unmarshal(raw, &v)
		},
		panicOn: func(rec *enforcementDeps, fn func()) {
			rec.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
				if rec.topicGetCalls == 1 {
					raisePanic(fn)
				}
				return core.TopicGetResult{}, nil
			}
		},
	},
	{
		name:        topicListToolName,
		description: core.TopicListDescription(),
		props:       pagingProps(),
		seen: func(rec *enforcementDeps) []readSeen {
			var out []readSeen
			for _, r := range rec.topicListReqs {
				out = append(out, seenOf(r.TopicPageParams, r.TopicRequest))
			}
			return out
		},
		setErr: func(rec *enforcementDeps, err error) {
			rec.topicList = func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
				return core.TopicListResult{}, err
			}
		},
		setResult: func(rec *enforcementDeps, res core.TopicResult) {
			rec.topicList = func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
				return res.(core.TopicListResult), nil
			}
		},
		decode: func(raw []byte) (any, error) {
			var v core.TopicListResult
			return v, json.Unmarshal(raw, &v)
		},
		panicOn: func(rec *enforcementDeps, fn func()) {
			rec.topicList = func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
				if rec.topicListCalls == 1 {
					raisePanic(fn)
				}
				return core.TopicListResult{}, nil
			}
		},
	},
	{
		name:        topicOwnersToolName,
		description: core.TopicOwnersDescription(),
		props:       pagingProps(),
		seen: func(rec *enforcementDeps) []readSeen {
			var out []readSeen
			for _, r := range rec.topicOwnersReqs {
				out = append(out, seenOf(r.TopicPageParams, r.TopicRequest))
			}
			return out
		},
		setErr: func(rec *enforcementDeps, err error) {
			rec.topicOwners = func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
				return core.TopicOwnersResult{}, err
			}
		},
		setResult: func(rec *enforcementDeps, res core.TopicResult) {
			rec.topicOwners = func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
				return res.(core.TopicOwnersResult), nil
			}
		},
		decode: func(raw []byte) (any, error) {
			var v core.TopicOwnersResult
			return v, json.Unmarshal(raw, &v)
		},
		panicOn: func(rec *enforcementDeps, fn func()) {
			rec.topicOwners = func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
				if rec.topicOwnersCalls == 1 {
					raisePanic(fn)
				}
				return core.TopicOwnersResult{}, nil
			}
		},
	},
	{
		name:        topicSearchToolName,
		description: core.TopicSearchDescription(),
		props: func() map[string]string {
			p := pagingProps()
			p["text"], p["key"], p["mode"] = "string", "string", "string"
			return p
		}(),
		seen: func(rec *enforcementDeps) []readSeen {
			var out []readSeen
			for _, r := range rec.topicSearchReqs {
				s := seenOf(r.TopicPageParams, r.TopicRequest)
				s.key, s.keySup = r.Key, r.KeySupplied
				s.text, s.textSup = r.Text, r.TextSupplied
				s.mode, s.modeSup = r.Mode, r.ModeSupplied
				out = append(out, s)
			}
			return out
		},
		setErr: func(rec *enforcementDeps, err error) {
			rec.topicSearch = func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
				return core.TopicSearchResult{}, err
			}
		},
		setResult: func(rec *enforcementDeps, res core.TopicResult) {
			rec.topicSearch = func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
				return res.(core.TopicSearchResult), nil
			}
		},
		decode: func(raw []byte) (any, error) {
			var v core.TopicSearchResult
			return v, json.Unmarshal(raw, &v)
		},
		panicOn: func(rec *enforcementDeps, fn func()) {
			rec.topicSearch = func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
				if rec.topicSearchCalls == 1 {
					raisePanic(fn)
				}
				return core.TopicSearchResult{}, nil
			}
		},
	},
}

// readResult is a success result for the tool, holding the characters HTML
// escaping would change.
func readResult(tool string) core.TopicResult {
	const tricky = "a<b>&c"
	switch tool {
	case topicGetToolName:
		return core.TopicGetResult{
			Found: true, DisplayKey: "Key<1>", Aliases: []string{"alias&1"},
			Results: []core.TopicGetValue{{Value: tricky}, {Value: "plain"}},
			HasMore: true, MoreBeyondBudget: true, Cursor: "cur<&>",
		}
	case topicListToolName:
		return core.TopicListResult{
			Results: []core.TopicListRow{{DisplayKey: tricky, Aliases: []string{"x"}, Values: 2}},
			Usage:   core.TopicUsageResult{TopicsUsed: 1, TopicsLimit: 2, ValuesUsed: 3, ValuesLimit: 4, BytesUsed: 5, BytesLimit: 6},
			HasMore: true, Cursor: "c",
		}
	}
	if tool == topicSearchToolName {
		found := true
		return core.TopicSearchResult{
			Found:   &found,
			Results: []core.TopicSearchRow{{Value: tricky, Score: 0.1 + 0.2, DisplayKey: "Key<1>"}},
			HasMore: true, MoreBeyondBudget: true, Cursor: "cur<&>",
		}
	}
	return core.TopicOwnersResult{
		Results: []core.TopicOwnerRow{{Owner: "work:U1", Topics: 1, ValuesUsed: 2, BytesUsed: 3}},
		HasMore: true, Cursor: "c",
	}
}

// readCall calls tool with the raw args and returns the one request its
// closure received.
func readCall(t *testing.T, tool topicReadTool, args string) readSeen {
	t.Helper()
	session, rec := newEnforcementSession(t)
	res := callToolRawArgs(t, session, tool.name, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("%s: IsError=true; payload=%s", tool.name, textOfResult(res))
	}
	seen := tool.seen(rec)
	if len(seen) != 1 {
		t.Fatalf("%s: closure ran %d times; want 1", tool.name, len(seen))
	}
	return seen[0]
}

func TestTopicRead_AdvertisedSchemaAndDescription(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	for _, tc := range topicReadTools {
		t.Run(tc.name, func(t *testing.T) {
			var tool *sdk.Tool
			for _, c := range list.Tools {
				if c.Name == tc.name {
					tool = c
				}
			}
			if tool == nil {
				t.Fatalf("tools/list has no %s", tc.name)
			}
			if tool.Description != tc.description || tc.description == "" {
				t.Errorf("description differs from core's:\n got %q\nwant %q", tool.Description, tc.description)
			}
			raw, err := json.Marshal(tool.InputSchema)
			if err != nil {
				t.Fatalf("marshal schema: %v", err)
			}
			var got any
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode schema: %v", err)
			}
			props := map[string]any{}
			for name, typ := range tc.props {
				props[name] = map[string]any{"type": typ}
			}
			want := map[string]any{"type": "object", "additionalProperties": false, "properties": props}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("advertised schema = %s; want exactly an object with additionalProperties false and the documented typed properties, no required, enum, length or format", raw)
			}
		})
	}
}

func TestTopicRead_SchemaErrorTexts(t *testing.T) {
	const (
		secret  = topicSecretValue
		notInt  = ": not a signed 64-bit integer"
		wrongIn = ": wrong type (want integer)"
		wrongSt = ": wrong type (want string)"
	)
	for _, tc := range topicReadTools {
		prefix := tc.name + ": invalid arguments: "
		cases := []struct {
			name, args, want string
		}{
			{"unknown property", `{"bogus":"` + secret + `"}`, prefix + `"bogus": unknown property`},
			{"identity-shaped property", `{"caller":"` + secret + `"}`, prefix + `"caller": unknown property`},
			{"k string", `{"k":"` + secret + `"}`, prefix + "k" + wrongIn},
			{"k null", `{"k":null}`, prefix + "k" + wrongIn},
			{"k boolean", `{"k":true}`, prefix + "k" + wrongIn},
			{"k array", `{"k":["` + secret + `"]}`, prefix + "k" + wrongIn},
			{"max_total string", `{"max_total":"5"}`, prefix + "max_total" + wrongIn},
			{"k fraction", `{"k":1.5}`, prefix + "k" + notInt},
			{"k exponent", `{"k":1e2}`, prefix + "k" + notInt},
			{"max_total fraction", `{"max_total":2.5}`, prefix + "max_total" + notInt},
			{"max_total exponent", `{"max_total":1E3}`, prefix + "max_total" + notInt},
			{"k one past max", `{"k":9223372036854775808}`, prefix + "k" + notInt},
			{"k one past min", `{"k":-9223372036854775809}`, prefix + "k" + notInt},
			{"max_total huge", `{"max_total":99999999999999999999999999}`, prefix + "max_total" + notInt},
			{"cursor number", `{"cursor":7}`, prefix + "cursor" + wrongSt},
			{"cursor null", `{"cursor":null}`, prefix + "cursor" + wrongSt},
			{"owner object", `{"owner":{"k":"` + secret + `"}}`, prefix + "owner" + wrongSt},
			{"intent boolean", `{"intent":false}`, prefix + "intent" + wrongSt},
			{"k checked before max_total", `{"max_total":"x","k":1.5}`, prefix + "k" + notInt},
			{"cursor before owner", `{"owner":1,"cursor":2}`, prefix + "cursor" + wrongSt},
			{"documented before unknown", `{"zzz":"x","intent":1}`, prefix + "intent" + wrongSt},
			{"valid k, unknown property", `{"k":3,"zzz":1}`, prefix + `"zzz": unknown property`},
			{"array body", `["` + secret + `"]`, prefix + `arguments must be a JSON object`},
			{"string body", `"` + secret + `"`, prefix + `arguments must be a JSON object`},
		}
		if _, hasText := tc.props["text"]; hasText {
			cases = append(cases,
				struct{ name, args, want string }{"text number", `{"text":7}`, prefix + "text" + wrongSt},
				struct{ name, args, want string }{"mode null", `{"mode":null}`, prefix + "mode" + wrongSt},
				struct{ name, args, want string }{"text before key", `{"key":1,"text":2}`, prefix + "text" + wrongSt},
				struct{ name, args, want string }{"mode before k", `{"k":"x","mode":1}`, prefix + "mode" + wrongSt},
			)
		} else {
			cases = append(cases,
				struct{ name, args, want string }{"text is unknown", `{"text":"t"}`, prefix + `"text": unknown property`},
				struct{ name, args, want string }{"mode is unknown", `{"mode":"lexical"}`, prefix + `"mode": unknown property`},
			)
		}
		if _, hasKey := tc.props["key"]; hasKey {
			cases = append(cases,
				struct{ name, args, want string }{"key number", `{"key":7}`, prefix + "key" + wrongSt},
				struct{ name, args, want string }{"key before k", `{"k":"x","key":1}`, prefix + "key" + wrongSt},
			)
		} else {
			cases = append(cases, struct{ name, args, want string }{"key is unknown", `{"key":"k"}`, prefix + `"key": unknown property`})
		}
		for _, c := range cases {
			t.Run(tc.name+"/"+c.name, func(t *testing.T) {
				session, rec := newEnforcementSession(t)
				res := callToolRawArgs(t, session, tc.name, json.RawMessage(c.args))
				if !res.IsError {
					t.Fatalf("IsError=false; want a schema rejection. payload=%s", textOfResult(res))
				}
				got := textOfResult(res)
				if got != c.want {
					t.Errorf("error text = %q; want %q", got, c.want)
				}
				for _, leak := range []string{secret, "9223372036854775808", "99999999", "1.5", "2.5", "1e2", "1E3"} {
					if strings.Contains(got, leak) {
						t.Errorf("error text %q echoes a submitted value %q", got, leak)
					}
				}
				if n := rec.coreCalls(); n != 0 {
					t.Errorf("a closure ran %d time(s) on a schema rejection: %s", n, rec.describeCoreCalls())
				}
			})
		}
	}
}

func TestTopicRead_IntegerDecoding(t *testing.T) {
	cases := []struct {
		name         string
		args         string
		k, maxTotal  int64
		kSup, maxSup bool
	}{
		{"absent", `{}`, 0, 0, false, false},
		{"largest int64 for both", `{"k":9223372036854775807,"max_total":9223372036854775807}`, 9223372036854775807, 9223372036854775807, true, true},
		{"smallest int64", `{"k":-9223372036854775808,"max_total":-9223372036854775808}`, -9223372036854775808, -9223372036854775808, true, true},
		{"zero is supplied", `{"k":0,"max_total":0}`, 0, 0, true, true},
		{"negative", `{"k":-1}`, -1, 0, true, false},
		{"max_total alone", `{"max_total":12}`, 0, 12, false, true},
		{"repeated takes the last", `{"k":1,"k":2}`, 2, 0, true, false},
		{"max_total beyond 2^53 is exact", `{"max_total":9007199254740993}`, 0, 9007199254740993, false, true},
	}
	for _, tool := range topicReadTools {
		for _, tc := range cases {
			t.Run(tool.name+"/"+tc.name, func(t *testing.T) {
				got := readCall(t, tool, tc.args)
				if got.k != tc.k || got.kSup != tc.kSup || got.maxTotal != tc.maxTotal || got.maxTotalSup != tc.maxSup {
					t.Errorf("closure got k %d/%v max_total %d/%v; want %d/%v %d/%v",
						got.k, got.kSup, got.maxTotal, got.maxTotalSup, tc.k, tc.kSup, tc.maxTotal, tc.maxSup)
				}
			})
		}
	}
}

// readRawCases are byte-exact values for a string property: the JSON text of
// the value (without quotes) and the bytes the closure must receive.
var readRawCases = []struct {
	name, text, want string
}{
	{"plain", "ab", "ab"},
	{"escapes", `ab\n\t\"\\\/c`, "ab\n\t\"\\/c"},
	{"surrogate pair", uEsc("d83d") + uEsc("de00"), "\U0001F600"},
	{"lone high", "x" + uEsc("d800") + "y", "x\xed\xa0\x80y"},
	{"lone low", "x" + uEsc("dc00") + "y", "x\xed\xb0\x80y"},
	{"reversed pair", uEsc("de00") + uEsc("d83d"), "\xed\xb8\x80\xed\xa0\xbd"},
	{"invalid bytes", "a\xff\xfeb", "a\xff\xfeb"},
	{"truncated sequence", "a\xe2\x82", "a\xe2\x82"},
	{"valid multibyte", "\xc3\xa9", "é"},
}

func TestTopicRead_RawDecodingOfStrings(t *testing.T) {
	for _, tool := range topicReadTools {
		for prop := range tool.props {
			if tool.props[prop] != "string" {
				continue
			}
			for _, tc := range readRawCases {
				t.Run(tool.name+"/"+prop+"/"+tc.name, func(t *testing.T) {
					got := readCall(t, tool, `{"`+prop+`":"`+tc.text+`"}`)
					values := map[string]struct {
						val string
						sup bool
					}{
						"key": {got.key, got.keySup}, "owner": {got.owner, got.ownerSup},
						"intent": {got.intent, got.intentSup}, "cursor": {got.cursor, got.cursorSup},
						"text": {got.text, got.textSup}, "mode": {got.mode, got.modeSup},
					}
					for name, v := range values {
						if name == prop {
							if v.val != tc.want || !v.sup {
								t.Errorf("%s: closure got %q (supplied %v); want %q (supplied true)", name, v.val, v.sup, tc.want)
							}
						} else if v.sup || v.val != "" {
							t.Errorf("%s: closure got %q (supplied %v); none was sent", name, v.val, v.sup)
						}
						if strings.Contains(v.val, "�") {
							t.Errorf("%s: %q holds U+FFFD; decoding must never repair", name, v.val)
						}
					}
				})
			}
			t.Run(tool.name+"/"+prop+"/empty is supplied", func(t *testing.T) {
				got := readCall(t, tool, `{"`+prop+`":""}`)
				supplied := map[string]bool{
					"key": got.keySup, "owner": got.ownerSup, "intent": got.intentSup, "cursor": got.cursorSup,
					"text": got.textSup, "mode": got.modeSup,
				}
				for name, sup := range supplied {
					if sup != (name == prop) {
						t.Errorf("%s supplied = %v after sending an empty %s", name, sup, prop)
					}
				}
			})
		}
	}
}

func TestTopicRead_Rendering(t *testing.T) {
	for _, tool := range topicReadTools {
		t.Run(tool.name+"/a Topic error is returned bare", func(t *testing.T) {
			for _, refusal := range []*core.TopicError{
				core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired,
				core.ErrTopicAdminCallerRequired, core.ErrTopicOwnerRequired, core.ErrTopicOwnerMalformed,
			} {
				session, rec := newEnforcementSession(t)
				tool.setErr(rec, refusal)
				res := callToolRawArgs(t, session, tool.name, json.RawMessage(`{}`))
				if !res.IsError || textOfResult(res) != refusal.Text() {
					t.Errorf("refusal %q rendered as IsError=%v text %q; want the bare catalogue text", refusal.Text(), res.IsError, textOfResult(res))
				}
				if len(res.Content) != 1 || res.StructuredContent != nil {
					t.Errorf("refusal %q: %d content blocks, structured %v; want one text block and no structured content", refusal.Text(), len(res.Content), res.StructuredContent)
				}
			}
		})
		t.Run(tool.name+"/a wrapped Topic error is still bare", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			tool.setErr(rec, errors.Join(errors.New("context"), core.ErrTopicAdminCallerRequired))
			res := callToolRawArgs(t, session, tool.name, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.TopicTextAdminCallerRequired {
				t.Errorf("rendered IsError=%v %q; want the bare %q", res.IsError, got, core.TopicTextAdminCallerRequired)
			}
		})
		t.Run(tool.name+"/a plain error renders as the tier-2 text and never its own prose", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			tool.setErr(rec, errors.New(topicSecretValue))
			res := callToolRawArgs(t, session, tool.name, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.TopicTextDatabaseUnavailable {
				t.Errorf("rendered IsError=%v %q; want %q", res.IsError, got, core.TopicTextDatabaseUnavailable)
			}
		})
		t.Run(tool.name+"/a success carries core's text and structured content that decodes to it", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			want := readResult(tool.name)
			tool.setResult(rec, want)
			res := callToolRawArgs(t, session, tool.name, json.RawMessage(`{}`))
			if res.IsError {
				t.Fatalf("IsError=true: %s", textOfResult(res))
			}
			if len(res.Content) != 1 {
				t.Fatalf("%d content blocks; want exactly one text content", len(res.Content))
			}
			encoded, err := core.EncodeTopicResult(want)
			if err != nil {
				t.Fatalf("EncodeTopicResult: %v", err)
			}
			// The text is core's encoding, the bytes the CLI's --json prints
			// before its newline.
			text := textOfResult(res)
			if text != string(encoded) {
				t.Errorf("text = %q; want core's encoding %q", text, encoded)
			}
			// The SDK may re-escape structured content on the wire, so
			// compare decoded values, not bytes.
			structured, err := json.Marshal(res.StructuredContent)
			if err != nil {
				t.Fatalf("marshal structured content: %v", err)
			}
			var fromText, fromStructured any
			if err := json.Unmarshal([]byte(text), &fromText); err != nil {
				t.Fatalf("decode text: %v", err)
			}
			if err := json.Unmarshal(structured, &fromStructured); err != nil {
				t.Fatalf("decode structured content %s: %v", structured, err)
			}
			if !reflect.DeepEqual(fromText, fromStructured) {
				t.Errorf("text decodes to %v and structured content to %v; want equal", fromText, fromStructured)
			}
			typed, err := tool.decode(structured)
			if err != nil || !reflect.DeepEqual(typed, want) {
				t.Errorf("structured content decodes to %+v (err %v); want %+v", typed, err, want)
			}
		})
	}

	t.Run("a get value holding <, > and & stays literal in the text", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		rec.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
			return readResult(topicGetToolName).(core.TopicGetResult), nil
		}
		res := callToolRawArgs(t, session, topicGetToolName, json.RawMessage(`{"key":"k"}`))
		text := textOfResult(res)
		if !strings.Contains(text, `"value": "a<b>&c"`) || strings.Contains(text, `\u003c`) || strings.Contains(text, `\u0026`) {
			t.Errorf("text = %s; want the value's <, > and & literal", text)
		}
	})
}

// TestTopicRead_DepsWithoutClosurePanics: a Deps missing a read closure is a
// wiring bug caught at construction, not at the first call.
func TestTopicRead_DepsWithoutClosurePanics(t *testing.T) {
	cases := []struct {
		name  string
		clear func(*Deps)
	}{
		{"TopicGet", func(d *Deps) { d.TopicGet = nil }},
		{"TopicList", func(d *Deps) { d.TopicList = nil }},
		{"TopicOwners", func(d *Deps) { d.TopicOwners = nil }},
		{"TopicSearch", func(d *Deps) { d.TopicSearch = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &enforcementDeps{}
			deps := rec.baseDeps()
			tc.clear(&deps)
			defer func() {
				v := recover()
				if v == nil {
					t.Fatalf("construction with a nil %s did not panic", tc.name)
				}
				if msg, _ := v.(string); !strings.Contains(msg, tc.name) {
					t.Errorf("panic %v does not name %s", v, tc.name)
				}
			}()
			_, closeFn, err := NewInProcess(context.Background(), deps)
			if err == nil {
				closeFn()
			}
		})
	}
}

// TestTopicRead_CallerFromHeaderNotArguments: the closure's caller is the
// principal header's declaration; an owner argument never declares one.
func TestTopicRead_CallerFromHeaderNotArguments(t *testing.T) {
	for _, tool := range topicReadTools {
		t.Run(tool.name+"/header declares", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, mcpTestPosterID)
			callToolRawArgs(t, session, tool.name, json.RawMessage(`{}`))
			if seen := tool.seen(rec); len(seen) != 1 || !seen[0].caller.Declared() {
				t.Fatalf("closure requests %+v; want one with a declared caller", seen)
			}
		})
		t.Run(tool.name+"/owner argument does not declare", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, "")
			callToolRawArgs(t, session, tool.name, json.RawMessage(`{"owner":"`+mcpTestPosterID+`"}`))
			seen := tool.seen(rec)
			if len(seen) != 1 {
				t.Fatalf("closure ran %d times; want 1", len(seen))
			}
			if seen[0].caller.Declared() {
				t.Errorf("a caller was declared with no header; the owner argument must never declare one")
			}
			if seen[0].owner != mcpTestPosterID || !seen[0].ownerSup {
				t.Errorf("owner argument did not reach the closure as the target: %q supplied=%v", seen[0].owner, seen[0].ownerSup)
			}
		})
	}
}

// TestTopicRead_BytesSurviveTheHTTPRequestPath: unpaired surrogates, invalid
// UTF-8 and the largest integer reach the closure unchanged over the real
// Streamable HTTP transport.
func TestTopicRead_BytesSurviveTheHTTPRequestPath(t *testing.T) {
	rec := &enforcementDeps{}
	session := startTopicHTTP(t, rec, "")
	args := "{\"key\":\"a\xff\xfeb\",\"cursor\":\"x" + uEsc("d800") + "y\",\"max_total\":9223372036854775807}"
	res := callToolRawArgs(t, session, topicGetToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicGetReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicGetReqs))
	}
	got := rec.topicGetReqs[0]
	if got.Key != "a\xff\xfeb" || got.Cursor != "x\xed\xa0\x80y" || got.MaxTotal != 9223372036854775807 || !got.MaxTotalSupplied {
		t.Errorf("closure got key %q cursor %q max_total %d/%v over HTTP; want the exact bytes and the largest int64",
			got.Key, got.Cursor, got.MaxTotal, got.MaxTotalSupplied)
	}
}

// TestTopicSearch_EmptyTextAndUnknownModePassTheSchema: the schema holds
// types only, so an empty text and an unknown mode reach the closure as
// supplied values; core owns their refusals.
func TestTopicSearch_EmptyTextAndUnknownModePassTheSchema(t *testing.T) {
	var tool topicReadTool
	for _, tc := range topicReadTools {
		if tc.name == topicSearchToolName {
			tool = tc
		}
	}
	got := readCall(t, tool, `{"text":"","mode":"not-a-mode","key":""}`)
	if !got.textSup || got.text != "" || !got.modeSup || got.mode != "not-a-mode" || !got.keySup || got.key != "" {
		t.Errorf("closure got text %q/%v mode %q/%v key %q/%v; want the supplied empty text, unknown mode and empty key",
			got.text, got.textSup, got.mode, got.modeSup, got.key, got.keySup)
	}
}
