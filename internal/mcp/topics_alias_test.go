package mcp

// Scope: recall_topic_alias_add's and recall_topic_alias_remove's bindings in
// topics.go (SR-5.1, SR-14.1, SR-14.3, SR-14.4, SR-14.6, SR-7.3, SR-7.4), through
// the real in-process server and, for the bytes and the caller header, a
// loopback Streamable HTTP server. The shared Topic helpers (callToolRawArgs,
// uEsc, startTopicHTTP) are topics_schema_test.go's; the remove and delete
// tools' twin tests are topics_remove_test.go's.
//
//   - The advertised schema (key, aliases as an array of strings, owner and
//     intent, additionalProperties false; the same for both tools) and the
//     descriptions (core's, byte for byte).
//   - The schema error texts; no value in any text and no closure run. An empty
//     aliases array passes the schema and reaches the closure.
//   - Raw decoding into each closure's request: key, owner and intent with their
//     supplied flags, and the aliases fed in order into core's alias-mode
//     accumulator (count, exact bytes, the lowest-position failure, never
//     U+FFFD), for valid escapes, unpaired surrogate escapes, raw invalid
//     UTF-8, empty and control-character items.
//   - Rendering: a Topic error bare, a plain error as the tier-2 text, a
//     success as one text content equal to the structured content and to
//     core's encoding.
//   - A Deps without TopicAliasAdd or TopicAliasRemove panics at construction.
//   - The caller comes from the principal header, never an argument.
//
// Recorded rows are the recording tests'; the request-end tie is
// requestend_test.go's; the descriptors' presence in the list is
// toolset_test.go's. This package cannot import testkit.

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
	"github.com/gabemahoney/recall/internal/topickey"
)

// aliasTools are the two alias tools, each with the descriptor text core owns.
var aliasTools = []struct{ tool, desc string }{
	{topicAliasAddToolName, core.TopicAliasAddDescription()},
	{topicAliasRemoveToolName, core.TopicAliasRemoveDescription()},
}

// aliasReq is the one request an alias closure received, in the two tools'
// common shape.
type aliasReq struct {
	key, owner, intent string
	ks, os, is         bool
	declared           bool
	aliases            *core.TopicValueInput
}

// aliasCall calls an alias tool with raw args against an in-process server and
// returns the one request its closure received.
func aliasCall(t *testing.T, tool string, args string) aliasReq {
	t.Helper()
	session, rec := newEnforcementSession(t)
	res := callToolRawArgs(t, session, tool, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	return aliasReqOf(t, tool, rec)
}

// aliasReqOf reads the one request the tool's closure recorded.
func aliasReqOf(t *testing.T, tool string, rec *enforcementDeps) aliasReq {
	t.Helper()
	if tool == topicAliasAddToolName {
		if len(rec.topicAliasAddReqs) != 1 {
			t.Fatalf("closure ran %d times; want 1", len(rec.topicAliasAddReqs))
		}
		r := rec.topicAliasAddReqs[0]
		return aliasReq{r.Key, r.Owner, r.Intent, r.KeySupplied, r.OwnerSupplied, r.IntentSupplied, r.Caller.Declared(), r.Aliases}
	}
	if len(rec.topicAliasRemoveReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicAliasRemoveReqs))
	}
	r := rec.topicAliasRemoveReqs[0]
	return aliasReq{r.Key, r.Owner, r.Intent, r.KeySupplied, r.OwnerSupplied, r.IntentSupplied, r.Caller.Declared(), r.Aliases}
}

func TestTopicAlias_AdvertisedSchemaAndDescription(t *testing.T) {
	str := map[string]any{"type": "string"}
	props := map[string]any{
		"key": str, "aliases": map[string]any{"type": "array", "items": str}, "owner": str, "intent": str,
	}
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	for _, tc := range aliasTools {
		t.Run(tc.tool, func(t *testing.T) {
			var tool *sdk.Tool
			for _, c := range list.Tools {
				if c.Name == tc.tool {
					tool = c
				}
			}
			if tool == nil {
				t.Fatalf("tools/list has no %s", tc.tool)
			}
			if tool.Description != tc.desc {
				t.Errorf("description differs from core's:\n got %q\nwant %q", tool.Description, tc.desc)
			}
			raw, err := json.Marshal(tool.InputSchema)
			if err != nil {
				t.Fatalf("marshal schema: %v", err)
			}
			var got any
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("decode schema: %v", err)
			}
			want := map[string]any{"type": "object", "additionalProperties": false, "properties": props}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("advertised schema = %s; want exactly an object with additionalProperties false and the types %v, no required, enum, length, format or item limit", raw, props)
			}
		})
	}
}

func TestTopicAlias_SchemaErrorTexts(t *testing.T) {
	const wrongAliases = `aliases: wrong type (want array of string)`
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"key":"k","bogus":"` + topicSecretValue + `"}`, `"bogus": unknown property`},
		{"identity-shaped property", `{"caller":"` + topicSecretValue + `"}`, `"caller": unknown property`},
		{"values is unknown", `{"key":"k","values":["` + topicSecretValue + `"]}`, `"values": unknown property`},
		{"alias singular is unknown", `{"key":"k","alias":"` + topicSecretValue + `"}`, `"alias": unknown property`},
		{"key number", `{"key":7}`, `key: wrong type (want string)`},
		{"key null", `{"key":null}`, `key: wrong type (want string)`},
		{"aliases string", `{"aliases":"` + topicSecretValue + `"}`, wrongAliases},
		{"aliases null", `{"aliases":null}`, wrongAliases},
		{"aliases number element", `{"aliases":["` + topicSecretValue + `",1]}`, wrongAliases},
		{"aliases null element", `{"aliases":[null]}`, wrongAliases},
		{"owner number", `{"owner":7}`, `owner: wrong type (want string)`},
		{"intent boolean", `{"intent":true}`, `intent: wrong type (want string)`},
		{"documented property before unknown", `{"zzz":"x","intent":1,"aliases":2,"key":3}`, `key: wrong type (want string)`},
		{"aliases before owner", `{"owner":1,"aliases":2}`, wrongAliases},
		{"array body", `["` + topicSecretValue + `"]`, `arguments must be a JSON object`},
		{"string body", `"` + topicSecretValue + `"`, `arguments must be a JSON object`},
	}
	for _, tool := range aliasTools {
		for _, tc := range cases {
			t.Run(tool.tool+"/"+tc.name, func(t *testing.T) {
				session, rec := newEnforcementSession(t)
				res := callToolRawArgs(t, session, tool.tool, json.RawMessage(tc.args))
				if !res.IsError {
					t.Fatalf("IsError=false; want a schema rejection. payload=%s", textOfResult(res))
				}
				got, want := textOfResult(res), tool.tool+": invalid arguments: "+tc.want
				if got != want {
					t.Errorf("error text = %q; want %q", got, want)
				}
				if strings.Contains(got, topicSecretValue) {
					t.Errorf("error text %q echoes a submitted value", got)
				}
				if n := rec.coreCalls(); n != 0 {
					t.Errorf("a closure ran %d time(s) on a schema rejection: %s", n, rec.describeCoreCalls())
				}
			})
		}
	}
}

// TestTopicAlias_RawDecodingOfScalars: key, owner and intent reach each
// closure with their supplied flags, byte for byte, never repaired.
func TestTopicAlias_RawDecodingOfScalars(t *testing.T) {
	cases := []struct {
		name               string
		args               string
		key, owner, intent string
		ks, os, is         bool
	}{
		{"all", `{"key":"k","aliases":["a"],"owner":"o","intent":"i"}`, "k", "o", "i", true, true, true},
		{"absent", `{}`, "", "", "", false, false, false},
		{"empty strings are supplied", `{"key":"","owner":"","intent":""}`, "", "", "", true, true, true},
		{"surrogate pair key", `{"key":"` + uEsc("d83d") + uEsc("de00") + `"}`, "\U0001F600", "", "", true, false, false},
		{"lone high surrogate key", `{"key":"x` + uEsc("d800") + `y"}`, "x\xed\xa0\x80y", "", "", true, false, false},
		{"lone low surrogate owner", `{"owner":"x` + uEsc("dc00") + `y"}`, "", "x\xed\xb0\x80y", "", false, true, false},
		{"invalid bytes in intent", "{\"intent\":\"a\xff\xfeb\"}", "", "", "a\xff\xfeb", false, false, true},
		{"invalid bytes in key", "{\"key\":\"a\xe2\x82\"}", "a\xe2\x82", "", "", true, false, false},
		{"repeated key takes the last", `{"key":"first","key":"second"}`, "second", "", "", true, false, false},
	}
	for _, tool := range aliasTools {
		for _, tc := range cases {
			t.Run(tool.tool+"/"+tc.name, func(t *testing.T) {
				got := aliasCall(t, tool.tool, tc.args)
				if got.key != tc.key || got.ks != tc.ks || got.owner != tc.owner || got.os != tc.os || got.intent != tc.intent || got.is != tc.is {
					t.Errorf("closure got key %q/%v owner %q/%v intent %q/%v; want %q/%v %q/%v %q/%v",
						got.key, got.ks, got.owner, got.os, got.intent, got.is, tc.key, tc.ks, tc.owner, tc.os, tc.intent, tc.is)
				}
				for _, s := range []string{got.key, got.owner, got.intent} {
					if strings.Contains(s, "�") {
						t.Errorf("%q holds U+FFFD; decoding must never repair", s)
					}
				}
			})
		}
	}
}

// TestTopicAlias_AliasesFeedTheAccumulator: the aliases reach the closure as
// core's alias-mode accumulator, fed in order, byte for byte; the
// lowest-position failure is the accumulator's own, by the key rules.
func TestTopicAlias_AliasesFeedTheAccumulator(t *testing.T) {
	cases := []struct {
		name  string
		args  string
		items []string
		fail  *core.TopicError
	}{
		{"absent", `{"key":"k"}`, nil, nil},
		{"empty array", `{"key":"k","aliases":[]}`, nil, nil},
		{"in order", `{"aliases":["b","a","b"]}`, []string{"b", "a", "b"}, nil},
		{"escapes", `{"aliases":["a\\b\/c"]}`, []string{"a\\b/c"}, nil},
		{"untrimmed bytes are kept", `{"aliases":["  a  "]}`, []string{"  a  "}, nil},
		{"surrogate pair", `{"aliases":["` + uEsc("d83d") + uEsc("de00") + `"]}`, []string{"\U0001F600"}, nil},
		{"valid multibyte as received", "{\"aliases\":[\"\xc3\xa9\"]}", []string{"é"}, nil},
		{"repeated aliases takes the last", `{"aliases":["a"],"aliases":["b","c"]}`, []string{"b", "c"}, nil},
		{"lone high surrogate", `{"aliases":["ok","x` + uEsc("d800") + `y"]}`, []string{"ok", "x\xed\xa0\x80y"}, core.TopicAliasError(1, topickey.RuleInvalidUTF8)},
		{"lone low surrogate", `{"aliases":["x` + uEsc("dc00") + `y"]}`, []string{"x\xed\xb0\x80y"}, core.TopicAliasError(0, topickey.RuleInvalidUTF8)},
		{"reversed pair", `{"aliases":["` + uEsc("de00") + uEsc("d83d") + `"]}`, []string{"\xed\xb8\x80\xed\xa0\xbd"}, core.TopicAliasError(0, topickey.RuleInvalidUTF8)},
		{"raw invalid bytes", "{\"aliases\":[\"a\xff\xfeb\"]}", []string{"a\xff\xfeb"}, core.TopicAliasError(0, topickey.RuleInvalidUTF8)},
		{"truncated sequence", "{\"aliases\":[\"a\",\"b\",\"a\xe2\x82\"]}", []string{"a", "b", "a\xe2\x82"}, core.TopicAliasError(2, topickey.RuleInvalidUTF8)},
		{"empty item", `{"aliases":["a","","b"]}`, []string{"a", "", "b"}, core.TopicAliasError(1, topickey.RuleEmpty)},
		{"whitespace-only item", `{"aliases":["a","  "]}`, []string{"a", "  "}, core.TopicAliasError(1, topickey.RuleEmpty)},
		{"control escape", `{"aliases":["a","b` + uEsc("0000") + `c"]}`, []string{"a", "b\x00c"}, core.TopicAliasError(1, topickey.RuleControlOrFormat)},
		{"lowest position wins", `{"aliases":["a","` + uEsc("0000") + `","","x` + uEsc("d800") + `"]}`, []string{"a", "\x00", "", "x\xed\xa0\x80"}, core.TopicAliasError(1, topickey.RuleControlOrFormat)},
	}
	for _, tool := range aliasTools {
		for _, tc := range cases {
			t.Run(tool.tool+"/"+tc.name, func(t *testing.T) {
				got := aliasCall(t, tool.tool, tc.args).aliases
				if got == nil {
					t.Fatalf("closure got a nil alias accumulator; want the call's accumulator, empty when no aliases were sent")
				}
				if n := got.Count(); n != int64(len(tc.items)) {
					t.Errorf("accumulator counts %d items; want %d", n, len(tc.items))
				}
				var items []string
				var total int64
				for _, it := range got.Items() {
					items = append(items, string(it))
					total += int64(len(it))
				}
				if !reflect.DeepEqual(items, tc.items) {
					t.Errorf("accumulator items %q; want %q", items, tc.items)
				}
				if got.Total() != total {
					t.Errorf("accumulator total %d; want %d", got.Total(), total)
				}
				f := got.Failure()
				switch {
				case tc.fail == nil && f != nil:
					t.Errorf("accumulator failure %q; want none", f.Text())
				case tc.fail != nil && (f == nil || f.Text() != tc.fail.Text()):
					t.Errorf("accumulator failure %v; want %q", f, tc.fail.Text())
				}
				for _, it := range items {
					if strings.Contains(it, "�") {
						t.Errorf("item %q holds U+FFFD; decoding must never repair", it)
					}
				}
			})
		}
	}
}

// TestTopicAlias_Rendering: a Topic error is returned bare (wrapped too), a
// plain error is the tier-2 text and never its own prose, and a success is one
// text content equal to core's encoding and to the structured content.
func TestTopicAlias_Rendering(t *testing.T) {
	const args = `{"key":"k","aliases":["a","b","a"]}`
	wantAdd := core.TopicAliasAddResult{Found: true, Outcomes: []string{
		core.TopicOutcomeAdded, core.TopicOutcomeAlreadyKey, core.TopicOutcomeDuplicateInCall,
	}}
	wantRemove := core.TopicAliasRemoveResult{Found: true, Outcomes: []string{
		core.TopicOutcomeRemoved, core.TopicOutcomeNotAKey, core.TopicOutcomeNotAKey,
	}}
	fail := func(tool string, rec *enforcementDeps, err error) {
		if tool == topicAliasAddToolName {
			rec.topicAliasAdd = func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
				return core.TopicAliasAddResult{}, err
			}
			return
		}
		rec.topicAliasRemove = func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
			return core.TopicAliasRemoveResult{}, err
		}
	}
	for _, tc := range aliasTools {
		tool := tc.tool
		t.Run(tool+"/a Topic error is returned bare", func(t *testing.T) {
			for _, refusal := range []*core.TopicError{
				core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired, core.ErrTopicKeyRequired,
				core.ErrTopicAliasesNoneGiven, core.ErrTopicAliasesLastKey, core.ErrTopicKeyInvalidUTF8,
				core.TopicAliasError(3, topickey.RuleEmpty), core.TopicAliasesOverCallLimitError(1 << 21),
			} {
				session, rec := newEnforcementSession(t)
				fail(tool, rec, refusal)
				res := callToolRawArgs(t, session, tool, json.RawMessage(`{}`))
				if !res.IsError || textOfResult(res) != refusal.Text() {
					t.Errorf("refusal %q rendered as IsError=%v text %q; want the bare catalogue text", refusal.Text(), res.IsError, textOfResult(res))
				}
				if len(res.Content) != 1 || res.StructuredContent != nil {
					t.Errorf("refusal %q: %d content blocks, structured %v; want one text block and no structured content", refusal.Text(), len(res.Content), res.StructuredContent)
				}
			}
		})
		t.Run(tool+"/a wrapped Topic error is still bare", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			fail(tool, rec, errors.Join(errors.New("context"), core.ErrTopicKeyRequired))
			res := callToolRawArgs(t, session, tool, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.ErrTopicKeyRequired.Text() {
				t.Errorf("rendered IsError=%v %q; want the bare %q", res.IsError, got, core.ErrTopicKeyRequired.Text())
			}
		})
		t.Run(tool+"/a plain error renders as the tier-2 text and never its own prose", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			fail(tool, rec, errors.New(topicSecretValue))
			res := callToolRawArgs(t, session, tool, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.TopicTextDatabaseUnavailable {
				t.Errorf("rendered IsError=%v %q; want %q", res.IsError, got, core.TopicTextDatabaseUnavailable)
			}
		})
		t.Run(tool+"/a success carries one text equal to the structured content", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			var want core.TopicResult
			var decode func(raw []byte) (any, error)
			if tool == topicAliasAddToolName {
				want = wantAdd
				rec.topicAliasAdd = func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
					return wantAdd, nil
				}
				decode = func(raw []byte) (any, error) {
					var got core.TopicAliasAddResult
					err := json.Unmarshal(raw, &got)
					return got, err
				}
			} else {
				want = wantRemove
				rec.topicAliasRemove = func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
					return wantRemove, nil
				}
				decode = func(raw []byte) (any, error) {
					var got core.TopicAliasRemoveResult
					err := json.Unmarshal(raw, &got)
					return got, err
				}
			}
			res := callToolRawArgs(t, session, tool, json.RawMessage(args))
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
			if got := textOfResult(res); got != string(encoded) {
				t.Errorf("text = %q; want core's encoding %q", got, encoded)
			}
			structured, err := json.Marshal(res.StructuredContent)
			if err != nil {
				t.Fatalf("marshal structured content: %v", err)
			}
			fromText, err := decode(encoded)
			if err != nil {
				t.Fatalf("decode text: %v", err)
			}
			fromStructured, err := decode(structured)
			if err != nil {
				t.Fatalf("decode structured content %s: %v", structured, err)
			}
			if !reflect.DeepEqual(fromText, want) || !reflect.DeepEqual(fromStructured, want) {
				t.Errorf("text decodes to %+v and structured content to %+v; want both %+v", fromText, fromStructured, want)
			}
		})
	}
}

// TestTopicAlias_DepsWithoutClosurePanics: a Deps missing TopicAliasAdd or
// TopicAliasRemove is a wiring bug caught at construction, not at the first
// call, and the panic names the field.
func TestTopicAlias_DepsWithoutClosurePanics(t *testing.T) {
	for _, name := range []string{"TopicAliasAdd", "TopicAliasRemove"} {
		t.Run(name, func(t *testing.T) {
			rec := &enforcementDeps{}
			deps := rec.baseDeps()
			if name == "TopicAliasAdd" {
				deps.TopicAliasAdd = nil
			} else {
				deps.TopicAliasRemove = nil
			}
			defer func() {
				v := recover()
				if v == nil {
					t.Fatalf("construction with a nil %s did not panic", name)
				}
				if msg, _ := v.(string); !strings.Contains(msg, name) {
					t.Errorf("panic %v does not name %s", v, name)
				}
			}()
			_, closeFn, err := NewInProcess(context.Background(), deps)
			if err == nil {
				closeFn()
			}
		})
	}
}

// TestTopicAlias_CallerFromHeaderNotArguments: each closure's caller is the
// principal header's declaration; an owner argument never declares one.
func TestTopicAlias_CallerFromHeaderNotArguments(t *testing.T) {
	const base = `{"key":"k","aliases":["a"]`
	for _, tc := range aliasTools {
		tool := tc.tool
		t.Run(tool+"/header declares", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, mcpTestPosterID)
			callToolRawArgs(t, session, tool, json.RawMessage(base+`}`))
			if got := aliasReqOf(t, tool, rec); !got.declared {
				t.Fatalf("closure ran with no declared caller; want one from the header")
			}
		})
		t.Run(tool+"/owner argument does not declare", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, "")
			callToolRawArgs(t, session, tool, json.RawMessage(base+`,"owner":"`+mcpTestPosterID+`"}`))
			got := aliasReqOf(t, tool, rec)
			if got.declared {
				t.Errorf("a caller was declared with no header; the owner argument must never declare one")
			}
			if got.owner != mcpTestPosterID || !got.os {
				t.Errorf("owner argument did not reach the closure as the target: %q supplied=%v", got.owner, got.os)
			}
		})
	}
}

// TestTopicAlias_RawBytesSurviveTheHTTPRequestPath: unpaired surrogates and
// invalid UTF-8 inside the aliases array reach the closure unchanged over the
// real Streamable HTTP transport.
func TestTopicAlias_RawBytesSurviveTheHTTPRequestPath(t *testing.T) {
	args := "{\"key\":\"k\",\"aliases\":[\"x" + uEsc("d800") + "y\",\"a\xff\xfeb\",\"" + uEsc("d83d") + uEsc("de00") + "\"]}"
	for _, tc := range aliasTools {
		tool := tc.tool
		t.Run(tool, func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, "")
			res := callToolRawArgs(t, session, tool, json.RawMessage(args))
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			var items []string
			for _, it := range aliasReqOf(t, tool, rec).aliases.Items() {
				items = append(items, string(it))
			}
			if want := []string{"x\xed\xa0\x80y", "a\xff\xfeb", "\U0001F600"}; !reflect.DeepEqual(items, want) {
				t.Errorf("closure got aliases %q over HTTP; want %q", items, want)
			}
		})
	}
}
