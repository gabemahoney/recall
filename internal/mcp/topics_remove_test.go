package mcp

// Scope: recall_topic_remove's and recall_topic_delete's bindings in topics.go
// (SR-5.1, SR-14.1, SR-14.3, SR-14.4, SR-14.6, SR-7.3, SR-7.4), through the
// real in-process server and, for the bytes and the caller header, a loopback
// Streamable HTTP server. The shared Topic helpers (callToolRawArgs, uEsc,
// startTopicHTTP) are topics_schema_test.go's; the add tool's twin tests are
// topics_add_test.go's.
//
//   - The advertised schemas (remove: key, values as an array of strings, owner
//     and intent; delete: key, owner and intent; both additionalProperties
//     false) and descriptions (core's, byte for byte).
//   - The schema error texts, among them delete's unknown "values"; no value in
//     any text and no closure run on a rejection.
//   - Raw decoding into each closure's request: key, owner and intent with
//     their supplied flags, and remove's values fed in order into core's
//     accumulator (count, exact bytes, the lowest-position failure, never
//     U+FFFD), for valid escapes, unpaired surrogate escapes, raw invalid
//     UTF-8, empty and NUL items.
//   - Rendering: a Topic error bare, a plain error as the tier-2 text, a
//     success as one text content equal to the structured content and to the
//     CLI's --json bytes minus the newline (core's encoding).
//   - A Deps without TopicRemove or TopicDelete panics at construction.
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
)

// removeCall calls recall_topic_remove with raw args and returns the one
// request its closure received.
func removeCall(t *testing.T, args string) core.TopicRemoveRequest {
	t.Helper()
	session, rec := newEnforcementSession(t)
	res := callToolRawArgs(t, session, topicRemoveToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicRemoveReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicRemoveReqs))
	}
	return rec.topicRemoveReqs[0]
}

// deleteCall calls recall_topic_delete with raw args and returns the one
// request its closure received.
func deleteCall(t *testing.T, args string) core.TopicDeleteRequest {
	t.Helper()
	session, rec := newEnforcementSession(t)
	res := callToolRawArgs(t, session, topicDeleteToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicDeleteReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicDeleteReqs))
	}
	return rec.topicDeleteReqs[0]
}

func TestTopicRemoveDelete_AdvertisedSchemaAndDescription(t *testing.T) {
	str := map[string]any{"type": "string"}
	cases := []struct {
		tool, desc string
		props      map[string]any
	}{
		{topicRemoveToolName, core.TopicRemoveDescription(), map[string]any{
			"key": str, "values": map[string]any{"type": "array", "items": str}, "owner": str, "intent": str,
		}},
		{topicDeleteToolName, core.TopicDeleteDescription(), map[string]any{"key": str, "owner": str, "intent": str}},
	}
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	for _, tc := range cases {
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
			want := map[string]any{"type": "object", "additionalProperties": false, "properties": tc.props}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("advertised schema = %s; want exactly an object with additionalProperties false and string-typed %v, no required, enum, length, format or item limit", raw, tc.props)
			}
		})
	}
}

func TestTopicRemoveDelete_SchemaErrorTexts(t *testing.T) {
	const removePrefix = topicRemoveToolName + ": invalid arguments: "
	const deletePrefix = topicDeleteToolName + ": invalid arguments: "
	const wrongValues = removePrefix + `values: wrong type (want array of string)`
	cases := []struct {
		name string
		tool string
		args string
		want string
	}{
		{"remove: unknown property", topicRemoveToolName, `{"key":"k","bogus":"` + topicSecretValue + `"}`, removePrefix + `"bogus": unknown property`},
		{"remove: identity-shaped property", topicRemoveToolName, `{"caller":"` + topicSecretValue + `"}`, removePrefix + `"caller": unknown property`},
		{"remove: value singular is unknown", topicRemoveToolName, `{"key":"k","value":"` + topicSecretValue + `"}`, removePrefix + `"value": unknown property`},
		{"remove: key number", topicRemoveToolName, `{"key":7}`, removePrefix + `key: wrong type (want string)`},
		{"remove: key null", topicRemoveToolName, `{"key":null}`, removePrefix + `key: wrong type (want string)`},
		{"remove: values string", topicRemoveToolName, `{"values":"` + topicSecretValue + `"}`, wrongValues},
		{"remove: values null", topicRemoveToolName, `{"values":null}`, wrongValues},
		{"remove: values number element", topicRemoveToolName, `{"values":["` + topicSecretValue + `",1]}`, wrongValues},
		{"remove: values null element", topicRemoveToolName, `{"values":[null]}`, wrongValues},
		{"remove: owner number", topicRemoveToolName, `{"owner":7}`, removePrefix + `owner: wrong type (want string)`},
		{"remove: intent boolean", topicRemoveToolName, `{"intent":true}`, removePrefix + `intent: wrong type (want string)`},
		{"remove: documented property before unknown", topicRemoveToolName, `{"zzz":"x","intent":1,"values":2,"key":3}`, removePrefix + `key: wrong type (want string)`},
		{"remove: values before owner", topicRemoveToolName, `{"owner":1,"values":2}`, wrongValues},
		{"remove: array body", topicRemoveToolName, `["` + topicSecretValue + `"]`, removePrefix + `arguments must be a JSON object`},
		{"delete: unknown property", topicDeleteToolName, `{"key":"k","bogus":"` + topicSecretValue + `"}`, deletePrefix + `"bogus": unknown property`},
		{"delete: values is unknown", topicDeleteToolName, `{"key":"k","values":["` + topicSecretValue + `"]}`, deletePrefix + `"values": unknown property`},
		{"delete: identity-shaped property", topicDeleteToolName, `{"caller":"` + topicSecretValue + `"}`, deletePrefix + `"caller": unknown property`},
		{"delete: key number", topicDeleteToolName, `{"key":7}`, deletePrefix + `key: wrong type (want string)`},
		{"delete: key array", topicDeleteToolName, `{"key":["` + topicSecretValue + `"]}`, deletePrefix + `key: wrong type (want string)`},
		{"delete: owner number", topicDeleteToolName, `{"owner":7}`, deletePrefix + `owner: wrong type (want string)`},
		{"delete: intent boolean", topicDeleteToolName, `{"intent":true}`, deletePrefix + `intent: wrong type (want string)`},
		{"delete: string body", topicDeleteToolName, `"` + topicSecretValue + `"`, deletePrefix + `arguments must be a JSON object`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callToolRawArgs(t, session, tc.tool, json.RawMessage(tc.args))
			if !res.IsError {
				t.Fatalf("IsError=false; want a schema rejection. payload=%s", textOfResult(res))
			}
			got := textOfResult(res)
			if got != tc.want {
				t.Errorf("error text = %q; want %q", got, tc.want)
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

// TestTopicRemoveDelete_RawDecodingOfScalars: key, owner and intent reach each
// closure with their supplied flags, byte for byte, never repaired.
func TestTopicRemoveDelete_RawDecodingOfScalars(t *testing.T) {
	cases := []struct {
		name               string
		args               string
		key, owner, intent string
		ks, os, is         bool
	}{
		{"all", `{"key":"k","values":["v"],"owner":"o","intent":"i"}`, "k", "o", "i", true, true, true},
		{"absent", `{}`, "", "", "", false, false, false},
		{"empty strings are supplied", `{"key":"","owner":"","intent":""}`, "", "", "", true, true, true},
		{"surrogate pair key", `{"key":"` + uEsc("d83d") + uEsc("de00") + `"}`, "\U0001F600", "", "", true, false, false},
		{"lone high surrogate key", `{"key":"x` + uEsc("d800") + `y"}`, "x\xed\xa0\x80y", "", "", true, false, false},
		{"lone low surrogate owner", `{"owner":"x` + uEsc("dc00") + `y"}`, "", "x\xed\xb0\x80y", "", false, true, false},
		{"invalid bytes in intent", "{\"intent\":\"a\xff\xfeb\"}", "", "", "a\xff\xfeb", false, false, true},
		{"invalid bytes in key", "{\"key\":\"a\xe2\x82\"}", "a\xe2\x82", "", "", true, false, false},
		{"repeated key takes the last", `{"key":"first","key":"second"}`, "second", "", "", true, false, false},
	}
	for _, tool := range []string{topicRemoveToolName, topicDeleteToolName} {
		for _, tc := range cases {
			args := tc.args
			if tool == topicDeleteToolName {
				// Delete has no values property.
				args = strings.Replace(args, `"values":["v"],`, "", 1)
			}
			t.Run(tool+"/"+tc.name, func(t *testing.T) {
				var key, owner, intent string
				var ks, os, is bool
				if tool == topicRemoveToolName {
					got := removeCall(t, args)
					key, owner, intent, ks, os, is = got.Key, got.Owner, got.Intent, got.KeySupplied, got.OwnerSupplied, got.IntentSupplied
				} else {
					got := deleteCall(t, args)
					key, owner, intent, ks, os, is = got.Key, got.Owner, got.Intent, got.KeySupplied, got.OwnerSupplied, got.IntentSupplied
				}
				if key != tc.key || ks != tc.ks || owner != tc.owner || os != tc.os || intent != tc.intent || is != tc.is {
					t.Errorf("closure got key %q/%v owner %q/%v intent %q/%v; want %q/%v %q/%v %q/%v",
						key, ks, owner, os, intent, is, tc.key, tc.ks, tc.owner, tc.os, tc.intent, tc.is)
				}
				for _, s := range []string{key, owner, intent} {
					if strings.Contains(s, "�") {
						t.Errorf("%q holds U+FFFD; decoding must never repair", s)
					}
				}
			})
		}
	}
}

// TestTopicRemove_ValuesFeedTheAccumulator: the values reach the closure as
// core's accumulator, fed in order, byte for byte; the lowest-position failure
// is the accumulator's own.
func TestTopicRemove_ValuesFeedTheAccumulator(t *testing.T) {
	cases := []struct {
		name  string
		args  string
		items []string
		fail  *core.TopicError
	}{
		{"absent", `{"key":"k"}`, nil, nil},
		{"empty array", `{"key":"k","values":[]}`, nil, nil},
		{"in order", `{"values":["b","a","b"]}`, []string{"b", "a", "b"}, nil},
		{"escapes", `{"values":["a\n\t\"\\\/c"]}`, []string{"a\n\t\"\\/c"}, nil},
		{"surrogate pair", `{"values":["` + uEsc("d83d") + uEsc("de00") + `"]}`, []string{"\U0001F600"}, nil},
		{"valid multibyte as received", "{\"values\":[\"\xc3\xa9\"]}", []string{"é"}, nil},
		{"repeated values takes the last", `{"values":["a"],"values":["b","c"]}`, []string{"b", "c"}, nil},
		{"lone high surrogate", `{"values":["ok","x` + uEsc("d800") + `y"]}`, []string{"ok", "x\xed\xa0\x80y"}, core.TopicValueError(1, core.TopicValueInvalidUTF8)},
		{"lone low surrogate", `{"values":["x` + uEsc("dc00") + `y"]}`, []string{"x\xed\xb0\x80y"}, core.TopicValueError(0, core.TopicValueInvalidUTF8)},
		{"reversed pair", `{"values":["` + uEsc("de00") + uEsc("d83d") + `"]}`, []string{"\xed\xb8\x80\xed\xa0\xbd"}, core.TopicValueError(0, core.TopicValueInvalidUTF8)},
		{"raw invalid bytes", "{\"values\":[\"a\xff\xfeb\"]}", []string{"a\xff\xfeb"}, core.TopicValueError(0, core.TopicValueInvalidUTF8)},
		{"truncated sequence", "{\"values\":[\"a\",\"b\",\"a\xe2\x82\"]}", []string{"a", "b", "a\xe2\x82"}, core.TopicValueError(2, core.TopicValueInvalidUTF8)},
		{"empty item", `{"values":["a","","b"]}`, []string{"a", "", "b"}, core.TopicValueError(1, core.TopicValueEmpty)},
		{"NUL escape", `{"values":["a","b` + uEsc("0000") + `c"]}`, []string{"a", "b\x00c"}, core.TopicValueError(1, core.TopicValueHasNUL)},
		{"lowest position wins", `{"values":["a","` + uEsc("0000") + `","","x` + uEsc("d800") + `"]}`, []string{"a", "\x00", "", "x\xed\xa0\x80"}, core.TopicValueError(1, core.TopicValueHasNUL)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := removeCall(t, tc.args)
			if got.Values == nil {
				t.Fatalf("closure got a nil value accumulator; want the call's accumulator, empty when no values were sent")
			}
			if n := got.Values.Count(); n != int64(len(tc.items)) {
				t.Errorf("accumulator counts %d items; want %d", n, len(tc.items))
			}
			var items []string
			var total int64
			for _, it := range got.Values.Items() {
				items = append(items, string(it))
				total += int64(len(it))
			}
			if !reflect.DeepEqual(items, tc.items) {
				t.Errorf("accumulator items %q; want %q", items, tc.items)
			}
			if got.Values.Total() != total {
				t.Errorf("accumulator total %d; want %d", got.Values.Total(), total)
			}
			f := got.Values.Failure()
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

// TestTopicRemoveDelete_Rendering: a Topic error is returned bare (wrapped
// too), a plain error is the tier-2 text and never its own prose, and a
// success is one text content equal to core's encoding and to the structured
// content.
func TestTopicRemoveDelete_Rendering(t *testing.T) {
	type rig struct {
		tool string
		// fail makes the closure return err; succeed makes it return the
		// tool's result; both return the encoded result for comparison.
		fail    func(rec *enforcementDeps, err error)
		succeed func(rec *enforcementDeps) (want core.TopicResult, decode func(raw []byte) (any, error))
		args    string
	}
	rigs := []rig{
		{
			tool: topicRemoveToolName,
			args: `{"key":"k","values":["a","b","a"]}`,
			fail: func(rec *enforcementDeps, err error) {
				rec.topicRemove = func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
					return core.TopicRemoveResult{}, err
				}
			},
			succeed: func(rec *enforcementDeps) (core.TopicResult, func([]byte) (any, error)) {
				want := core.TopicRemoveResult{Found: true, Deleted: true, Outcomes: []string{
					core.TopicOutcomeRemoved, core.TopicOutcomeNotPresent, core.TopicOutcomeNotPresent,
				}}
				rec.topicRemove = func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) { return want, nil }
				return want, func(raw []byte) (any, error) {
					var got core.TopicRemoveResult
					err := json.Unmarshal(raw, &got)
					return got, err
				}
			},
		},
		{
			tool: topicDeleteToolName,
			args: `{"key":"k"}`,
			fail: func(rec *enforcementDeps, err error) {
				rec.topicDelete = func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
					return core.TopicDeleteResult{}, err
				}
			},
			succeed: func(rec *enforcementDeps) (core.TopicResult, func([]byte) (any, error)) {
				want := core.TopicDeleteResult{Found: true, ValuesRemoved: 3}
				rec.topicDelete = func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) { return want, nil }
				return want, func(raw []byte) (any, error) {
					var got core.TopicDeleteResult
					err := json.Unmarshal(raw, &got)
					return got, err
				}
			},
		},
	}
	for _, r := range rigs {
		t.Run(r.tool+"/a Topic error is returned bare", func(t *testing.T) {
			for _, refusal := range []*core.TopicError{
				core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired, core.ErrTopicKeyRequired,
				core.ErrTopicValuesNoneGiven, core.ErrTopicKeyInvalidUTF8,
				core.TopicValueError(3, core.TopicValueEmpty), core.TopicValuesOverCallLimitError(1 << 21),
			} {
				session, rec := newEnforcementSession(t)
				r.fail(rec, refusal)
				res := callToolRawArgs(t, session, r.tool, json.RawMessage(`{}`))
				if !res.IsError || textOfResult(res) != refusal.Text() {
					t.Errorf("refusal %q rendered as IsError=%v text %q; want the bare catalogue text", refusal.Text(), res.IsError, textOfResult(res))
				}
				if len(res.Content) != 1 || res.StructuredContent != nil {
					t.Errorf("refusal %q: %d content blocks, structured %v; want one text block and no structured content", refusal.Text(), len(res.Content), res.StructuredContent)
				}
			}
		})
		t.Run(r.tool+"/a wrapped Topic error is still bare", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			r.fail(rec, errors.Join(errors.New("context"), core.ErrTopicKeyRequired))
			res := callToolRawArgs(t, session, r.tool, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.ErrTopicKeyRequired.Text() {
				t.Errorf("rendered IsError=%v %q; want the bare %q", res.IsError, got, core.ErrTopicKeyRequired.Text())
			}
		})
		t.Run(r.tool+"/a plain error renders as the tier-2 text and never its own prose", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			r.fail(rec, errors.New(topicSecretValue))
			res := callToolRawArgs(t, session, r.tool, json.RawMessage(`{}`))
			if got := textOfResult(res); !res.IsError || got != core.TopicTextDatabaseUnavailable {
				t.Errorf("rendered IsError=%v %q; want %q", res.IsError, got, core.TopicTextDatabaseUnavailable)
			}
		})
		t.Run(r.tool+"/a success carries one text equal to the structured content", func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			want, decode := r.succeed(rec)
			res := callToolRawArgs(t, session, r.tool, json.RawMessage(r.args))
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

// TestTopicRemoveDelete_DepsWithoutClosurePanics: a Deps missing TopicRemove
// or TopicDelete is a wiring bug caught at construction, not at the first call.
func TestTopicRemoveDelete_DepsWithoutClosurePanics(t *testing.T) {
	for _, name := range []string{"TopicRemove", "TopicDelete"} {
		t.Run(name, func(t *testing.T) {
			rec := &enforcementDeps{}
			deps := rec.baseDeps()
			if name == "TopicRemove" {
				deps.TopicRemove = nil
			} else {
				deps.TopicDelete = nil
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

// TestTopicRemoveDelete_CallerFromHeaderNotArguments: each closure's caller is
// the principal header's declaration; an owner argument never declares one.
func TestTopicRemoveDelete_CallerFromHeaderNotArguments(t *testing.T) {
	removeArgs := `{"key":"k","values":["v"]`
	deleteArgs := `{"key":"k"`
	for _, tool := range []string{topicRemoveToolName, topicDeleteToolName} {
		base := removeArgs
		if tool == topicDeleteToolName {
			base = deleteArgs
		}
		// declared and owner report the one request the closure got.
		got := func(rec *enforcementDeps) (declared bool, owner string, supplied bool, n int) {
			if tool == topicRemoveToolName {
				n = len(rec.topicRemoveReqs)
				if n == 1 {
					r := rec.topicRemoveReqs[0]
					return r.Caller.Declared(), r.Owner, r.OwnerSupplied, n
				}
				return
			}
			n = len(rec.topicDeleteReqs)
			if n == 1 {
				r := rec.topicDeleteReqs[0]
				return r.Caller.Declared(), r.Owner, r.OwnerSupplied, n
			}
			return
		}
		t.Run(tool+"/header declares", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, mcpTestPosterID)
			callToolRawArgs(t, session, tool, json.RawMessage(base+`}`))
			if declared, _, _, n := got(rec); n != 1 || !declared {
				t.Fatalf("closure ran %d times, declared=%v; want one call with a declared caller", n, declared)
			}
		})
		t.Run(tool+"/owner argument does not declare", func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, "")
			callToolRawArgs(t, session, tool, json.RawMessage(base+`,"owner":"`+mcpTestPosterID+`"}`))
			declared, owner, supplied, n := got(rec)
			if n != 1 {
				t.Fatalf("closure ran %d times; want 1", n)
			}
			if declared {
				t.Errorf("a caller was declared with no header; the owner argument must never declare one")
			}
			if owner != mcpTestPosterID || !supplied {
				t.Errorf("owner argument did not reach the closure as the target: %q supplied=%v", owner, supplied)
			}
		})
	}
}

// TestTopicRemove_RawBytesSurviveTheHTTPRequestPath: unpaired surrogates and
// invalid UTF-8 inside the values array reach the closure unchanged over the
// real Streamable HTTP transport.
func TestTopicRemove_RawBytesSurviveTheHTTPRequestPath(t *testing.T) {
	rec := &enforcementDeps{}
	session := startTopicHTTP(t, rec, "")
	args := "{\"key\":\"k\",\"values\":[\"x" + uEsc("d800") + "y\",\"a\xff\xfeb\",\"" + uEsc("d83d") + uEsc("de00") + "\"]}"
	res := callToolRawArgs(t, session, topicRemoveToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicRemoveReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicRemoveReqs))
	}
	var items []string
	for _, it := range rec.topicRemoveReqs[0].Values.Items() {
		items = append(items, string(it))
	}
	if want := []string{"x\xed\xa0\x80y", "a\xff\xfeb", "\U0001F600"}; !reflect.DeepEqual(items, want) {
		t.Errorf("closure got values %q over HTTP; want %q", items, want)
	}
}
