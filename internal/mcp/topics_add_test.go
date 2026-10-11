package mcp

// Scope: recall_topic_add's binding in topics.go (SR-5.1, SR-14.1, SR-14.3,
// SR-14.4, SR-14.6, SR-7.3, SR-7.4, Resolution 29 and 30), through the real
// in-process server and, for the bytes and the caller header, a loopback
// Streamable HTTP server. The shared Topic helpers (callToolRawArgs, uEsc,
// startTopicHTTP) are topics_schema_test.go's.
//
//   - The advertised schema (key, values as an array of strings, owner and
//     intent; additionalProperties false; nothing else) and the advertised
//     description (core's, byte for byte).
//   - The schema error texts, among them the wrong-type text for values
//     (also for a non-string element and null); no value in any text and no
//     closure run on a rejection. An absent key, an absent or empty values
//     array and empty strings pass the schema: they are the closure's tiers.
//   - Raw decoding into the closure's request: key, owner and intent with
//     their supplied flags, and the values fed in order into core's
//     accumulator (count, exact bytes, the lowest-position failure, never
//     U+FFFD), for valid escapes, unpaired surrogate escapes, raw invalid
//     UTF-8, empty and NUL items.
//   - Rendering: a Topic error bare (value-position and call-limit errors
//     included), a plain error as the tier-2 text, a success as one text
//     content equal to the structured content and to the CLI's --json
//     bytes minus the newline (core's encoding).
//   - A Deps without TopicAdd panics at construction.
//   - The caller comes from the principal header, never an argument.
//
// Recorded rows are schema_rejection_recording_test.go's and
// handler_rejection_recording_test.go's; the Go-error invariants are
// invariants_test.go's. The descriptors' presence in the list is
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

func TestTopicAdd_AdvertisedSchemaAndDescription(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	var tool *sdk.Tool
	for _, c := range list.Tools {
		if c.Name == topicAddToolName {
			tool = c
		}
	}
	if tool == nil {
		t.Fatalf("tools/list has no %s", topicAddToolName)
	}
	if tool.Description != core.TopicAddDescription() {
		t.Errorf("description differs from core.TopicAddDescription():\n got %q\nwant %q", tool.Description, core.TopicAddDescription())
	}
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	var got any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode schema: %v", err)
	}
	want := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"key":    map[string]any{"type": "string"},
			"values": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			"owner":  map[string]any{"type": "string"},
			"intent": map[string]any{"type": "string"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("advertised schema = %s; want exactly an object with additionalProperties false, string key, owner and intent and values an array of strings, no required, enum, length, format or item limit", raw)
	}
}

func TestTopicAdd_SchemaErrorTexts(t *testing.T) {
	const prefix = topicAddToolName + ": invalid arguments: "
	const wrongValues = prefix + `values: wrong type (want array of string)`
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"key":"k","bogus":"` + topicSecretValue + `"}`, prefix + `"bogus": unknown property`},
		{"identity-shaped property", `{"caller":"` + topicSecretValue + `"}`, prefix + `"caller": unknown property`},
		{"value singular is unknown", `{"key":"k","value":"` + topicSecretValue + `"}`, prefix + `"value": unknown property`},
		{"key number", `{"key":7}`, prefix + `key: wrong type (want string)`},
		{"key null", `{"key":null}`, prefix + `key: wrong type (want string)`},
		{"key array", `{"key":["` + topicSecretValue + `"]}`, prefix + `key: wrong type (want string)`},
		{"values string", `{"values":"` + topicSecretValue + `"}`, wrongValues},
		{"values null", `{"values":null}`, wrongValues},
		{"values object", `{"values":{"k":"` + topicSecretValue + `"}}`, wrongValues},
		{"values number element", `{"values":["` + topicSecretValue + `",1]}`, wrongValues},
		{"values null element", `{"values":[null]}`, wrongValues},
		{"values nested array element", `{"values":[["` + topicSecretValue + `"]]}`, wrongValues},
		{"owner number", `{"owner":7}`, prefix + `owner: wrong type (want string)`},
		{"intent boolean", `{"intent":true}`, prefix + `intent: wrong type (want string)`},
		{"documented property before unknown", `{"zzz":"x","intent":1,"values":2,"key":3}`, prefix + `key: wrong type (want string)`},
		{"values before owner", `{"owner":1,"values":2}`, wrongValues},
		{"array body", `["` + topicSecretValue + `"]`, prefix + `arguments must be a JSON object`},
		{"string body", `"` + topicSecretValue + `"`, prefix + `arguments must be a JSON object`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(tc.args))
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

// addCall calls recall_topic_add with raw args and returns the one request
// its closure received.
func addCall(t *testing.T, args string) core.TopicAddRequest {
	t.Helper()
	session, rec := newEnforcementSession(t)
	res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicAddReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicAddReqs))
	}
	return rec.topicAddReqs[0]
}

func TestTopicAdd_RawDecodingOfScalars(t *testing.T) {
	cases := []struct {
		name               string
		args               string
		key, owner, intent string
		ks, os, is         bool
	}{
		{"all four", `{"key":"k","values":["v"],"owner":"o","intent":"i"}`, "k", "o", "i", true, true, true},
		{"absent", `{}`, "", "", "", false, false, false},
		{"empty strings are supplied", `{"key":"","owner":"","intent":""}`, "", "", "", true, true, true},
		{"surrogate pair key", `{"key":"` + uEsc("d83d") + uEsc("de00") + `"}`, "\U0001F600", "", "", true, false, false},
		{"lone high surrogate key", `{"key":"x` + uEsc("d800") + `y"}`, "x\xed\xa0\x80y", "", "", true, false, false},
		{"lone low surrogate owner", `{"owner":"x` + uEsc("dc00") + `y"}`, "", "x\xed\xb0\x80y", "", false, true, false},
		{"invalid bytes in intent", "{\"intent\":\"a\xff\xfeb\"}", "", "", "a\xff\xfeb", false, false, true},
		{"invalid bytes in key", "{\"key\":\"a\xe2\x82\"}", "a\xe2\x82", "", "", true, false, false},
		{"repeated key takes the last", `{"key":"first","key":"second"}`, "second", "", "", true, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := addCall(t, tc.args)
			if got.Key != tc.key || got.KeySupplied != tc.ks ||
				got.Owner != tc.owner || got.OwnerSupplied != tc.os ||
				got.Intent != tc.intent || got.IntentSupplied != tc.is {
				t.Errorf("closure got key %q/%v owner %q/%v intent %q/%v; want %q/%v %q/%v %q/%v",
					got.Key, got.KeySupplied, got.Owner, got.OwnerSupplied, got.Intent, got.IntentSupplied,
					tc.key, tc.ks, tc.owner, tc.os, tc.intent, tc.is)
			}
			for _, s := range []string{got.Key, got.Owner, got.Intent} {
				if strings.Contains(s, "�") {
					t.Errorf("%q holds U+FFFD; decoding must never repair", s)
				}
			}
		})
	}
}

// TestTopicAdd_ValuesFeedTheAccumulator: the values reach the closure as
// core's accumulator, fed in order, byte for byte; the lowest-position
// failure is the accumulator's own.
func TestTopicAdd_ValuesFeedTheAccumulator(t *testing.T) {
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
		{"BMP escape", `{"values":["x` + uEsc("00e9") + `y"]}`, []string{"x\xc3\xa9y"}, nil},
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
			got := addCall(t, tc.args)
			if got.Values == nil {
				t.Fatalf("closure got a nil value accumulator; want the call's accumulator, empty when no values were sent")
			}
			if n := got.Values.Count(); n != int64(len(tc.items)) {
				t.Errorf("accumulator counts %d items; want %d", n, len(tc.items))
			}
			var items []string
			for _, it := range got.Values.Items() {
				items = append(items, string(it))
			}
			if !reflect.DeepEqual(items, tc.items) {
				t.Errorf("accumulator items %q; want %q", items, tc.items)
			}
			var total int64
			for _, it := range tc.items {
				total += int64(len(it))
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

func TestTopicAdd_Rendering(t *testing.T) {
	t.Run("a Topic error is returned bare", func(t *testing.T) {
		for _, refusal := range []*core.TopicError{
			core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired, core.ErrTopicKeyRequired,
			core.ErrTopicValuesNoneGiven, core.ErrTopicKeyInvalidUTF8,
			core.TopicValueError(3, core.TopicValueEmpty), core.TopicValuesOverCallLimitError(1 << 21),
		} {
			session, rec := newEnforcementSession(t)
			rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
				return core.TopicAddResult{}, refusal
			}
			res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{}`))
			if !res.IsError || textOfResult(res) != refusal.Text() {
				t.Errorf("refusal %q rendered as IsError=%v text %q; want the bare catalogue text", refusal.Text(), res.IsError, textOfResult(res))
			}
			if len(res.Content) != 1 || res.StructuredContent != nil {
				t.Errorf("refusal %q: %d content blocks, structured %v; want one text block and no structured content", refusal.Text(), len(res.Content), res.StructuredContent)
			}
		}
	})

	t.Run("a wrapped Topic error is still bare", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
			return core.TopicAddResult{}, errors.Join(errors.New("context"), core.ErrTopicKeyRequired)
		}
		res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{}`))
		if got := textOfResult(res); !res.IsError || got != core.ErrTopicKeyRequired.Text() {
			t.Errorf("rendered IsError=%v %q; want the bare %q", res.IsError, got, core.ErrTopicKeyRequired.Text())
		}
	})

	t.Run("a plain error renders as the tier-2 text and never its own prose", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
			return core.TopicAddResult{}, errors.New(topicSecretValue)
		}
		res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{}`))
		if got := textOfResult(res); !res.IsError || got != core.TopicTextDatabaseUnavailable {
			t.Errorf("rendered IsError=%v %q; want %q", res.IsError, got, core.TopicTextDatabaseUnavailable)
		}
	})

	t.Run("a success carries one text equal to the structured content", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		want := core.TopicAddResult{Created: true, Outcomes: []string{
			core.TopicOutcomeAdded, core.TopicOutcomeAlreadyPresent, core.TopicOutcomeDuplicateInCall,
		}}
		rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) { return want, nil }
		res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{"key":"k","values":["a","b","a"]}`))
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
		var fromText, fromStructured core.TopicAddResult
		if err := json.Unmarshal(encoded, &fromText); err != nil {
			t.Fatalf("decode text: %v", err)
		}
		if err := json.Unmarshal(structured, &fromStructured); err != nil {
			t.Fatalf("decode structured content %s: %v", structured, err)
		}
		if !reflect.DeepEqual(fromText, want) || !reflect.DeepEqual(fromStructured, want) {
			t.Errorf("text decodes to %+v and structured content to %+v; want both %+v", fromText, fromStructured, want)
		}
	})
}

// TestTopicAdd_DepsWithoutClosurePanics: a Deps missing TopicAdd is a wiring
// bug caught at construction, not at the first call.
func TestTopicAdd_DepsWithoutClosurePanics(t *testing.T) {
	rec := &enforcementDeps{}
	deps := rec.baseDeps()
	deps.TopicAdd = nil
	defer func() {
		v := recover()
		if v == nil {
			t.Fatalf("construction with a nil TopicAdd did not panic")
		}
		if msg, _ := v.(string); !strings.Contains(msg, "TopicAdd") {
			t.Errorf("panic %v does not name TopicAdd", v)
		}
	}()
	_, closeFn, err := NewInProcess(context.Background(), deps)
	if err == nil {
		closeFn()
	}
}

// TestTopicAdd_CallerFromHeaderNotArguments: the closure's caller is the
// principal header's declaration; an owner argument never declares one.
func TestTopicAdd_CallerFromHeaderNotArguments(t *testing.T) {
	t.Run("header declares", func(t *testing.T) {
		rec := &enforcementDeps{}
		session := startTopicHTTP(t, rec, mcpTestPosterID)
		callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{"key":"k","values":["v"]}`))
		if len(rec.topicAddReqs) != 1 || !rec.topicAddReqs[0].Caller.Declared() {
			t.Fatalf("closure requests %+v; want one with a declared caller", rec.topicAddReqs)
		}
	})
	t.Run("owner argument does not declare", func(t *testing.T) {
		rec := &enforcementDeps{}
		session := startTopicHTTP(t, rec, "")
		callToolRawArgs(t, session, topicAddToolName, json.RawMessage(`{"key":"k","values":["v"],"owner":"`+mcpTestPosterID+`"}`))
		if len(rec.topicAddReqs) != 1 {
			t.Fatalf("closure ran %d times; want 1", len(rec.topicAddReqs))
		}
		got := rec.topicAddReqs[0]
		if got.Caller.Declared() {
			t.Errorf("a caller was declared with no header; the owner argument must never declare one")
		}
		if got.Owner != mcpTestPosterID || !got.OwnerSupplied {
			t.Errorf("owner argument did not reach the closure as the target: %q supplied=%v", got.Owner, got.OwnerSupplied)
		}
	})
}

// TestTopicAdd_RawBytesSurviveTheHTTPRequestPath: unpaired surrogates and
// invalid UTF-8 inside the values array reach the closure unchanged over
// the real Streamable HTTP transport.
func TestTopicAdd_RawBytesSurviveTheHTTPRequestPath(t *testing.T) {
	rec := &enforcementDeps{}
	session := startTopicHTTP(t, rec, "")
	args := "{\"key\":\"k\",\"values\":[\"x" + uEsc("d800") + "y\",\"a\xff\xfeb\",\"" + uEsc("d83d") + uEsc("de00") + "\"]}"
	res := callToolRawArgs(t, session, topicAddToolName, json.RawMessage(args))
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if len(rec.topicAddReqs) != 1 {
		t.Fatalf("closure ran %d times; want 1", len(rec.topicAddReqs))
	}
	var items []string
	for _, it := range rec.topicAddReqs[0].Values.Items() {
		items = append(items, string(it))
	}
	if want := []string{"x\xed\xa0\x80y", "a\xff\xfeb", "\U0001F600"}; !reflect.DeepEqual(items, want) {
		t.Errorf("closure got values %q over HTTP; want %q", items, want)
	}
}
