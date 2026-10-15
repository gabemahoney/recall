package mcp

// Scope: recall_topic_usage's binding in topics.go (SR-14.3, SR-14.4,
// SR-14.6, SR-7.3, SR-7.4, Resolution 29; PRD SD-2 and KV-5 at unit
// level), through the real in-process server and, where the transport
// matters (the caller header, exact argument bytes through the HTTP
// request path), through a loopback Streamable HTTP server.
//
//   - The advertised schema (exactly `owner` and `intent`, both strings,
//     additionalProperties false, nothing else) and the advertised
//     description (core's, byte for byte).
//   - The schema error texts: an unknown property named, a wrong type
//     naming its property and class, a non-object body's fixed text, the
//     deterministic choice among several violations, and no value in any
//     text. No closure runs on a rejection.
//   - Raw decoding: what the closure receives, byte for byte, for valid
//     escapes, a surrogate pair, unpaired surrogate escapes, raw invalid
//     UTF-8, an empty owner against an absent one; never U+FFFD.
//   - Rendering: a Topic error bare, a plain error as the tier-2 text, a
//     success as one text content equal to the structured content.
//   - The caller declaration comes from the principal header, never from
//     an argument.
//
// Recorded rows are schema_rejection_recording_test.go's; the closure's
// counting and the Go-error invariants are enforcement_test.go's and
// invariants_test.go's. Escape and byte inputs are typed here: this
// package cannot import testkit. They are generic strings.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// topicSecretValue is a distinctive run-of-the-mill string no text may
// echo.
const topicSecretValue = "VALUE-NOT-TO-BE-ECHOED"

// callToolRawArgs calls name over session with the exact argument bytes.
func callToolRawArgs(t *testing.T, session *sdk.ClientSession, name string, args json.RawMessage) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", name, err)
	}
	return res
}

func TestTopicsSchema_AdvertisedSchemaAndDescription(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	var tool *sdk.Tool
	for _, c := range list.Tools {
		if c.Name == topicUsageToolName {
			tool = c
		}
	}
	if tool == nil {
		t.Fatalf("tools/list has no %s", topicUsageToolName)
	}
	if tool.Description != core.TopicUsageDescription {
		t.Errorf("description differs from core.TopicUsageDescription:\n got %q\nwant %q", tool.Description, core.TopicUsageDescription)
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
			"owner":  map[string]any{"type": "string"},
			"intent": map[string]any{"type": "string"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("advertised schema = %s; want exactly an object with additionalProperties false and string properties owner and intent, no required, enum, length or format", raw)
	}
}

func TestTopicsSchema_ErrorTexts(t *testing.T) {
	const prefix = topicUsageToolName + ": invalid arguments: "
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"bogus":"` + topicSecretValue + `"}`, prefix + `"bogus": unknown property`},
		{"identity-shaped property", `{"caller":"` + topicSecretValue + `"}`, prefix + `"caller": unknown property`},
		{"owner number", `{"owner":7}`, prefix + `owner: wrong type (want string)`},
		{"owner null", `{"owner":null}`, prefix + `owner: wrong type (want string)`},
		{"owner object", `{"owner":{"k":"` + topicSecretValue + `"}}`, prefix + `owner: wrong type (want string)`},
		{"owner array", `{"owner":["` + topicSecretValue + `"]}`, prefix + `owner: wrong type (want string)`},
		{"intent boolean", `{"intent":true}`, prefix + `intent: wrong type (want string)`},
		{"documented property before unknown", `{"zzz":"x","intent":1,"owner":2}`, prefix + `owner: wrong type (want string)`},
		{"wrong type before unknown", `{"zzz":"x","owner":2}`, prefix + `owner: wrong type (want string)`},
		{"unknown in object order", `{"zzz":1,"aaa":2}`, prefix + `"zzz": unknown property`},
		{"valid owner, unknown property", `{"owner":"` + topicSecretValue + `","zzz":1}`, prefix + `"zzz": unknown property`},
		{"array body", `["` + topicSecretValue + `"]`, prefix + `arguments must be a JSON object`},
		{"string body", `"` + topicSecretValue + `"`, prefix + `arguments must be a JSON object`},
		{"number body", `7`, prefix + `arguments must be a JSON object`},
		{"boolean body", `true`, prefix + `arguments must be a JSON object`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(tc.args))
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

// uEsc returns the six-character JSON escape for the UTF-16 code unit whose
// four hex digits are hex. It is assembled here so this file never holds a
// literal escape that a tool could decode.
func uEsc(hex string) string { return "\\" + "u" + hex }

// topicRawCases is the raw decoding table: the exact argument bytes, and
// the bytes and supplied flag the closure must receive for owner. The
// expected bytes are worked out by hand: an unpaired surrogate escape
// becomes its generalized UTF-8 form (three bytes beginning 0xED), a valid
// pair its four-byte character, and U+FFFD never appears.
var topicRawCases = []struct {
	name     string
	args     string
	want     string
	supplied bool
}{
	{"plain", `{"owner":"ab"}`, "ab", true},
	{"escapes", `{"owner":"ab\n\t\"\\\/c"}`, "ab\n\t\"\\/c", true},
	{"surrogate pair", `{"owner":"` + uEsc("d83d") + uEsc("de00") + `"}`, "\U0001F600", true},
	{"BMP escape", `{"owner":"` + "x" + uEsc("00e9") + "y" + `"}`, "x\xc3\xa9y", true},
	{"control escapes", `{"owner":"` + `a\b\f\rb` + `"}`, "a\b\f\rb", true},
	{"lone high", `{"owner":"` + "x" + uEsc("d800") + "y" + `"}`, "x\xed\xa0\x80y", true},
	{"lone low", `{"owner":"` + "x" + uEsc("dc00") + "y" + `"}`, "x\xed\xb0\x80y", true},
	{"high then plain escape", `{"owner":"` + uEsc("d800") + uEsc("0041") + `"}`, "\xed\xa0\x80A", true},
	{"reversed pair", `{"owner":"` + uEsc("de00") + uEsc("d83d") + `"}`, "\xed\xb8\x80\xed\xa0\xbd", true},
	{"high at end", `{"owner":"` + uEsc("d83d") + `"}`, "\xed\xa0\xbd", true},
	{"invalid bytes", "{\"owner\":\"a\xff\xfeb\"}", "a\xff\xfeb", true},
	{"truncated sequence", "{\"owner\":\"a\xe2\x82\"}", "a\xe2\x82", true},
	{"valid multibyte as received", "{\"owner\":\"\xc3\xa9\"}", "é", true},
	{"empty", `{"owner":""}`, "", true},
	{"absent", `{}`, "", false},
	{"other property only", `{"intent":"why"}`, "", false},
	{"repeated property takes the last", `{"owner":"first","owner":"second"}`, "second", true},
	{"name given by escapes", `{"` + uEsc("006f") + uEsc("0077") + `ner":"ab"}`, "ab", true},
}

func TestTopicsSchema_RawDecoding(t *testing.T) {
	for _, tc := range topicRawCases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(tc.args))
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.topicUsageReqs) != 1 {
				t.Fatalf("closure ran %d times; want 1", len(rec.topicUsageReqs))
			}
			got := rec.topicUsageReqs[0]
			if got.Owner != tc.want || got.OwnerSupplied != tc.supplied {
				t.Errorf("closure got owner %q (supplied %v); want %q (supplied %v)", got.Owner, got.OwnerSupplied, tc.want, tc.supplied)
			}
			if strings.Contains(got.Owner, "�") {
				t.Errorf("owner %q holds U+FFFD; decoding must never repair", got.Owner)
			}
		})
	}
}

func TestTopicsSchema_IntentDecodedLikeOwner(t *testing.T) {
	session, rec := newEnforcementSession(t)
	callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{"intent":"x\ud800y"}`))
	callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{"intent":""}`))
	callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
	if len(rec.topicUsageReqs) != 3 {
		t.Fatalf("closure ran %d times; want 3", len(rec.topicUsageReqs))
	}
	for i, want := range []struct {
		intent   string
		supplied bool
	}{{"x\xed\xa0\x80y", true}, {"", true}, {"", false}} {
		got := rec.topicUsageReqs[i]
		if got.Intent != want.intent || got.IntentSupplied != want.supplied {
			t.Errorf("call %d: closure got intent %q (supplied %v); want %q (supplied %v)", i, got.Intent, got.IntentSupplied, want.intent, want.supplied)
		}
		if got.OwnerSupplied {
			t.Errorf("call %d: owner supplied; none was sent", i)
		}
	}
}

func TestTopicsSchema_Rendering(t *testing.T) {
	t.Run("a Topic error is returned bare", func(t *testing.T) {
		for _, refusal := range []*core.TopicError{
			core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired,
			core.ErrTopicAdminCallerRequired, core.ErrTopicOwnerRequired, core.ErrTopicOwnerMalformed,
		} {
			session, rec := newEnforcementSession(t)
			rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
				return core.TopicUsageResult{}, refusal
			}
			res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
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
		rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
			return core.TopicUsageResult{}, errors.Join(errors.New("context"), core.ErrTopicAdminCallerRequired)
		}
		res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
		if got := textOfResult(res); !res.IsError || got != core.TopicTextAdminCallerRequired {
			t.Errorf("rendered IsError=%v %q; want the bare %q", res.IsError, got, core.TopicTextAdminCallerRequired)
		}
	})

	t.Run("a plain error renders as the tier-2 text and never its own prose", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
			return core.TopicUsageResult{}, errors.New(topicSecretValue)
		}
		res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
		if got := textOfResult(res); !res.IsError || got != core.TopicTextDatabaseUnavailable {
			t.Errorf("rendered IsError=%v %q; want %q", res.IsError, got, core.TopicTextDatabaseUnavailable)
		}
	})

	t.Run("a success carries one text equal to the structured content", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		want := core.TopicUsageResult{TopicsUsed: 1, TopicsLimit: 2, ValuesUsed: 3, ValuesLimit: 4, BytesUsed: 5, BytesLimit: 6}
		rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) { return want, nil }
		res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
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
		var fromText, fromStructured core.TopicUsageResult
		if err := json.Unmarshal(encoded, &fromText); err != nil {
			t.Fatalf("decode text: %v", err)
		}
		if err := json.Unmarshal(structured, &fromStructured); err != nil {
			t.Fatalf("decode structured content %s: %v", structured, err)
		}
		if fromText != want || fromStructured != want {
			t.Errorf("text decodes to %+v and structured content to %+v; want both %+v", fromText, fromStructured, want)
		}
	})
}

// principalTransport adds the principal header to every request.
type principalTransport struct{ value string }

func (p principalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	if p.value != "" {
		out.Header.Set(PrincipalHeader, p.value)
	}
	return http.DefaultTransport.RoundTrip(out)
}

// startTopicHTTP serves rec's deps on a loopback port and returns a
// session sending header (when non-empty) on every request.
func startTopicHTTP(t *testing.T, rec *enforcementDeps, header string) *sdk.ClientSession {
	t.Helper()
	srv := New(0, rec.deps())
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx, ready) }()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("Start returned before readiness: %v", err)
	case <-time.After(time.Minute):
		cancel()
		t.Fatalf("MCP surface not ready")
	}
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Minute)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
		cancel()
		select {
		case <-done:
		case <-shutdownCtx.Done():
			t.Error("MCP surface did not stop before the shutdown deadline")
		}
	})
	client := sdk.NewClient(&sdk.Implementation{Name: "topics-schema-test", Version: "v0.0.1"}, nil)
	connectCtx, connectCancel := context.WithTimeout(context.Background(), time.Minute)
	defer connectCancel()
	session, err := client.Connect(connectCtx, &sdk.StreamableClientTransport{
		Endpoint:             "http://" + srv.Addr() + "/",
		HTTPClient:           &http.Client{Transport: principalTransport{value: header}},
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// TestTopicsSchema_CallerFromHeaderNotArguments: the closure's caller is
// the principal header's declaration; an owner argument never declares
// one, and without the header nothing is declared.
func TestTopicsSchema_CallerFromHeaderNotArguments(t *testing.T) {
	t.Run("header declares", func(t *testing.T) {
		rec := &enforcementDeps{}
		session := startTopicHTTP(t, rec, mcpTestPosterID)
		callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
		if len(rec.topicUsageReqs) != 1 || !rec.topicUsageReqs[0].Caller.Declared() {
			t.Fatalf("closure requests %+v; want one with a declared caller", rec.topicUsageReqs)
		}
	})
	t.Run("owner argument does not declare", func(t *testing.T) {
		rec := &enforcementDeps{}
		session := startTopicHTTP(t, rec, "")
		callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{"owner":"`+mcpTestPosterID+`"}`))
		if len(rec.topicUsageReqs) != 1 {
			t.Fatalf("closure ran %d times; want 1", len(rec.topicUsageReqs))
		}
		if rec.topicUsageReqs[0].Caller.Declared() {
			t.Errorf("a caller was declared with no header; the owner argument must never declare one")
		}
		if got := rec.topicUsageReqs[0]; got.Owner != mcpTestPosterID || !got.OwnerSupplied {
			t.Errorf("owner argument did not reach the closure as the target: %q supplied=%v", got.Owner, got.OwnerSupplied)
		}
	})
	t.Run("in-process session declares nothing", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(`{}`))
		if len(rec.topicUsageReqs) != 1 || rec.topicUsageReqs[0].Caller.Declared() {
			t.Fatalf("closure requests %+v; want one with no declared caller", rec.topicUsageReqs)
		}
	})
}

// TestTopicsSchema_RawBytesSurviveTheHTTPRequestPath sends the byte-exact
// cases over the real Streamable HTTP transport (request size check,
// replay and dispatch included): the bytes the closure receives equal the
// in-process ones.
func TestTopicsSchema_RawBytesSurviveTheHTTPRequestPath(t *testing.T) {
	for _, tc := range topicRawCases {
		if !strings.Contains(tc.name, "lone") && !strings.Contains(tc.name, "invalid") && !strings.Contains(tc.name, "pair") && tc.name != "truncated sequence" {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			rec := &enforcementDeps{}
			session := startTopicHTTP(t, rec, "")
			res := callToolRawArgs(t, session, topicUsageToolName, json.RawMessage(tc.args))
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.topicUsageReqs) != 1 {
				t.Fatalf("closure ran %d times; want 1", len(rec.topicUsageReqs))
			}
			if got := rec.topicUsageReqs[0].Owner; !bytes.Equal([]byte(got), []byte(tc.want)) {
				t.Errorf("closure got owner %q; want %q", got, tc.want)
			}
		})
	}
}
