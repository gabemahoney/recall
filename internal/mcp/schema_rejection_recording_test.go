package mcp

// Schema-boundary rejection-RECORDING tests for the MCP tool surface
// These extend enforcement_test.go's real-
// registration in-process pattern (mcp.NewInProcess through the same
// newSDKServer wiring the HTTP transport uses) with the capturing
// rejection-recorder — they do NOT re-assert the accept/reject decisions
// enforcement_test.go already pins.
//
// # Scope: recording, not the decision
//
// enforcement_test.go proves the schema boundary REJECTS a violating body
// (IsError result naming the offending property, no handler run). This file
// starts from the same rejections and pins what the mcp_schema hook RECORDS
// about them:
//
//   - exactly ONE row per rejection, class core.RejectionMCPSchema, the
//     attempted tool name, the VERBATIM raw argument bytes as they crossed
//     the wire, and error_text BYTE-EQUAL to the tool-error TextContent the
//     caller receives (the single validate funnel stamps the same string it
//     hands to toolError — no second spelling, no re-extraction);
//   - the reshaped enum wording (reshapeQuerySchemaError) is what lands in
//     error_text for a mode-enum violation — the CLI-parity text, NOT the raw
//     jsonschema enum string;
//   - the arguments-decode failure branch (a non-object JSON body) records one
//     mcp_schema row the same way;
//   - the recorded response is UNCHANGED by recording: the tool-error result
//     (IsError + TextContent bytes) is identical between the capturing-recorder
//     session and a nil-recorder control session;
//   - no core closure runs on any recorded case (enforcementDeps counters stay
//     zero) — recording happens strictly at the pre-core schema boundary.
//
// Helpers are REUSED from enforcement_test.go (newEnforcementSessionRecording,
// newEnforcementSession, callTool, enforcementDeps, textOfResult). Class and
// tool comparisons go through internal/core (RejectionClass) and the
// queryToolName/… constants; no string literals for classes or tool names.
//
// The Topic tool's rows differ in one way: redacted raw arguments (property
// names kept, values replaced by core.CallerPlaceholder), pinned by
// TestMCPSchemaRecording_TopicRowsAreRedacted rather than the verbatim table.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// wireBytes is the exact JSON body the SDK client marshals from a
// CallToolParams.Arguments value and sends over the wire — the same bytes the
// server-side schemaValidator sees as its raw argument payload. The recording
// tests assert the captured rawArgs equal this rather than hard-coding a byte
// literal, so the "verbatim" claim is pinned to the actual wire encoding, not
// a transcription of it.
func wireBytes(t *testing.T, args any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal wire arguments: %v", err)
	}
	return json.RawMessage(b)
}

// callSchemaTool drives one tool call whose Arguments are sent verbatim (any
// JSON value, not only an object) so the schema-validator arguments-decode
// branch — reached by a non-object body — can be exercised. Mirrors
// enforcement_test.go's callTool but does not constrain Arguments to a map.
func callSchemaTool(t *testing.T, session *InProcessSession, name string, args any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", name, err)
	}
	return res
}

// TestMCPSchemaRecording_OneRowPerRejection is the recording pin. Each
// case is a body enforcement_test.go already proves is rejected at the schema
// boundary; here we drive it through the CAPTURING recorder and assert the
// single mcp_schema row it stamps. The recall_query shapes cover the three
// validate raise sites: the generic jsonschema violation (unknown property,
// wrong type), the reshaped violation (mode enum), and the arguments-decode
// failure (non-object body). The poster cases pin that the five
// tools' validators are armed with the recorder too: a generic violation of
// each (unknown property, wrong type, missing required poster_id) stamps one
// row.
func TestMCPSchemaRecording_OneRowPerRejection(t *testing.T) {
	cases := []struct {
		name string
		tool string
		// args is the wire Arguments value; for the object cases it is a
		// map[string]any, for the decode-failure case a non-object JSON value.
		args any
	}{
		{name: "fetch/non-object", tool: fetchToolName, args: []any{1}},
		{name: "fetch/unknown-property", tool: fetchToolName, args: map[string]any{"ids": []int64{1}, "principal": mcpTestPosterID}},
		{name: "fetch/ids-type", tool: fetchToolName, args: map[string]any{"ids": "1"}},
		{name: "fetch/ids-null", tool: fetchToolName, args: map[string]any{"ids": nil}},
		{name: "fetch/ids-item-fraction", tool: fetchToolName, args: map[string]any{"ids": []any{1.5}}},
		{name: "fetch/ids-item-null", tool: fetchToolName, args: map[string]any{"ids": []any{nil}}},
		{name: "fetch/cursor-null", tool: fetchToolName, args: map[string]any{"cursor": nil}},
		{
			// Unknown property: the canonical {"txet":...} typo. Generic
			// jsonschema violation → generic "invalid arguments" text.
			name: "unknown-property",
			tool: queryToolName,
			args: map[string]any{"txet": "deploy rollback", "intent": "find deploy rollback discussion"},
		},
		{
			// Wrong type: text declared string, sent as a number. Generic
			// jsonschema violation.
			name: "wrong-type",
			tool: queryToolName,
			args: map[string]any{"text": 123, "intent": "q"},
		},
		{
			// Wrong type on the poster filter: poster is declared
			// string, sent as a number. Generic jsonschema violation.
			name: "query/wrong-type-poster",
			tool: queryToolName,
			args: map[string]any{"poster": 1, "intent": "q"},
		},
		{
			// Enum violation: a mode outside the retrieval-mode enum. This is
			// the RESHAPED raise site — error_text carries the CLI-parity
			// wording (asserted verbatim in the reshape-wording test below).
			name: "enum-violation",
			tool: queryToolName,
			args: map[string]any{"mode": "lexcal", "text": "x", "intent": "q"},
		},
		{
			// Arguments-decode failure: a non-object JSON body (array) fails to
			// unmarshal into map[string]any inside validate, hitting the decode
			// raise site rather than the schema Validate call.
			name: "arguments-decode-failure",
			tool: queryToolName,
			args: []any{1, 2},
		},
		{
			name: "poster-list/unknown-property",
			tool: posterListToolName,
			args: map[string]any{"bogus": true},
		},
		{
			name: "poster-list/wrong-type",
			tool: posterListToolName,
			args: map[string]any{"bot": "yes"},
		},
		{
			name: "poster-get/wrong-type",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": 42},
		},
		{
			name: "poster-get/missing-required",
			tool: posterGetToolName,
			args: map[string]any{},
		},
		{
			name: "poster-lookup/unknown-property",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName, "caller": mcpTestPosterID},
		},
		{
			name: "poster-lookup/wrong-type-name",
			tool: posterLookupToolName,
			args: map[string]any{"name": 7},
		},
		{
			name: "poster-lookup/wrong-type-exact",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName, "exact": "true"},
		},
		{
			name: "poster-conversations/unknown-property",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID, "caller": mcpTestPosterIDOther},
		},
		{
			name: "poster-conversations/wrong-type",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID, "k": "5"},
		},
		{
			name: "conversation-members/unknown-property",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef, "bogus": true},
		},
		{
			name: "conversation-members/wrong-type",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": 42},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callSchemaTool(t, session, tc.tool, tc.args)

			// The call must be a tool-error (this is a rejection); the
			// accept/reject decision itself is enforcement_test.go's job, but a
			// non-error here would mean nothing was recorded, so guard it.
			if !res.IsError {
				t.Fatalf("%s %s: IsError=false; expected a schema rejection. payload=%q",
					tc.tool, tc.name, textOfResult(res))
			}

			// Exactly one row.
			if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
				t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1 mcp_schema row",
					rec.rejectionCalls, len(rec.rejections))
			}
			row := rec.rejections[0]

			// Class is the mcp_schema constant.
			if row.class != core.RejectionMCPSchema {
				t.Errorf("row class = %q; want %q", row.class, core.RejectionMCPSchema)
			}
			// Attempted tool name is this case's tool constant.
			if row.attempted != tc.tool {
				t.Errorf("row attempted = %q; want %q", row.attempted, tc.tool)
			}
			// Verbatim raw arguments: byte-equal to what crossed the wire.
			want := wireBytes(t, tc.args)
			if string(row.rawArgs) != string(want) {
				t.Errorf("row rawArgs = %s; want verbatim wire bytes %s", string(row.rawArgs), string(want))
			}
			// error_text is byte-equal to the tool-error TextContent the caller
			// receives — the single validate funnel stamps the same string it
			// returns.
			if body := textOfResult(res); row.errText != body {
				t.Errorf("row errText = %q; want byte-equal to returned TextContent %q", row.errText, body)
			}

			// No core closure ran: recording is strictly pre-core.
			if rec.coreCalls() != 0 {
				t.Errorf("core closure ran on a recorded schema rejection: %s; want all 0", rec.describeCoreCalls())
			}
		})
	}
}

// TestMCPSchemaRecording_EnumWordingIsReshaped pins that the mode-enum row's
// error_text is the RESHAPED CLI-parity wording (reshapeQuerySchemaError), not
// the raw jsonschema enum text. A regression that dropped the reshape would
// record the generic "invalid arguments: … enum …" string; this pins the exact
// shared message so that regression is caught in the RECORDED text, not only in
// the returned response.
func TestMCPSchemaRecording_EnumWordingIsReshaped(t *testing.T) {
	session, rec := newEnforcementSessionRecording(t)
	args := map[string]any{"mode": "lexcal", "text": "x", "intent": "q"}
	res := callSchemaTool(t, session, queryToolName, args)

	if !res.IsError {
		t.Fatalf("enum violation: IsError=false; want a schema rejection. payload=%q", textOfResult(res))
	}
	if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
		t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
	}
	// The reshaped wording, verbatim — the same string reshapeQuerySchemaError
	// produces (and that enforcement_test.go's decision test pins on the
	// response side). Recorded error_text must equal it exactly.
	const wantReshaped = `recall_query: mode "lexcal": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)`
	if got := rec.rejections[0].errText; got != wantReshaped {
		t.Errorf("recorded errText = %q; want the reshaped CLI-parity wording %q", got, wantReshaped)
	}
}

// TestMCPSchemaRecording_ResponseUnchangedByRecording pins that arming the
// recorder does not alter the caller-visible response: for each rejection
// shape, the tool-error result (IsError flag and concatenated TextContent
// bytes) is identical between the capturing-recorder session and a nil-recorder
// control session (recording is off the response path). If recording
// ever mutated the returned result, this catches it.
func TestMCPSchemaRecording_ResponseUnchangedByRecording(t *testing.T) {
	cases := []struct {
		name string
		tool string
		args any
	}{
		{"unknown-property", queryToolName, map[string]any{"txet": "x", "intent": "q"}},
		{"wrong-type", queryToolName, map[string]any{"text": 123, "intent": "q"}},
		{"enum-violation", queryToolName, map[string]any{"mode": "lexcal", "text": "x", "intent": "q"}},
		{"arguments-decode-failure", queryToolName, []any{1, 2}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// Control: nil-recorder session (the pre-feature server shape).
			control, controlRec := newEnforcementSession(t)
			controlRes := callSchemaTool(t, control, tc.tool, tc.args)

			// Capturing: recorder armed.
			recording, _ := newEnforcementSessionRecording(t)
			recordingRes := callSchemaTool(t, recording, tc.tool, tc.args)

			if controlRes.IsError != recordingRes.IsError {
				t.Fatalf("IsError differs: control=%v recording=%v", controlRes.IsError, recordingRes.IsError)
			}
			if cb, rb := textOfResult(controlRes), textOfResult(recordingRes); cb != rb {
				t.Errorf("TextContent differs:\n control  = %q\n recording= %q", cb, rb)
			}
			// The control session must have recorded nothing (nil recorder).
			if controlRec.rejectionCalls != 0 {
				t.Errorf("nil-recorder control recorded %d rejections; want 0", controlRec.rejectionCalls)
			}
		})
	}
}

// TestMCPSchemaRecording_TopicRowsAreRedacted pins the Topic tool's recording
// One mcp_schema row per rejection under the Topic
// tool name, error_text byte-equal to the returned text, and raw arguments
// that keep the submitted property names in object order (each once) with
// every value replaced by core.CallerPlaceholder, or the placeholder alone
// when the body is not an object. No submitted value reaches the row.
func TestMCPSchemaRecording_TopicRowsAreRedacted(t *testing.T) {
	const secret = "VALUE-NOT-TO-BE-RECORDED"
	ph, err := json.Marshal(core.CallerPlaceholder)
	if err != nil {
		t.Fatalf("marshal placeholder: %v", err)
	}
	obj := func(names ...string) string {
		parts := make([]string, len(names))
		for i, n := range names {
			k, _ := json.Marshal(n)
			parts[i] = string(k) + ":" + string(ph)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"bogus":"` + secret + `"}`, obj("bogus")},
		{"wrong type keeps the other names", `{"owner":7,"intent":"` + secret + `"}`, obj("owner", "intent")},
		{"object order kept", `{"zzz":1,"owner":"` + secret + `","aaa":2}`, obj("zzz", "owner", "aaa")},
		{"repeated name recorded once", `{"owner":"` + secret + `","owner":1}`, obj("owner")},
		{"nested value redacted whole", `{"owner":{"k":"` + secret + `"}}`, obj("owner")},
		{"array body", `["` + secret + `"]`, string(ph)},
		{"string body", `"` + secret + `"`, string(ph)},
		{"number body", `7`, string(ph)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callSchemaTool(t, session, topicUsageToolName, json.RawMessage(tc.args))
			if !res.IsError {
				t.Fatalf("IsError=false; want a schema rejection. payload=%q", textOfResult(res))
			}
			if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
				t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPSchema {
				t.Errorf("row class = %q; want %q", row.class, core.RejectionMCPSchema)
			}
			if row.attempted != topicUsageToolName {
				t.Errorf("row attempted = %q; want %q", row.attempted, topicUsageToolName)
			}
			if string(row.rawArgs) != tc.want {
				t.Errorf("row rawArgs = %s; want %s", row.rawArgs, tc.want)
			}
			if body := textOfResult(res); row.errText != body {
				t.Errorf("row errText = %q; want byte-equal to returned text %q", row.errText, body)
			}
			if strings.Contains(string(row.rawArgs), secret) || strings.Contains(row.errText, secret) {
				t.Errorf("the row carries a submitted value: args %s, text %q", row.rawArgs, row.errText)
			}
			if rec.coreCalls() != 0 {
				t.Errorf("a closure ran on a recorded Topic rejection: %s", rec.describeCoreCalls())
			}
		})
	}
}

// TestMCPSchemaRecording_TopicAddRowsAreRedacted: recall_topic_add's schema
// rejections record one mcp_schema row holding the submitted property names
// only (a values array is one redacted member, never its items), the
// placeholder alone for a non-object body, and no mcp_handler row at any
// tier: the add tool has no pre-closure raise site.
func TestMCPSchemaRecording_TopicAddRowsAreRedacted(t *testing.T) {
	const secret = "VALUE-NOT-TO-BE-RECORDED"
	ph, err := json.Marshal(core.CallerPlaceholder)
	if err != nil {
		t.Fatalf("marshal placeholder: %v", err)
	}
	obj := func(names ...string) string {
		parts := make([]string, len(names))
		for i, n := range names {
			k, _ := json.Marshal(n)
			parts[i] = string(k) + ":" + string(ph)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"key":"` + secret + `","bogus":1}`, obj("key", "bogus")},
		{"values wrong type", `{"key":"k","values":"` + secret + `"}`, obj("key", "values")},
		{"values element wrong type", `{"values":["` + secret + `",1],"key":"k"}`, obj("values", "key")},
		{"values null", `{"values":null,"owner":"` + secret + `"}`, obj("values", "owner")},
		{"repeated values recorded once", `{"values":["` + secret + `"],"values":2}`, obj("values")},
		{"array body", `["` + secret + `"]`, string(ph)},
		{"string body", `"` + secret + `"`, string(ph)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callSchemaTool(t, session, topicAddToolName, json.RawMessage(tc.args))
			if !res.IsError {
				t.Fatalf("IsError=false; want a schema rejection. payload=%q", textOfResult(res))
			}
			if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
				t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPSchema {
				t.Errorf("row class = %q; want %q (no mcp_handler row at any tier)", row.class, core.RejectionMCPSchema)
			}
			if row.attempted != topicAddToolName {
				t.Errorf("row attempted = %q; want %q", row.attempted, topicAddToolName)
			}
			if string(row.rawArgs) != tc.want {
				t.Errorf("row rawArgs = %s; want %s", row.rawArgs, tc.want)
			}
			if body := textOfResult(res); row.errText != body {
				t.Errorf("row errText = %q; want byte-equal to returned text %q", row.errText, body)
			}
			if strings.Contains(string(row.rawArgs), secret) || strings.Contains(row.errText, secret) {
				t.Errorf("the row carries a submitted value: args %s, text %q", row.rawArgs, row.errText)
			}
			if rec.coreCalls() != 0 {
				t.Errorf("a closure ran on a recorded Topic rejection: %s", rec.describeCoreCalls())
			}
		})
	}
}

// TestMCPSchemaRecording_TopicRemoveDeleteRowsAreRedacted: recall_topic_remove
// and recall_topic_delete schema rejections record one mcp_schema row holding
// the submitted property names only (a values array is one redacted member,
// never its items), the placeholder alone for a non-object body, and no
// mcp_handler row. Delete has no values property, so a values member is an
// unknown property there.
func TestMCPSchemaRecording_TopicRemoveDeleteRowsAreRedacted(t *testing.T) {
	const secret = "VALUE-NOT-TO-BE-RECORDED"
	ph, err := json.Marshal(core.CallerPlaceholder)
	if err != nil {
		t.Fatalf("marshal placeholder: %v", err)
	}
	obj := func(names ...string) string {
		parts := make([]string, len(names))
		for i, n := range names {
			k, _ := json.Marshal(n)
			parts[i] = string(k) + ":" + string(ph)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	cases := []struct {
		name string
		tool string
		args string
		want string
	}{
		{"remove: unknown property", topicRemoveToolName, `{"key":"` + secret + `","bogus":1}`, obj("key", "bogus")},
		{"remove: values wrong type", topicRemoveToolName, `{"key":"k","values":"` + secret + `"}`, obj("key", "values")},
		{"remove: values element wrong type", topicRemoveToolName, `{"values":["` + secret + `",1],"key":"k"}`, obj("values", "key")},
		{"remove: owner and intent wrong type", topicRemoveToolName, `{"owner":1,"intent":"` + secret + `","key":2}`, obj("owner", "intent", "key")},
		{"remove: array body", topicRemoveToolName, `["` + secret + `"]`, string(ph)},
		{"delete: unknown property", topicDeleteToolName, `{"key":"` + secret + `","bogus":1}`, obj("key", "bogus")},
		{"delete: values is unknown", topicDeleteToolName, `{"key":"k","values":["` + secret + `"]}`, obj("key", "values")},
		{"delete: key wrong type", topicDeleteToolName, `{"key":["` + secret + `"],"intent":"` + secret + `"}`, obj("key", "intent")},
		{"delete: string body", topicDeleteToolName, `"` + secret + `"`, string(ph)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callSchemaTool(t, session, tc.tool, json.RawMessage(tc.args))
			if !res.IsError {
				t.Fatalf("IsError=false; want a schema rejection. payload=%q", textOfResult(res))
			}
			if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
				t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPSchema || row.attempted != tc.tool {
				t.Errorf("row class %q, attempted %q; want %q and %q", row.class, row.attempted, core.RejectionMCPSchema, tc.tool)
			}
			if string(row.rawArgs) != tc.want {
				t.Errorf("row rawArgs = %s; want %s", row.rawArgs, tc.want)
			}
			if body := textOfResult(res); row.errText != body {
				t.Errorf("row errText = %q; want byte-equal to returned text %q", row.errText, body)
			}
			if strings.Contains(string(row.rawArgs), secret) || strings.Contains(row.errText, secret) {
				t.Errorf("the row carries a submitted value: args %s, text %q", row.rawArgs, row.errText)
			}
			if rec.coreCalls() != 0 {
				t.Errorf("a closure ran on a recorded Topic rejection: %s", rec.describeCoreCalls())
			}
		})
	}
}

// TestMCPSchemaRecording_TopicAliasRowsAreRedacted: recall_topic_alias_add and
// recall_topic_alias_remove schema rejections record one mcp_schema row holding
// the submitted property names only (an aliases array is one redacted member,
// never its items), the placeholder alone for a non-object body, and no
// mcp_handler row.
func TestMCPSchemaRecording_TopicAliasRowsAreRedacted(t *testing.T) {
	const secret = "VALUE-NOT-TO-BE-RECORDED"
	ph, err := json.Marshal(core.CallerPlaceholder)
	if err != nil {
		t.Fatalf("marshal placeholder: %v", err)
	}
	obj := func(names ...string) string {
		parts := make([]string, len(names))
		for i, n := range names {
			k, _ := json.Marshal(n)
			parts[i] = string(k) + ":" + string(ph)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"key":"` + secret + `","bogus":1}`, obj("key", "bogus")},
		{"aliases wrong type", `{"key":"k","aliases":"` + secret + `"}`, obj("key", "aliases")},
		{"aliases element wrong type", `{"aliases":["` + secret + `",1],"key":"k"}`, obj("aliases", "key")},
		{"aliases null", `{"aliases":null,"intent":"` + secret + `"}`, obj("aliases", "intent")},
		{"owner and intent wrong type", `{"owner":1,"intent":"` + secret + `","key":2}`, obj("owner", "intent", "key")},
		{"identity-shaped property", `{"caller":"` + secret + `"}`, obj("caller")},
		{"array body", `["` + secret + `"]`, string(ph)},
		{"string body", `"` + secret + `"`, string(ph)},
	}
	for _, tool := range []string{topicAliasAddToolName, topicAliasRemoveToolName} {
		for _, tc := range cases {
			t.Run(tool+"/"+tc.name, func(t *testing.T) {
				session, rec := newEnforcementSessionRecording(t)
				res := callSchemaTool(t, session, tool, json.RawMessage(tc.args))
				if !res.IsError {
					t.Fatalf("IsError=false; want a schema rejection. payload=%q", textOfResult(res))
				}
				if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
					t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
				}
				row := rec.rejections[0]
				if row.class != core.RejectionMCPSchema || row.attempted != tool {
					t.Errorf("row class %q, attempted %q; want %q and %q", row.class, row.attempted, core.RejectionMCPSchema, tool)
				}
				if string(row.rawArgs) != tc.want {
					t.Errorf("row rawArgs = %s; want %s", row.rawArgs, tc.want)
				}
				if body := textOfResult(res); row.errText != body {
					t.Errorf("row errText = %q; want byte-equal to returned text %q", row.errText, body)
				}
				if strings.Contains(string(row.rawArgs), secret) || strings.Contains(row.errText, secret) {
					t.Errorf("the row carries a submitted value: args %s, text %q", row.rawArgs, row.errText)
				}
				if rec.coreCalls() != 0 {
					t.Errorf("a closure ran on a recorded Topic rejection: %s", rec.describeCoreCalls())
				}
			})
		}
	}
}

// TestMCPSchemaRecording_TopicReadRowsAreRedacted: the get, list and owners
// schema rejections record one mcp_schema row holding the submitted property
// names only (every value, the integer, cursor and owner included, is the
// placeholder), the placeholder alone for a non-object body, and no
// mcp_handler row: an over-range or non-integer number is a schema rejection
// whose text and row hold no value.
func TestMCPSchemaRecording_TopicReadRowsAreRedacted(t *testing.T) {
	const secret = "VALUE-NOT-TO-BE-RECORDED"
	ph, err := json.Marshal(core.CallerPlaceholder)
	if err != nil {
		t.Fatalf("marshal placeholder: %v", err)
	}
	obj := func(names ...string) string {
		parts := make([]string, len(names))
		for i, n := range names {
			k, _ := json.Marshal(n)
			parts[i] = string(k) + ":" + string(ph)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	cases := []struct {
		name string
		args string
		want string
	}{
		{"unknown property", `{"cursor":"` + secret + `","bogus":1}`, obj("cursor", "bogus")},
		{"k wrong type", `{"k":"` + secret + `","owner":"` + secret + `"}`, obj("k", "owner")},
		{"k over range", `{"k":9223372036854775808,"cursor":"` + secret + `"}`, obj("k", "cursor")},
		{"max_total fraction", `{"intent":"` + secret + `","max_total":1.5}`, obj("intent", "max_total")},
		{"max_total exponent", `{"max_total":1e30}`, obj("max_total")},
		{"cursor wrong type", `{"cursor":7,"k":3}`, obj("cursor", "k")},
		{"repeated name recorded once", `{"k":1,"k":2.5}`, obj("k")},
		{"array body", `["` + secret + `"]`, string(ph)},
		{"string body", `"` + secret + `"`, string(ph)},
		{"search text and mode wrong type", `{"text":7,"mode":"` + secret + `","key":"` + secret + `"}`, obj("text", "mode", "key")},
	}
	for _, tool := range []string{topicGetToolName, topicListToolName, topicOwnersToolName, topicSearchToolName} {
		for _, tc := range cases {
			t.Run(tool+"/"+tc.name, func(t *testing.T) {
				session, rec := newEnforcementSessionRecording(t)
				res := callSchemaTool(t, session, tool, json.RawMessage(tc.args))
				if !res.IsError {
					t.Fatalf("IsError=false; want a schema rejection. payload=%q", textOfResult(res))
				}
				if rec.rejectionCalls != 1 || len(rec.rejections) != 1 {
					t.Fatalf("recorded %d rejection calls (%d rows); want exactly 1", rec.rejectionCalls, len(rec.rejections))
				}
				row := rec.rejections[0]
				if row.class != core.RejectionMCPSchema {
					t.Errorf("row class = %q; want %q (no mcp_handler row at any tier)", row.class, core.RejectionMCPSchema)
				}
				if row.attempted != tool {
					t.Errorf("row attempted = %q; want %q", row.attempted, tool)
				}
				if string(row.rawArgs) != tc.want {
					t.Errorf("row rawArgs = %s; want %s", row.rawArgs, tc.want)
				}
				if body := textOfResult(res); row.errText != body {
					t.Errorf("row errText = %q; want byte-equal to returned text %q", row.errText, body)
				}
				for _, leak := range []string{secret, "9223372036854775808", "1.5", "2.5", "1e30"} {
					if strings.Contains(string(row.rawArgs), leak) || strings.Contains(row.errText, leak) {
						t.Errorf("the row carries a submitted value %q: args %s, text %q", leak, row.rawArgs, row.errText)
					}
				}
				if rec.coreCalls() != 0 {
					t.Errorf("a closure ran on a recorded Topic rejection: %s", rec.describeCoreCalls())
				}
			})
		}
	}
}

// TestMCPSchemaRecording_TopicNilRecorderControl: with no recorder the Topic
// rejection's returned text is identical and nothing is recorded.
func TestMCPSchemaRecording_TopicNilRecorderControl(t *testing.T) {
	args := json.RawMessage(`{"owner":7}`)
	recSession, rec := newEnforcementSessionRecording(t)
	recRes := callSchemaTool(t, recSession, topicUsageToolName, args)
	nilSession, nilRec := newEnforcementSession(t)
	nilRes := callSchemaTool(t, nilSession, topicUsageToolName, args)
	if rec.rejectionCalls != 1 || nilRec.rejectionCalls != 0 {
		t.Fatalf("recorded rows: recording session %d (want 1), nil-recorder session %d (want 0)", rec.rejectionCalls, nilRec.rejectionCalls)
	}
	if !recRes.IsError || !nilRes.IsError || textOfResult(recRes) != textOfResult(nilRes) {
		t.Errorf("recording result %q (IsError=%v) differs from nil-recorder result %q (IsError=%v)",
			textOfResult(recRes), recRes.IsError, textOfResult(nilRes), nilRes.IsError)
	}
}
