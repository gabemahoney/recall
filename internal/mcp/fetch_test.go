package mcp

// Fetch binding contracts beyond the shared enforcement/recording tables:
// descriptor, exact raw integer decoding and argument presence, request-local
// caller forwarding, required wiring, and shared-encoder output. Core owns
// cursor decoding, visibility, packing and the independent response-shape tests.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

func TestFetch_AdvertisedSchemaAndDescription(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var tool *sdk.Tool
	for _, candidate := range list.Tools {
		if candidate.Name == fetchToolName {
			tool = candidate
		}
	}
	if tool == nil {
		t.Fatal("fetch missing from tools/list")
	}
	if tool.Description != core.FetchDescription {
		t.Error("description differs from core.FetchDescription")
	}
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok || len(props) != 2 {
		t.Fatalf("properties = %v; want exactly ids and cursor", schema["properties"])
	}
	// Only descriptive prose is unconstrained. All validation keywords are
	// pinned, including the deliberate absence of presence/count/range limits.
	for _, name := range []string{"ids", "cursor"} {
		prop, ok := props[name].(map[string]any)
		if !ok {
			t.Fatalf("missing property %s", name)
		}
		delete(prop, "description")
	}
	want := map[string]any{
		"type": "object", "additionalProperties": false,
		"properties": map[string]any{
			"ids":    map[string]any{"type": "array", "items": map[string]any{"type": "integer"}},
			"cursor": map[string]any{"type": "string"},
		},
	}
	if !reflect.DeepEqual(schema, want) {
		t.Errorf("schema = %v; want %v", schema, want)
	}
}

func TestFetch_DependencyRequired(t *testing.T) {
	deps := (&enforcementDeps{}).baseDeps()
	deps.Fetch = nil
	defer func() {
		if got := recover(); got != "mcp.newSDKServer: Deps.Fetch is nil" {
			t.Errorf("construction panic = %v; want required Fetch dependency", got)
		}
	}()
	newSDKServer(deps)
}

func TestFetch_RawArgumentsReachClosure(t *testing.T) {
	// No float64 intermediary: adjacent IDs above 2^53 and MaxInt64 must
	// survive both schema validation and handler decode, with order/repeats.
	cases := []struct {
		name   string
		raw    json.RawMessage
		ids    []int64
		cursor string
	}{
		{"fresh-empty-cursor", json.RawMessage(`{"ids":[1,9007199254740993,9007199254740992,9223372036854775807,1],"cursor":""}`), []int64{1, 9007199254740993, 9007199254740992, 9223372036854775807, 1}, ""},
		{"cursor-with-absent-ids", json.RawMessage(`{"cursor":"opaque"}`), nil, "opaque"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callToolRawArgs(t, session, fetchToolName, tc.raw)
			assertInvariants(t, fetchToolName, res, nil, false)
			if rec.fetchCalls != 1 || rec.coreCalls() != 1 || len(rec.fetchReqs) != 1 {
				t.Fatalf("closure calls: %s; want only fetch once", rec.describeCoreCalls())
			}
			got := rec.fetchReqs[0]
			if got.Cursor != tc.cursor || (got.IDs == nil) != (tc.ids == nil) {
				t.Fatalf("cursor/presence = %q/%v; want %q/%v", got.Cursor, got.IDs != nil, tc.cursor, tc.ids != nil)
			}
			if got.IDs != nil && !slices.Equal(*got.IDs, tc.ids) {
				t.Errorf("ids = %v; want %v", *got.IDs, tc.ids)
			}
			if len(rec.rejections) != 0 {
				t.Errorf("successful call recorded %d rejections", len(rec.rejections))
			}
		})
	}
}

func TestFetch_CurrentCallerAndContext(t *testing.T) {
	rec := &enforcementDeps{}
	// Exercise one handler repeatedly, changing and removing its header on
	// fresh and continued requests. Nil Extra is also a valid undeclared call.
	for i, header := range []string{mcpTestPosterID, mcpTestPosterIDOther, "", mcpTestPosterID} {
		raw := json.RawMessage(`{"ids":[1]}`)
		if i%2 == 1 {
			raw = json.RawMessage(`{"cursor":"opaque"}`)
		}
		req := &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{Name: fetchToolName, Arguments: raw}}
		if i != 2 {
			req.Extra = &sdk.RequestExtra{}
		}
		// Header.Get canonicalizes names; Set produces exactly the HTTP shape.
		if req.Extra != nil {
			req.Extra.Header = make(http.Header)
			req.Extra.Header.Set(PrincipalHeader, header)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var seen core.CallerDeclaration
		res, err := handleFetch(ctx, req, func(gotCtx context.Context, got core.FetchRequest) (*core.FetchResponse, error) {
			seen = got.Caller
			return nil, gotCtx.Err()
		}, rec.depsRecording().RecordRejection)
		assertInvariants(t, fetchToolName, res, err, true)
		if !reflect.DeepEqual(seen, core.DeclareCaller(header)) {
			t.Errorf("request %d did not forward its current caller", i)
		}
		if got := textOfResult(res); got != fetchToolName+": "+context.Canceled.Error() {
			t.Errorf("canceled call = %q", got)
		}
	}
	if len(rec.rejections) != 0 {
		t.Errorf("cancellation recorded %d rows", len(rec.rejections))
	}

	// The existing HTTP harness proves the transport's Header becomes the
	// closure request too; caller is never an argument or a captured default.
	session := startTopicHTTP(t, rec, mcpTestPosterIDOther)
	res := callToolRawArgs(t, session, fetchToolName, json.RawMessage(`{"ids":[1]}`))
	assertInvariants(t, fetchToolName, res, nil, false)
	if len(rec.fetchReqs) != 1 || !reflect.DeepEqual(rec.fetchReqs[0].Caller, core.DeclareCaller(mcpTestPosterIDOther)) {
		t.Error("HTTP principal header did not reach Fetch")
	}
}

func TestFetch_SharedEncoderResult(t *testing.T) {
	offset, fullLength, cursor := 0, 12, "opaque"
	response := &core.FetchResponse{
		Messages: []core.FetchMessage{
			{ItemID: 7, Source: "test", Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Text: ""},
			{ItemID: 8, SourceRef: "ref", Source: "test", Scope: "scope", Author: "author", Text: "雪<&\n", TextOffset: &offset, TextFullLength: &fullLength},
		},
		NotFound: []int64{9}, Changed: []int64{10}, HasMore: true, NextCursor: &cursor,
	}
	rec := &enforcementDeps{}
	req := &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{Arguments: json.RawMessage(`{"ids":[7,8,9,10]}`)}}
	res, err := handleFetch(t.Context(), req, func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return response, nil }, rec.depsRecording().RecordRejection)
	assertInvariants(t, fetchToolName, res, err, false)
	want, err := core.EncodeFetchResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Content) != 1 {
		t.Fatalf("content blocks = %d; want one", len(res.Content))
	}
	text, ok := res.Content[0].(*sdk.TextContent)
	if !ok || text.Text != string(want) || !bytes.HasSuffix(want, []byte{'\n'}) {
		t.Error("TextContent differs from shared encoder bytes including newline")
	}
	if res.StructuredContent != response {
		t.Error("StructuredContent is not the same *core.FetchResponse")
	}
	if len(rec.rejections) != 0 {
		t.Errorf("render recorded %d rows", len(rec.rejections))
	}

	// A JSON-unencodable timestamp exercises the renderer's error branch.
	response.Messages[0].Timestamp = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	res, err = renderFetchResponse(response)
	assertInvariants(t, fetchToolName, res, err, true)
	if !strings.HasPrefix(textOfResult(res), fetchToolName+": encode result: ") {
		t.Errorf("encoder failure missing operation prefix: %q", textOfResult(res))
	}
}

func TestFetch_WireResultHasOnlyFetchContent(t *testing.T) {
	rig := startTransportRig(t)
	body := encodeObject(t, member{"jsonrpc", "2.0"}, member{"id", 99}, member{"method", methodCallTool}, member{"params", map[string]any{"name": fetchToolName, "arguments": map[string]any{"ids": []int64{1}}}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	req := newPost(t, rig.url, bytes.NewReader(body), int64(len(body)), framingDeclaredNoExpect).WithContext(ctx)
	req.Header.Set(headerSessionID, rig.sessionID)
	req.Header.Set(headerProtocolVersion, rig.revision)
	reply := rig.do(t, req)
	if reply.status != http.StatusOK {
		t.Fatalf("HTTP status = %d", reply.status)
	}
	// The rig's negotiated legacy revision sends the JSON-RPC answer as SSE.
	var wire struct {
		Result map[string]json.RawMessage `json:"result"`
		Error  json.RawMessage            `json:"error"`
	}
	var payload []byte
	for _, line := range bytes.Split(reply.body, []byte{'\n'}) {
		if bytes.HasPrefix(line, []byte("data: ")) {
			payload = bytes.TrimPrefix(line, []byte("data: "))
		}
	}
	if len(payload) == 0 {
		t.Fatal("no JSON-RPC result in event stream")
	}
	if err := json.Unmarshal(payload, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Error) != 0 {
		t.Fatal("unexpected JSON-RPC error")
	}
	for key := range wire.Result {
		if key != "content" && key != "structuredContent" && key != "isError" {
			t.Errorf("unexpected wire result field %q", key)
		}
	}
	if got := wire.Result["isError"]; len(got) > 0 && string(got) != "false" {
		t.Error("wire result is an error")
	}
	empty := &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}
	want, err := core.EncodeFetchResponse(empty)
	if err != nil {
		t.Fatal(err)
	}
	var content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(wire.Result["content"], &content); err != nil {
		t.Fatal(err)
	}
	if len(content) != 1 || content[0].Type != "text" || content[0].Text != string(want) {
		t.Error("wire text differs from shared encoder bytes")
	}
	var gotValue, wantValue any
	if err := json.Unmarshal(wire.Result["structuredContent"], &gotValue); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Error("wire structuredContent differs from FetchResponse")
	}
	if n := rig.rec.count(); n != 0 {
		t.Errorf("successful wire call recorded %d rows", n)
	}
}
