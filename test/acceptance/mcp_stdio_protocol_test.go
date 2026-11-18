package acceptance

// mcp_stdio_protocol_test.go — MCP protocol revision 2026-07-28 through the
// real binaries. Scope: a client speaking 2026-07-28 to a real
// `recall mcp-stdio` attached to a real `recall serve`, as Claude Code
// 2.1.291 does (server/discover, tools/list, then tools/call for every tool
// the bridge lists, each request naming the revision in its _meta, with no
// initialize), gets resultType "complete" on every result and a content
// array on every tool result. Previously no tool result carried
// resultType, and Claude Code refused them all. The client speaks raw
// JSON-RPC over the bridge's stdin and stdout (spawnRawBridge: the go-sdk
// CommandTransport's connection, with no client on it), because the go-sdk
// client takes a missing resultType for "complete" and cannot see the bug.
//
// Not here: each result checked against the revision's full JSON schema, a
// legacy client, the bridge's own result while serve is down, and serve's
// own HTTP surface — cmd/recall's mcpstdio_protocol_test.go, in process.

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/testkit"
)

// modernRevision is the MCP protocol revision under test, under which
// every result must carry resultType.
const modernRevision = "2026-07-28"

// resultTypeComplete is the resultType of a final result.
const resultTypeComplete = "complete"

// rawBridge is a raw JSON-RPC connection to a spawned bridge's stdio.
type rawBridge struct {
	conn   sdk.Connection
	lastID float64
}

// spawnRawBridge spawns `recall mcp-stdio` against mcpPort through the
// spawn seam (bridgeCommand) and connects to its stdio with no MCP client.
// At cleanup the connection closes the bridge's stdin and waits for it to
// exit. An optional declaration uses the same argv/environment seam as the
// SDK bridge helper; by default the bridge declares no caller.
func spawnRawBridge(t *testing.T, stateDir string, mcpPort int, declarations ...bridgeDeclaration) *rawBridge {
	t.Helper()
	var decl bridgeDeclaration
	if len(declarations) > 1 {
		t.Fatal("spawnRawBridge accepts at most one caller declaration")
	}
	if len(declarations) == 1 {
		decl = declarations[0]
	}
	transport := &sdk.CommandTransport{
		Command:           bridgeCommand(t, stateDir, mcpPort, decl, nil),
		TerminateDuration: bridgeTerminateDuration,
	}
	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	conn, err := transport.Connect(ctx)
	if err != nil {
		t.Fatalf("spawn the stdio bridge: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &rawBridge{conn: conn}
}

// modernResult sends method under modernRevision (the revision and the
// client's capabilities, none, in the request's _meta) and returns the
// result, failing, as what, on a JSON-RPC error or a resultType other than
// "complete".
func (b *rawBridge) modernResult(t *testing.T, what, method string, params map[string]any) json.RawMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	b.lastID++
	id, err := jsonrpc.MakeID(b.lastID)
	if err != nil {
		t.Fatalf("request ID: %v", err)
	}
	params = maps.Clone(params)
	if params == nil {
		params = map[string]any{}
	}
	params["_meta"] = map[string]any{
		sdk.MetaKeyProtocolVersion:    modernRevision,
		sdk.MetaKeyClientCapabilities: map[string]any{},
	}
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatalf("encode %s params: %v", method, err)
	}
	if err := b.conn.Write(ctx, &jsonrpc.Request{ID: id, Method: method, Params: raw}); err != nil {
		t.Fatalf("%s: send to the bridge: %v", what, err)
	}
	var resp *jsonrpc.Response
	for resp == nil {
		msg, err := b.conn.Read(ctx)
		if err != nil {
			t.Fatalf("%s: no answer from the bridge: %v", what, err)
		}
		if r, ok := msg.(*jsonrpc.Response); ok && r.ID == id {
			resp = r
		}
	}
	if resp.Error != nil {
		t.Fatalf("%s: JSON-RPC error %v; want a result", what, resp.Error)
	}
	var fields struct {
		ResultType *string `json:"resultType"`
	}
	if err := json.Unmarshal(resp.Result, &fields); err != nil {
		t.Fatalf("%s: decode result %s: %v", what, resp.Result, err)
	}
	if fields.ResultType == nil || *fields.ResultType != resultTypeComplete {
		t.Errorf("%s: result has no resultType %q; revision %s requires it on every result:\n%s", what, resultTypeComplete, modernRevision, resp.Result)
	}
	return resp.Result
}

// callModernTool calls the tool name with no arguments under
// modernRevision, again while the answer is the bridge's unavailable tool
// error (the bridge dials serve from its first tool call on), for up to
// bridgeOutageDeadline, and fails unless serve answered. Every answer is
// checked as modernResult checks it, and must carry a content array.
func (b *rawBridge) callModernTool(t *testing.T, name string) {
	t.Helper()
	deadline := time.Now().Add(bridgeOutageDeadline)
	for {
		raw := b.modernResult(t, "tools/call "+name, "tools/call", map[string]any{"name": name, "arguments": map[string]any{}})
		var res struct {
			IsError bool `json:"isError"`
			Content *[]struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("tools/call %s: decode result %s: %v", name, raw, err)
		}
		if res.Content == nil {
			t.Fatalf("tools/call %s: result has no content array:\n%s", name, raw)
		}
		var text strings.Builder
		for _, c := range *res.Content {
			text.WriteString(c.Text)
		}
		if !res.IsError || !strings.HasPrefix(text.String(), bridgeUnavailableText) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("tools/call %s: still %q after %s; want serve's answer", name, text.String(), bridgeOutageDeadline)
		}
		time.Sleep(bridgePoll)
	}
}

// TestMCPStdioProtocol_ModernClientGetsCompleteResults is the
// regression test through the real binaries: server/discover through the
// bridge offers 2026-07-28, and under it server/discover, tools/list and a
// tools/call of every listed tool (with no arguments: a result or a tool
// error, depending on the tool) each answer with resultType "complete".
func TestMCPStdioProtocol_ModernClientGetsCompleteResults(t *testing.T) {
	t.Parallel()
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: prepareStateDir(t)})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	b := spawnRawBridge(t, harness.StateDir, harness.MCPPort)

	var discovered struct {
		SupportedVersions []string `json:"supportedVersions"`
	}
	if err := json.Unmarshal(b.modernResult(t, "server/discover", "server/discover", nil), &discovered); err != nil {
		t.Fatalf("decode the server/discover result: %v", err)
	}
	if !slices.Contains(discovered.SupportedVersions, modernRevision) {
		t.Fatalf("server/discover offers %v; want %s among them", discovered.SupportedVersions, modernRevision)
	}

	var listed struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(b.modernResult(t, "tools/list", "tools/list", nil), &listed); err != nil {
		t.Fatalf("decode the tools/list result: %v", err)
	}
	if len(listed.Tools) == 0 {
		t.Fatalf("tools/list through the bridge lists no tools")
	}
	for _, tool := range listed.Tools {
		b.callModernTool(t, tool.Name)
	}
}
