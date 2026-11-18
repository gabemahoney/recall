package main

// Tool results per MCP protocol revision, in process. Revision
// 2026-07-28 requires resultType on every result. The go-sdk (v1.8.0)
// sets it on a tools/call result only inside its own Server.callTool,
// which the `recall mcp-stdio` bridge's forwarding middleware bypasses,
// so before every tool result the bridge gave a 2026-07-28 client
// lacked it, and Claude Code 2.1.291 refused them all. Scope:
//
//   - the bridge (runMCPStdio over the pipes swapStdio puts in place of
//     os.Stdin and os.Stdout, launchStdioBridge) attached to recall serve's
//     MCP surface run in process as serve's RunE assembles it
//     (startRecallSurface), or to a port nothing serves. The client is a
//     raw JSON-RPC peer (rawStdioClient) that reads the bridge's results as
//     they are on the wire: the go-sdk client takes a missing resultType
//     for "complete", so it cannot see the bug.
//   - A 2026-07-28 client (every request's _meta names the revision; it
//     never initializes) asks server/discover, tools/list, and tools/call
//     for every tool of mcp.Tools, with no arguments and with an argument
//     no tool declares, then an unknown tool. Every result validates
//     against the revision's official JSON schema
//     (testdata/mcp-schema-2026-07-28.json) with resultType "complete":
//     serve's results and tool errors relayed while serve is up, and the
//     bridge's own unavailable tool error while it is down. The unknown
//     tool stays serve's JSON-RPC error, with no result.
//   - A legacy client initializes, asking 2025-11-25 or 2026-07-28. The
//     bridge negotiates 2025-11-25 either way, and no result carries
//     resultType: what a legacy client gets is relayed untouched.
//   - The bridge's oversized-call refusal, with serve down so it
//     can be neither serve's answer nor the unavailable error: a
//     2026-07-28 client gets a valid CallToolResult with resultType
//     "complete" and the bridge's serverInfo in _meta; both legacy
//     clients get it with no resultType. Whether a call is refused, and
//     that it is not forwarded, is mcpstdio_test.go's.
//   - withCompleteResultType: resultType "complete" is the only change to
//     a result, and a resultType already there is kept.
//   - Raw HTTP results from a fake resident retain exact numbers, text,
//     metadata and unknown fields through stdio under both revisions.
//     Numeric SDK overflow must neither discard the result nor retry it.
//   - serve's own Streamable HTTP surface, asked by a 2026-07-28 client:
//     server/discover's result validates against the schema, and each
//     tools/call is answered as discover says: a conformant result if
//     discover lists 2026-07-28, else an unsupported-protocol-version error
//     naming exactly the versions discover lists, so the client falls back
//     to initialize. The go-sdk's stateful handler, which serve uses, does
//     the latter.
//
// Not here: the bridge's availability posture (mcpstdio_test.go),
// cross-transport parity on the legacy revision (test/acceptance's
// mcp_stdio_*_test.go), and a 2026-07-28 client of the real binaries
// (test/acceptance's mcp_stdio_protocol_test.go). These tests swap
// os.Stdin and os.Stdout like
// mcpstdio_test.go's, so they run sequentially too.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// specRevision is the MCP protocol revision under test. specSchemaFile is
// its official JSON schema, vendored verbatim from
// https://github.com/modelcontextprotocol/modelcontextprotocol/blob/271ecc9accafdd9b83a3c869fa67c22953b2af80/schema/2026-07-28/schema.json
// (the revision's last change, made on its release day).
const (
	specRevision   = "2026-07-28"
	specSchemaFile = "testdata/mcp-schema-2026-07-28.json"
)

// specResultComplete is the resultType of a final result.
const specResultComplete = "complete"

// The schema's definitions of the results these tests read.
const (
	specDiscoverResult  = "DiscoverResult"
	specListToolsResult = "ListToolsResult"
	specCallToolResult  = "CallToolResult"
)

// undeclaredToolArgument is an argument no recall tool declares. Every
// tool's input schema forbids undeclared arguments, so serve answers it
// with that tool's schema error.
const undeclaredToolArgument = "b_tzh_undeclared"

// specSchemas holds the schema's result definitions, resolved, by name.
type specSchemas map[string]*jsonschema.Resolved

// loadSpecSchemas resolves the result definitions of specSchemaFile.
func loadSpecSchemas(t *testing.T) specSchemas {
	t.Helper()
	data, err := os.ReadFile(specSchemaFile)
	if err != nil {
		t.Fatalf("read the %s schema: %v", specRevision, err)
	}
	out := specSchemas{}
	for _, def := range []string{specDiscoverResult, specListToolsResult, specCallToolResult} {
		var s jsonschema.Schema
		if err := json.Unmarshal(data, &s); err != nil {
			t.Fatalf("decode the %s schema: %v", specRevision, err)
		}
		s.Ref = "#/$defs/" + def
		if out[def], err = s.Resolve(nil); err != nil {
			t.Fatalf("resolve %s in the %s schema: %v", def, specRevision, err)
		}
	}
	return out
}

// check fails unless result validates against the schema's definition def
// and its resultType is "complete".
func (s specSchemas) check(t *testing.T, what, def string, result json.RawMessage) {
	t.Helper()
	var instance any
	if err := json.Unmarshal(result, &instance); err != nil {
		t.Fatalf("%s: decode result %s: %v", what, result, err)
	}
	if err := s[def].Validate(instance); err != nil {
		t.Errorf("%s: result is not a valid %s %s: %v\n%s", what, specRevision, def, err, result)
	}
	if got, _ := resultType(t, result); got != specResultComplete {
		t.Errorf("%s: resultType = %q; want %q (revision %s requires it on every result)\n%s", what, got, specResultComplete, specRevision, result)
	}
}

// resultType returns result's resultType and whether it has one.
func resultType(t *testing.T, result json.RawMessage) (string, bool) {
	t.Helper()
	var fields struct {
		ResultType *string `json:"resultType"`
	}
	if err := json.Unmarshal(result, &fields); err != nil {
		t.Fatalf("decode result %s: %v", result, err)
	}
	if fields.ResultType == nil {
		return "", false
	}
	return *fields.ResultType, true
}

// modernMeta is the _meta of a request made under specRevision: the
// revision and the client's capabilities (none), which the revision sends
// on every request in place of an initialize handshake.
func modernMeta() map[string]any {
	return map[string]any{
		sdk.MetaKeyProtocolVersion:    specRevision,
		sdk.MetaKeyClientCapabilities: map[string]any{},
	}
}

// rawStdioClient is a JSON-RPC peer of an in-process bridge with no MCP
// logic: it writes requests to the bridge's stdin and reads the bridge's
// answers from its stdout (newline-delimited JSON), each result as the raw
// bytes on the wire.
type rawStdioClient struct {
	conn    sdk.Connection
	lastID  float64
	modern  bool // every request carries modernMeta
	schemas specSchemas
}

// dialRawStdio connects a raw client to b's pipes, closed at cleanup. A
// modern client makes every request under specRevision and checks every
// result against schemas; any other is a legacy client, which initializes
// (open) before anything else.
func dialRawStdio(t *testing.T, b *stdioBridge, modern bool, schemas specSchemas) *rawStdioClient {
	t.Helper()
	conn, err := (&sdk.IOTransport{Reader: b.pipes.stdoutR, Writer: b.pipes.stdinW}).Connect(context.Background())
	if err != nil {
		t.Fatalf("connect to the bridge's stdio: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &rawStdioClient{conn: conn, modern: modern, schemas: schemas}
}

// call sends one request, with the client's _meta added to params, and
// returns the bridge's response to it.
func (c *rawStdioClient) call(t *testing.T, method string, params map[string]any) *jsonrpc.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	c.lastID++
	id, err := jsonrpc.MakeID(c.lastID)
	if err != nil {
		t.Fatalf("request ID: %v", err)
	}
	params = maps.Clone(params)
	if params == nil {
		params = map[string]any{}
	}
	if c.modern {
		params["_meta"] = modernMeta()
	}
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatalf("encode %s params: %v", method, err)
	}
	if err := c.conn.Write(ctx, &jsonrpc.Request{ID: id, Method: method, Params: raw}); err != nil {
		t.Fatalf("send %s to the bridge: %v", method, err)
	}
	for {
		msg, err := c.conn.Read(ctx)
		if err != nil {
			t.Fatalf("%s: no answer from the bridge: %v", method, err)
		}
		if resp, ok := msg.(*jsonrpc.Response); ok && resp.ID == id {
			return resp
		}
	}
}

// result makes one request and returns its result, failing on a JSON-RPC
// error. A modern client checks the result against the schema's
// definition def; a legacy client checks it has no resultType.
func (c *rawStdioClient) result(t *testing.T, what, method, def string, params map[string]any) json.RawMessage {
	t.Helper()
	resp := c.call(t, method, params)
	if resp.Error != nil {
		t.Fatalf("%s: JSON-RPC error %v; want a result", what, resp.Error)
	}
	if c.modern {
		c.schemas.check(t, what, def, resp.Result)
	} else if got, ok := resultType(t, resp.Result); ok {
		t.Errorf("%s: a legacy client's result carries resultType %q; want it relayed untouched, with none\n%s", what, got, resp.Result)
	}
	return resp.Result
}

// open starts the session as the client's revision does: a modern client
// asks server/discover, which must offer specRevision; a legacy client
// initializes asking for the revision asks, which must settle on
// legacyProtocolVersion, then sends notifications/initialized.
func (c *rawStdioClient) open(t *testing.T, asks string) {
	t.Helper()
	if c.modern {
		var discovered struct {
			SupportedVersions []string `json:"supportedVersions"`
		}
		decodeResult(t, "server/discover", c.result(t, "server/discover", "server/discover", specDiscoverResult, nil), &discovered)
		if !slices.Contains(discovered.SupportedVersions, specRevision) {
			t.Fatalf("server/discover offers %v; want %s among them (the bridge serves it over stdio)", discovered.SupportedVersions, specRevision)
		}
		return
	}
	var initialized struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	params := map[string]any{
		"protocolVersion": asks,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "b-tzh-legacy-client", "version": "1"},
	}
	decodeResult(t, "initialize", c.result(t, "initialize asking "+asks, "initialize", "", params), &initialized)
	if initialized.ProtocolVersion != legacyProtocolVersion {
		t.Fatalf("initialize asking %s negotiated %q; want %s (initialize never negotiates %s)", asks, initialized.ProtocolVersion, legacyProtocolVersion, specRevision)
	}
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	if err := c.conn.Write(ctx, &jsonrpc.Request{Method: "notifications/initialized", Params: json.RawMessage(`{}`)}); err != nil {
		t.Fatalf("send notifications/initialized to the bridge: %v", err)
	}
}

// toolResult is the part of a tools/call result these tests read.
type toolResult struct {
	IsError bool `json:"isError"`
	Content []struct {
		Text string `json:"text"`
	} `json:"content"`
}

// text concatenates the result's text content.
func (r toolResult) text() string {
	var sb strings.Builder
	for _, c := range r.Content {
		sb.WriteString(c.Text)
	}
	return sb.String()
}

// callTool makes one tools/call and returns its result, checked as result
// checks it.
func (c *rawStdioClient) callTool(t *testing.T, name string, args map[string]any) toolResult {
	t.Helper()
	what := fmt.Sprintf("tools/call %s with arguments %v", name, args)
	var res toolResult
	decodeResult(t, what, c.result(t, what, "tools/call", specCallToolResult, map[string]any{"name": name, "arguments": args}), &res)
	return res
}

// waitServed calls recall_status until serve answers it rather than the
// bridge's unavailable tool error (the first call can come before the
// bridge's first dial has finished), checking every answer.
func (c *rawStdioClient) waitServed(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(bridgeWaitDeadline)
	for {
		res := c.callTool(t, mcp.StatusToolName, map[string]any{})
		if !res.IsError {
			return
		}
		if !strings.HasPrefix(res.text(), upstreamUnavailableText) {
			t.Fatalf("%s: tool error %q; want serve's status", mcp.StatusToolName, res.text())
		}
		if time.Now().After(deadline) {
			t.Fatalf("serve did not answer %s through the bridge within %s", mcp.StatusToolName, bridgeWaitDeadline)
		}
		time.Sleep(bridgeWaitPoll)
	}
}

// decodeResult decodes a result into v.
func decodeResult(t *testing.T, what string, result json.RawMessage, v any) {
	t.Helper()
	if err := json.Unmarshal(result, v); err != nil {
		t.Fatalf("%s: decode result %s: %v", what, result, err)
	}
}

// topicToolName is the Topic usage tool's MCP name.
func topicToolName(t *testing.T) string { return topicToolNameOf(t, testkit.TopicOpUsage) }

// topicToolNameOf is op's MCP tool name, from testkit's name table.
func topicToolNameOf(t *testing.T, op testkit.TopicOp) string {
	t.Helper()
	o, err := testkit.TopicOperationFor(op)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor(%q): %v", op, err)
	}
	return o.Tool
}

// topicToolNames are the Topic tools' MCP names, from testkit's name
// table, the one place a Topic tool is spelled for a test.
func topicToolNames() []string {
	var names []string
	for _, op := range testkit.TopicOperations {
		names = append(names, op.Tool)
	}
	return names
}

// startRecallSurface runs recall serve's MCP surface in process on an
// ephemeral loopback port, assembled as serve's RunE assembles it: a
// serve.Runtime on a fresh state directory with its deployment resolved
// (open: nothing is configured), the runtime's availability probes bound
// where RunE binds them (with testkit.ProbeBackstopTimeout in place of
// serve's per-probe deadline), buildMCPDeps, mcp.New and a serve.Host. It
// returns the port, and stops at cleanup after anything registered later
// (a bridge attached to it).
func startRecallSurface(t *testing.T) int {
	t.Helper()
	ctx := context.Background()
	stateDir, err := config.ResolveStateDir(filepath.Join(t.TempDir(), "s"))
	if err != nil {
		t.Fatalf("resolve state dir: %v", err)
	}
	rt, err := serve.OpenRuntime(ctx, stateDir, io.Discard)
	if err != nil {
		t.Fatalf("OpenRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.ResolveDeployment(ctx, core.DeploymentConfig{}); err != nil {
		t.Fatalf("ResolveDeployment: %v", err)
	}
	probes := rt.BuildAvailabilityProbes(io.Discard)
	// A backstop for serve's per-probe deadline: no test here checks the
	// deadline, and a probe of a healthy dependency must not time out on a
	// loaded host.
	probes.Timeout = testkit.ProbeBackstopTimeout
	rt.Availability = probes
	srv := mcp.New(0, buildMCPDeps(rt, probes, io.Discard, false, nil))

	runCtx, stop := context.WithCancel(ctx)
	hostDone := make(chan struct{})
	var hostErr error
	go func() {
		defer close(hostDone)
		hostErr = serve.NewHost(DefaultHostShutdownTimeout, srv).Run(runCtx)
	}()
	t.Cleanup(func() {
		stop()
		<-hostDone
	})
	_, port, err := net.SplitHostPort(awaitMCPAddr(t, srv, hostDone, &hostErr, bridgeWaitDeadline))
	if err != nil {
		t.Fatalf("MCP surface address: %v", err)
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		t.Fatalf("MCP surface port %q: %v", port, err)
	}
	return n
}

// TestMCPStdio_ResultsPerProtocolRevision is the regression test:
// through the bridge, every tool result a 2026-07-28 client gets is a
// valid CallToolResult of that revision, resultType "complete" included,
// and nothing a legacy client gets carries a resultType. Each case is one
// stdio session that lists the tools (the bridge's own list, mcp.Tools)
// and calls each with no arguments and with an argument it does not
// declare.
//
//   - Serve up: the calls are served (none is the bridge's unavailable tool
//     error), the undeclared argument is that tool's schema error, and an
//     unknown tool is serve's JSON-RPC error naming it, with no result.
//   - Serve down: every call is the bridge's own unavailable tool error.
func TestMCPStdio_ResultsPerProtocolRevision(t *testing.T) {
	isolate(t)
	schemas := loadSpecSchemas(t)
	servePort := startRecallSurface(t)
	downPort := testkit.ReserveClosedPort(t)

	cases := []struct {
		name string
		// asks is the revision a legacy client asks for in initialize; ""
		// is a 2026-07-28 client, which never initializes.
		asks string
		up   bool
	}{
		{"2026-07-28 client, serve up", "", true},
		{"2026-07-28 client, serve down", "", false},
		{"legacy client asking 2025-11-25, serve up", legacyProtocolVersion, true},
		{"legacy client asking 2026-07-28, serve up", specRevision, true},
		{"legacy client, serve down", legacyProtocolVersion, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			port := downPort
			if tc.up {
				port = servePort
			}
			b := launchStdioBridge(t, port, "")
			c := dialRawStdio(t, b, tc.asks == "", schemas)
			c.open(t, tc.asks)

			var listed struct {
				Tools []*sdk.Tool `json:"tools"`
			}
			decodeResult(t, "tools/list", c.result(t, "tools/list", "tools/list", specListToolsResult, nil), &listed)
			if got, want := toolNamesOf(listed.Tools), toolNamesOf(mcp.Tools()); len(want) == 0 || !slices.Equal(got, want) {
				t.Errorf("tools/list names %v; want mcp.Tools %v", got, want)
			}
			for _, name := range topicToolNames() {
				if got := toolNamesOf(listed.Tools); !slices.Contains(got, name) {
					t.Errorf("tools/list names %v; want the Topic tool %q listed", got, name)
				}
			}

			if tc.up {
				c.waitServed(t)
			}
			for _, tool := range mcp.Tools() {
				for _, args := range []map[string]any{{}, {undeclaredToolArgument: true}} {
					res := c.callTool(t, tool.Name, args)
					unavailable := res.IsError && strings.HasPrefix(res.text(), upstreamUnavailableText)
					switch {
					case !tc.up && !unavailable:
						t.Errorf("%s %v with serve down: result (is_error %v) %q; want the bridge's %q tool error", tool.Name, args, res.IsError, res.text(), upstreamUnavailableText)
					case tc.up && unavailable:
						t.Errorf("%s %v with serve up: the bridge's unavailable tool error %q; want serve's answer", tool.Name, args, res.text())
					case tc.up && len(args) > 0 && (!res.IsError || !strings.HasPrefix(res.text(), tool.Name+": ")):
						t.Errorf("%s with an undeclared argument: result (is_error %v) %q; want %s's schema error", tool.Name, res.IsError, res.text(), tool.Name)
					}
					if tc.up && slices.Contains(topicToolNames(), tool.Name) && len(args) == 0 && (!res.IsError || res.text() != core.ErrTopicCallerIdentityRequired.Text()) {
						t.Errorf("%s with no arguments and no declared caller: result (is_error %v) %q; want serve's bare identity refusal %q", tool.Name, res.IsError, res.text(), core.ErrTopicCallerIdentityRequired.Text())
					}
				}
			}

			if tc.up {
				resp := c.call(t, "tools/call", map[string]any{"name": mcpUnknownTool, "arguments": map[string]any{}})
				var wire *jsonrpc.Error
				if !errors.As(resp.Error, &wire) || !strings.Contains(wire.Message, mcpUnknownTool) || resp.Result != nil {
					t.Errorf("tools/call %s: error %v, result %s; want serve's JSON-RPC error naming the tool, and no result", mcpUnknownTool, resp.Error, resp.Result)
				}
			}
			if err := b.closeStdin(t); err != nil {
				t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
			}
		})
	}
}

// TestMCPStdio_ExactForwardedResults checks the whole forwarding boundary,
// including modern labelling and metadata insertion, without decoding the
// result through the SDK. Stdio swapping keeps these cases serial.
func TestMCPStdio_ExactForwardedResults(t *testing.T) {
	isolate(t)
	schemas := loadSpecSchemas(t)
	bridgeInfo := bridgeServerInfo(t)
	const page = `{"messages":[{"item_id":9007199254740992},{"item_id":9007199254740993},{"item_id":9223372036854775807}],"not_found":[9007199254740992,9007199254740993,9223372036854775807],"changed":[9007199254740992,9007199254740993,9223372036854775807],"has_more":false}`
	precise := fmt.Sprintf(`{"content":[{"type":"text","text":%s,"_meta":{"nested":{"ids":[9007199254740993,9223372036854775807]}}}],"structuredContent":%s,"_meta":{"audit":{"ids":[9007199254740992,9007199254740993,9223372036854775807]}}}`, mustJSON(t, page+"\n"), page)
	existing := fmt.Sprintf(`{"resultType":"complete","content":[],"isError":true,"_meta":{%s:{"name":"upstream","version":"2","sequence":9223372036854775807}},"extension":{"nested":[9007199254740993,9223372036854775807]}}`, mustJSON(t, sdk.MetaKeyServerInfo))
	cases := []struct {
		name, revision, payload string
	}{
		{"legacy_numbers", legacyProtocolVersion, precise},
		{"modern_numbers", specRevision, precise},
		{"existing_fields", specRevision, existing},
		{"resource_link_size_overflow", specRevision, `{"content":[{"type":"resource_link","uri":"https://example.com/file","name":"file","size":18446744073709551616}]}`},
		{"text_extra_size_overflow", legacyProtocolVersion, `{"content":[{"type":"text","text":"opaque","size":18446744073709551616}],"isError":false}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resident := startFakeResident(t)
			generation := resident.up()
			b := launchStdioBridge(t, resident.port, "")
			modern := tc.revision == specRevision
			c := dialRawStdio(t, b, modern, schemas)
			c.open(t, tc.revision)
			// Establish the lazy upstream session before measuring one call.
			// Only this ordinary echo can retry while the initial dial finishes.
			waitBridge(t, "fake resident to answer the warmup", func() bool {
				res := c.callTool(t, fakeResidentTool, map[string]any{})
				if res.IsError && strings.HasPrefix(res.text(), upstreamUnavailableText) {
					return false
				}
				if res.IsError || res.text() != generationText(generation) {
					t.Fatalf("warmup result = %+v; want generation %d", res, generation)
				}
				return true
			})

			// Keep the fake's SDK session handling, but emit the tools/call
			// result verbatim: a typed fake would lose the numbers first.
			var calls atomic.Int64
			resident.mu.Lock()
			original := resident.handler
			resident.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read upstream request: %v", err)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					var req struct {
						Method string          `json:"method"`
						ID     json.RawMessage `json:"id"`
					}
					if err := json.Unmarshal(body, &req); err != nil {
						t.Errorf("decode upstream request: %v", err)
						return
					}
					if req.Method == "tools/call" {
						calls.Add(1)
						w.Header().Set("Content-Type", "application/json")
						if _, err := fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, tc.payload); err != nil {
							t.Errorf("write upstream result: %v", err)
						}
						return
					}
				}
				original.ServeHTTP(w, r)
			})
			resident.mu.Unlock()
			defer func() {
				if got := calls.Load(); got != 1 {
					t.Errorf("upstream tools/call count = %d; want exactly 1", got)
				}
			}()

			// An unadvertised name exercises generic middleware forwarding.
			resp := c.call(t, "tools/call", map[string]any{"name": "unadvertised_exact_result", "arguments": map[string]any{}})
			if resp.Error != nil {
				t.Fatalf("forwarded result: %v", resp.Error)
			}
			decodeExact := func(raw json.RawMessage) map[string]any {
				d := json.NewDecoder(bytes.NewReader(raw))
				d.UseNumber()
				var fields map[string]any
				if err := d.Decode(&fields); err != nil || fields == nil {
					t.Fatalf("decode result object %s: %v", raw, err)
				}
				return fields
			}
			got, want := decodeExact(resp.Result), decodeExact(json.RawMessage(tc.payload))
			if modern {
				if _, present := want["resultType"]; !present {
					// Schema validation is only a shape check; the exact-value
					// comparison below uses the original bytes with UseNumber.
					schemas.check(t, tc.name, specCallToolResult, resp.Result)
					if got["resultType"] != specResultComplete {
						t.Errorf("resultType = %v; want %q", got["resultType"], specResultComplete)
					}
					delete(got, "resultType")
				}
				wantMeta, _ := want["_meta"].(map[string]any)
				if _, present := wantMeta[sdk.MetaKeyServerInfo]; !present {
					gotMeta, _ := got["_meta"].(map[string]any)
					if info := resultServerInfo(t, resp.Result); !reflect.DeepEqual(info, bridgeInfo) {
						t.Errorf("inserted serverInfo = %+v; want %+v", info, bridgeInfo)
					}
					delete(gotMeta, sdk.MetaKeyServerInfo)
					if _, present := want["_meta"]; !present && len(gotMeta) == 0 {
						delete(got, "_meta")
					}
				}
			}
			// Whole-object equality protects exact text, numeric tokens,
			// unknown fields and omission, apart from the checked additions.
			if !reflect.DeepEqual(got, want) {
				t.Errorf("forwarded result changed:\n got %s\nwant %s", mustJSON(t, got), mustJSON(t, want))
			}
			if err := b.closeStdin(t); err != nil {
				t.Errorf("bridge shutdown: %v", err)
			}
		})
	}
}

// TestMCPStdio_OversizedCallRefusalPerProtocolRevision pins the labelling
// of the bridge's oversized-call refusal, like every other result. A
// tools/call whose upstream request would exceed
// mcp.MaxRequestBytes (sizedArgs) is sent through the bridge with serve
// down, so the mcp.RequestTooLargeText tool error it gets is the bridge's
// own, neither serve's answer nor the unavailable error, and no dial
// starts.
//
//   - A 2026-07-28 client gets a valid CallToolResult of the revision,
//     resultType "complete", whose _meta carries the bridge's serverInfo,
//     the one its server declares (bridgeServerInfo).
//   - A legacy client asking 2025-11-25, and one asking 2026-07-28 that
//     negotiates 2025-11-25, get it with no resultType.
func TestMCPStdio_OversizedCallRefusalPerProtocolRevision(t *testing.T) {
	isolate(t)
	schemas := loadSpecSchemas(t)
	downPort := testkit.ReserveClosedPort(t)
	want := bridgeServerInfo(t)
	tool := mcp.StatusToolName
	args, _ := sizedArgs(t, tool, sizedASCII, mcp.MaxRequestBytes+1)

	cases := []struct {
		name string
		// asks is the revision a legacy client asks for in initialize; ""
		// is a 2026-07-28 client, which never initializes.
		asks string
	}{
		{"2026-07-28 client", ""},
		{"legacy client asking 2025-11-25", legacyProtocolVersion},
		{"legacy client asking 2026-07-28", specRevision},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := launchStdioBridge(t, downPort, "")
			c := dialRawStdio(t, b, tc.asks == "", schemas)
			c.open(t, tc.asks)

			what := "oversized tools/call " + tool
			raw := c.result(t, what, "tools/call", specCallToolResult, map[string]any{"name": tool, "arguments": args})
			var res toolResult
			decodeResult(t, what, raw, &res)
			if !res.IsError || res.text() != mcp.RequestTooLargeText {
				t.Fatalf("%s: result (is_error %v) %q; want the bridge's %q tool error", what, res.IsError, res.text(), mcp.RequestTooLargeText)
			}
			if tc.asks == "" {
				got := resultServerInfo(t, raw)
				if got == nil || got.Name != want.Name || got.Version != want.Version {
					t.Errorf("%s: _meta %s = %+v; want the bridge's %+v\n%s", what, sdk.MetaKeyServerInfo, got, want, raw)
				}
			}

			if err := b.closeStdin(t); err != nil {
				t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
			}
			if got := b.transitions(); !slices.Equal(got, []string{bridgeStartupText}) {
				t.Errorf("stderr transitions = %q; want only the startup line (the refusal dials nothing)", got)
			}
		})
	}
}

// bridgeServerInfo returns the implementation the bridge's own server
// declares (newBridgeServer), read through an in-memory client session,
// so no name or version is retyped here. The upstream it is built on is
// never asked to dial.
func bridgeServerInfo(t *testing.T) *sdk.Implementation {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	upCtx, stop := context.WithCancel(ctx)
	up := newUpstream(upCtx, loopbackMCPEndpoint(testkit.ReserveClosedPort(t)), "", io.Discard)
	defer func() {
		stop()
		up.stop()
	}()
	ct, st := sdk.NewInMemoryTransports()
	ss, err := newBridgeServer(up).Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("connect the bridge's server in memory: %v", err)
	}
	defer ss.Close()
	cs, err := sdk.NewClient(&sdk.Implementation{Name: "b-f43-probe", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("connect to the bridge's server in memory: %v", err)
	}
	defer cs.Close()
	info := cs.InitializeResult().ServerInfo
	if info == nil || info.Name == "" {
		t.Fatalf("the bridge's server declares no serverInfo")
	}
	return info
}

// resultServerInfo returns the serverInfo in result's _meta, or nil when
// there is none.
func resultServerInfo(t *testing.T, result json.RawMessage) *sdk.Implementation {
	t.Helper()
	var fields struct {
		Meta map[string]json.RawMessage `json:"_meta"`
	}
	decodeResult(t, "result _meta", result, &fields)
	raw, ok := fields.Meta[sdk.MetaKeyServerInfo]
	if !ok {
		return nil
	}
	info := new(sdk.Implementation)
	decodeResult(t, "result _meta "+sdk.MetaKeyServerInfo, raw, info)
	return info
}

// TestMCPStdio_CompleteResultTypeChangesNothingElse pins
// withCompleteResultType, which labels each result the bridge gives a
// 2026-07-28 client: the labelled result encodes to every field the
// result encoded to, byte for byte, and resultType "complete"; a result
// that already has a resultType is returned as it is.
func TestMCPStdio_CompleteResultTypeChangesNothingElse(t *testing.T) {
	text := []sdk.Content{&sdk.TextContent{Text: "a tool's answer"}}
	inputRequired := new(sdk.CallToolResult)
	raw, err := json.Marshal(map[string]any{"content": []any{}, "resultType": "input_required"})
	if err != nil {
		t.Fatalf("encode an input_required result: %v", err)
	}
	if err := json.Unmarshal(raw, inputRequired); err != nil {
		t.Fatalf("decode an input_required result: %v", err)
	}

	cases := []struct {
		name string
		res  *sdk.CallToolResult
		want string // resultType of the labelled result
	}{
		{"text result", &sdk.CallToolResult{Content: text}, specResultComplete},
		{"tool error", &sdk.CallToolResult{IsError: true, Content: text}, specResultComplete},
		{"structured result with _meta", &sdk.CallToolResult{
			Meta:              sdk.Meta{"protocol-test/key": "value"},
			Content:           text,
			StructuredContent: map[string]any{"items": []any{map[string]any{"id": 7, "text": "x"}}, "has_more": false},
		}, specResultComplete},
		{"result with a resultType already", inputRequired, "input_required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := encodedFields(t, tc.res)
			labelled, err := withCompleteResultType(tc.res)
			if err != nil {
				t.Fatalf("withCompleteResultType: %v", err)
			}
			after := encodedFields(t, labelled)
			if got, ok := after["resultType"]; !ok || string(got) != strconv.Quote(tc.want) {
				t.Errorf("resultType = %s (present: %v); want %q", got, ok, tc.want)
			}
			delete(after, "resultType")
			delete(before, "resultType")
			if !maps.EqualFunc(before, after, func(a, b json.RawMessage) bool { return bytes.Equal(a, b) }) {
				t.Errorf("labelling changed more than resultType:\n before %s\n after  %s", mustJSON(t, before), mustJSON(t, after))
			}
		})
	}
}

// encodedFields returns the top-level fields res encodes to.
func encodedFields(t *testing.T, res *sdk.CallToolResult) map[string]json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("encode result: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode result %s: %v", raw, err)
	}
	return fields
}

// mustJSON encodes v for a failure message.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %v: %v", v, err)
	}
	return string(raw)
}

// TestServeMCP_ModernClientAnswersConform pins serve's own Streamable HTTP
// surface for a 2026-07-28 client: server/discover's result is a valid
// DiscoverResult of the revision, and each tool's tools/call is answered
// as discover says. If discover offers 2026-07-28, each answer is a valid
// CallToolResult of it with resultType "complete"; if not, it is the
// unsupported-protocol-version error naming exactly the versions discover
// offers, which tells the client to fall back to initialize. go-sdk
// v1.8.0's stateful handler, which serve uses, offers only older
// revisions, so serve never gives a 2026-07-28 client a result.
func TestServeMCP_ModernClientAnswersConform(t *testing.T) {
	isolate(t)
	schemas := loadSpecSchemas(t)
	endpoint := loopbackMCPEndpoint(startRecallSurface(t))

	discover := postModern(t, endpoint, "server/discover", "", nil)
	if discover.Error != nil {
		t.Fatalf("server/discover over HTTP: JSON-RPC error %v; want a result", discover.Error)
	}
	schemas.check(t, "server/discover over HTTP", specDiscoverResult, discover.Result)
	var discovered struct {
		SupportedVersions []string `json:"supportedVersions"`
	}
	decodeResult(t, "server/discover over HTTP", discover.Result, &discovered)
	offered := slices.Contains(discovered.SupportedVersions, specRevision)
	t.Logf("server/discover over HTTP offers %v", discovered.SupportedVersions)

	for _, tool := range mcp.Tools() {
		what := "tools/call " + tool.Name + " over HTTP"
		resp := postModern(t, endpoint, "tools/call", tool.Name, map[string]any{"name": tool.Name, "arguments": map[string]any{}})
		if offered {
			if resp.Error != nil {
				t.Errorf("%s: JSON-RPC error %v; want a result (server/discover offers %s)", what, resp.Error, specRevision)
				continue
			}
			schemas.check(t, what, specCallToolResult, resp.Result)
			continue
		}
		var wire *jsonrpc.Error
		if !errors.As(resp.Error, &wire) || wire.Code != sdk.CodeUnsupportedProtocolVersion {
			t.Errorf("%s: error %v, result %s; want the unsupported-protocol-version error (%d): server/discover offers %v, not %s",
				what, resp.Error, resp.Result, sdk.CodeUnsupportedProtocolVersion, discovered.SupportedVersions, specRevision)
			continue
		}
		var data sdk.UnsupportedProtocolVersionData
		if err := json.Unmarshal(wire.Data, &data); err != nil {
			t.Errorf("%s: error data %s: %v", what, wire.Data, err)
			continue
		}
		if !slices.Equal(data.Supported, discovered.SupportedVersions) || data.Requested != specRevision {
			t.Errorf("%s: error names supported %v, requested %q; want supported %v (server/discover's), requested %q",
				what, data.Supported, data.Requested, discovered.SupportedVersions, specRevision)
		}
	}
}

// postModern sends one request under specRevision to the Streamable HTTP
// endpoint as a conformant client does: the revision in the request's
// _meta and in the MCP-Protocol-Version header, the method in Mcp-Method
// and, for tools/call, the tool in Mcp-Name, with no session. It returns
// the JSON-RPC response, whether the body is JSON or an event stream.
func postModern(t *testing.T, endpoint, method, tool string, params map[string]any) *jsonrpc.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	params = maps.Clone(params)
	if params == nil {
		params = map[string]any{}
	}
	params["_meta"] = modernMeta()
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatalf("encode %s params: %v", method, err)
	}
	id, err := jsonrpc.MakeID(float64(1))
	if err != nil {
		t.Fatalf("request ID: %v", err)
	}
	body, err := jsonrpc.EncodeMessage(&jsonrpc.Request{ID: id, Method: method, Params: raw})
	if err != nil {
		t.Fatalf("encode %s: %v", method, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build %s request: %v", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", specRevision)
	req.Header.Set("Mcp-Method", method)
	if tool != "" {
		req.Header.Set("Mcp-Name", tool)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", method, err)
	}
	defer resp.Body.Close()
	var payload []byte
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		payload = firstEventData(t, method, resp.Body)
	} else if payload, err = io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read the %s answer: %v", method, err)
	}
	msg, err := jsonrpc.DecodeMessage(payload)
	if err != nil {
		t.Fatalf("%s: answer (HTTP %d) is not a JSON-RPC message: %v\n%s", method, resp.StatusCode, err, payload)
	}
	out, ok := msg.(*jsonrpc.Response)
	if !ok || out.ID != id {
		t.Fatalf("%s: answer (HTTP %d) is not the response to the request:\n%s", method, resp.StatusCode, payload)
	}
	return out
}

// firstEventData returns the data of the first event of a server-sent
// event stream, without waiting for the stream to end.
func firstEventData(t *testing.T, method string, stream io.Reader) []byte {
	t.Helper()
	var data []string
	sc := bufio.NewScanner(stream)
	for sc.Scan() {
		line := sc.Text()
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimPrefix(rest, " "))
			continue
		}
		if line == "" && len(data) > 0 {
			break
		}
	}
	if len(data) == 0 {
		t.Fatalf("%s: the event stream ended with no data (%v)", method, sc.Err())
	}
	return []byte(strings.Join(data, "\n"))
}
