package main

// Scope: what the `recall mcp-stdio` bridge does when its upstream dies in
// the middle of a tools/call (upstream.callTool). A Topic write
// (mcp.IsTopicWriteTool: recall_topic_add, recall_topic_remove,
// recall_topic_delete, recall_topic_alias_add and recall_topic_alias_remove)
// is forwarded exactly once and
// returns the upstream-unavailable tool error, and the dropped session is
// redialled for the next call; a read, recall_topic_usage and the Topic search included, is
// retried once on a fresh session and is served. The no-attached-session
// and closed-session cases are mcpstdio_test.go's.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const retryTopicUsageTool = "recall_topic_usage"

// retryTopicSearchTool is the Topic search tool's MCP name, from testkit's
// table: a read, so the bridge keeps its retry.
func retryTopicSearchTool() string {
	for _, op := range testkit.TopicOperations {
		if op.Op == testkit.TopicOpSearch {
			return op.Tool
		}
	}
	return ""
}

// retryTopicWriteTools are the Topic writes' MCP names, from testkit's table.
func retryTopicWriteTools() []string {
	var names []string
	for _, op := range testkit.TopicOperations {
		switch op.Op {
		case testkit.TopicOpAdd, testkit.TopicOpRemove, testkit.TopicOpDelete, testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove, testkit.TopicOpMerge:
			names = append(names, op.Tool)
		}
	}
	return names
}

// dyingUpstream is a loopback MCP server whose connection can be cut in the
// middle of a tools/call, as a dying serve process would cut it. It counts
// the tools/call POSTs per tool (a killed one included) and the initializes.
type dyingUpstream struct {
	srv  *httptest.Server
	port int

	mu    sync.Mutex
	kill  map[string]int // tools/calls left to cut, per tool
	calls map[string]int // tools/call POSTs seen, per tool
	inits int
}

func startDyingUpstream(t *testing.T) *dyingUpstream {
	t.Helper()
	d := &dyingUpstream{kill: map[string]int{}, calls: map[string]int{}}
	server := sdk.NewServer(&sdk.Implementation{Name: "dying-upstream", Version: "1"}, nil)
	anyArgs := &jsonschema.Schema{Type: "object"}
	for _, name := range append([]string{fakeResidentTool, retryTopicUsageTool, retryTopicSearchTool()}, retryTopicWriteTools()...) {
		server.AddTool(&sdk.Tool{Name: name, InputSchema: anyArgs}, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: generationText(1)}}}, nil
		})
	}
	sdkHandler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server },
		&sdk.StreamableHTTPOptions{MaxRequestBodyBytes: -1})
	d.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.Body != nil {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if msg, err := jsonrpc.DecodeMessage(body); err == nil {
				if req, ok := msg.(*jsonrpc.Request); ok && d.observe(req) {
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, err := hj.Hijack(); err == nil {
							_ = conn.Close()
							return
						}
					}
				}
			}
		}
		sdkHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		d.srv.CloseClientConnections()
		d.srv.Close()
	})
	u, err := url.Parse(d.srv.URL)
	if err != nil {
		t.Fatalf("dying upstream URL %q: %v", d.srv.URL, err)
	}
	if d.port, err = strconv.Atoi(u.Port()); err != nil {
		t.Fatalf("dying upstream port %q: %v", u.Port(), err)
	}
	return d
}

// observe counts a request and reports whether its connection is to be cut.
func (d *dyingUpstream) observe(req *jsonrpc.Request) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch req.Method {
	case "initialize":
		d.inits++
	case "tools/call":
		var p struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return false
		}
		d.calls[p.Name]++
		if d.kill[p.Name] > 0 {
			d.kill[p.Name]--
			return true
		}
	}
	return false
}

func (d *dyingUpstream) armKill(tool string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.kill[tool] = 1
}

func (d *dyingUpstream) callsOf(tool string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls[tool]
}

func (d *dyingUpstream) initializes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inits
}

// callOnce makes one upstream.callTool.
func callOnce(t *testing.T, up *upstream, ctx context.Context, tool string) *sdk.CallToolResult {
	t.Helper()
	callCtx, done := context.WithTimeout(ctx, bridgeWaitDeadline)
	defer done()
	res, err := up.callTool(callCtx, tool, []byte(`{}`))
	if err != nil {
		t.Fatalf("callTool(%s): %v", tool, err)
	}
	return res
}

// attachedUpstream starts the bridge's upstream against d and calls the echo
// tool until a session is attached, so the next call meets a live session.
func attachedUpstream(t *testing.T, d *dyingUpstream) (*upstream, context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	up := newUpstream(ctx, loopbackMCPEndpoint(d.port), "", io.Discard)
	t.Cleanup(func() {
		cancel()
		up.stop()
	})
	deadline := time.Now().Add(bridgeWaitDeadline)
	for {
		if res := callOnce(t, up, ctx, fakeResidentTool); !res.IsError {
			return up, ctx
		}
		if time.Now().After(deadline) {
			t.Fatalf("no session attached within %s", bridgeWaitDeadline)
		}
		time.Sleep(bridgeWaitPoll)
	}
}

// TestMCPStdio_TopicWriteNotRetriedAfterUpstreamDies: the upstream cuts the
// connection in the middle of a Topic write (add, remove, delete, alias add or alias remove). The write
// reaches it exactly once and the caller gets the unavailable tool error; the
// dropped session is replaced for the next call.
func TestMCPStdio_TopicWriteNotRetriedAfterUpstreamDies(t *testing.T) {
	if got := len(retryTopicWriteTools()); got != 6 {
		t.Fatalf("test-setup: %d Topic write tools in testkit's table, want 6", got)
	}
	for _, tool := range retryTopicWriteTools() {
		t.Run(tool, func(t *testing.T) {
			d := startDyingUpstream(t)
			up, ctx := attachedUpstream(t, d)
			initsBefore := d.initializes()
			d.armKill(tool)

			res := callOnce(t, up, ctx, tool)
			assertUnavailable(t, res, d.port)
			if got := d.callsOf(tool); got != 1 {
				t.Fatalf("the upstream received %d %s calls; want exactly 1 (a Topic write is never retried)", got, tool)
			}

			// The next call redials and is served; it is a second write by the
			// caller's own choice, not a retry.
			deadline := time.Now().Add(bridgeWaitDeadline)
			for {
				res = callOnce(t, up, ctx, tool)
				if !res.IsError {
					assertServedBy(t, res, 1)
					break
				}
				assertUnavailable(t, res, d.port)
				if time.Now().After(deadline) {
					t.Fatalf("no %s was served within %s of the upstream dying", tool, bridgeWaitDeadline)
				}
				time.Sleep(bridgeWaitPoll)
			}
			if got := d.initializes(); got <= initsBefore {
				t.Errorf("the upstream saw %d initializes, %d before the failure; want a new session after it", got, initsBefore)
			}
		})
	}
}

// TestMCPStdio_ReadRetriedOnceAfterUpstreamDies: a read cut mid-call is
// retried once on a fresh session and the caller gets the answer.
// recall_topic_usage and the Topic search are reads, so they keep the retry.
func TestMCPStdio_ReadRetriedOnceAfterUpstreamDies(t *testing.T) {
	if retryTopicSearchTool() == "" {
		t.Fatal("test-setup: testkit's table has no search tool")
	}
	for _, tool := range []string{fakeResidentTool, retryTopicUsageTool, retryTopicSearchTool()} {
		t.Run(tool, func(t *testing.T) {
			d := startDyingUpstream(t)
			up, ctx := attachedUpstream(t, d)
			initsBefore, callsBefore := d.initializes(), d.callsOf(tool)
			d.armKill(tool)

			res := callOnce(t, up, ctx, tool)
			if res.IsError {
				t.Fatalf("the read was not retried: %q", resultText(res))
			}
			assertServedBy(t, res, 1)
			if got := d.callsOf(tool) - callsBefore; got != 2 {
				t.Errorf("the upstream received %d %s calls; want 2 (the cut one and one retry)", got, tool)
			}
			if got := d.initializes(); got <= initsBefore {
				t.Errorf("the upstream saw %d initializes, %d before the failure; want the retry on a fresh session", got, initsBefore)
			}
		})
	}
}
