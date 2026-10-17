package main

// Bridge retries all Topic writes once with the original arguments and caller.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/gabemahoney/recall/internal/mcp"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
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

	mu           sync.Mutex
	kill         map[string]int // tools/calls left to cut, per tool
	calls        map[string]int // tools/call POSTs seen, per tool
	inits        int
	args         map[string][]json.RawMessage
	principals   []string
	refuse       map[string]bool
	cancelOnCall context.CancelFunc
}

func startDyingUpstream(t *testing.T) *dyingUpstream {
	t.Helper()
	d := &dyingUpstream{kill: map[string]int{}, calls: map[string]int{}, args: map[string][]json.RawMessage{}, refuse: map[string]bool{}}
	server := sdk.NewServer(&sdk.Implementation{Name: "dying-upstream", Version: "1"}, nil)
	anyArgs := &jsonschema.Schema{Type: "object"}
	for _, name := range append([]string{fakeResidentTool, retryTopicUsageTool, retryTopicSearchTool()}, retryTopicWriteTools()...) {
		server.AddTool(&sdk.Tool{Name: name, InputSchema: anyArgs}, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			d.mu.Lock()
			refused := d.refuse[req.Params.Name]
			d.mu.Unlock()
			if refused {
				return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: generationText(1)}}}, nil
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: generationText(1)}}}, nil
		})
	}
	sdkHandler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server },
		&sdk.StreamableHTTPOptions{MaxRequestBodyBytes: -1})
	d.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		d.principals = append(d.principals, r.Header.Get(mcp.PrincipalHeader))
		d.mu.Unlock()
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
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return false
		}
		d.calls[p.Name]++
		d.args[p.Name] = append(d.args[p.Name], append(json.RawMessage(nil), p.Arguments...))
		if d.cancelOnCall != nil {
			d.cancelOnCall()
			d.cancelOnCall = nil
		}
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
	up := newUpstream(ctx, loopbackMCPEndpoint(d.port), testkit.RosterBotFresh.Poster, io.Discard)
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

// One bridge invocation observes one initial failure and one retry, or two
// failures and the existing unavailable result. No outer call helper retries.
func TestMCPStdio_TopicWritesRetryExactlyOnce(t *testing.T) {
	for _, tc := range testkit.TopicRetryCases() {
		for _, failures := range []int{1, 2} {
			t.Run(string(tc.Op)+"/"+strconv.Itoa(failures), func(t *testing.T) {
				d := startDyingUpstream(t)
				up, ctx := attachedUpstream(t, d)
				operation, err := testkit.TopicOperationFor(tc.Op)
				if err != nil {
					t.Fatal(err)
				}
				raw := testkit.TopicRawArgsOf(tc.Request)
				before := d.initializes()
				d.mu.Lock()
				d.kill[operation.Tool] = failures
				d.mu.Unlock()
				res, err := up.callTool(ctx, operation.Tool, raw)
				if err != nil {
					t.Fatal(err)
				}
				if failures == 1 {
					assertServedBy(t, res, 1)
				} else {
					assertUnavailable(t, res, d.port)
				}
				d.mu.Lock()
				defer d.mu.Unlock()
				if d.calls[operation.Tool] != 2 {
					t.Fatalf("received %d attempts; want 2", d.calls[operation.Tool])
				}
				for _, got := range d.args[operation.Tool] {
					var a, b any
					if json.Unmarshal(got, &a) != nil || json.Unmarshal(raw, &b) != nil || !reflect.DeepEqual(a, b) {
						t.Fatalf("retry arguments changed: %s -> %s", raw, got)
					}
				}
				for _, principal := range d.principals {
					if principal != testkit.RosterBotFresh.Poster {
						t.Fatalf("caller changed: %q", principal)
					}
				}
				if d.inits <= before {
					t.Fatal("retry did not reconnect")
				}
			})
		}
	}
}

func TestMCPStdio_TopicWritesRefusalAndCancellationNeverRetry(t *testing.T) {
	for _, tc := range testkit.TopicRetryCases() {
		for _, cancelled := range []bool{false, true} {
			t.Run(string(tc.Op)+"/cancel="+strconv.FormatBool(cancelled), func(t *testing.T) {
				d := startDyingUpstream(t)
				up, base := attachedUpstream(t, d)
				ctx, cancel := context.WithCancel(base)
				defer cancel()
				op, err := testkit.TopicOperationFor(tc.Op)
				if err != nil {
					t.Fatal(err)
				}
				d.mu.Lock()
				if cancelled {
					d.cancelOnCall = cancel
					d.kill[op.Tool] = 1
				} else {
					d.refuse[op.Tool] = true
				}
				d.mu.Unlock()
				res, err := up.callTool(ctx, op.Tool, testkit.TopicRawArgsOf(tc.Request))
				if cancelled {
					if ctx.Err() == nil || err == nil {
						t.Fatalf("cancelled call: %+v %v", res, err)
					}
					if !errors.Is(ctx.Err(), context.Canceled) {
						t.Fatal(ctx.Err())
					}
				} else if err != nil || res == nil || !res.IsError {
					t.Fatalf("refused call: %+v %v", res, err)
				}
				if got := d.callsOf(op.Tool); got != 1 {
					t.Fatalf("received %d attempts; want 1", got)
				}
			})
		}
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
