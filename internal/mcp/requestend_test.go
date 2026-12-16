package mcp

// Scope: request-end cancellation of Topic writes (requestend.go), through a loopback Streamable HTTP server and raw HTTP clients so
// a POST can be dropped without the SDK client sending notifications/cancelled.
//
//   - A recall_topic_add whose POST ends mid-call has its closure's context
//     cancelled; the same drop of a recall_topic_usage call does not cancel it.
//   - A client-supplied RequestEndHeader (a bogus token, another live
//     request's token) neither triggers nor suppresses a cancellation.
//   - requestEnds is empty after a completed and after a cancelled call.
//   - A call with no token (in-memory session) runs unchanged.
//   - trackRequestEnd strips the header on GET and DELETE, and replaces a
//     client's value with its own on POST.
//   - IsTopicWriteTool names the Topic write tools only.
//
// The bridge's one reconnection retry is cmd/recall's. This package cannot
// import testkit.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

const requestEndWait = 10 * time.Second

// requestEndSettle bounds the "is NOT cancelled" checks.
const requestEndSettle = 300 * time.Millisecond

// gate is one blocking closure call: started closes when the closure runs,
// ctxDone closes when the closure observes its context end, ended when the closure
// returns, and release lets a blocked call finish without its context ending.
type gate struct {
	started chan struct{}
	ctxDone chan struct{} // closed if the closure observes its ctx is done
	release chan struct{}
	ended   chan struct{} // closed when the closure returns
	once    sync.Once
}

func newGate() *gate {
	return &gate{
		started: make(chan struct{}),
		ctxDone: make(chan struct{}),
		release: make(chan struct{}),
		ended:   make(chan struct{}),
	}
}

func (g *gate) run(ctx context.Context) {
	close(g.started)
	defer close(g.ended)
	select {
	case <-ctx.Done():
	case <-g.release:
	}
	// Record cancellation before ended, even if release was also ready.
	// A separate watcher could choose ended and lose the cancellation signal.
	if ctx.Err() != nil {
		close(g.ctxDone)
	}
}

func (g *gate) unblock() { g.once.Do(func() { close(g.release) }) }

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(requestEndWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func assertStillOpen(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("%s", what)
	case <-time.After(requestEndSettle):
	}
}

// liveTokens lists the tokens of the requests trackRequestEnd now holds.
func liveTokens() []string {
	var out []string
	requestEnds.Range(func(k, _ any) bool {
		out = append(out, k.(string))
		return true
	})
	return out
}

func waitNoRequestEnds(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(requestEndWait)
	for time.Now().Before(deadline) {
		if len(liveTokens()) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("requestEnds still holds %v after the calls ended (leak)", liveTokens())
}

func waitTokenCount(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(requestEndWait)
	for time.Now().Before(deadline) {
		if got := liveTokens(); len(got) == n {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("requestEnds holds %v; want %d entries", liveTokens(), n)
	return nil
}

// gatedServer serves deps whose recall_topic_add, recall_topic_remove and
// recall_topic_delete block on the gate named by their key, whose recall_topic_usage blocks on the "usage" gate, and whose
// get, list, owners and search reads block on the "get", "list", "owners" and "search" gates.
type gatedServer struct {
	addr  string
	gates map[string]*gate
}

func startGatedHTTP(t *testing.T, keys ...string) *gatedServer {
	t.Helper()
	gs := &gatedServer{gates: map[string]*gate{"usage": newGate(), "get": newGate(), "list": newGate(), "owners": newGate(), "search": newGate()}}
	for _, k := range keys {
		gs.gates[k] = newGate()
	}
	rec := &enforcementDeps{}
	deps := rec.deps()
	deps.TopicAdd = func(ctx context.Context, req core.TopicAddRequest) (core.TopicAddResult, error) {
		gs.gates[req.Key].run(ctx)
		return core.TopicAddResult{}, nil
	}
	deps.TopicRemove = func(ctx context.Context, req core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
		gs.gates[req.Key].run(ctx)
		return core.TopicRemoveResult{}, nil
	}
	deps.TopicDelete = func(ctx context.Context, req core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
		gs.gates[req.Key].run(ctx)
		return core.TopicDeleteResult{State: core.TopicStateAbsent}, nil
	}
	deps.TopicAliasAdd = func(ctx context.Context, req core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
		gs.gates[req.Key].run(ctx)
		return core.TopicAliasAddResult{}, nil
	}
	deps.TopicAliasRemove = func(ctx context.Context, req core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
		gs.gates[req.Key].run(ctx)
		return core.TopicAliasRemoveResult{}, nil
	}
	deps.TopicMerge = func(ctx context.Context, req core.TopicMergeRequest) (core.TopicMergeResult, error) {
		gs.gates[req.IntoKey].run(ctx)
		return core.TopicMergeResult{}, nil
	}
	deps.TopicUsage = func(ctx context.Context, _ core.TopicRequest) (core.TopicUsageResult, error) {
		gs.gates["usage"].run(ctx)
		return core.TopicUsageResult{}, nil
	}
	deps.TopicGet = func(ctx context.Context, _ core.TopicGetRequest) (core.TopicGetResult, error) {
		gs.gates["get"].run(ctx)
		return core.TopicGetResult{}, nil
	}
	deps.TopicList = func(ctx context.Context, _ core.TopicListRequest) (core.TopicListResult, error) {
		gs.gates["list"].run(ctx)
		return core.TopicListResult{}, nil
	}
	deps.TopicOwners = func(ctx context.Context, _ core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
		gs.gates["owners"].run(ctx)
		return core.TopicOwnersResult{}, nil
	}
	deps.TopicSearch = func(ctx context.Context, _ core.TopicSearchRequest) (core.TopicSearchResult, error) {
		gs.gates["search"].run(ctx)
		return core.TopicSearchResult{}, nil
	}
	srv := New(0, deps)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx, ready) }()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("Start returned before readiness: %v", err)
	case <-time.After(requestEndWait):
		cancel()
		t.Fatalf("MCP surface not ready")
	}
	t.Cleanup(func() {
		for _, g := range gs.gates {
			g.unblock()
		}
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), requestEndWait)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
		cancel()
		<-done
	})
	gs.addr = "http://" + srv.Addr() + "/"
	return gs
}

// rawPost sends one JSON-RPC POST with extra headers on ctx.
func rawPost(ctx context.Context, url, session, body string, hdr http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if session != "" {
		req.Header.Set("Mcp-Session-Id", session)
		req.Header.Set("MCP-Protocol-Version", "2025-06-18")
	}
	for k, v := range hdr {
		req.Header[k] = v
	}
	return (&http.Client{}).Do(req)
}

// rawSession initializes an MCP session and returns its id.
func (gs *gatedServer) rawSession(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestEndWait)
	defer cancel()
	resp, err := rawPost(ctx, gs.addr, "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"requestend-test","version":"v0.0.1"}}}`, nil)
	if err != nil {
		t.Fatalf("initialize: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	id := resp.Header.Get("Mcp-Session-Id")
	if resp.StatusCode != http.StatusOK || id == "" {
		t.Fatalf("initialize: status %d session %q", resp.StatusCode, id)
	}
	resp, err = rawPost(ctx, gs.addr, id, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, nil)
	if err != nil {
		t.Fatalf("initialized: %v", err)
	}
	_ = resp.Body.Close()
	return id
}

// callID gives each raw tools/call its own JSON-RPC id: two calls in flight
// on one session must not share one.
var callID atomic.Int32

// inflight is a tools/call POST in progress on its own cancellable context.
type inflight struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// call starts a tools/call on a fresh request context; cancelling it drops
// the HTTP request without any JSON-RPC cancellation.
func (gs *gatedServer) call(t *testing.T, session, tool, args string, hdr http.Header) *inflight {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &inflight{cancel: cancel, done: make(chan struct{})}
	body := `{"jsonrpc":"2.0","id":` + strconv.Itoa(int(callID.Add(1))) + `,"method":"tools/call","params":{"name":"` + tool + `","arguments":` + args + `}}`
	go func() {
		defer close(f.done)
		resp, err := rawPost(ctx, gs.addr, session, body, hdr)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	t.Cleanup(cancel)
	return f
}

func TestRequestEnd_DroppedTopicWriteCancelsItsContext(t *testing.T) {
	for _, tc := range []struct{ tool, args string }{
		{topicAddToolName, `{"key":"k","values":["v"]}`},
		{topicRemoveToolName, `{"key":"k","values":["v"]}`},
		{topicDeleteToolName, `{"key":"k"}`},
		{topicAliasAddToolName, `{"key":"k","aliases":["a"]}`},
		{topicAliasRemoveToolName, `{"key":"k","aliases":["a"]}`},
		{topicMergeToolName, `{"into_key":"k","from_key":"f"}`},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			gs := startGatedHTTP(t, "k")
			session := gs.rawSession(t)
			g := gs.gates["k"]
			f := gs.call(t, session, tc.tool, tc.args, nil)
			waitClosed(t, g.started, "the closure to start")
			assertStillOpen(t, g.ctxDone, "the closure's context ended before its request did")
			f.cancel()
			waitClosed(t, g.ctxDone, "the closure's context to end after its request was dropped")
			waitClosed(t, g.ended, "the closure to return")
			waitNoRequestEnds(t)
		})
	}
}

func TestRequestEnd_DroppedTopicReadIsNotCancelled(t *testing.T) {
	for _, tc := range []struct{ tool, gate, args string }{
		{topicUsageToolName, "usage", `{}`},
		{topicGetToolName, "get", `{"key":"k"}`},
		{topicListToolName, "list", `{}`},
		{topicOwnersToolName, "owners", `{}`},
		{topicSearchToolName, "search", `{}`},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			gs := startGatedHTTP(t)
			session := gs.rawSession(t)
			g := gs.gates[tc.gate]
			f := gs.call(t, session, tc.tool, tc.args, nil)
			waitClosed(t, g.started, "the read closure to start")
			f.cancel()
			waitClosed(t, f.done, "the dropped request to finish")
			assertStillOpen(t, g.ctxDone, "a dropped "+tc.tool+" call had its context cancelled; only Topic writes are tied to the request")
			g.unblock()
			waitClosed(t, g.ended, "the read closure to return after release")
			waitNoRequestEnds(t)
		})
	}
}

func TestRequestEnd_ForgedHeaderNeitherTriggersNorSuppresses(t *testing.T) {
	t.Run("bogus token does not suppress", func(t *testing.T) {
		gs := startGatedHTTP(t, "k")
		session := gs.rawSession(t)
		g := gs.gates["k"]
		f := gs.call(t, session, topicAddToolName, `{"key":"k","values":["v"]}`, http.Header{RequestEndHeader: {"bogus"}})
		waitClosed(t, g.started, "the add closure to start")
		f.cancel()
		waitClosed(t, g.ctxDone, "the add closure's context to end despite a forged header")
		waitNoRequestEnds(t)
	})
	t.Run("a live request's token does not tie another call to it", func(t *testing.T) {
		gs := startGatedHTTP(t, "a", "b")
		session := gs.rawSession(t)
		ga, gb := gs.gates["a"], gs.gates["b"]
		fa := gs.call(t, session, topicAddToolName, `{"key":"a","values":["v"]}`, nil)
		waitClosed(t, ga.started, "call A to start")
		tokens := waitTokenCount(t, 1)
		fb := gs.call(t, session, topicAddToolName, `{"key":"b","values":["v"]}`, http.Header{RequestEndHeader: {tokens[0]}})
		waitClosed(t, gb.started, "call B to start")
		waitTokenCount(t, 2)

		// Dropping A must not cancel B, although B named A's token.
		fa.cancel()
		waitClosed(t, ga.ctxDone, "A's context to end")
		assertStillOpen(t, gb.ctxDone, "B was cancelled by A's request ending: a client-supplied token tied B to A")

		// Dropping B still cancels B: the forged value did not suppress it.
		fb.cancel()
		waitClosed(t, gb.ctxDone, "B's context to end after its own request was dropped")
		waitNoRequestEnds(t)
	})
}

func TestRequestEnd_CompletedCallLeavesNoEntry(t *testing.T) {
	gs := startGatedHTTP(t, "k")
	session := gs.rawSession(t)
	g := gs.gates["k"]
	f := gs.call(t, session, topicAddToolName, `{"key":"k","values":["v"]}`, nil)
	waitClosed(t, g.started, "the add closure to start")
	waitTokenCount(t, 1)
	g.unblock()
	waitClosed(t, f.done, "the call to complete")
	waitNoRequestEnds(t)
}

func TestRequestEnd_NoTokenRunsUnchanged(t *testing.T) {
	session, rec := newEnforcementSession(t)
	var ctxErr error
	rec.topicAdd = func(ctx context.Context, _ core.TopicAddRequest) (core.TopicAddResult, error) {
		ctxErr = ctx.Err()
		return core.TopicAddResult{Outcomes: []string{core.TopicOutcomeStored}}, nil
	}
	res := callTool(t, session, topicAddToolName, map[string]any{"key": "k", "values": []string{"v"}})
	if res.IsError {
		t.Fatalf("IsError=true; payload=%s", textOfResult(res))
	}
	if rec.topicAddCalls != 1 || ctxErr != nil {
		t.Fatalf("closure ran %d times with ctx error %v; want once with a live context", rec.topicAddCalls, ctxErr)
	}
}

func TestRequestEnd_TrackStripsOrReplacesTheHeader(t *testing.T) {
	cases := []struct {
		method    string
		wantToken bool
	}{
		{http.MethodGet, false},
		{http.MethodDelete, false},
		{http.MethodPost, true},
	}
	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			var seen string
			var tracked bool
			h := trackRequestEnd(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				seen = r.Header.Get(RequestEndHeader)
				if seen != "" {
					_, tracked = requestEnds.Load(seen)
				}
			}))
			req := httptest.NewRequest(tc.method, "/", nil)
			req.Header.Set(RequestEndHeader, "forged")
			h.ServeHTTP(httptest.NewRecorder(), req)
			if seen == "forged" {
				t.Fatalf("%s: the handler saw the client's forged header", tc.method)
			}
			if tc.wantToken && (len(seen) != 32 || !tracked) {
				t.Errorf("POST: handler saw token %q (tracked=%v); want a 128-bit hex token held in requestEnds", seen, tracked)
			}
			if !tc.wantToken && seen != "" {
				t.Errorf("%s: handler saw token %q; want none", tc.method, seen)
			}
			if got := liveTokens(); len(got) != 0 {
				t.Errorf("%s: requestEnds holds %v after the handler returned", tc.method, got)
			}
		})
	}
}

func TestRequestEnd_IsTopicWriteTool(t *testing.T) {
	for name, want := range map[string]bool{
		topicAddToolName:         true,
		topicRemoveToolName:      true,
		topicDeleteToolName:      true,
		topicAliasAddToolName:    true,
		topicAliasRemoveToolName: true,
		topicMergeToolName:       true,
		topicUsageToolName:       false,
		topicGetToolName:         false,
		topicListToolName:        false,
		topicOwnersToolName:      false,
		topicSearchToolName:      false,
		"recall_query":           false,
		fetchToolName:            false,
		"":                       false,
	} {
		if got := IsTopicWriteTool(name); got != want {
			t.Errorf("IsTopicWriteTool(%q) = %v; want %v", name, got, want)
		}
	}
}
