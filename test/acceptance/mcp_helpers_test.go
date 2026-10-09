package acceptance

// Shared MCP-client-over-Streamable-HTTP helpers for the E10 Task 2
// MCP acceptance suites (t3.o7w.w7.kw.an — recall_query behavior;
// t3.o7w.w7.kw.y1 — recall_annotate behavior). Owned by tw-query.
//
// The helpers here layer on top of serve_lifecycle_test.go's binary
// harness (requireRecallBin / startReadyServe / prepareStateDir /
// mcpBaseURL). What they add:
//
//   - startMCPServe: launch `recall serve` against a testkit state
//     dir (with an --mcp-port startServe picks, testkit.PickServePort), wait
//     for the MCP surface to come up via the HTTP-level readiness
//     probe, sent only once serve holds the port (startReadyServe,
//     which relaunches serve on a fresh port if another process took
//     it), dial the MCP Streamable HTTP endpoint, hand back an
//     initialized *sdk.ClientSession, and register t.Cleanup that
//     closes the session and drains the subprocess. Every MCP test
//     uses this — the SDK client is not usable until the HTTP
//     transport is connected AND the initialize handshake has
//     succeeded, and Connect() drives both.
//
//   - callRecallQuery / callRecallAnnotate: thin wrappers around
//     sdk.ClientSession.CallTool that carry the tool's argument
//     shape as a generic map so the tests do not have to import the
//     server-side arg types (those live in an internal package).
//
//   - decodePage / textOf: decode the tool's TextContent JSON into
//     the shared core.Page shape. Per internal/mcp/render.go the
//     server writes byte-identical JSON into StructuredContent and
//     TextContent; we parse the text form so we exercise the
//     fallback path a minimal MCP client would take (and avoid a
//     second decode step out of `any`).
//
// The subprocess launch model is deliberate: the transport under
// test IS the Streamable HTTP listener wired inside the resident
// `recall serve` process (the SDK handler is mounted at the root
// path, so the MCP base URL is http://127.0.0.1:<mcp-port> with no
// path suffix). Building an in-process SDK server would sidestep
// exactly the code path the E10 Task 2 tickets pin.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// Tool-name literals for the registered recall tool set, mirroring
// internal/mcp's registration. Shared package-wide so no MCP acceptance
// test carries a bare tool-name literal (test-writing-guide: no
// hardcoded surface strings). These are the surface contract, not corpus
// literals. poster_surface_parity_test.go deliberately restates the
// poster names in its own SR-8.1 table, to pin them independently.
const (
	toolQuery      = "recall_query"
	toolStatus     = "recall_status"
	toolAnnotate   = "recall_annotate"
	toolPosterList = "recall_poster_list"
	toolPosterGet  = "recall_poster_get"
	// toolPosterLookup is the SR-8.6 name lookup.
	toolPosterLookup = "recall_poster_lookup"
	// toolPosterConversations and toolConversationMembers are the SR-8.7
	// membership reads.
	toolPosterConversations = "recall_poster_conversations"
	toolConversationMembers = "recall_conversation_members"
)

// mcpTest bundles the transport-layer artifacts each MCP test needs.
// Fields are exported so a test can, e.g., inspect the subprocess's
// buffered output on failure without another helper.
type mcpTest struct {
	StateDir string
	MCPPort  int
	MCPURL   string
	Session  *sdk.ClientSession
	Cmd      *exec.Cmd
	Output   *safeBuffer
}

// mcpClientDialTimeout bounds the HTTP dial and initialize handshake.
// The Streamable HTTP surface has already been proven reachable by
// waitForReadiness; this budget is the SDK-side round-trip.
const mcpClientDialTimeout = 5 * time.Second

// mcpSubprocessShutdown bounds how long we wait for the subprocess
// to exit during t.Cleanup after SIGTERM. Mirrors serveShutdownTimeout
// intent but a bit tighter — no in-flight work at cleanup time.
const mcpSubprocessShutdown = 15 * time.Second

// startMCPServe launches `recall serve` against a testkit-prepared
// state dir, waits for both surfaces to come up, dials the MCP
// Streamable HTTP endpoint via the SDK client transport, and runs
// the initialize handshake. The returned mcpTest carries the live
// *sdk.ClientSession plus enough context for a failure post-mortem.
// t.Cleanup tears down the session and the subprocess.
//
// startReadyServe picks the --mcp-port (testkit.PickServePort), waits until serve
// holds it and answers there, and returns both the port and its
// loopback base URL; startMCPServe threads those through the SDK dial,
// so the session always reaches this test's serve.
//
// The state dir is prepared via testkit.Load with h.Close() called
// before the subprocess starts so SQLite is not double-opened —
// matching the discipline in serve_lifecycle_test.go's
// prepareStateDir helper.
func startMCPServe(t *testing.T, opts ...testkit.Options) *mcpTest {
	t.Helper()
	return startMCPServeEnv(t, nil, opts...)
}

// startMCPServeEnv is startMCPServe with extra KEY=VALUE env strings threaded
// through startReadyServe into the `recall serve` subprocess (os/exec last-wins, so
// each entry overrides any same-key value in the sanitised serveEnv base). The
// invocation-log suites use it to launch a LOGGING-ON server
// (config.QueryLogEnvVar=config.QueryLogOn — the recorder rides the SR-7 query-
// log gate, so the pre-dispatch middleware is only installed when logging is
// on) and to set the SR-6.1 retention cap (config.InvocationLogCapEnvVar). Both
// are stripped from the base env by serveEnv(), so the value the caller passes
// is the only one the subprocess sees. Everything else — corpus load, readiness
// wait, SDK dial, and t.Cleanup teardown — is identical to startMCPServe.
func startMCPServeEnv(t *testing.T, extraEnv []string, opts ...testkit.Options) *mcpTest {
	t.Helper()
	h := testkit.Load(t, opts...)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	// Detached ctx: we drive shutdown deterministically in t.Cleanup
	// via SIGTERM rather than by parent-ctx cancel — the ctx-cancel
	// path in startServe would race the CallTool sequences.
	cmd, buf, mcpPort, mcpURL := startReadyServe(t, context.Background(), stateDir, extraEnv...)

	session, err := dialMCPHTTP(t, mcpURL)
	if err != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		t.Fatalf("dial MCP HTTP %q: %v\n--- subprocess output ---\n%s",
			mcpURL, err, buf.String())
	}

	mt := &mcpTest{
		StateDir: stateDir,
		MCPPort:  mcpPort,
		MCPURL:   mcpURL,
		Session:  session,
		Cmd:      cmd,
		Output:   buf,
	}
	t.Cleanup(func() { mt.teardown(t) })
	return mt
}

// teardown closes the SDK session (best-effort — a failed session
// close should not mask a genuine test error) and stops the
// subprocess (stopServe). Bounded by mcpSubprocessShutdown so a wedged
// server never hangs `go test`.
func (mt *mcpTest) teardown(t *testing.T) {
	t.Helper()
	if mt.Session != nil {
		_ = mt.Session.Close()
	}
	if mt.Cmd == nil || mt.Cmd.ProcessState != nil {
		return
	}
	if stopServe(mt.Cmd, mcpSubprocessShutdown) {
		t.Logf("mcp subprocess did not exit within %s; killed\n--- subprocess output ---\n%s",
			mcpSubprocessShutdown, mt.Output.String())
	}
}

// dialMCPHTTP dials the MCP Streamable HTTP endpoint via the SDK
// client's StreamableClientTransport and drives the initialize
// handshake against the subprocess's resolved loopback base URL
// (the SDK handler is mounted at the root path, so baseURL carries
// no path suffix). Returns a live *sdk.ClientSession; the session
// owns the HTTP transport teardown — there is no raw net.Conn to
// manage, so no t.Cleanup conn-close is needed here (the session
// Close happens in teardown). Mirrors testkit.DialMCPHTTP.
func dialMCPHTTP(t *testing.T, baseURL string) (*sdk.ClientSession, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), mcpClientDialTimeout)
	defer cancel()
	return testkit.DialMCPHTTP(ctx, baseURL)
}

// withDefaultMCPIntent returns args with the SR-5.2 fresh-query intent
// filled in from testkit.DefaultMCPIntent when — and only when — the map
// carries NEITHER an explicit intent NOR a cursor. The MCP recall_query
// handler REQUIRES a non-empty intent on every fresh (cursorless) call
// and REJECTS intent alongside a cursor, so this seam supplies one for
// the many raw-args acceptance callers that issue a fresh query without
// caring about the intent value, while leaving continuation calls (which
// carry a cursor) untouched. It never overwrites a caller-supplied
// intent, so the round-trip and rejection tests that set intent
// explicitly (including empty-string) keep full control. The default is
// the exported constant, so no test file types an intent literal
// (SR-10.1). Returns a fresh map so the caller's argument literal is not
// mutated in place.
func withDefaultMCPIntent(args map[string]any) map[string]any {
	out := make(map[string]any, len(args)+1)
	for k, v := range args {
		out[k] = v
	}
	_, hasIntent := out["intent"]
	_, hasCursor := out["cursor"]
	if !hasIntent && !hasCursor {
		out["intent"] = testkit.DefaultMCPIntent
	}
	return out
}

// callRecallQuery invokes the recall_query tool with the given
// argument map and returns the raw CallToolResult. Callers that
// expect success typically pass it through decodePage; error-flow
// callers assert on Result.IsError + Content directly.
//
// A fresh (cursorless) call that carries no explicit intent has
// testkit.DefaultMCPIntent substituted via withDefaultMCPIntent, since
// the handler requires intent on every fresh query (SR-5.2). Tests that
// need to drive the intent-required rejection path — a truly-absent,
// empty, or whitespace-only intent on a fresh query — call
// callRecallQueryRaw instead, which bypasses the substitution.
func callRecallQuery(t *testing.T, mt *mcpTest, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	return callRecallQueryRaw(t, mt, withDefaultMCPIntent(args))
}

// callRecallQueryRaw is callRecallQuery WITHOUT the default-intent
// substitution: it sends exactly the args map given. The SR-5.2
// intent-rejection cases (absent/empty/whitespace intent on a fresh
// query) must reach the handler with no intent supplied on their behalf,
// so they use this opt-out directly.
func callRecallQueryRaw(t *testing.T, mt *mcpTest, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := mt.Session.CallTool(ctx, &sdk.CallToolParams{
		Name:      toolQuery,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("recall_query CallTool: %v\n--- subprocess output ---\n%s",
			err, mt.Output.String())
	}
	return res
}

// callToolRaw invokes a named tool on a session and returns the raw
// result AND the transport-level error WITHOUT fatalling — the
// SR-9.4 counterpart to mcp_stdio_test.go's fatal-on-error callTool.
// It takes any *sdk.ClientSession (not an *mcpTest) so the one helper
// drives both the Streamable HTTP session and the stdio-bridge session,
// which is what the SR-8.3 cross-transport unknown-tool case needs. By
// surfacing the error rather than fatalling, callers can errors.As it
// into a *jsonrpc.Error and assert on the JSON-RPC code/message — the
// path a raw CallTool for an arbitrary (unregistered) tool name takes.
// First consumer is the epic t1.d9w.36 transparency test; epic
// t1.d9w.72 reuses it for the row-assertion tests.
//
// A call that gets the stdio bridge's own unavailable tool error
// (bridgeUnavailableText) is made again on the same session until serve
// answers it, for up to bridgeOutageDeadline: the bridge dials serve only
// from its first tool call on, and a call waits a few seconds at most for
// that dial (or for the redial after serve restarted), so on a loaded host
// a call can come back unavailable although serve is up. Such a call
// never reached serve, so calling again leaves no trace there. No
// Streamable HTTP answer carries that text. A test that expects the
// unavailable error uses callToolOnce.
func callToolRaw(t *testing.T, session *sdk.ClientSession, name string, args map[string]any) (*sdk.CallToolResult, error) {
	t.Helper()
	deadline := time.Now().Add(bridgeOutageDeadline)
	for {
		res, err := callToolOnce(session, name, args)
		if err != nil || res == nil || !res.IsError || !strings.HasPrefix(textOf(res), bridgeUnavailableText) || time.Now().After(deadline) {
			return res, err
		}
		time.Sleep(bridgePoll)
	}
}

// callToolOnce makes exactly one tools/call on session, bounded by
// toolCallTimeout, and returns its result and transport error.
func callToolOnce(session *sdk.ClientSession, name string, args map[string]any) (*sdk.CallToolResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), toolCallTimeout)
	defer cancel()
	return session.CallTool(ctx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
}

// decodePage extracts the JSON page envelope from a successful
// recall_query result. Reads the (first) TextContent block — the
// server renders StructuredContent and TextContent from the same
// json.MarshalIndent(page) call so either yields byte-identical
// bytes; parsing the text form covers the fallback path a minimal
// MCP client would take.
func decodePage(t *testing.T, res *sdk.CallToolResult) *core.Page {
	t.Helper()
	if res.IsError {
		t.Fatalf("recall_query returned IsError=true: %s", textOf(res))
	}
	body := textOf(res)
	if body == "" {
		t.Fatalf("recall_query: expected non-empty TextContent; got none")
	}
	var page core.Page
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Fatalf("decode page JSON: %v\n--- payload ---\n%s", err, body)
	}
	return &page
}

// textOf returns the concatenation of every TextContent block on
// the result. Both the success and error paths of recall_query
// emit a single TextContent; a future multi-block shape is handled
// gracefully rather than silently truncated.
func textOf(res *sdk.CallToolResult) string {
	var out string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out += tc.Text
		}
	}
	return out
}

// rawFramePOST (SR-9.4) sends caller-supplied JSON-RPC frame bytes to the MCP
// Streamable HTTP endpoint verbatim and returns the HTTP status code and the
// full response body. The SDK client will not emit a malformed frame, so the
// pre-dispatch rejection shapes (missing id, missing params, unknown method,
// unmarshalable tools/call params) can only be exercised through this raw path.
// The Accept header carries both JSON and SSE per the Streamable HTTP contract
// the readiness probe already uses, so the handler answers rather than 406-ing
// on content negotiation. Consumed by the pre-dispatch, dispatch, and
// wire-control subtasks so no MCP acceptance file hand-rolls an http.Client for
// raw frames.
func rawFramePOST(t *testing.T, baseURL string, frame []byte) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), toolCallTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, bytes.NewReader(frame))
	if err != nil {
		t.Fatalf("rawFramePOST: build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("rawFramePOST %q: %v", baseURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("rawFramePOST: read body: %v", err)
	}
	return resp.StatusCode, body
}

// jsonRPCError is the JSON-RPC error object (code/message/data) extracted from a
// response body by extractJSONRPCError. Data is left as raw JSON so a caller
// that cares about the error's structured payload can decode it against its own
// shape, while the common code/message assertions need no further unmarshalling.
type jsonRPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

// extractJSONRPCError (SR-9.4) pulls the JSON-RPC error object out of a response
// body and reports whether one was present. It parses both framings the
// Streamable HTTP transport may use: a bare JSON-RPC response object, and a
// text/event-stream body whose data: lines each carry one JSON-RPC frame (the
// SDK answers a POST with an SSE stream when the client accepts one). found is
// false when the body carries no error member — a successful result, or a body
// that is neither shape — so a caller can assert "no error object" without
// distinguishing the two. The dispatch and wire-control subtasks compare error
// objects (code/message/data) across a logging-on and a logging-off server
// through this one extractor rather than re-deriving the framing per file.
func extractJSONRPCError(t *testing.T, body []byte) (jsonRPCError, bool) {
	t.Helper()
	// envelope models just the error member of a JSON-RPC response frame; the
	// result/id members are irrelevant to error extraction.
	type envelope struct {
		Error *jsonRPCError `json:"error"`
	}
	tryParse := func(b []byte) (jsonRPCError, bool) {
		var env envelope
		if err := json.Unmarshal(b, &env); err != nil || env.Error == nil {
			return jsonRPCError{}, false
		}
		return *env.Error, true
	}
	// Bare JSON-RPC object first.
	if e, ok := tryParse(body); ok {
		return e, true
	}
	// SSE framing: scan data: lines, each a JSON-RPC frame. Return the first
	// carrying an error member.
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		const dataPrefix = "data:"
		if !bytes.HasPrefix(line, []byte(dataPrefix)) {
			continue
		}
		payload := bytes.TrimSpace(line[len(dataPrefix):])
		if e, ok := tryParse(payload); ok {
			return e, true
		}
	}
	return jsonRPCError{}, false
}
