package main

// Command-level tests for the `recall mcp-stdio` bridge (E1 Task gy,
// subtask t3.8ym.ak.gy.39; bug b.5ja), all in process. Scope:
//
//   - the flag surface and the start/exit posture through Execute, the
//     seam main_test.go / status_test.go drive: the subcommand is
//     registered, --mcp-port goes through the integer flag path and
//     defaults to DefaultMCPPort, and with stdin at EOF the bridge exits 0
//     at once whether or not anything listens on its port, having written
//     only its startup line (naming the endpoint) to stderr and nothing to
//     stdout;
//   - the availability posture over a live stdio session (b.5ja):
//     runMCPStdio serving pipes that stand in for os.Stdin and os.Stdout
//     (startStdioBridge), attached to an in-process stand-in for serve's
//     MCP surface (fakeResident) that the test takes down, brings up and
//     restarts on one port. initialize and tools/list (naming exactly the
//     tools of mcp.Tools) are answered with the resident down and dial
//     nothing; a tool call while it is down is the upstreamUnavailableText
//     tool error naming the endpoint; the bridge attaches, reattaches
//     across a restart and across an outage with no client reconnect;
//     concurrent calls across a restart share one fresh upstream session;
//     a JSON-RPC error the resident answers is passed through and keeps
//     the session; stderr holds one line per state transition, one
//     "cannot reach" per outage however many attempts fail;
//   - a dial that never finishes (b.5ja re-work), against fakeResident
//     holding the handshake and against legacyResident, a peer on the
//     2025-11-25 protocol whose session the go-sdk client opens a
//     standalone stream for inside its dial, holding that stream: a tool
//     call meanwhile is the unavailable tool error saying serve has not
//     answered yet, after upstreamCallDialWait and not the dial's cap;
//     closing stdin returns nil before the dial's own cap would have ended
//     it; a dial held past DefaultUpstreamConnectTimeout is never
//     repeated (one initialize), and a call after the cap says the
//     connection was not established within it;
//   - sessions lost moments after they attach (legacyResident ending each
//     session's stream, then answering 404 for it): the bridge redials
//     each after a backoff wait that keeps doubling, rather than at once,
//     and every request of every session, its standalone stream included,
//     carries the bridge's caller declaration;
//   - servedError's split between a JSON-RPC error the resident answered
//     (passed through) and the go-sdk's own connection states (a lost
//     session);
//   - sizes (b.f43), against fakeResident serving behind internal/mcp's
//     exported body check exactly as serve does. A tools/call whose
//     upstream request would exceed mcp.MaxRequestBytes is the
//     mcp.RequestTooLargeText tool error and is never forwarded, its
//     encoded size counting (escape-heavy arguments under the limit
//     decoded, over it encoded), even when its stdin frame is over the
//     go-sdk's line cap; the session then serves ordinary calls.
//     As the bridge's first call it contacts nothing: with the resident up
//     the resident sees no request at all, and with it down the call is
//     the size refusal, not the unavailable error, and no dial starts. A
//     forwarded call (about 15 MiB, escape-heavy, absent and raw
//     arguments, and a stdin frame over the go-sdk's line cap whose excess
//     is only in the inbound _meta the bridge drops) reaches the tool
//     byte for byte, and the bridge's measure of it is never less than
//     the body the resident received and exceeds it by no more than the
//     allowance upstreamRequestSize documents. On the measure itself, a
//     request of exactly the limit is forwarded and one byte more is
//     refused. A resident result larger than sdk.DefaultMaxEventSize
//     reaches the stdio client intact, and the upstream transport is
//     configured with mcp.MaxResponseEventBytes (go-sdk v1.8.0's
//     streamable client applies no event cap when MaxEventSize is zero,
//     despite documenting DefaultMaxEventSize as that case's cap, so only
//     the configuration check tells the explicit bound from none).
//
// Not here: the real binary against a real `recall serve` (boot order,
// serve restarts, exit status), cross-transport parity and the caller
// declaration's other cases (no declaration, redirects, a value refused
// at start) — test/acceptance/mcp_stdio_failure_test.go,
// mcp_stdio_test.go and mcp_stdio_transparency_test.go. Results per MCP
// protocol revision (resultType under 2026-07-28, b.tzh), the oversized-
// call refusal's labelling included — mcpstdio_protocol_test.go, which
// reuses launchStdioBridge and sizedArgs. Serve's own body check —
// internal/mcp/transport_test.go. A dial that completes after the bridge
// stopped is not provoked here: the dial's handshake runs on the bridge's
// run context, which stopping ends.
//
// The bridge's sdk.StdioTransport binds os.Stdin and os.Stdout, and
// closes os.Stdin when it is done, so every in-process run here swaps in
// fresh pipes: runBounded (which principal_flags_test.go and
// secrets_readers_test.go also drive mcp-stdio through) a stdin already
// at EOF, the stdio-session tests a stdin and stdout of their own. The
// swap is safe because these tests run sequentially: a top-level test in
// this package that calls t.Parallel resumes only after every sequential
// test has finished.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// pickClosedLoopbackPort binds a loopback TCP port, records it, then
// closes the listener — returning a port number that is (as of the
// close) free on 127.0.0.1. The bridge never dials it in these tests
// (no tool call is made), so it only has to name a port nothing serves.
func pickClosedLoopbackPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(mcp.LoopbackHost, "0"))
	if err != nil {
		t.Fatalf("pick loopback port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return port
}

// TestMCPStdio_SubcommandRegistered proves the bridge is wired into
// the root command: its own --help resolves (exit 0) and the usage
// text is the bridge's, mentioning the --mcp-port flag. A registration
// regression (dropped AddCommand) surfaces here as a non-zero exit /
// unknown-command error before any dial logic is reached.
func TestMCPStdio_SubcommandRegistered(t *testing.T) {
	isolate(t)

	code, stdout, stderr := run(t, "mcp-stdio", "--help")
	if code != 0 {
		t.Fatalf("mcp-stdio --help exit: got %d, want 0. stderr=%q", code, stderr)
	}
	combined := stdout + stderr
	if !strings.Contains(combined, "mcp-stdio") {
		t.Fatalf("mcp-stdio --help should name the subcommand, got %q", combined)
	}
	if !strings.Contains(combined, "--mcp-port") {
		t.Fatalf("mcp-stdio --help should document --mcp-port, got %q", combined)
	}
}

// TestMCPStdio_MCPPortRejectsGarbage proves --mcp-port goes through the
// normal pflag integer path: a non-integer value is rejected at parse
// time with a non-zero exit, before any dial is attempted. We assert
// on behavior (exit code + an error naming the flag) rather than the
// exact pflag wording so a pflag upgrade does not spuriously break it.
func TestMCPStdio_MCPPortRejectsGarbage(t *testing.T) {
	isolate(t)

	code, stdout, stderr := run(t, "mcp-stdio", "--mcp-port", "not-a-number")
	if code == 0 {
		t.Fatalf("garbage --mcp-port should exit non-zero, got 0. stdout=%q stderr=%q", stdout, stderr)
	}
	if !strings.Contains(stderr, "mcp-port") {
		t.Fatalf("parse error should name the mcp-port flag, got stderr=%q", stderr)
	}
}

// Substrings of the bridge's stderr lines, one per state it reports
// (mcpstdio.go's runMCPStdio and upstream.run). Each line starts with
// bridgeLogPrefix.
const (
	bridgeLogPrefix       = "recall mcp-stdio: "
	bridgeStartupText     = "serving MCP over stdin/stdout"
	bridgeCannotReachText = "cannot reach the recall MCP surface"
	bridgeAttachedText    = "attached to recall serve"
	bridgeReattachedText  = "reattached to recall serve"
	bridgeLostSessionText = "lost the recall serve session"
)

// bridgeNotAnsweredText is in the unavailable tool error a call gets
// when no dial attempt has finished yet (upstream.unavailable).
const bridgeNotAnsweredText = "it has not answered yet"

// TestMCPStdio_StdinEOFExitsZero pins the bridge's start and exit with
// no stdio client and no resident process (b.5ja): the bridge serves
// stdio at once rather than dialling first, so with stdin at EOF it exits
// 0 having written nothing to stdout (the MCP transport) and exactly its
// startup line to stderr, naming the endpoint built from --mcp-port, or
// from DefaultMCPPort when the flag is absent. Before b.5ja it dialled
// first and exited 1 on a refused dial.
//
// No tool call is made, so the bridge dials nothing: the default case
// never reaches whatever listens on DefaultMCPPort (a developer's live
// serve included), and needs that port neither free nor taken.
func TestMCPStdio_StdinEOFExitsZero(t *testing.T) {
	closed := pickClosedLoopbackPort(t)
	cases := []struct {
		name string
		args []string
		port int
	}{
		{"explicit --mcp-port, nothing listening", []string{"mcp-stdio", "--mcp-port", strconv.Itoa(closed)}, closed},
		{"default port", []string{"mcp-stdio"}, DefaultMCPPort},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			got := runBridgeAtEOF(t, tc.args...)
			if got.code != 0 {
				t.Fatalf("exit code %d, want 0: stdin at EOF is the stdio client disconnecting. stderr=%q", got.code, got.stderr)
			}
			if got.stdout != "" {
				t.Errorf("stdout = %q, want empty (stdout is the MCP transport)", got.stdout)
			}
			lines := strings.Split(strings.TrimSuffix(got.stderr, "\n"), "\n")
			endpoint := net.JoinHostPort(mcp.LoopbackHost, strconv.Itoa(tc.port))
			if len(lines) != 1 || !strings.Contains(lines[0], bridgeStartupText) || !strings.Contains(lines[0], endpoint) {
				t.Errorf("stderr = %q, want exactly the startup line (%q) naming %s", got.stderr, bridgeStartupText, endpoint)
			}
		})
	}
}

// bridgeRun is the outcome of one in-process run of the bridge through
// Execute.
type bridgeRun struct {
	code int
	// stdout is everything written to Execute's stdout writer and to
	// os.Stdout, which the bridge's stdio transport binds.
	stdout string
	stderr string
}

// runBridgeAtEOF runs Execute (bounded, runBounded, so with stdin at
// EOF) with os.Stdout captured.
func runBridgeAtEOF(t *testing.T, args ...string) bridgeRun {
	t.Helper()
	pipes := swapStdio(t)
	code, stdout, stderr := runBounded(t, args...)
	if err := pipes.stdoutW.Close(); err != nil {
		t.Fatalf("close the bridge's stdout: %v", err)
	}
	transport, err := io.ReadAll(pipes.stdoutR)
	if err != nil {
		t.Fatalf("read the bridge's stdout: %v", err)
	}
	return bridgeRun{code: code, stdout: stdout + string(transport), stderr: stderr}
}

// runBounded drives Execute in a goroutine, with os.Stdin a fresh pipe
// already at EOF (an in-process `recall mcp-stdio` serves os.Stdin until
// EOF and then closes it, so each run needs its own), and fails the test
// if it does not return within a generous deadline. Every run returns in
// milliseconds; the deadline exists only so a bridge that keeps serving
// after its stdio client is gone (or a command that wrongly starts
// serving) fails loudly instead of stalling the suite.
func runBounded(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	if err := stdinW.Close(); err != nil {
		t.Fatalf("close the stdin pipe's write end: %v", err)
	}
	orig := os.Stdin
	os.Stdin = stdinR
	defer func() {
		os.Stdin = orig
		_ = stdinR.Close() // closed already when the bridge ran
	}()

	type result struct {
		code           int
		stdout, stderr string
	}
	done := make(chan result, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		code := Execute(args, &stdout, &stderr)
		done <- result{code, stdout.String(), stderr.String()}
	}()
	select {
	case r := <-done:
		return r.code, r.stdout, r.stderr
	case <-time.After(30 * time.Second):
		t.Fatalf("%v did not return within bound; it kept running with stdin at EOF", args)
		return 0, "", "" // unreachable
	}
}

// stdioPipes are the pipes swapStdio puts in place of os.Stdin and
// os.Stdout: the test writes the bridge's stdin through stdinW and reads
// its stdout from stdoutR.
type stdioPipes struct {
	stdinR, stdinW   *os.File
	stdoutR, stdoutW *os.File
}

// swapStdio replaces os.Stdin and os.Stdout with fresh pipes for the rest
// of the test and restores them, closing every pipe end, at cleanup. A
// cleanup that waits for the bridge must be registered after it, so it
// runs first. See the file comment for why the swap is safe.
func swapStdio(t *testing.T) stdioPipes {
	t.Helper()
	var p stdioPipes
	var err error
	if p.stdinR, p.stdinW, err = os.Pipe(); err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	if p.stdoutR, p.stdoutW, err = os.Pipe(); err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	origIn, origOut := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = p.stdinR, p.stdoutW
	t.Cleanup(func() {
		os.Stdin, os.Stdout = origIn, origOut
		for _, f := range []*os.File{p.stdinR, p.stdinW, p.stdoutR, p.stdoutW} {
			_ = f.Close() // some are closed already
		}
	})
	return p
}

// bridgeWaitDeadline bounds every wait of the stdio-session tests for an
// observable condition: a backstop far beyond what the bridge needs.
const bridgeWaitDeadline = time.Minute

// bridgeWaitPoll is how often a wait re-reads its condition.
const bridgeWaitPoll = 10 * time.Millisecond

// bridgeConcurrentCalls is how many tool calls the concurrency steps make
// at once.
const bridgeConcurrentCalls = 8

// outageDialRequests is how many cut dial requests an outage step waits
// for: at least two failed attempts, whether an attempt sends one request
// or two.
const outageDialRequests = 4

// waitBridge polls cond until it holds, failing the test at
// bridgeWaitDeadline with what it waited for.
func waitBridge(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(bridgeWaitDeadline)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s", bridgeWaitDeadline, what)
		}
		time.Sleep(bridgeWaitPoll)
	}
}

// The fake resident's tools. The bridge forwards a call by name without
// checking it against its own list, so the resident needs none of
// recall's tools.
const (
	// fakeResidentTool takes no arguments and answers with its instance's
	// generation (generationText).
	fakeResidentTool = "fake_resident_echo"
	// fakeResidentArgsTool takes any arguments, records them as it
	// received them (fakeResident.toolArgs) and answers like
	// fakeResidentTool.
	fakeResidentArgsTool = "fake_resident_args"
	// fakeResidentLargeTool answers with largeResultText, a result larger
	// than sdk.DefaultMaxEventSize.
	fakeResidentLargeTool = "fake_resident_large"
)

// largeResultText is fakeResidentLargeTool's answer: sdk.DefaultMaxEventSize
// bytes of text alone, so the event carrying it, envelope included, is
// larger than that constant.
func largeResultText() string { return strings.Repeat("a", sdk.DefaultMaxEventSize) }

// mcpSessionIDHeader carries a Streamable HTTP session's ID on every
// request after initialize, so a POST without it is part of a dial.
const mcpSessionIDHeader = "Mcp-Session-Id"

// fakeResident stands in for `recall serve`'s MCP surface in process: one
// loopback httptest server that holds its port for the whole test and
// whose answer the test switches.
//
//   - down: every request's connection is cut without an answer, as a
//     dead process would leave it, and every open connection is cut;
//   - up: an SDK MCP server serving the fakeResident* tools, the first two
//     answering with the instance's generation. It serves behind
//     internal/mcp's exported body check (mcp.CheckRequestSize) with the
//     SDK's own body limit disabled, as serve does, so it accepts and
//     refuses request bodies exactly as serve would. Each up is a new
//     instance that knows none of the earlier sessions, so up while up is
//     a restart: the old instance's sessions get 404, while the
//     connections stay open;
//   - hang: every request is held open until its client gives up.
//
// It counts every request (initialize included), the POSTs without a
// session ID it cut while down (each dial attempt sends one or two: the
// go-sdk client may probe with server/discover before initialize), and the
// sessions its instances completed (their initialized notifications). Of
// the requests that pass the body check it records the params of each
// initialize and the body size of each tools/call, and it records the raw
// arguments each fakeResidentArgsTool call received.
type fakeResident struct {
	srv  *httptest.Server
	port int

	mu         sync.Mutex
	handler    http.Handler // the instance answering; nil while down
	generation int
	hang       bool

	requests  atomic.Int64
	downDials atomic.Int64  // session-less POSTs cut while down
	sessions  atomic.Int64  // sessions completed while up
	held      chan struct{} // one value per request held in hang mode
	release   chan struct{} // closed at cleanup: every held request returns

	recMu     sync.Mutex
	inits     []json.RawMessage // params of each initialize
	callSizes []int             // body size of each tools/call
	args      []json.RawMessage // arguments of each fakeResidentArgsTool call
}

// startFakeResident starts a fake resident, down. Register it before the
// bridge so the bridge's cleanup (closing its sessions) runs first.
func startFakeResident(t *testing.T) *fakeResident {
	t.Helper()
	f := &fakeResident{held: make(chan struct{}, 64), release: make(chan struct{})}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(func() {
		close(f.release)
		f.srv.CloseClientConnections()
		f.srv.Close()
	})
	u, err := url.Parse(f.srv.URL)
	if err != nil {
		t.Fatalf("fake resident URL %q: %v", f.srv.URL, err)
	}
	if f.port, err = strconv.Atoi(u.Port()); err != nil {
		t.Fatalf("fake resident port %q: %v", u.Port(), err)
	}
	return f
}

func (f *fakeResident) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	opening := r.Method == http.MethodPost && r.Header.Get(mcpSessionIDHeader) == ""
	f.mu.Lock()
	h, hang := f.handler, f.hang
	f.mu.Unlock()
	switch {
	case hang:
		// Read the body first: the server notices its client going away,
		// and ends r's context, only once the body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case f.held <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-f.release:
		}
	case h == nil:
		if opening {
			f.downDials.Add(1)
		}
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		h.ServeHTTP(w, r)
	}
}

// up starts a new instance and returns its generation.
func (f *fakeResident) up() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.generation++
	gen := f.generation
	server := sdk.NewServer(&sdk.Implementation{Name: "fake-resident", Version: "1"}, &sdk.ServerOptions{
		InitializedHandler: func(context.Context, *sdk.InitializedRequest) { f.sessions.Add(1) },
	})
	sdk.AddTool(server, &sdk.Tool{Name: fakeResidentTool}, func(context.Context, *sdk.CallToolRequest, struct{}) (*sdk.CallToolResult, any, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: generationText(gen)}}}, nil, nil
	})
	anyArgs := &jsonschema.Schema{Type: "object"}
	server.AddTool(&sdk.Tool{Name: fakeResidentArgsTool, InputSchema: anyArgs}, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		f.recMu.Lock()
		f.args = append(f.args, slices.Clone(req.Params.Arguments))
		f.recMu.Unlock()
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: generationText(gen)}}}, nil
	})
	server.AddTool(&sdk.Tool{Name: fakeResidentLargeTool, InputSchema: anyArgs}, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: largeResultText()}}}, nil
	})
	sdkHandler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server },
		&sdk.StreamableHTTPOptions{MaxRequestBodyBytes: -1})
	f.handler = mcp.CheckRequestSize(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.record(r)
		sdkHandler.ServeHTTP(w, r)
	}))
	f.hang = false
	return gen
}

// record notes a request that passed the body check: the params of an
// initialize and the body size of a tools/call. It leaves r's body to be
// read again.
func (f *fakeResident) record(r *http.Request) {
	if r.Method != http.MethodPost || r.Body == nil {
		return
	}
	body, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		return
	}
	msg, err := jsonrpc.DecodeMessage(body)
	req, ok := msg.(*jsonrpc.Request)
	if err != nil || !ok {
		return
	}
	f.recMu.Lock()
	defer f.recMu.Unlock()
	switch req.Method {
	case "initialize":
		f.inits = append(f.inits, slices.Clone(req.Params))
	case "tools/call":
		f.callSizes = append(f.callSizes, len(body))
	}
}

// toolArgs returns the arguments of every fakeResidentArgsTool call so
// far, as the tool received them.
func (f *fakeResident) toolArgs() []json.RawMessage {
	f.recMu.Lock()
	defer f.recMu.Unlock()
	return slices.Clone(f.args)
}

// callBodySizes returns the body size of every tools/call so far.
func (f *fakeResident) callBodySizes() []int {
	f.recMu.Lock()
	defer f.recMu.Unlock()
	return slices.Clone(f.callSizes)
}

// initializeParams returns the params of every initialize so far.
func (f *fakeResident) initializeParams() []json.RawMessage {
	f.recMu.Lock()
	defer f.recMu.Unlock()
	return slices.Clone(f.inits)
}

// down takes the resident down and cuts every open connection.
func (f *fakeResident) down() {
	f.mu.Lock()
	f.handler, f.hang = nil, false
	f.mu.Unlock()
	f.srv.CloseClientConnections()
}

// assertSessions waits until the resident's instances have completed
// want sessions in all (an instance counts a session when its initialized
// notification is handled, which can trail the calls it served), then
// fails if they completed more.
func (f *fakeResident) assertSessions(t *testing.T, want int64, when string) {
	t.Helper()
	waitBridge(t, fmt.Sprintf("%d upstream session(s) %s", want, when), func() bool { return f.sessions.Load() >= want })
	if got := f.sessions.Load(); got != want {
		t.Errorf("the resident completed %d upstream session(s) %s; want %d", got, when, want)
	}
}

// hangRequests holds every request from now on open until its client
// gives up.
func (f *fakeResident) hangRequests() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hang = true
}

// generationText is the fake tool's answer from instance gen.
func generationText(gen int) string { return fmt.Sprintf("served by resident instance %d", gen) }

// legacyProtocolVersion is the protocol legacyResident negotiates: the
// go-sdk's latest version before 2026-07-28, the last under which the
// client opens a session's standalone stream (a GET) inside Connect and
// waits for its response headers.
const legacyProtocolVersion = "2025-11-25"

// legacyStreamAtOnce is an SSE event setting the client's reconnect delay
// to 1 ms, so a stream that ends after it is reopened at once.
const legacyStreamAtOnce = "retry: 1\n\n"

// legacyStream is what legacyResident does with a session's standalone
// stream.
type legacyStream int

const (
	// legacyStreamHeld holds every GET without an answer until its client
	// gives up, so the dial that opened it never finishes.
	legacyStreamHeld legacyStream = iota
	// legacyStreamFlaps answers a session's first GET with an event stream
	// that ends at once (legacyStreamAtOnce) and its later GETs with 404,
	// so the session is lost moments after it attached.
	legacyStreamFlaps
)

// legacyResident stands in for an MCP surface on legacyProtocolVersion
// (fakeResident's SDK server negotiates a later version, which has no
// standalone stream). It speaks JSON-RPC over HTTP itself, through the
// go-sdk's jsonrpc codec: server/discover is method-not-found, so the
// client falls back to initialize, which opens session s<N>; a
// notification is accepted, a tools/call answers legacyResidentText, any
// other call an empty result, and a DELETE is accepted. A GET is handled
// as stream says. It records when each initialize arrived and the
// mcp.PrincipalHeader values of every request, and signals each held GET
// on held.
type legacyResident struct {
	srv    *httptest.Server
	port   int
	stream legacyStream
	held   chan struct{} // one value per GET held (legacyStreamHeld)
	stop   chan struct{} // closed at cleanup: every held request returns

	mu         sync.Mutex
	inits      []time.Time    // arrival of each initialize, in order
	streams    map[string]int // GETs seen per session ID
	principals [][]string     // mcp.PrincipalHeader values of each request
}

// legacyResidentText is the answer of legacyResident's tools/call.
const legacyResidentText = "served by the legacy resident"

// startLegacyResident starts a legacyResident whose standalone streams
// behave as stream says. Register it before the bridge, like
// startFakeResident.
func startLegacyResident(t *testing.T, stream legacyStream) *legacyResident {
	t.Helper()
	f := &legacyResident{stream: stream, held: make(chan struct{}, 64), stop: make(chan struct{}), streams: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(func() {
		close(f.stop)
		f.srv.CloseClientConnections()
		f.srv.Close()
	})
	u, err := url.Parse(f.srv.URL)
	if err != nil {
		t.Fatalf("legacy resident URL %q: %v", f.srv.URL, err)
	}
	if f.port, err = strconv.Atoi(u.Port()); err != nil {
		t.Fatalf("legacy resident port %q: %v", u.Port(), err)
	}
	return f
}

func (f *legacyResident) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.principals = append(f.principals, r.Header.Values(mcp.PrincipalHeader))
	f.mu.Unlock()
	switch r.Method {
	case http.MethodPost:
		f.answer(w, r)
	case http.MethodGet:
		f.standalone(w, r)
	default: // DELETE
		w.WriteHeader(http.StatusOK)
	}
}

// answer answers one POSTed JSON-RPC message.
func (f *legacyResident) answer(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	msg, err := jsonrpc.DecodeMessage(body)
	req, ok := msg.(*jsonrpc.Request)
	if err != nil || !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !req.IsCall() {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	var result any = struct{}{}
	var rerr error
	switch req.Method {
	case "server/discover":
		rerr = &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "method not found"}
	case "initialize":
		f.mu.Lock()
		f.inits = append(f.inits, time.Now())
		w.Header().Set(mcpSessionIDHeader, "s"+strconv.Itoa(len(f.inits)))
		f.mu.Unlock()
		result = &sdk.InitializeResult{
			ProtocolVersion: legacyProtocolVersion,
			Capabilities:    &sdk.ServerCapabilities{Tools: &sdk.ToolCapabilities{}},
			ServerInfo:      &sdk.Implementation{Name: "legacy-resident", Version: "1"},
		}
	case "tools/call":
		result = &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: legacyResidentText}}}
	}
	raw, err := json.Marshal(result)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	out, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: req.ID, Result: raw, Error: rerr})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

// standalone handles a session's standalone stream as f.stream says.
func (f *legacyResident) standalone(w http.ResponseWriter, r *http.Request) {
	if f.stream == legacyStreamHeld {
		select {
		case f.held <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-f.stop:
		}
		return
	}
	session := r.Header.Get(mcpSessionIDHeader)
	f.mu.Lock()
	f.streams[session]++
	opened := f.streams[session]
	f.mu.Unlock()
	if opened > 1 {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, legacyStreamAtOnce)
}

// initializes returns when each initialize arrived, in order.
func (f *legacyResident) initializes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.inits)
}

// requestPrincipals returns the mcp.PrincipalHeader values of every
// request so far.
func (f *legacyResident) requestPrincipals() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.principals)
}

// stdioBridge is an in-process `recall mcp-stdio` — runMCPStdio — serving
// a stdio MCP client session over the pipes swapStdio put in place of
// os.Stdin and os.Stdout.
type stdioBridge struct {
	session *sdk.ClientSession
	pipes   stdioPipes
	stderr  *testkit.SafeBuffer
	done    chan struct{} // closed when runMCPStdio has returned
	err     error         // runMCPStdio's return, set before done closes
}

// startStdioBridge starts runMCPStdio against 127.0.0.1:port, declaring
// principal ("" declares nothing), and connects an SDK client to it
// (launchStdioBridge, then initialize). The client reads the bridge's
// stdout with no line cap, so a result larger than the go-sdk's default
// frame size (largeResultText) can be read.
func startStdioBridge(t *testing.T, port int, principal string) *stdioBridge {
	t.Helper()
	b := launchStdioBridge(t, port, principal)
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	client := sdk.NewClient(&sdk.Implementation{Name: "mcpstdio-test-client", Version: "1"}, nil)
	session, err := client.Connect(ctx, &sdk.IOTransport{Reader: b.pipes.stdoutR, Writer: b.pipes.stdinW, MaxLineLength: -1}, nil)
	if err != nil {
		t.Fatalf("initialize through the bridge: %v", err)
	}
	b.session = session
	return b
}

// launchStdioBridge starts runMCPStdio against 127.0.0.1:port, declaring
// principal ("" declares nothing), with no client: the caller speaks to it
// over b.pipes. At cleanup it closes the bridge's stdin and waits for
// runMCPStdio to return, then ends the client session if one was
// connected, before the stdio swap is undone.
func launchStdioBridge(t *testing.T, port int, principal string) *stdioBridge {
	t.Helper()
	b := &stdioBridge{pipes: swapStdio(t), stderr: &testkit.SafeBuffer{}, done: make(chan struct{})}
	go func() {
		b.err = runMCPStdio(context.Background(), port, principal, b.stderr)
		close(b.done)
	}()
	t.Cleanup(func() {
		_ = b.pipes.stdinW.Close()
		select {
		case <-b.done:
		case <-time.After(bridgeWaitDeadline):
			t.Errorf("runMCPStdio did not return within %s of its stdin closing", bridgeWaitDeadline)
		}
		// The client's reader sees EOF, which ends any call still waiting,
		// so closing the session does not wait for one.
		_ = b.pipes.stdoutW.Close()
		if b.session != nil {
			_ = b.session.Close()
		}
	})
	return b
}

// closeStdin closes the bridge's stdin, as a stdio client that goes away
// does, and returns what runMCPStdio then returned.
func (b *stdioBridge) closeStdin(t *testing.T) error {
	t.Helper()
	if err := b.pipes.stdinW.Close(); err != nil {
		t.Fatalf("close the bridge's stdin: %v", err)
	}
	select {
	case <-b.done:
		return b.err
	case <-time.After(bridgeWaitDeadline):
		t.Fatalf("runMCPStdio did not return within %s of its stdin closing", bridgeWaitDeadline)
		return nil
	}
}

// transitions returns the kind of every stderr line the bridge wrote
// (bridgeStartupText, bridgeCannotReachText, …), in order; a line of no
// known kind is returned whole.
func (b *stdioBridge) transitions() []string {
	var kinds []string
	for _, line := range strings.Split(strings.TrimSuffix(b.stderr.String(), "\n"), "\n") {
		if line == "" {
			continue
		}
		kind := line
		rest := strings.TrimPrefix(line, bridgeLogPrefix)
		for _, k := range []string{bridgeStartupText, bridgeCannotReachText, bridgeAttachedText, bridgeReattachedText, bridgeLostSessionText} {
			if strings.HasPrefix(rest, k) {
				kind = k
				break
			}
		}
		kinds = append(kinds, kind)
	}
	return kinds
}

// call makes one tools/call through the bridge, failing the test on a
// transport error: the bridge answers every call it forwards with a
// result unless the resident answered a JSON-RPC error.
func (b *stdioBridge) call(t *testing.T, name string) *sdk.CallToolResult {
	t.Helper()
	res, err := b.callErr(name)
	if err != nil {
		t.Fatalf("%s through the bridge: %v", name, err)
	}
	return res
}

func (b *stdioBridge) callErr(name string) (*sdk.CallToolResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	return b.session.CallTool(ctx, &sdk.CallToolParams{Name: name, Arguments: map[string]any{}})
}

// callParams makes one tools/call with params through the bridge, failing
// the test on a transport error.
func (b *stdioBridge) callParams(t *testing.T, params *sdk.CallToolParams) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	res, err := b.session.CallTool(ctx, params)
	if err != nil {
		t.Fatalf("%s through the bridge: %v", params.Name, err)
	}
	return res
}

// callConcurrently makes n fakeResidentTool calls at once and returns
// their results, failing the test on any transport error.
func (b *stdioBridge) callConcurrently(t *testing.T, n int) []*sdk.CallToolResult {
	t.Helper()
	results := make([]*sdk.CallToolResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { results[i], errs[i] = b.callErr(fakeResidentTool) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent calls through the bridge: %v", err)
	}
	return results
}

// callUntilServed calls fakeResidentTool until the resident answers,
// failing the test at bridgeWaitDeadline. Every answer before that must be
// the unavailable tool error: a call made just as the resident comes up
// can still meet a dial attempt that started while it was down.
func (b *stdioBridge) callUntilServed(t *testing.T, port, gen int) {
	t.Helper()
	deadline := time.Now().Add(bridgeWaitDeadline)
	for {
		res := b.call(t, fakeResidentTool)
		if !res.IsError {
			assertServedBy(t, res, gen)
			return
		}
		assertUnavailable(t, res, port)
		if time.Now().After(deadline) {
			t.Fatalf("no call was served within %s of the resident coming up", bridgeWaitDeadline)
		}
		time.Sleep(bridgeWaitPoll)
	}
}

// resultText concatenates a result's text content.
func resultText(res *sdk.CallToolResult) string {
	var sb strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}

// assertUnavailable fails unless res is the bridge's own tool error for
// a resident that does not answer: IsError, text beginning
// upstreamUnavailableText and naming the endpoint.
func assertUnavailable(t *testing.T, res *sdk.CallToolResult, port int) {
	t.Helper()
	text := resultText(res)
	endpoint := net.JoinHostPort(mcp.LoopbackHost, strconv.Itoa(port))
	if !res.IsError || !strings.HasPrefix(text, upstreamUnavailableText) || !strings.Contains(text, endpoint) {
		t.Errorf("result (is_error %v) = %q; want the %q tool error naming %s", res.IsError, text, upstreamUnavailableText, endpoint)
	}
}

// assertServedBy fails unless res is the fake tool's answer from
// instance gen.
func assertServedBy(t *testing.T, res *sdk.CallToolResult, gen int) {
	t.Helper()
	if text := resultText(res); res.IsError || text != generationText(gen) {
		t.Errorf("result (is_error %v) = %q; want %q", res.IsError, text, generationText(gen))
	}
}

// toolNamesOf returns the tools' names, sorted: the SDK server lists its
// tools by name.
func toolNamesOf(tools []*sdk.Tool) []string {
	names := make([]string, len(tools))
	for i, tool := range tools {
		names[i] = tool.Name
	}
	slices.Sort(names)
	return names
}

// TestMCPStdio_OutlivesResidentOutages is the in-process pin of b.5ja:
// one stdio session, never reconnected, through every state of the
// resident.
//
//   - Down at start: initialize and tools/list are answered, the list
//     names exactly the tools of mcp.Tools, and nothing is dialled. (That
//     each descriptor is byte for byte serve's own is pinned by
//     internal/mcp's TestToolset_ToolsIsWhatTheServerLists and, through
//     the real binary with serve down, by test/acceptance's
//     TestMCPStdioFailure_BootOrderAndRestart.) Concurrent calls are each
//     the unavailable tool error; while the dial fails again and again,
//     stderr says "cannot reach" once.
//   - Up: calls are served. A JSON-RPC error the resident answers (an
//     unknown tool) reaches the client as that error, and the session
//     survives it.
//   - Restarted: concurrent calls are all served by the new instance,
//     through one fresh upstream session.
//   - Down after attaching, then up: a call is the unavailable tool error,
//     then calls are served again.
//
// stderr then holds exactly the transitions, in order: startup, cannot
// reach, attached, lost, reattached, lost, cannot reach, reattached. On
// stdin's close runMCPStdio returns nil.
func TestMCPStdio_OutlivesResidentOutages(t *testing.T) {
	res := startFakeResident(t)
	b := startStdioBridge(t, res.port, "")

	listCtx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	listed, err := b.session.ListTools(listCtx, nil)
	cancel()
	if err != nil {
		t.Fatalf("tools/list through the bridge with the resident down: %v", err)
	}
	if got, want := toolNamesOf(listed.Tools), toolNamesOf(mcp.Tools()); len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("tools/list with the resident down names %v; want mcp.Tools %v", got, want)
	}
	if n := res.requests.Load(); n != 0 {
		t.Errorf("the resident saw %d request(s) before any tool call; want none (the bridge dials on the first call)", n)
	}

	// Down at start.
	for _, r := range b.callConcurrently(t, bridgeConcurrentCalls) {
		assertUnavailable(t, r, res.port)
	}
	waitBridge(t, "repeated dials while the resident is down", func() bool { return res.downDials.Load() >= outageDialRequests })
	waitBridge(t, "the cannot-reach line", func() bool { return strings.Contains(b.stderr.String(), bridgeCannotReachText) })
	if n := strings.Count(b.stderr.String(), bridgeCannotReachText); n != 1 {
		t.Errorf("stderr holds %d %q lines after %d cut dial requests; want 1 per outage:\n%s", n, bridgeCannotReachText, res.downDials.Load(), b.stderr.String())
	}

	// Up.
	gen := res.up()
	b.callUntilServed(t, res.port, gen)
	for _, r := range b.callConcurrently(t, bridgeConcurrentCalls) {
		assertServedBy(t, r, gen)
	}
	res.assertSessions(t, 1, "once the resident came up")
	missing := fakeResidentTool + "_missing"
	_, err = b.callErr(missing)
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInvalidParams || !strings.Contains(wire.Message, missing) {
		t.Errorf("unknown tool through the bridge: err = %v; want the resident's JSON-RPC invalid-params error naming %q", err, missing)
	}
	assertServedBy(t, b.call(t, fakeResidentTool), gen)
	res.assertSessions(t, 1, "after the resident answered a JSON-RPC error (the session survives it)")

	// Restarted.
	gen = res.up()
	for _, r := range b.callConcurrently(t, bridgeConcurrentCalls) {
		assertServedBy(t, r, gen)
	}
	res.assertSessions(t, 2, fmt.Sprintf("after %d concurrent calls across a restart", bridgeConcurrentCalls))

	// Down after attaching, then up.
	res.down()
	assertUnavailable(t, b.call(t, fakeResidentTool), res.port)
	dials := res.downDials.Load()
	waitBridge(t, "repeated dials while the resident is down again", func() bool { return res.downDials.Load() >= dials+outageDialRequests })
	gen = res.up()
	b.callUntilServed(t, res.port, gen)

	want := []string{
		bridgeStartupText, bridgeCannotReachText, bridgeAttachedText,
		bridgeLostSessionText, bridgeReattachedText,
		bridgeLostSessionText, bridgeCannotReachText, bridgeReattachedText,
	}
	waitBridge(t, "every transition on stderr", func() bool { return len(b.transitions()) >= len(want) })
	if got := b.transitions(); !slices.Equal(got, want) {
		t.Errorf("stderr transitions = %q; want %q\n--- stderr ---\n%s", got, want, b.stderr.String())
	}
	if err := b.closeStdin(t); err != nil {
		t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
	}
}

// TestMCPStdio_StdinCloseEndsHeldDial pins the bridge against a dial
// that never finishes: a resident that holds the handshake open (a
// process that accepts but never answers), and one that answers the
// handshake but holds the session's standalone stream, which the go-sdk
// waits for inside Connect on a context nothing the bridge holds can end.
// Before b.5ja's re-work the latter wedged the dial loop, and the bridge
// never exited after its stdin closed.
//
// While the dial is held, a tool call is the unavailable tool error
// saying the resident has not answered yet: the call gave up at
// upstreamCallDialWait, not at the dial's DefaultUpstreamConnectTimeout,
// whose failure the text would name instead. Closing stdin then returns
// nil before that cap. The cap is counted from before the tool call, so
// the dial's own cap, which starts with the dial, always ends later: a
// bridge that waited the dial out, or let the call wait for it, fails.
func TestMCPStdio_StdinCloseEndsHeldDial(t *testing.T) {
	cases := []struct {
		name string
		// start starts a resident that holds the dial, returning its port
		// and a channel that receives once per request it holds.
		start func(t *testing.T) (port int, held <-chan struct{})
	}{
		{"handshake held", func(t *testing.T) (int, <-chan struct{}) {
			res := startFakeResident(t)
			res.hangRequests()
			return res.port, res.held
		}},
		{"standalone stream held", func(t *testing.T) (int, <-chan struct{}) {
			res := startLegacyResident(t, legacyStreamHeld)
			return res.port, res.held
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			port, held := tc.start(t)
			b := startStdioBridge(t, port, "")

			capped := time.Now().Add(DefaultUpstreamConnectTimeout)
			answered := make(chan *sdk.CallToolResult, 1)
			go func() {
				res, _ := b.callErr(fakeResidentTool) // nil on a transport error
				answered <- res
			}()
			select {
			case <-held:
			case <-time.After(bridgeWaitDeadline):
				t.Fatalf("no dial reached the resident within %s of a tool call", bridgeWaitDeadline)
			}
			select {
			case res := <-answered:
				if res == nil {
					t.Fatalf("the tool call made while the dial was held got a transport error; want the unavailable tool error")
				}
				assertUnavailable(t, res, port)
				if text := resultText(res); !strings.Contains(text, bridgeNotAnsweredText) {
					t.Errorf("result %q does not say %q; the call waited for the held dial's own cap", text, bridgeNotAnsweredText)
				}
			case <-time.After(bridgeWaitDeadline):
				t.Fatalf("the tool call made while the dial was held did not return within %s", bridgeWaitDeadline)
			}

			if err := b.closeStdin(t); err != nil {
				t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
			}
			if time.Now().After(capped) {
				t.Errorf("runMCPStdio returned only after the held dial's own %s cap, counted from before the tool call; the call or the exit waited the dial out", DefaultUpstreamConnectTimeout)
			}
		})
	}
}

// TestMCPStdio_HeldDialNeverRepeated pins a dial held past its cap
// (legacyResident holding the standalone stream): once
// DefaultUpstreamConnectTimeout has passed, which stderr's "cannot reach"
// line marks, the attempt has failed, yet the next attempt waits for that
// same dial rather than opening another connection, so the resident sees
// one initialize. A tool call then says the connection was not
// established within the cap (errDialTimedOut).
func TestMCPStdio_HeldDialNeverRepeated(t *testing.T) {
	res := startLegacyResident(t, legacyStreamHeld)
	b := startStdioBridge(t, res.port, "")

	assertUnavailable(t, b.call(t, fakeResidentTool), res.port)
	waitBridge(t, "the cannot-reach line of the held dial's cap", func() bool {
		return strings.Contains(b.stderr.String(), bridgeCannotReachText)
	})
	after := b.call(t, fakeResidentTool)
	assertUnavailable(t, after, res.port)
	if text := resultText(after); !strings.Contains(text, errDialTimedOut.Error()) {
		t.Errorf("result after the cap %q does not say %q", text, errDialTimedOut.Error())
	}
	if n := len(res.initializes()); n != 1 {
		t.Errorf("the resident saw %d initialize requests; want 1 (the held dial is waited for, never repeated)", n)
	}
	if err := b.closeStdin(t); err != nil {
		t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
	}
}

// shortSessionGaps is how many gaps between initializes
// TestMCPStdio_ShortLivedSessionsBackOff checks, from the third on.
const shortSessionGaps = 2

// TestMCPStdio_ShortLivedSessionsBackOff pins the redial of sessions lost
// soon after they attach (legacyResident flapping each session's
// standalone stream, so each is lost moments after it attaches, with no
// tool call in flight): a session that lasted less than
// upstreamRetryMaxDelay is redialled only after the backoff wait, which
// doubles each time, so the n-th gap between initializes is at least
// upstreamRetryMinDelay doubled n-1 times. A tool call can cut a wait
// short, and the one call that starts the dial loop (two attempts at
// most) can cut the first two, so the bound is checked from the third gap
// on. Load only lengthens a gap. Before b.5ja's re-work every attach reset
// the wait, and each lost session was redialled after
// upstreamRetryMinDelay.
//
// The bridge declares a caller, and every request of every session, the
// standalone stream's GETs included, carries it.
func TestMCPStdio_ShortLivedSessionsBackOff(t *testing.T) {
	res := startLegacyResident(t, legacyStreamFlaps)
	b := startStdioBridge(t, res.port, testkit.ContractPosterID)

	// Starts the dial loop; served or not, depending on how soon the
	// session it lands on is lost.
	if _, err := b.callErr(fakeResidentTool); err != nil {
		t.Fatalf("tool call through the bridge: %v", err)
	}
	want := 2 + shortSessionGaps + 1
	waitBridge(t, fmt.Sprintf("%d initializes", want), func() bool { return len(res.initializes()) >= want })
	inits := res.initializes()
	for n := 3; n < 3+shortSessionGaps; n++ {
		least := min(upstreamRetryMinDelay<<(n-1), upstreamRetryMaxDelay)
		if gap := inits[n].Sub(inits[n-1]); gap < least {
			t.Errorf("gap %d between initializes = %s; want at least %s (the backoff doubles)", n, gap, least)
		}
	}
	if err := b.closeStdin(t); err != nil {
		t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
	}

	for i, values := range res.requestPrincipals() {
		if len(values) != 1 || values[0] != testkit.ContractPosterID {
			t.Errorf("request %d carries %d %s value(s), first equal to the declaration: %v; want the declaration once",
				i, len(values), mcp.PrincipalHeader, len(values) > 0 && values[0] == testkit.ContractPosterID)
		}
	}
}

// TestMCPStdio_ServedErrorSplitsAnswersFromConnectionStates pins
// servedError: a JSON-RPC error object the resident answered is returned
// bare (so the bridge passes it through unchanged) however the SDK wrapped
// it, and every other failure is nil, which the bridge treats as a lost
// session — the go-sdk's own connection states (its jsonrpc2 codes -32003
// client closing, -32004 server closing and -32005 rejected by transport,
// written out here so a wrong constant in the bridge fails), a missing
// session, a transport error, and a call on a closed session.
func TestMCPStdio_ServedErrorSplitsAnswersFromConnectionStates(t *testing.T) {
	served := &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "unknown tool", Data: json.RawMessage(`"detail"`)}
	sdkState := func(code int64) *jsonrpc.Error { return &jsonrpc.Error{Code: code, Message: "sdk connection state"} }

	cases := []struct {
		name string
		err  error
		want *jsonrpc.Error
	}{
		{"served error as is", served, served},
		{"served error wrapped by CallTool", fmt.Errorf("calling %q: %w", "tools/call", served), served},
		{"served error in a non-2xx answer", fmt.Errorf("POST: %w: %w: %v", served, sdkState(-32005), http.StatusText(http.StatusBadRequest)), served},
		{"client closing", fmt.Errorf("calling %q: %w", "tools/call", sdkState(-32003)), nil},
		{"server closing", sdkState(-32004), nil},
		{"rejected by transport (a 503)", fmt.Errorf("%w: POST: %v", sdkState(-32005), http.StatusText(http.StatusServiceUnavailable)), nil},
		{"session missing (a 404)", fmt.Errorf("POST: failed to connect: %w", sdk.ErrSessionMissing), nil},
		{"connection closed", sdk.ErrConnectionClosed, nil},
		{"transport error", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, nil},
		{"call on a closed session", closedSessionCallError(t), nil},
		{"no error", nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := servedError(tc.err); got != tc.want {
				t.Errorf("servedError(%v) = %v; want %v", tc.err, got, tc.want)
			}
		})
	}
}

// closedSessionCallError returns the error the go-sdk gives a tools/call
// made on a client session that has been closed.
func closedSessionCallError(t *testing.T) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	ct, st := sdk.NewInMemoryTransports()
	server := sdk.NewServer(&sdk.Implementation{Name: "closed-session-server", Version: "1"}, nil)
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("connect in-memory server: %v", err)
	}
	defer ss.Close()
	cs, err := sdk.NewClient(&sdk.Implementation{Name: "closed-session-client", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("connect in-memory client: %v", err)
	}
	_ = cs.Close()
	_, err = cs.CallTool(ctx, &sdk.CallToolParams{Name: fakeResidentTool})
	if err == nil {
		t.Fatalf("a call on a closed session returned no error")
	}
	return err
}

// sizedArgKey is the one argument sizedArgs's arguments carry.
const sizedArgKey = "text"

// sizedText is the text sizedArgs pads its argument with.
type sizedText int

const (
	// sizedASCII pads with plain ASCII: one encoded byte per decoded byte.
	sizedASCII sizedText = iota
	// sizedEscaped pads with a control character, which JSON encodes as a
	// \u escape: several encoded bytes per decoded byte.
	sizedEscaped
)

// sizedEscapedUnit is the character sizedEscaped pads with.
const sizedEscapedUnit = "\x01"

// sizedArgs is the one builder of the large tools/call arguments these
// tests send: the raw arguments of a call of name whose upstream request,
// as the bridge measures it (upstreamRequestSize), is exactly size bytes,
// and the decoded length of their text. The arguments are one string
// (sizedArgKey) of kind's text, built from Go values and encoded compact,
// so the bridge receives them byte for byte as returned. Every size passed
// in is derived from internal/mcp's exported limit.
func sizedArgs(t *testing.T, name string, kind sizedText, size int) (json.RawMessage, int) {
	t.Helper()
	build := func(text string) json.RawMessage {
		raw, err := json.Marshal(map[string]string{sizedArgKey: text})
		if err != nil {
			t.Fatalf("encode sized arguments: %v", err)
		}
		return raw
	}
	measure := func(args json.RawMessage) int {
		n, err := upstreamRequestSize(name, args)
		if err != nil {
			t.Fatalf("upstreamRequestSize: %v", err)
		}
		return n
	}
	need := size - measure(build(""))
	if need < 0 {
		t.Fatalf("sized arguments of %d bytes: smaller than a call with an empty text", size)
	}
	unit := "a"
	if kind == sizedEscaped {
		unit = sizedEscapedUnit
	}
	unitBytes := len(build(unit)) - len(build(""))
	text := strings.Repeat(unit, need/unitBytes) + strings.Repeat("a", need%unitBytes)
	args := build(text)
	if got := measure(args); got != size {
		t.Fatalf("sized arguments measure %d bytes; want %d", got, size)
	}
	return args, len(text)
}

// paddedFrameMeta is inbound _meta that on its own makes a tools/call's
// stdin frame longer than the go-sdk's default line cap
// (sdk.DefaultMaxLineLength). The bridge drops inbound _meta, so none of
// it reaches the upstream request.
func paddedFrameMeta() sdk.Meta {
	return sdk.Meta{"b.f43/pad": strings.Repeat("a", sdk.DefaultMaxLineLength)}
}

// rawMixedArgs are small pre-encoded arguments of mixed JSON types: nested
// objects and arrays, numbers, booleans, null, multi-byte UTF-8 (encoded
// as is) and HTML-significant characters (which json.Marshal encodes as
// \u escapes, and the bridge relays as encoded).
func rawMixedArgs(t *testing.T) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"nested": map[string]any{"list": []any{1, 2.5, true, nil, "é ✓ <&>"}},
		"flag":   false,
	})
	if err != nil {
		t.Fatalf("encode mixed arguments: %v", err)
	}
	return raw
}

// argsParams is a fakeResidentArgsTool call with args (nil: none).
func argsParams(args json.RawMessage) *sdk.CallToolParams {
	p := &sdk.CallToolParams{Name: fakeResidentArgsTool}
	if args != nil {
		p.Arguments = args
	}
	return p
}

// assertTooLarge fails unless res is the bridge's oversized-call refusal:
// IsError, with one text content equal to mcp.RequestTooLargeText.
func assertTooLarge(t *testing.T, res *sdk.CallToolResult) {
	t.Helper()
	text, ok := "", len(res.Content) == 1
	if ok {
		var tc *sdk.TextContent
		tc, ok = res.Content[0].(*sdk.TextContent)
		if ok {
			text = tc.Text
		}
	}
	if !res.IsError || !ok || text != mcp.RequestTooLargeText {
		t.Errorf("result (is_error %v, %d content) = %q; want the one-text tool error %q",
			res.IsError, len(res.Content), resultText(res), mcp.RequestTooLargeText)
	}
}

// measureAllowance is how much upstreamRequestSize may exceed the body of
// a call the bridge forwards, by its own account: the widest request id in
// place of the session's (counted whole, a bound on the difference), plus
// the _meta a session on modernProtocolVersion adds to every request,
// which a session on an older revision does not send. The _meta is
// rebuilt from the client info and capabilities the bridge's upstream
// client declared in the latest initialize res recorded.
func measureAllowance(t *testing.T, res *fakeResident) int {
	t.Helper()
	inits := res.initializeParams()
	if len(inits) == 0 {
		t.Fatalf("the resident recorded no initialize from the bridge")
	}
	var declared struct {
		Capabilities json.RawMessage `json:"capabilities"`
		ClientInfo   json.RawMessage `json:"clientInfo"`
	}
	if err := json.Unmarshal(inits[len(inits)-1], &declared); err != nil {
		t.Fatalf("decode initialize params: %v", err)
	}
	member, err := json.Marshal(map[string]any{"_meta": map[string]any{
		sdk.MetaKeyProtocolVersion:    modernProtocolVersion,
		sdk.MetaKeyClientInfo:         declared.ClientInfo,
		sdk.MetaKeyClientCapabilities: declared.Capabilities,
	}})
	if err != nil {
		t.Fatalf("encode the session _meta: %v", err)
	}
	id, err := json.Marshal(widestRequestID.Raw())
	if err != nil {
		t.Fatalf("encode the widest request id: %v", err)
	}
	// member is {"_meta":{…}}; within params it is "_meta":{…} and the
	// comma separating it from the next member.
	return len(id) + len(member) - len("{}") + len(",")
}

// TestMCPStdio_OversizedCallRefusedNotForwarded pins the bridge's own size
// check on an attached session: a tools/call whose upstream request would
// exceed mcp.MaxRequestBytes is the mcp.RequestTooLargeText tool error and
// never reaches the resident (no tool call recorded, the session neither
// lost nor replaced). The encoded size is what counts: escape-heavy
// arguments whose text is under the limit decoded but whose upstream
// request is over it are refused. A call whose stdin frame is also longer
// than the go-sdk's default line cap gets the same refusal rather than
// ending the stdio connection (stdin frames are uncapped). The same
// session then serves an ordinary call.
func TestMCPStdio_OversizedCallRefusedNotForwarded(t *testing.T) {
	res := startFakeResident(t)
	gen := res.up()
	b := startStdioBridge(t, res.port, "")
	b.callUntilServed(t, res.port, gen)
	res.assertSessions(t, 1, "once attached")
	attached := []string{bridgeStartupText, bridgeAttachedText}
	waitBridge(t, "the attached line", func() bool { return len(b.transitions()) >= len(attached) })

	cases := []struct {
		name string
		kind sizedText
		meta sdk.Meta
	}{
		{"ASCII", sizedASCII, nil},
		{"escape-heavy, under the limit decoded", sizedEscaped, nil},
		{"stdin frame over the line cap", sizedASCII, paddedFrameMeta()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args, decoded := sizedArgs(t, fakeResidentArgsTool, tc.kind, mcp.MaxRequestBytes+1)
			if tc.kind == sizedEscaped && decoded >= mcp.MaxRequestBytes {
				t.Fatalf("escape-heavy text decodes to %d bytes; want under the %d-byte limit", decoded, mcp.MaxRequestBytes)
			}
			params := argsParams(args)
			params.Meta = tc.meta
			assertTooLarge(t, b.callParams(t, params))
			if n := len(res.toolArgs()); n != 0 {
				t.Errorf("the resident's tool received %d call(s); want none (an oversized call is not forwarded)", n)
			}
		})
	}

	ordinary, err := json.Marshal(map[string]string{sizedArgKey: "an ordinary call"})
	if err != nil {
		t.Fatalf("encode ordinary arguments: %v", err)
	}
	assertServedBy(t, b.callParams(t, argsParams(ordinary)), gen)
	if got := res.toolArgs(); len(got) != 1 || !bytes.Equal(got[0], ordinary) {
		t.Errorf("the resident's tool received %d call(s); want only the ordinary one, its arguments intact", len(got))
	}
	res.assertSessions(t, 1, "after the refusals (the session is kept)")
	if got := b.transitions(); !slices.Equal(got, attached) {
		t.Errorf("stderr transitions after the refusals = %q; want them unchanged from %q", got, attached)
	}
}

// TestMCPStdio_OversizedFirstCallNeverContactsServe pins the check's place
// before any session is acquired: an oversized call made as the bridge's
// first call is refused without contacting the resident. With the resident
// up it sees no request at all, not even an initialize. With it down the
// call is the size refusal, not the unavailable tool error, and no dial
// starts: the resident sees no request and stderr holds only the startup
// line, no "cannot reach".
func TestMCPStdio_OversizedFirstCallNeverContactsServe(t *testing.T) {
	for _, tc := range []struct {
		name string
		up   bool
	}{{"resident up", true}, {"resident down", false}} {
		t.Run(tc.name, func(t *testing.T) {
			res := startFakeResident(t)
			if tc.up {
				res.up()
			}
			b := startStdioBridge(t, res.port, "")
			args, _ := sizedArgs(t, fakeResidentArgsTool, sizedASCII, mcp.MaxRequestBytes+1)

			assertTooLarge(t, b.callParams(t, argsParams(args)))
			if n := res.requests.Load(); n != 0 {
				t.Errorf("the resident saw %d request(s) after an oversized first call; want none", n)
			}
			if err := b.closeStdin(t); err != nil {
				t.Errorf("runMCPStdio returned %v after its stdin closed; want nil (exit 0)", err)
			}
			if got := b.transitions(); !slices.Equal(got, []string{bridgeStartupText}) {
				t.Errorf("stderr transitions = %q; want only the startup line (no dial started)\n--- stderr ---\n%s", got, b.stderr.String())
			}
			if n := res.requests.Load(); n != 0 {
				t.Errorf("the resident saw %d request(s) by the bridge's exit; want none", n)
			}
		})
	}
}

// forwardedMargin is how far under mcp.MaxRequestBytes the largest
// forwarded call stays: a sixteenth of the limit, so that call is about
// 15 MiB.
const forwardedMargin = mcp.MaxRequestBytes / 16

// TestMCPStdio_ForwardedCallsIntactAndFullyMeasured pins the calls the
// bridge forwards. Each passes fakeResident's serve-identical body check
// and is answered by its tool, which receives the arguments byte for byte,
// and the bridge's measure of it (upstreamRequestSize) is never less than
// the body the resident received, exceeding it by no more than
// measureAllowance. One call's stdin frame is longer than the go-sdk's
// default line cap, its excess only in the inbound _meta the bridge drops:
// the bridge reads it (stdin frames are uncapped) and forwards it, since
// its upstream request is under the limit. A call with no arguments goes
// through upstream.callTool, as the bridge forwards one: the go-sdk stdio
// client always sends arguments.
func TestMCPStdio_ForwardedCallsIntactAndFullyMeasured(t *testing.T) {
	res := startFakeResident(t)
	gen := res.up()
	b := startStdioBridge(t, res.port, "")
	b.callUntilServed(t, res.port, gen)
	callUpstream := startUpstream(t, res.port)
	allowance := measureAllowance(t, res)

	nearLimit, _ := sizedArgs(t, fakeResidentArgsTool, sizedASCII, mcp.MaxRequestBytes-forwardedMargin)
	escaped, _ := sizedArgs(t, fakeResidentArgsTool, sizedEscaped, forwardedMargin)
	small, _ := sizedArgs(t, fakeResidentArgsTool, sizedASCII, forwardedMargin)
	cases := []struct {
		name string
		args json.RawMessage // nil: none
		meta sdk.Meta
	}{
		{"ASCII, about 15 MiB", nearLimit, nil},
		{"escape-heavy", escaped, nil},
		{"absent", nil, nil},
		{"raw mixed JSON", rawMixedArgs(t), nil},
		{"stdin frame over the line cap, excess in _meta", small, paddedFrameMeta()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls, bodies := len(res.toolArgs()), len(res.callBodySizes())
			if tc.args == nil {
				callUpstreamUntilServed(t, callUpstream, nil, res.port, gen)
			} else {
				params := argsParams(tc.args)
				params.Meta = tc.meta
				assertServedBy(t, b.callParams(t, params), gen)
			}

			got, sizes := res.toolArgs(), res.callBodySizes()
			if len(got) != calls+1 || len(sizes) != bodies+1 {
				t.Fatalf("the resident recorded %d tool call(s) and %d tools/call bod(ies); want one more of each than %d and %d",
					len(got), len(sizes), calls, bodies)
			}
			received := got[len(got)-1]
			if tc.args != nil && !bytes.Equal(received, tc.args) {
				t.Errorf("the tool received %d bytes of arguments, not the %d sent byte for byte", len(received), len(tc.args))
			}
			if tc.args == nil {
				var v any
				if len(received) > 0 && (json.Unmarshal(received, &v) != nil || v != nil) {
					t.Errorf("the tool received %d bytes of arguments; want none", len(received))
				}
			}

			body := sizes[len(sizes)-1]
			measured, err := upstreamRequestSize(fakeResidentArgsTool, tc.args)
			if err != nil {
				t.Fatalf("upstreamRequestSize: %v", err)
			}
			if measured < body || measured-body > allowance {
				t.Errorf("the bridge measures the call at %d bytes; the resident received %d; want at least that and at most %d more",
					measured, body, allowance)
			}
		})
	}
}

// TestMCPStdio_RequestSizeBoundary pins the limit on the bridge's measure,
// through upstream.callTool: a call whose upstream request measures
// exactly mcp.MaxRequestBytes is forwarded (and passes the resident's
// serve-identical body check), and one byte more is refused.
func TestMCPStdio_RequestSizeBoundary(t *testing.T) {
	res := startFakeResident(t)
	gen := res.up()
	call := startUpstream(t, res.port)

	at, _ := sizedArgs(t, fakeResidentArgsTool, sizedASCII, mcp.MaxRequestBytes)
	over, _ := sizedArgs(t, fakeResidentArgsTool, sizedASCII, mcp.MaxRequestBytes+1)

	assertTooLarge(t, call(t, over))
	if n := len(res.toolArgs()); n != 0 {
		t.Errorf("the resident's tool received %d call(s) after one byte over the limit; want none", n)
	}
	callUpstreamUntilServed(t, call, at, res.port, gen)
	got := res.toolArgs()
	if len(got) != 1 || !bytes.Equal(got[0], at) {
		t.Errorf("the resident's tool received %d call(s); want the one at the limit, its arguments intact", len(got))
	}
	if sizes := res.callBodySizes(); len(sizes) != 1 || sizes[0] > mcp.MaxRequestBytes {
		t.Errorf("tools/call bodies the resident received: %v; want one, of at most %d bytes", sizes, mcp.MaxRequestBytes)
	}
}

// upstreamCall makes one fakeResidentArgsTool call with args (nil: none)
// through upstream.callTool, failing the test on an error.
type upstreamCall func(t *testing.T, args json.RawMessage) *sdk.CallToolResult

// startUpstream starts the bridge's upstream (its dial loop and
// forwarding, without its stdio side) against the resident on port,
// stopped at cleanup, and returns a call through it.
func startUpstream(t *testing.T, port int) upstreamCall {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	up := newUpstream(ctx, loopbackMCPEndpoint(port), "", io.Discard)
	t.Cleanup(func() {
		cancel()
		up.stop()
	})
	return func(t *testing.T, args json.RawMessage) *sdk.CallToolResult {
		t.Helper()
		callCtx, done := context.WithTimeout(ctx, bridgeWaitDeadline)
		defer done()
		r, err := up.callTool(callCtx, fakeResidentArgsTool, args)
		if err != nil {
			t.Fatalf("callTool: %v", err)
		}
		return r
	}
}

// callUpstreamUntilServed calls with args until instance gen of the
// resident on port answers, failing the test at bridgeWaitDeadline. Every
// answer before that must be the unavailable tool error: the first call
// can come before the first dial has finished.
func callUpstreamUntilServed(t *testing.T, call upstreamCall, args json.RawMessage, port, gen int) {
	t.Helper()
	deadline := time.Now().Add(bridgeWaitDeadline)
	for {
		r := call(t, args)
		if !r.IsError {
			assertServedBy(t, r, gen)
			return
		}
		assertUnavailable(t, r, port)
		if time.Now().After(deadline) {
			t.Fatalf("no call was served within %s", bridgeWaitDeadline)
		}
		time.Sleep(bridgeWaitPoll)
	}
}

// TestMCPStdio_ResponseEventHeadroom pins the upstream response headroom:
// a resident result larger than sdk.DefaultMaxEventSize (largeResultText)
// reaches the stdio client intact through the bridge, and, white-box, the
// transport connectUpstream dials with is configured with
// mcp.MaxResponseEventBytes. The white-box check is the one that guards
// the configuration: go-sdk v1.8.0's streamable client applies no event
// cap at all when MaxEventSize is zero (its doc comment's 16 MiB default
// is applied only by the legacy SSE client), so the large result alone
// would pass without it. Nothing near that headroom is streamed; testkit
// pins its floor.
func TestMCPStdio_ResponseEventHeadroom(t *testing.T) {
	res := startFakeResident(t)
	gen := res.up()
	b := startStdioBridge(t, res.port, "")
	b.callUntilServed(t, res.port, gen)

	r := b.call(t, fakeResidentLargeTool)
	if text := resultText(r); r.IsError || text != largeResultText() {
		t.Errorf("result (is_error %v) of %d bytes; want the resident's %d-byte text intact",
			r.IsError, len(text), sdk.DefaultMaxEventSize)
	}

	ctx, cancel := context.WithTimeout(context.Background(), bridgeWaitDeadline)
	defer cancel()
	session, err := connectUpstream(ctx, loopbackMCPEndpoint(res.port), "")
	if err != nil {
		t.Fatalf("connectUpstream: %v", err)
	}
	defer session.Close()
	if got := upstreamMaxEventSize(t, session); got != mcp.MaxResponseEventBytes {
		t.Errorf("the upstream transport accepts events up to %d bytes; want mcp.MaxResponseEventBytes (%d)", got, mcp.MaxResponseEventBytes)
	}
}

// upstreamMaxEventSize reads, by reflection, the event-size bound of the
// streamable client connection under session: go-sdk v1.8.0's
// ClientSession.mcpConn, a *streamableClientConn whose maxEventSize the
// transport's MaxEventSize set. A go-sdk upgrade that moves either field
// fails here, naming it.
func upstreamMaxEventSize(t *testing.T, session *sdk.ClientSession) int {
	t.Helper()
	conn := reflect.ValueOf(session).Elem().FieldByName("mcpConn")
	if !conn.IsValid() || conn.Kind() != reflect.Interface || conn.IsNil() {
		t.Fatalf("sdk.ClientSession has no connection field mcpConn; update this check for the go-sdk in go.mod")
	}
	conn = conn.Elem()
	if conn.Kind() != reflect.Pointer || conn.Elem().Kind() != reflect.Struct {
		t.Fatalf("the session's connection is a %s; want a pointer to the streamable client connection", conn.Type())
	}
	size := conn.Elem().FieldByName("maxEventSize")
	if !size.IsValid() || !size.CanInt() {
		t.Fatalf("%s has no integer field maxEventSize; update this check for the go-sdk in go.mod", conn.Type())
	}
	return int(size.Int())
}
