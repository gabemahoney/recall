package main

// `recall mcp-stdio` binding. This file
// is the stdio side of the MCP surface: a bridge subcommand that
// re-serves a running `recall serve` process's loopback HTTP MCP
// endpoint over its own stdin/stdout, so a standard stdio MCP client
// (e.g. a `claude -p --mcp-config` command entry) drives the recall
// tools against live resident state.
//
// # No tool logic here
//
// This bridge carries no recall tool logic. It advertises the
// tool set internal/mcp's Tools returns — the very descriptors serve
// registers, compiled into this same binary — so its tools/list is
// byte-identical to serve's and is answered even while serve is down.
// Those registrations answer ONLY the initialize handshake (or, for a
// 2026-07-28 client, which sends no initialize, server/discover) and
// tools/list; they never gate tools/call.
//
// tools/call is forwarded by a receiving middleware on the local
// server (AddReceivingMiddleware), NOT by the per-tool handler. The
// middleware intercepts every tools/call OUTERMOST — before the SDK's
// per-method dispatch and before the local Server.callTool "unknown
// tool" rejection — and relays the attempted Name and verbatim raw
// Arguments upstream over the current upstream session, returning the
// upstream result unchanged (but for the resultType a 2026-07-28 caller
// needs, see "Protocol revisions"). Consequently a hallucinated tool name is
// forwarded to the resident process (which owns the authoritative
// unknown-tool error) rather than being rejected bridge-local,
// and no local schema validation runs for tools/call. Apart from an
// oversized call, which the middleware refuses itself (see "Sizes"), the
// shapes the bridge rejects locally without forwarding are exactly the
// pre-dispatch shapes the SDK screens before the middleware runs:
// malformed frames, unknown JSON-RPC methods, tools/call params that
// fail to unmarshal, and, from a legacy client, calls before
// initialize. A 2026-07-28 client sends no initialize, so none of its
// calls is refused for that; the SDK instead refuses one whose _meta
// names a revision it does not support or carries missing or invalid
// client capabilities or invalid client info. There is no
// hardcoded tool-name list. The SDK client/server pair owns the wire on
// both sides; an HTTP response-body tap retains the raw result before
// the client's typed decoder can round any JSON numbers.
//
// # Accepted deviations
//
//   - tools/list is this binary's own list (mcp.Tools), never asked of
//     the resident process, and is static. A resident process
//     running a different build may accept a different set. The bridge
//     never rejects a tool by name, so the resident process stays the
//     authority on tool names and arguments; the bridge answers a call
//     itself only for reasons unrelated to the tool it names (serve
//     unreachable, or the request over serve's size limit).
//   - the stdio client's initialize handshake is answered by the
//     local server, so serverInfo/capabilities are the bridge's, not
//     upstream's. Parity binds tool results only.
//   - the forwarding middleware drops req.Params.Meta (the inbound
//     stdio _meta) when relaying tools/call upstream; only Name and
//     Arguments cross. The go-sdk v1.8.0 stateful HTTP server rejects
//     a tools/call whose _meta carries a protocolVersion >= 2026-07-28
//     that does not match the version it negotiated for the upstream
//     session; dropping Meta lets the upstream session use its own
//     negotiated version rather than one leaked in from the stdio
//     client's handshake. Tool arguments and results are unaffected.
//   - while no resident process answers, tools/call gets a bridge-local
//     result (see "Availability posture"), not a forwarded one.
//   - a tools/call whose upstream request would exceed serve's request
//     limit gets a bridge-local result, the mcp.RequestTooLargeText tool
//     error, and is not forwarded (see "Sizes").
//   - a tools/call made under protocol revision 2026-07-28 or later gets
//     the forwarded (or bridge-local) result with resultType "complete"
//     added (see "Protocol revisions"). That is the only change the
//     bridge makes; after the middleware returns, the SDK
//     (ServerSession.handle) also adds
//     _meta["io.modelcontextprotocol/serverInfo"] naming the bridge
//     ({"name":"recall-mcp-stdio","version":"1"}), as it does to every
//     result it serves under that revision, unless that key is already
//     there.
//
// # Protocol revisions
//
// The local server is the go-sdk's, so the bridge is dual-era: it answers
// a legacy client's initialize (negotiating 2025-11-25 or older, whatever
// the client asks for), and a modern client's server/discover and
// requests carrying their revision in _meta (2026-07-28). The stdio
// transport serves every revision the SDK supports, so server/discover
// advertises 2026-07-28, and a client that speaks it (Claude Code 2.1.291
// does) makes every request under 2026-07-28.
//
// Revision 2026-07-28 requires resultType on every result. Under it the
// SDK labels every result the bridge's local server builds (server/discover,
// tools/list), but a tools/call result only inside its Server.callTool,
// which the forwarding middleware bypasses (go-sdk issue #1225, fixed on
// the SDK's main branch after v1.8.0, unreleased). The upstream session is
// never on 2026-07-28 either: serve's stateful Streamable HTTP handler
// rejects that revision, so the dial falls back to initialize and the
// resident's results carry no resultType. So the middleware labels the
// result itself: a tools/call whose _meta names revision
// modernProtocolVersion or later — the rule the SDK uses to serve a request
// under that revision — gets resultType "complete", which every recall tool
// result is (no recall tool asks the client for input). The labelled
// results are the forwarded result and the bridge's own two: the
// unavailable result and the oversized-call refusal. A legacy request's
// result retains every field and numeric value from serve, and
// the bridge's own results carry no resultType.
//
// # Availability posture
//
// The bridge never exits because the resident process is unreachable:
// not at start, not mid-session, not after any deadline. A stdio MCP
// client does not restart a server that exits, so a bridge started
// before `recall serve` (at boot, say), or one whose serve restarts,
// must outlive the outage. The bridge exits only when the stdio client
// disconnects (stdin closes) or its context ends — and, before anything
// starts, when the declared caller cannot be sent (see below).
//
// Stdio serving starts at once: initialize and tools/list are answered
// locally whatever the resident process's state. The upstream is dialled
// lazily: the first tools/call within serve's request limit (an oversized
// one starts no dial, see below) starts a background dial loop
// (upstream.run), which then runs until the bridge stops. It attaches to
// the resident process, each attempt bounded by
// DefaultUpstreamConnectTimeout, retrying with capped exponential
// backoff (upstreamRetryMinDelay doubling up to upstreamRetryMaxDelay)
// until one succeeds. An attached session is lost when its Wait returns
// or when a forwarded call fails at the connection level — anything but
// a JSON-RPC error object the resident process itself answered with, or
// the stdio caller's own cancellation. The loss of a session that stayed
// attached for upstreamRetryMaxDelay or longer is redialled at once, so a
// serve restart is invisible to the stdio client, which never has to
// reconnect. A session lost sooner is redialled only after the backoff
// wait, which keeps growing, so a resident process that drops every
// session soon after accepting it is not redialled in a tight loop.
//
// Each attempt dials in a goroutine of its own, and the loop waits for it
// at most DefaultUpstreamConnectTimeout, and only while the bridge runs.
// The go-sdk (v1.8.0) opens a session's standalone SSE stream inside
// Connect, on a context detached from Connect's, so a peer that answers
// initialize but never answers that GET holds Connect past its deadline
// and past the bridge's stop; nothing the bridge holds can cancel it. An
// attempt that times out keeps running, and the next attempt waits for
// that same dial instead of opening another connection, so at most one
// dial is ever under way. When the bridge stops, a dial still under way
// is abandoned: nothing waits for it, and a session it yields later is
// closed.
//
// A tools/call made with no attached session asks the loop to dial now
// and waits at most upstreamCallDialWait for that attempt. A call that
// fails at the connection level is retried once on a fresh session with the
// same arguments and caller declaration, including every Topic write. Topic
// results confirm current state, so the retry can confirm or reassert it
// after a lost reply without recovering historical outcomes. Ordinary tool
// and JSON-RPC refusals and caller cancellation are never retried. When no
// session can be had, or the second connection fails, the call returns a tool
// result with IsError set whose text begins upstreamUnavailableText and names
// the endpoint. It is a tool error rather than a JSON-RPC error so the model sees
// it and can call again — the convention the recall tools follow for
// their own failures.
//
// Mid-session, MaxRetries is never set (the SDK default bounded retry
// budget for a session's event streams applies, never a negative
// disable); the dial loop above is what outlives that budget.
//
// An oversized tools/call (see "Sizes") starts no dial: it is refused
// before any session is acquired, so it neither starts the dial loop nor
// waits for an attempt, even as the bridge's first call.
//
// # Sizes
//
// Serve accepts MCP request bodies up to mcp.MaxRequestBytes and refuses a
// larger one with an HTTP 413 whose JSON-RPC error echoes the request's id,
// so the bridge's SDK client would surface it as a call error naming the
// limit and keep the session. The bridge still refuses such a call itself:
// no body over the limit (16 MiB or more) is sent upstream, an oversized
// first call never dials serve, and the refusal is an ordinary tool result,
// labelled per protocol revision like any other. So:
//
//   - stdin frames are read with no size cap (the go-sdk stdio
//     transport's negative MaxLineLength): a request at serve's limit plus
//     its stdio framing must fit, and a larger one must still reach the
//     forwarding middleware to be refused clearly rather than end the
//     stdio connection;
//   - before forwarding, callTool measures the upstream request the call
//     would send (upstreamRequestSize, never less than the body sent) and
//     refuses one over the limit itself with an IsError tool result
//     carrying exactly mcp.RequestTooLargeText, the message serve's 413
//     carries. It writes no stderr line, and since nothing reaches the
//     resident process, no log row. Serve therefore accepts every body
//     the bridge forwards;
//   - the upstream client accepts response events up to
//     mcp.MaxResponseEventBytes, set explicitly on every dial and redial
//     rather than left to the SDK default, so the largest Topic page is
//     delivered intact.
//
// # Caller declaration
//
// The global --principal / --principal-env declaration is resolved once,
// before the bridge starts, and sent as the mcp.PrincipalHeader on every
// upstream HTTP request of every session the bridge dials (initialize,
// every tools/call, the standalone stream and the closing DELETE, on the
// first attach and every reattach alike), through a header-setting
// http.RoundTripper on the transport's client (newPrincipalClient). The
// client has no client-wide timeout, exactly like the SDK default it
// replaces, so a long-lived session is never severed. The declaration
// never leaves for another host: the client follows no redirect (a
// redirect response is returned as is), and the round tripper adds the
// header only to requests addressed to the configured upstream
// host:port. The model drives the bridge over stdio and cannot see or
// change the header: only Name and Arguments cross upstream, and no
// tool takes an identity argument.
//
// With no declaration the response tap wraps the default HTTP transport
// and no request carries the header; startup and the advertised tool set are
// unchanged. A value that cannot be sent as a header value
// (principalHeaderValueOK) is refused before anything is dialled or
// written to stdout, with the fixed mcp.UnrepresentablePrincipalText.
// The value never appears in stderr, error texts or forwarded results.
//
// # Dependency charter
//
// Bridge code lives under cmd/recall only. Imports are limited to the
// go-sdk client/stdio transport API, internal/mcp (loopback, header and
// size constants, the oversized-request text, and the tool list), cobra,
// and the standard library. All
// diagnostics go to stderr — stdout belongs exclusively to the stdio
// MCP transport — and they are state transitions only (attached, lost,
// unavailable, reattached), never one line per backoff attempt.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
)

// newMCPStdioCmd registers the `mcp-stdio` subcommand.
//
// Flag surface:
//
//	--mcp-port   loopback TCP port of the `recall serve` MCP Streamable
//	             HTTP surface to attach to (default DefaultMCPPort).
//	             Must match the serve process.
//
// The global --state-dir flag (env: RECALL_STATE_DIR) is inherited
// from the root command; this bridge does not open the state
// directory itself (the resident process owns it), but the flag stays
// available so a shared invocation contract holds across surfaces;
// given empty or whitespace-only it is refused before the
// bridge starts, as on every command (statedirflag.go). The global
// --principal / --principal-env declaration is forwarded upstream as a
// header (see the file comment).
//
// The stdout writer in the constructor's uniform (flags, stdout,
// stderr) signature is intentionally unused here: the stdio MCP
// transport binds os.Stdin/os.Stdout directly (see runMCPStdio), and
// stdout belongs exclusively to that transport. Only stderr —
// the diagnostics sink — is threaded through.
func newMCPStdioCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	_ = stdout // owned by the stdio MCP transport, not this subcommand
	var mcpPort int

	cmd := &cobra.Command{
		Use:   "mcp-stdio",
		Short: "Bridge a stdio MCP client to a recall serve MCP surface",
		Long: "Re-serve the MCP surface of a `recall serve` at 127.0.0.1:<--mcp-port> over this process's stdin/stdout, " +
			"so a standard stdio MCP client (e.g. a `claude -p --mcp-config` command entry) drives the recall tools against live resident state. " +
			"The bridge carries no tool logic of its own: it advertises the recall tool set built into this binary (the same list recall serve advertises) " +
			"and forwards tool calls to the resident process by name, unchanged. " +
			"Both processes must be given the same explicit --mcp-port (env: RECALL_STATE_DIR selects the shared state directory the resident process serves). " +
			"The bridge starts serving on stdin/stdout at once, whether or not recall serve is running, and never exits because recall serve is unreachable: " +
			"from the first forwarded tool call on it attaches in the background, retrying with backoff, and reattaches by itself when recall serve restarts, so the stdio client never has to reconnect. " +
			"The bridge answers two kinds of tool call itself, without forwarding them: while recall serve is unreachable, a tool call returns a tool error saying recall serve is unavailable and the bridge is retrying; " +
			"a tool call whose request would exceed recall serve's request size limit is refused with a tool error naming the limit, and never contacts recall serve. " +
			"The bridge exits when its stdio client disconnects.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMCPStdio(cmd.Context(), mcpPort, flags.declared, stderr)
		},
	}

	cmd.SetContext(context.Background())
	cmd.Flags().IntVar(&mcpPort, "mcp-port", DefaultMCPPort,
		fmt.Sprintf("loopback TCP port of the recall serve MCP surface to attach to (%s:<port>, default %d)",
			mcp.LoopbackHost, DefaultMCPPort))
	return cmd
}

// loopbackMCPEndpoint composes the base URL of the resident process's
// MCP Streamable HTTP surface. The MCP transport is root-mounted, so
// the endpoint is the bare loopback base URL with no path suffix
// (matching internal/mcp's root mount).
func loopbackMCPEndpoint(port int) string {
	return "http://" + net.JoinHostPort(mcp.LoopbackHost, strconv.Itoa(port))
}

// runMCPStdio serves the recall tool set over stdin/stdout at once and
// attaches to the resident MCP surface from the first tools/call within
// serve's request limit on (an oversized call is refused without dialling),
// until the stdio client disconnects or ctx ends. An unreachable
// resident process never ends it (see the file comment's "Availability
// posture").
//
// No stdout writer is threaded in: serving happens over
// sdk.StdioTransport, which binds os.Stdin/os.Stdout directly, and
// stdout belongs exclusively to that transport. Diagnostics
// go to the injected stderr.
//
// principal is the resolved caller declaration ("" = none), sent as the
// mcp.PrincipalHeader on every upstream request.
func runMCPStdio(ctx context.Context, mcpPort int, principal string, stderr io.Writer) error {
	// Refuse an unsendable declaration before dialling anything or
	// touching stdout. Pre-core input validation, so stamped
	// cli_validation (errPrincipalNotSendable); the fixed text never
	// echoes the value.
	if principal != "" && !principalHeaderValueOK(principal) {
		return errPrincipalNotSendable
	}

	endpoint := loopbackMCPEndpoint(mcpPort)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	up := newUpstream(runCtx, endpoint, principal, stderr)
	local := newBridgeServer(up)

	// Written before serving starts, so before any tools/call can start
	// the dial loop: from here on only the loop writes to stderr, and the
	// writer is never shared between goroutines.
	fmt.Fprintf(stderr, "recall mcp-stdio: serving MCP over stdin/stdout; recall serve endpoint %s\n", endpoint)

	// Run returns when the stdio client disconnects or ctx ends — never
	// because of the upstream. Stopping the dial loop then closes the
	// attached session (its closing DELETE included) and waits for every
	// session it retired. The one goroutine that can outlive this call is
	// a dial the loop abandoned because nothing can cancel it (see the
	// file comment's "Availability posture"); it holds nothing the exit
	// needs.
	// No frame-size cap on stdin (a negative MaxLineLength): a request at
	// serve's limit plus its stdio framing must fit, and an oversized
	// call must reach the forwarding middleware to get its clear refusal
	// rather than end the stdio connection (see the file comment's
	// "Sizes").
	err := local.Run(runCtx, &sdk.StdioTransport{MaxLineLength: -1})
	cancel()
	up.stop()
	return err
}

// DefaultUpstreamConnectTimeout bounds one upstream dial attempt (the
// initialize handshake). Without it the SDK's default http.Client has no
// timeout, so a squatter that accepts the TCP connection but never
// answers HTTP would hold an attempt open indefinitely. The bridge's
// dial loop retries after a timed-out attempt like after any other
// failure; a tool call waits for an attempt at most upstreamCallDialWait.
//
// The timeout is applied twice. It is a deadline on the ctx passed to
// Connect, not http.Client.Timeout: the StreamableClientTransport's HTTP
// client is reused for the long-lived session (SSE/long-poll), so a
// blanket client-level timeout could sever the live session. The go-sdk
// (v1.8.0) sends the handshake's requests on the Connect ctx and runs
// the established session on a context detached from it, so the deadline
// bounds those requests without touching the session. But Connect also
// opens the session's standalone SSE GET, on that detached context, and
// waits for its response headers, which the deadline cannot cut short.
// So the dial loop also stops waiting for an attempt after this long
// (see upstream.run).
const DefaultUpstreamConnectTimeout = 10 * time.Second

// Dial-loop timing. After a failed attempt the loop waits
// upstreamRetryMinDelay, doubling after each further failure up to
// upstreamRetryMaxDelay, so a resident process that comes up is attached
// within upstreamRetryMaxDelay (or at once, when a tool call asks). The
// loss of a session that stayed attached for upstreamRetryMaxDelay or
// longer is redialled with no wait and starts the backoff over; a
// session lost sooner is redialled after the backoff wait, as after a
// failed attempt, and the wait keeps growing. A tool call made with no
// attached session waits at most upstreamCallDialWait for the attempt it
// asks for, so a call never blocks long on a resident process that is
// down or hanging.
const (
	upstreamRetryMinDelay = 250 * time.Millisecond
	upstreamRetryMaxDelay = 5 * time.Second
	upstreamCallDialWait  = 3 * time.Second
)

// upstreamUnavailableText begins the text of the tool error a tools/call
// gets while no resident process answers.
const upstreamUnavailableText = "recall serve unavailable, retrying"

// The go-sdk's jsonrpc2 layer reports these connection states of its own
// as *jsonrpc.Error values (internal/jsonrpc2's ErrClientClosing,
// ErrServerClosing and ErrRejected, which the SDK does not export), so
// a forwarded call failing with one of these codes means the session is
// unusable, not that the resident process answered.
const (
	sdkCodeClientClosing = -32003
	sdkCodeServerClosing = -32004
	sdkCodeRejected      = -32005
)

// connectUpstream opens a client session against the resident MCP
// surface. The initialize handshake happens inside Connect, so a
// returned nil error means the surface is live and negotiated. A
// non-empty principal is sent as the mcp.PrincipalHeader on every
// request of the session.
func connectUpstream(ctx context.Context, endpoint, principal string) (*sdk.ClientSession, error) {
	client := sdk.NewClient(upstreamClientInfo(), nil)
	// MaxRetries deliberately left at its zero value: the SDK's default
	// per-session retry budget applies, and the dial loop outlives it
	// (see the file comment's "Availability posture"). Do not set it.
	// Response events up to the shared headroom, on every dial: the
	// largest Topic page exceeds the SDK's default event size.
	transport := &sdk.StreamableClientTransport{Endpoint: endpoint, MaxEventSize: mcp.MaxResponseEventBytes}
	base := upstreamResultTransport{base: http.DefaultTransport}
	transport.HTTPClient = &http.Client{Transport: base}
	if principal != "" {
		// Every session request goes through this client. No Timeout:
		// like the SDK's default client, it must not sever the
		// long-lived session.
		hc, err := newPrincipalClient(base, endpoint, &principal)
		if err != nil {
			return nil, err
		}
		transport.HTTPClient = hc
	}
	// Bound only the handshake's requests: the deadline lives on this
	// derived ctx, which the SDK stops consulting once the session is
	// established. It does not reach the standalone SSE GET (see
	// DefaultUpstreamConnectTimeout).
	connectCtx, cancel := context.WithTimeout(ctx, DefaultUpstreamConnectTimeout)
	defer cancel()
	return client.Connect(connectCtx, transport, nil)
}

// upstreamClientInfo is the implementation the bridge's upstream client
// declares: in its initialize handshake, and in the _meta a session on
// revision modernProtocolVersion would add to every request (counted by
// upstreamRequestSize).
func upstreamClientInfo() *sdk.Implementation {
	return &sdk.Implementation{Name: "recall-mcp-stdio", Version: "1"}
}

// upstream owns the bridge's session with the resident process: the
// dial loop (run) that attaches and reattaches it, and the forwarding of
// tool calls over it (callTool). The loop starts with the first
// tools/call within serve's request limit (callTool refuses an oversized
// one before acquiring a session) and then runs until the bridge stops.
// It is safe for concurrent tool calls.
type upstream struct {
	// ctx is the bridge's run context: the dial loop stops when it ends.
	// Held here because the loop starts lazily, from a tool call whose
	// own context is shorter-lived.
	ctx       context.Context
	endpoint  string
	principal string
	stderr    io.Writer // written only by run's goroutine

	// wake lets a tool call cut the loop's backoff wait short. Buffered,
	// so asking never blocks; a stale request only skips one wait.
	wake chan struct{}

	mu       sync.Mutex
	started  bool          // the dial loop has been started
	stopping bool          // stop has been called; the loop never starts now
	loopDone chan struct{} // closed when the dial loop returns
	conn     *upstreamConn // the attached session; nil while none is
	lastErr  error         // why the latest attempt failed; nil once attached
	attempts uint64        // dial attempts finished, successful or not
	changed  chan struct{} // closed and replaced on every change above

	// retiring counts lost sessions being closed in the background; run
	// waits for them before it returns.
	retiring sync.WaitGroup
}

// upstreamConn is one attached session. dead is closed, once, when a
// forwarded call finds the session unusable (drop); dropErr says why.
type upstreamConn struct {
	session  *sdk.ClientSession
	dead     chan struct{}
	dropOnce sync.Once
	dropErr  error
}

// newUpstream returns an upstream for endpoint whose dial loop, once
// started, runs until ctx ends.
func newUpstream(ctx context.Context, endpoint, principal string, stderr io.Writer) *upstream {
	return &upstream{
		ctx:       ctx,
		endpoint:  endpoint,
		principal: principal,
		stderr:    stderr,
		wake:      make(chan struct{}, 1),
		changed:   make(chan struct{}),
	}
}

// start starts the dial loop unless it has started already or stop has
// been called.
func (u *upstream) start() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.started || u.stopping {
		return
	}
	u.started = true
	u.loopDone = make(chan struct{})
	go func() {
		defer close(u.loopDone)
		u.run(u.ctx)
	}()
}

// stop waits for the dial loop, if it ever started, to close its
// sessions and return, and keeps it from starting afterwards. The
// upstream's ctx must already be ended.
func (u *upstream) stop() {
	u.mu.Lock()
	u.stopping = true
	done := u.loopDone
	u.mu.Unlock()
	if done != nil {
		<-done
	}
}

// errDialTimedOut is why an attempt failed when its dial did not finish
// within DefaultUpstreamConnectTimeout.
var errDialTimedOut = errors.New("connection not established within " + DefaultUpstreamConnectTimeout.String())

// dialResult is what one connectUpstream call returned.
type dialResult struct {
	session *sdk.ClientSession
	err     error
}

// run attaches to the resident process and keeps it attached until ctx
// ends: it dials, and on a failure waits out the backoff and dials
// again; once attached it holds the session until it is lost, then dials
// again — at once if the session lasted, else after the backoff wait. It
// never gives up. When ctx ends it closes the attached session, abandons
// a dial still under way, and waits for every session it retired, then
// returns.
func (u *upstream) run(ctx context.Context) {
	defer u.retiring.Wait()
	// pending is the dial under way. It outlives an attempt that timed
	// out, so the next attempt waits for it rather than opening another
	// connection; whatever is under way when run returns is abandoned.
	var pending <-chan dialResult
	defer func() {
		if pending != nil {
			abandon(pending)
		}
	}()
	delay := upstreamRetryMinDelay
	attachedBefore := false
	reported := false // the current outage is already on stderr
	for {
		if pending == nil {
			pending = u.dial(ctx)
		}
		var r dialResult
		attemptCap := time.NewTimer(DefaultUpstreamConnectTimeout)
		select {
		case r = <-pending:
			pending = nil
		case <-attemptCap.C:
			r.err = errDialTimedOut
		case <-ctx.Done():
		}
		attemptCap.Stop()
		if ctx.Err() != nil {
			if r.session != nil {
				// Attached just as the bridge stopped: close it so its
				// closing DELETE is sent. Nothing is left to report a
				// failure to.
				_ = r.session.Close()
			}
			return
		}
		if r.err != nil {
			u.failed(r.err)
			if !reported {
				u.logf("cannot reach the recall MCP surface at %s (%v); %s in the background until it answers "+
					"(start `recall serve` with the same --mcp-port as this bridge)", u.endpoint, r.err, upstreamUnavailableText)
				reported = true
			}
			if !u.pause(ctx, delay) {
				return
			}
			delay = min(2*delay, upstreamRetryMaxDelay)
			continue
		}

		conn := &upstreamConn{session: r.session, dead: make(chan struct{})}
		u.attach(conn)
		if attachedBefore {
			u.logf("reattached to recall serve at %s", u.endpoint)
		} else {
			u.logf("attached to recall serve at %s", u.endpoint)
		}
		attachedBefore, reported = true, false
		attachedAt := time.Now()

		lost, ok := u.hold(ctx, conn)
		if !ok {
			return
		}
		u.logf("lost the recall serve session at %s (%v); reconnecting", u.endpoint, lost)
		if time.Since(attachedAt) >= upstreamRetryMaxDelay {
			// A session that lasted: the resident process went away or
			// restarted. Redial at once and start the backoff over.
			delay = upstreamRetryMinDelay
			continue
		}
		// Lost soon after attaching: back off as after a failed attempt,
		// so a resident process that drops every session is not redialled
		// in a tight loop.
		if !u.pause(ctx, delay) {
			return
		}
		delay = min(2*delay, upstreamRetryMaxDelay)
	}
}

// dial runs one connectUpstream in a goroutine of its own and returns the
// channel its result arrives on, buffered so the goroutine never waits
// for a reader. ctx ending cancels the handshake's requests, but not a
// standalone SSE GET the SDK opened inside Connect (see
// DefaultUpstreamConnectTimeout), so the dial may finish long after ctx
// ends, or never.
func (u *upstream) dial(ctx context.Context) <-chan dialResult {
	res := make(chan dialResult, 1)
	go func() {
		session, err := connectUpstream(ctx, u.endpoint, u.principal)
		res <- dialResult{session: session, err: err}
	}()
	return res
}

// abandon leaves the dial whose result pending carries to finish on its
// own and closes the session it yields, if any, so its closing DELETE is
// sent. Nothing waits for it: the dial may never finish, so neither
// run's retiring wait nor the bridge's exit may depend on it.
func abandon(pending <-chan dialResult) {
	go func() {
		if r := <-pending; r.session != nil {
			// Nobody is left to tell whether the DELETE arrived.
			_ = r.session.Close()
		}
	}()
}

// hold keeps conn attached until it is lost — its Wait returns, or a
// tool call drops it — and returns why, with ok true. When ctx ends
// first, it detaches and closes conn (sending the closing DELETE) and
// returns ok false.
func (u *upstream) hold(ctx context.Context, conn *upstreamConn) (lost error, ok bool) {
	ended := make(chan error, 1)
	go func() { ended <- conn.session.Wait() }()

	select {
	case <-ctx.Done():
		u.detach(conn)
		// Best effort at shutdown: the session's closing DELETE either
		// reaches the resident process or not, and there is no caller
		// left to tell.
		_ = conn.session.Close()
		<-ended
		return nil, false
	case err := <-ended:
		u.detach(conn)
		u.retire(conn.session, nil)
		return errOrClosed(err), true
	case <-conn.dead:
		// drop has already detached it.
		u.retire(conn.session, ended)
		return conn.dropErr, true
	}
}

// retire closes a lost session in the background, so the next dial need
// not wait for its closing DELETE, then waits for its Wait goroutine
// (ended, unless already received) to finish. run waits for every
// retirement before returning.
func (u *upstream) retire(session *sdk.ClientSession, ended <-chan error) {
	u.retiring.Add(1)
	go func() {
		defer u.retiring.Done()
		// The session is already lost; its closing DELETE is best effort
		// and its failure has nobody to inform.
		_ = session.Close()
		if ended != nil {
			<-ended
		}
	}()
}

// pause waits d, or less when a tool call asks for an attempt now. It
// reports false when ctx ends.
func (u *upstream) pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-u.wake:
		return true
	case <-t.C:
		return true
	}
}

// attach records conn as the attached session.
func (u *upstream) attach(conn *upstreamConn) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.conn, u.lastErr = conn, nil
	u.attempts++
	u.changedLocked()
	// A request for an attempt that arrived while dialling is answered.
	select {
	case <-u.wake:
	default:
	}
}

// failed records a failed dial attempt.
func (u *upstream) failed(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.lastErr = err
	u.attempts++
	u.changedLocked()
}

// detach clears conn as the attached session, if it still is.
func (u *upstream) detach(conn *upstreamConn) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.conn == conn {
		u.conn = nil
		u.changedLocked()
	}
}

// changedLocked wakes every tool call waiting for a change. u.mu is held.
func (u *upstream) changedLocked() {
	close(u.changed)
	u.changed = make(chan struct{})
}

// drop marks conn lost after a forwarded call failed on it at the
// connection level: no further call gets it, and the dial loop retires
// it and dials a fresh session at once.
func (u *upstream) drop(conn *upstreamConn, err error) {
	conn.dropOnce.Do(func() {
		conn.dropErr = err
		close(conn.dead)
	})
	u.detach(conn)
}

// acquire returns the attached session, or nil when there is none to
// be had. It starts the dial loop on first use. With no session attached
// it asks the loop for an attempt now and waits for the next attempt to
// finish — at most upstreamCallDialWait, and no longer than ctx.
func (u *upstream) acquire(ctx context.Context) *upstreamConn {
	u.start()
	u.mu.Lock()
	conn, start := u.conn, u.attempts
	u.mu.Unlock()
	if conn != nil {
		return conn
	}

	select {
	case u.wake <- struct{}{}:
	default:
	}

	timer := time.NewTimer(upstreamCallDialWait)
	defer timer.Stop()
	for {
		u.mu.Lock()
		conn, tried, changed := u.conn, u.attempts != start, u.changed
		u.mu.Unlock()
		if conn != nil || tried {
			return conn
		}
		select {
		case <-changed:
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

// callTool forwards one tools/call (only name and the verbatim raw
// arguments) to the resident process and returns its answer unchanged:
// its result, or the JSON-RPC error object it answered with. A call whose
// upstream request would exceed mcp.MaxRequestBytes (upstreamRequestSize)
// returns early with the requestTooLarge tool error instead: it is never
// forwarded, and the check runs before any session is acquired, so it
// starts no dial, waits for none and never reaches the resident process.
// A call that fails at the connection level drops the session and is
// retried once on a fresh one, including all Topic writes. With no session
// to be had or a second connection failure it returns upstreamUnavailableText.
// The forwarding middleware supplies a raw-result destination in ctx. Each
// attempt then captures the HTTP reply before typed decoding; that raw result
// is authoritative even if the SDK cannot represent one of its numbers.
// Cancellation and a missing/invalid capture return errors rather than ever
// forwarding a rounded typed result. Direct typed callers use the SDK result.
func (u *upstream) callTool(ctx context.Context, name string, args json.RawMessage) (*sdk.CallToolResult, error) {
	// A measure that cannot be taken (arguments the SDK cannot encode)
	// leaves the call to fail in the forward exactly as it did before.
	if size, err := upstreamRequestSize(name, args); err == nil && size > mcp.MaxRequestBytes {
		return requestTooLarge(), nil
	}
	var cause error
	for range 2 {
		conn := u.acquire(ctx)
		if conn == nil {
			break
		}
		// Fresh params per attempt: CallTool may add the session's own
		// request metadata to them.
		forwarded, _ := ctx.Value(forwardedToolResultKey{}).(*forwardedToolResult)
		callCtx := ctx
		var capture *upstreamResultCapture
		if forwarded != nil {
			capture = new(upstreamResultCapture)
			callCtx = context.WithValue(ctx, upstreamResultCaptureKey{}, capture)
		}
		res, err := conn.session.CallTool(callCtx, &sdk.CallToolParams{
			Name:      name,
			Arguments: args,
		})
		raw, captureErr := capture.finish()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if raw != nil && (err == nil || sdkNumberConversionError(err)) {
			forwarded.raw = raw
			return res, nil
		}
		if err == nil {
			if captureErr != nil {
				return nil, captureErr
			}
			if forwarded != nil {
				return nil, errors.New("mcp-stdio: upstream tool result was not captured; refusing lossy forwarding")
			}
			return res, nil
		}
		if wire := servedError(err); wire != nil {
			return nil, wire
		}
		u.drop(conn, err)
		cause = err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return u.unavailable(cause), nil
}

// requestTooLarge is the bridge-local tool error an oversized tools/call
// gets: IsError set and one text content holding exactly
// mcp.RequestTooLargeText, the message serve's own 413 carries. Like the
// unavailable result it is a tool error, so the model sees it; it echoes
// no argument, tool name, size or caller value.
func requestTooLarge() *sdk.CallToolResult {
	return &sdk.CallToolResult{
		IsError: true,
		Content: []sdk.Content{&sdk.TextContent{Text: mcp.RequestTooLargeText}},
	}
}

// widestRequestID stands in, in upstreamRequestSize, for the request id
// the client session assigns at send time: a positive int64 counter, so
// at most 19 digits on the wire. As a JSON string of 19 digits it encodes
// to 21 bytes, never fewer than the real id and at most 20 more.
var widestRequestID = func() jsonrpc.ID {
	id, err := jsonrpc.MakeID(strconv.FormatInt(math.MaxInt64, 10))
	if err != nil {
		// A string is always a valid id.
		panic("mcp-stdio: make the widest request id: " + err.Error())
	}
	return id
}()

// upstreamRequestSize measures, in bytes, the upstream POST body the
// bridge's client session would send for a tools/call of name with the
// raw arguments args. That body is the JSON-RPC request the go-sdk
// (v1.8.0) writes for the call, encoded the way it encodes one
// (jsonrpc.EncodeMessage over params marshalled without HTML escaping, so
// the raw arguments cross compacted). The params are the ones callTool
// forwards — name and the verbatim arguments, no inbound _meta — plus the
// _meta a session on revision modernProtocolVersion adds to every request
// (protocol version, client info and client capabilities).
//
// The measure is never smaller than the body actually sent, and exceeds
// it by at most a small allowance:
//
//   - the request id is assigned at send time, so the widest one is
//     counted (widestRequestID): at most 20 bytes more;
//   - the session's _meta is counted whatever revision the session
//     negotiated; serve's handler negotiates an older one, whose session
//     adds no _meta, so against serve the count is about 240 bytes more
//     in all.
//
// So every call the bridge forwards fits serve's limit, and only a call
// within that allowance of the limit is refused though it would have fit.
func upstreamRequestSize(name string, args json.RawMessage) (int, error) {
	caps := &sdk.ClientCapabilities{RootsV2: &sdk.RootCapabilities{ListChanged: true}}
	// The go-sdk's default client capabilities (a client given no
	// options, as connectUpstream's is) and their wire form: roots with
	// listChanged. The deprecated field is the one that encodes.
	caps.Roots.ListChanged = true
	params := &sdk.CallToolParams{
		Meta: sdk.Meta{
			sdk.MetaKeyProtocolVersion:    modernProtocolVersion,
			sdk.MetaKeyClientInfo:         upstreamClientInfo(),
			sdk.MetaKeyClientCapabilities: caps,
		},
		Name:      name,
		Arguments: args,
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(params); err != nil {
		return 0, err
	}
	body, err := jsonrpc.EncodeMessage(&jsonrpc.Request{
		ID:     widestRequestID,
		Method: "tools/call",
		Params: bytes.TrimRight(buf.Bytes(), "\n"),
	})
	if err != nil {
		return 0, err
	}
	return len(body), nil
}

// servedError returns the JSON-RPC error object the resident process
// itself answered a forwarded call with, or nil when err is not one: a
// transport failure, a lost session, or one of the SDK's own connection
// states (sdkCodeClientClosing, sdkCodeServerClosing, sdkCodeRejected).
//
// The client session's CallTool wraps an upstream JSON-RPC error as
// fmt.Errorf("calling %q: %w", ...). Returning that wrapper as-is would
// make the local outbound toWireError synthesize a FRESH wire error: the
// "calling \"tools/call\":" prefix would bake into Message and Data would
// be dropped (toWireError only recovers Code via errors.As). Returning
// the bare *jsonrpc.Error (the exported alias of the jsonrpc2 WireError)
// lets local serialization pass Code/Message/Data through untouched, so
// the stdio client sees the resident's error object byte-identical to
// the Streamable HTTP path.
func servedError(err error) *jsonrpc.Error {
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		return nil
	}
	switch wire.Code {
	case sdkCodeClientClosing, sdkCodeServerClosing, sdkCodeRejected:
		return nil
	}
	return wire
}

// unavailable is the tool error a tools/call gets while no resident
// process answers. It names the endpoint and why it is unreachable: the
// latest dial failure, or else cause (the failure that dropped the
// session).
func (u *upstream) unavailable(cause error) *sdk.CallToolResult {
	u.mu.Lock()
	if u.lastErr != nil {
		cause = u.lastErr
	}
	u.mu.Unlock()

	text := fmt.Sprintf("%s: cannot reach the recall MCP surface at %s", upstreamUnavailableText, u.endpoint)
	if cause != nil {
		text += fmt.Sprintf(" (%v)", cause)
	} else {
		text += " (it has not answered yet)"
	}
	text += ". The bridge reconnects by itself; call the tool again shortly. " +
		"If this persists, start `recall serve` with the same --mcp-port as this bridge."
	return &sdk.CallToolResult{
		IsError: true,
		Content: []sdk.Content{&sdk.TextContent{Text: text}},
	}
}

// logf writes one diagnostic line to stderr. Called only from run's
// goroutine.
func (u *upstream) logf(format string, args ...any) {
	fmt.Fprintf(u.stderr, "recall mcp-stdio: "+format+"\n", args...)
}

// newBridgeServer builds the local SDK Server the stdio client talks
// to. It registers mcp.Tools verbatim — the untyped Server.AddTool takes
// the schemas as-is (no SDK re-inference), preserving byte-parity of
// tools/list with serve — and those registrations answer only
// initialize (or a 2026-07-28 client's server/discover) and tools/list;
// tools/call is forwarded by a receiving middleware registered on the
// server (see forwardCallToolMiddleware), not by the per-tool handler.
func newBridgeServer(up *upstream) *sdk.Server {
	local := sdk.NewServer(&sdk.Implementation{Name: "recall-mcp-stdio", Version: "1"}, nil)
	handler := forwardingHandler(up)
	for _, tool := range mcp.Tools() {
		local.AddTool(tool, handler)
	}

	// Register the tools/call forwarding middleware AFTER construction so
	// it wraps the SDK's own receiving middleware and thus runs OUTERMOST
	// in handleReceive — before per-method dispatch and before the local
	// Server.callTool "unknown tool" rejection. This is what lets a
	// hallucinated tool name reach the resident process instead of being
	// rejected bridge-local.
	local.AddReceivingMiddleware(forwardCallToolMiddleware(up))
	return local
}

// forwardCallToolMiddleware returns a receiving middleware for the local
// bridge server that hands every tools/call to upstream.callTool, which
// forwards it upstream unless its upstream request would exceed serve's
// request limit (then it refuses the call itself, see the file comment's
// "Sizes"), and lets all other methods (initialize, tools/list, …) fall
// through to the local handler chain untouched.
//
// It runs OUTERMOST in the receiving chain (registered after the SDK's
// own middleware), so tools/call is intercepted before the SDK dispatches
// to Server.callTool — the method that would otherwise reject any name
// absent from the advertised set with a bridge-local "unknown tool"
// error. Relaying here means the resident process is the sole authority
// on what it accepts: hallucinated names, argument schemas, and result
// content all round-trip through upstream unchanged. No
// local schema validation runs for tools/call.
//
// The receiving-side params arrive as *sdk.CallToolParamsRaw; only Name
// and the verbatim raw Arguments cross upstream. req.Params.Meta is
// dropped per this file's "Accepted deviations" header; it is read only to
// tell which protocol revision the call was made under, and a call made
// under modernProtocolVersion or later gets its result labelled with
// resultType "complete" (see the file comment's "Protocol revisions"). The
// bridge's own results — the unavailable result and the oversized-call
// refusal, both returned by upstream.callTool — are labelled the same way.
func forwardCallToolMiddleware(up *upstream) sdk.Middleware {
	return func(next sdk.MethodHandler) sdk.MethodHandler {
		return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
			// The SDK's method constant (methodCallTool) is unexported;
			// compare against the wire literal.
			if method != "tools/call" {
				return next(ctx, method, req)
			}

			params, ok := req.GetParams().(*sdk.CallToolParamsRaw)
			if !ok {
				// Shape screened before dispatch by the SDK; defensively
				// fall through rather than mis-handle an unexpected type.
				return next(ctx, method, req)
			}

			forwarded := new(forwardedToolResult)
			callCtx := context.WithValue(ctx, forwardedToolResultKey{}, forwarded)
			res, err := up.callTool(callCtx, params.Name, params.Arguments)
			if err != nil {
				return nil, err
			}
			raw := forwarded.raw
			forwarded.raw = nil // don't retain the result through an HTTP reader's context
			if raw != nil {
				if modernRequest(params.Meta) {
					raw.complete()
				}
				return raw, nil
			}
			if !modernRequest(params.Meta) {
				return res, nil
			}
			return withCompleteResultType(res)
		}
	}
}

// modernProtocolVersion is the first MCP protocol revision under which
// every result must carry resultType (SEP-2322), and requests carry their
// protocol version in _meta instead of an initialize handshake (SEP-2575).
// The go-sdk's own constant for it is unexported.
const modernProtocolVersion = "2026-07-28"

// resultTypeComplete is the resultType of a final result: one that is not
// an input_required interim result.
const resultTypeComplete = "complete"

// modernRequest reports whether a request whose _meta is meta was made
// under modernProtocolVersion or later. It is the go-sdk's own rule for
// serving a request under that revision (ServerSession.handle): the
// io.modelcontextprotocol/protocolVersion key of the request's _meta,
// compared as a string. A request with no such key is a legacy one: its
// revision is the one its session's initialize negotiated, always older.
func modernRequest(meta sdk.Meta) bool {
	version, ok := meta[sdk.MetaKeyProtocolVersion].(string)
	return ok && version >= modernProtocolVersion
}

// withCompleteResultType labels only bridge-local typed results. Forwarded
// payloads use rawToolResult.complete and never reenter the SDK decoder.
// It returns a copy whose resultType is "complete", or res itself when
// it already carries a resultType.
//
// The go-sdk (v1.8.0) keeps a CallToolResult's resultType in an
// unexported field with no setter; the one way in from outside the SDK is
// its UnmarshalJSON, which reads the wire field. So res is encoded, the
// field is added, and the result is decoded again. Every other field
// crosses as the same JSON it already encodes to, so the copy encodes to
// what res encodes to plus resultType. A failure here means the SDK cannot
// encode its own result, which it would also fail to send; it is returned
// as an error, which the SDK answers as a JSON-RPC error.
func withCompleteResultType(res *sdk.CallToolResult) (*sdk.CallToolResult, error) {
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("mcp-stdio: encode tool result: %w", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("mcp-stdio: decode tool result: %w", err)
	}
	if _, ok := fields["resultType"]; ok {
		return res, nil
	}
	fields["resultType"] = json.RawMessage(`"` + resultTypeComplete + `"`)
	if raw, err = json.Marshal(fields); err != nil {
		return nil, fmt.Errorf("mcp-stdio: encode tool result: %w", err)
	}
	labelled := new(sdk.CallToolResult)
	if err := json.Unmarshal(raw, labelled); err != nil {
		return nil, fmt.Errorf("mcp-stdio: decode tool result: %w", err)
	}
	return labelled, nil
}

// forwardingHandler is the non-nil handler each AddTool registration
// requires: AddTool panics on a nil input schema, and a nil handler would
// nil-panic if any future path reached it. It is UNREACHABLE for
// tools/call in normal operation — the receiving middleware
// (forwardCallToolMiddleware) intercepts tools/call outermost, before the
// SDK dispatches to the registered per-tool handler — and is retained
// solely to satisfy the SDK registration constraint. Its typed fallback
// forwards through upstream.callTool; lossless wire forwarding requires the
// receiving middleware's raw sdk.Result, which ToolHandler cannot return.
func forwardingHandler(up *upstream) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return up.callTool(ctx, req.Params.Name, req.Params.Arguments)
	}
}

// newPrincipalClient returns the http.Client that carries a caller
// declaration to the MCP surface at endpoint. The declaration is the
// caller's poster ID or possibly the admin secret, so it must reach only
// that surface:
//
//   - the client follows no redirect: CheckRedirect returns
//     http.ErrUseLastResponse, so a redirect response is handed back as
//     is and no request is ever sent to its Location;
//   - as defence in depth, the round tripper adds the header only to
//     requests whose URL host equals endpoint's host:port.
//
// No Timeout is set (see connectUpstream). An endpoint with no host is
// an error, never a client that sends the header nowhere silently.
func newPrincipalClient(base http.RoundTripper, endpoint string, principal *string) (*http.Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("MCP endpoint %q has no host", endpoint)
	}
	return &http.Client{
		Transport:     principalRoundTripper{base: base, host: u.Host, value: principal},
		CheckRedirect: refuseRedirect,
	}, nil
}

// refuseRedirect is the CheckRedirect of every client that carries a
// caller declaration: the redirect response is returned unfollowed.
func refuseRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// principalRoundTripper sets the mcp.PrincipalHeader on every request it
// carries whose URL host equals host (the configured upstream
// host:port); a request to any other host, or with host empty, goes out
// without it. It clones the request first, as http.RoundTripper
// requires, so the caller's request is never modified.
//
// value is never printed: every fmt rendering of the
// round tripper is core.CallerPlaceholder, and the value sits behind a
// pointer, so a reflective print of an enclosing value (an http.Client,
// the SDK transport) that reaches the struct without calling its
// methods shows an address, never the value (the same rule as
// core.CallerDeclaration).
type principalRoundTripper struct {
	base  http.RoundTripper
	host  string
	value *string
}

// RoundTrip sends a clone of req, carrying the header only when req is
// addressed to t.host.
func (t principalRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	if t.value != nil && t.host != "" && req.URL != nil && req.URL.Host == t.host {
		out.Header.Set(mcp.PrincipalHeader, *t.value)
	}
	return t.base.RoundTrip(out)
}

// String returns core.CallerPlaceholder.
func (t principalRoundTripper) String() string { return core.CallerPlaceholder }

// GoString returns core.CallerPlaceholder, so %#v never shows the value.
func (t principalRoundTripper) GoString() string { return core.CallerPlaceholder }

// Format writes core.CallerPlaceholder for every verb and flag.
func (t principalRoundTripper) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, core.CallerPlaceholder)
}

// principalHeaderValueOK reports whether v arrives unchanged as an HTTP
// header value: no control character other than a horizontal tab (so no
// CR, LF or NUL), and no leading or trailing space or tab, which HTTP
// strips from field values.
func principalHeaderValueOK(v string) bool {
	for i := 0; i < len(v); i++ {
		if b := v[i]; (b < ' ' && b != '\t') || b == 0x7f {
			return false
		}
	}
	trim := func(r rune) bool { return r == ' ' || r == '\t' }
	return strings.TrimLeftFunc(v, trim) == v && strings.TrimRightFunc(v, trim) == v
}

// errOrClosed normalizes a nil Wait error into an explicit
// "connection closed" so the logged reason is never empty when the
// upstream simply went away without a protocol error.
func errOrClosed(err error) error {
	if err == nil {
		return fmt.Errorf("connection closed by the resident process")
	}
	return err
}
