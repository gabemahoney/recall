package main

// `recall mcp-stdio` binding (SR-2, E1 Task gy subtask o7). This file
// is the stdio side of the MCP surface: a bridge subcommand that
// attaches to a running `recall serve` process's loopback HTTP MCP
// endpoint and re-serves that MCP session over its own stdin/stdout,
// so a standard stdio MCP client (e.g. a `claude -p --mcp-config`
// command entry) drives all three tools against live resident state
// (SR-9.1).
//
// # No tool logic here
//
// This bridge carries no recall tool logic (SR-2.2). The upstream
// resident process is the sole authority on the tool set. At attach
// time we call tools/list once and mirror each tool verbatim (name,
// description, input/output schemas) into a local SDK Server. Those
// mirrored registrations answer ONLY the initialize handshake and
// tools/list; they never gate tools/call.
//
// tools/call is forwarded by a receiving middleware on the local
// server (AddReceivingMiddleware), NOT by the per-tool handler. The
// middleware intercepts every tools/call OUTERMOST — before the SDK's
// per-method dispatch and before the local Server.callTool "unknown
// tool" rejection — and relays the attempted Name and verbatim raw
// Arguments upstream over the existing client session, returning the
// upstream result unchanged. Consequently a hallucinated tool name is
// forwarded to the resident process (which owns the authoritative
// unknown-tool error, SR-4.4) rather than being rejected bridge-local,
// and no local schema validation runs for tools/call. The shapes the
// bridge still rejects locally without forwarding are exactly the
// pre-dispatch shapes the SDK screens before the middleware runs:
// malformed frames, unknown JSON-RPC methods, tools/call params that
// fail to unmarshal, and calls before initialize. There is no
// hardcoded tool-name list and no raw JSON-RPC frame pumping — the SDK
// client/server pair owns the wire on both sides.
//
// # Accepted deviations (SR-5)
//
//   - tools/list is mirrored once at attach; a later upstream
//     listChanged is not forwarded (the tool set is static per
//     SR-5.2).
//   - the stdio client's initialize handshake is answered by the
//     local mirrored server, so serverInfo/capabilities are the
//     bridge's, not upstream's (SR-5.1). Parity binds tool results
//     only.
//   - the forwarding middleware drops req.Params.Meta (the inbound
//     stdio _meta) when relaying tools/call upstream; only Name and
//     Arguments cross. The go-sdk v1.8.0 stateful HTTP server rejects
//     a tools/call whose _meta carries a protocolVersion >= 2026-07-28
//     that does not match the version it negotiated for the upstream
//     session; dropping Meta lets the upstream session use its own
//     negotiated version rather than one leaked in from the stdio
//     client's handshake. Tool arguments and results are unaffected.
//
// # Failure posture (SR-2.3 / SR-2.4)
//
// Upstream Connect (the initialize handshake) happens BEFORE any
// stdio MCP serving begins. An unreachable target yields a clear
// actionable error naming the dial target and suggesting the fix,
// a non-zero exit via main's Execute error path, and nothing
// MCP-shaped on stdout. Connection establishment is bounded.
//
// Mid-session, MaxRetries is never set (the SDK default bounded
// retry budget applies, never a negative disable). When the upstream
// session is lost and that budget is spent — observed here as the
// client session's Wait returning — we close the stdio MCP session so
// the attached client observes session-closed, then exit non-zero. No
// reconnection loop is layered on top of the SDK's.
//
// # Caller declaration (SR-11.1, SR-11.5)
//
// The global --principal / --principal-env declaration is resolved once,
// before the bridge starts, and sent as the mcp.PrincipalHeader on every
// upstream HTTP request the session makes (initialize, tools/list, every
// tools/call, the standalone stream and the closing DELETE), through a
// header-setting http.RoundTripper on the transport's client
// (newPrincipalClient). The client has no client-wide timeout, exactly
// like the SDK default it replaces, so the long-lived session is never
// severed. The declaration never leaves for another host: the client
// follows no redirect (a redirect response is returned as is), and the
// round tripper adds the header only to requests addressed to the
// configured upstream host:port. The model drives the bridge
// over stdio and cannot see or change the header: only Name and Arguments
// cross upstream, and no tool takes an identity argument.
//
// With no declaration the transport is the SDK default and no request
// carries the header; startup and tool mirroring are unchanged. A value
// that cannot be sent as a header value (principalHeaderValueOK) is
// refused before anything is dialled or written to stdout, with the fixed
// mcp.UnrepresentablePrincipalText. The value never appears in stderr,
// error texts or mirrored results.
//
// # Dependency charter (SR-2.5)
//
// Bridge code lives under cmd/recall only. Imports are limited to the
// go-sdk client/stdio transport API, internal/mcp (loopback and header
// constants), cobra, and the standard library. All diagnostics go to
// stderr — stdout belongs exclusively to the stdio MCP transport.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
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
//	--mcp-port   loopback TCP port of the running `recall serve` MCP
//	             Streamable HTTP surface to attach to (default
//	             DefaultMCPPort). Must match the serve process.
//
// The global --state-dir flag (env: RECALL_STATE_DIR) is inherited
// from the root command; this bridge does not open the state
// directory itself (the resident process owns it), but the flag stays
// available so a shared invocation contract holds across surfaces
// (SR-2.1). The global --principal / --principal-env declaration is
// forwarded upstream as a header (see the file comment).
//
// The stdout writer in the constructor's uniform (flags, stdout,
// stderr) signature is intentionally unused here: the stdio MCP
// transport binds os.Stdin/os.Stdout directly (see runMCPStdio), and
// stdout belongs exclusively to that transport (SR-2.5). Only stderr —
// the diagnostics sink — is threaded through.
func newMCPStdioCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	_ = stdout // owned by the stdio MCP transport, not this subcommand
	var mcpPort int

	cmd := &cobra.Command{
		Use:   "mcp-stdio",
		Short: "Bridge a stdio MCP client to a running recall serve MCP surface",
		Long: "Attach to a running `recall serve` at 127.0.0.1:<--mcp-port> and re-serve its MCP session over this process's stdin/stdout, " +
			"so a standard stdio MCP client (e.g. a `claude -p --mcp-config` command entry) drives the recall tools against live resident state. " +
			"The tool set is mirrored verbatim from the resident process at attach time; this bridge carries no tool logic of its own. " +
			"Both processes must be given the same explicit --mcp-port (env: RECALL_STATE_DIR selects the shared state directory the resident process serves). " +
			"The bridge dials loopback before serving anything on stdout: if no resident process answers it prints an error to stderr and exits non-zero without emitting a partial MCP session.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMCPStdio(cmd.Context(), mcpPort, flags.declared, stderr)
		},
	}

	cmd.SetContext(context.Background())
	cmd.Flags().IntVar(&mcpPort, "mcp-port", DefaultMCPPort,
		fmt.Sprintf("loopback TCP port of the running recall serve MCP surface to attach to (%s:<port>, default %d)",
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

// runMCPStdio dials the resident MCP surface, mirrors its tool set,
// and re-serves the mirrored surface over stdin/stdout until either
// side closes.
//
// Order is load-bearing for the SR-2.3 fail-fast contract: the
// upstream Connect (initialize handshake) must complete before the
// local server touches stdout, so an unreachable target produces a
// clean stderr error and a non-zero exit with nothing MCP-shaped
// written to stdout.
//
// No stdout writer is threaded in: serving happens over
// sdk.StdioTransport, which binds os.Stdin/os.Stdout directly, and
// stdout belongs exclusively to that transport (SR-2.5). Diagnostics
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

	// Attach to the resident process. StreamableClientTransport with
	// MaxRetries left unset selects the SDK's default bounded retry
	// budget (SR-2.4); no negative disable, no custom loop.
	upstream, err := connectUpstream(ctx, endpoint, principal)
	if err != nil {
		return fmt.Errorf("cannot reach the recall MCP surface at %s: %w\n"+
			"start a resident process with `recall serve` and pass the same --mcp-port to both commands",
			endpoint, err)
	}
	defer upstream.Close()

	// Mirror the resident tool set once at attach (SR-5.2: static set).
	local, err := mirrorServer(ctx, upstream)
	if err != nil {
		return fmt.Errorf("cannot mirror the recall tool set from %s: %w", endpoint, err)
	}

	fmt.Fprintf(stderr, "recall mcp-stdio: attached to %s; serving MCP over stdin/stdout\n", endpoint)

	// Re-serve the mirrored surface over this process's stdin/stdout.
	// Run returns when the stdio client disconnects, ctx is cancelled,
	// or (via the watcher below) the upstream session is lost.
	//
	// The watcher observes upstream loss at the client session's Wait
	// point. When the SDK's bounded retry budget is spent Wait returns;
	// cancelling the serve context then closes the stdio session so the
	// attached client observes session-closed, and we exit non-zero
	// (SR-2.4).
	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	upstreamLost := make(chan error, 1)
	go func() { upstreamLost <- upstream.Wait() }()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- local.Run(serveCtx, &sdk.StdioTransport{})
	}()

	// The select arm that fires first decides the path — this ordering is
	// the sole disambiguator between clean disconnect and upstream loss.
	// On the clean path we then close the upstream session so its Wait
	// returns and the watcher goroutine exits before we do (no leak); that
	// Close-induced Wait return is NOT upstream loss because the clean arm
	// already won, so it is drained and discarded rather than surfaced.
	select {
	case err := <-upstreamLost:
		// Upstream gone after the retry budget: tear down stdio serving
		// so the client sees session-closed, then exit non-zero.
		cancelServe()
		<-serveDone
		return fmt.Errorf("recall MCP surface at %s was lost: %w", endpoint, errOrClosed(err))
	case err := <-serveDone:
		// Stdio client disconnected (or ctx cancelled): normal teardown.
		// Close the upstream session so the watcher's upstream.Wait()
		// returns promptly; drain it so the goroutine exits before we
		// return. This Wait return is a consequence of our own Close on
		// the clean path, not upstream loss, so its value is discarded.
		upstream.Close()
		<-upstreamLost
		return err
	}
}

// DefaultUpstreamConnectTimeout bounds the upstream initialize
// handshake (SR-2.3: "bounded connection establishment"). Without it
// the SDK's default http.Client has no timeout, so a squatter that
// accepts the TCP connection but never answers HTTP would hang the
// bridge indefinitely before any stdio serving begins.
//
// The timeout is applied as a deadline on the ctx passed to Connect,
// not via http.Client.Timeout: the StreamableClientTransport's HTTP
// client is reused for the long-lived session (SSE/long-poll), so a
// blanket client-level timeout could sever the live session. The
// go-sdk (v1.8.0) drives the whole handshake off the Connect ctx but
// runs the post-connect session listen on a background context, so a
// deadline scoped to Connect bounds establishment without touching the
// established session.
const DefaultUpstreamConnectTimeout = 10 * time.Second

// connectUpstream opens a client session against the resident MCP
// surface. The initialize handshake happens inside Connect, so a
// returned nil error means the surface is live and negotiated. A
// non-empty principal is sent as the mcp.PrincipalHeader on every
// request of the session.
func connectUpstream(ctx context.Context, endpoint, principal string) (*sdk.ClientSession, error) {
	client := sdk.NewClient(&sdk.Implementation{Name: "recall-mcp-stdio", Version: "1"}, nil)
	// MaxRetries deliberately left at its zero value so the SDK applies
	// its default bounded budget (SR-2.4). Do not set it.
	transport := &sdk.StreamableClientTransport{Endpoint: endpoint}
	if principal != "" {
		// Every session request goes through this client. No Timeout:
		// like the SDK's default client, it must not sever the
		// long-lived session.
		hc, err := newPrincipalClient(http.DefaultTransport, endpoint, &principal)
		if err != nil {
			return nil, err
		}
		transport.HTTPClient = hc
	}
	// Bound only the handshake: the deadline lives on this derived ctx,
	// which the SDK stops consulting once the session is established.
	connectCtx, cancel := context.WithTimeout(ctx, DefaultUpstreamConnectTimeout)
	defer cancel()
	return client.Connect(connectCtx, transport, nil)
}

// mirrorServer builds a local SDK Server whose tool set is a verbatim
// mirror of the resident process's tools/list. The mirrored tools
// answer only initialize and tools/list; tools/call is forwarded by a
// receiving middleware registered on the server (see
// forwardCallToolMiddleware), not by the per-tool handler.
func mirrorServer(ctx context.Context, upstream *sdk.ClientSession) (*sdk.Server, error) {
	// Attach is not complete until tools/list returns, so this step is
	// part of bounded connection establishment (SR-2.3): bound it with
	// the same DefaultUpstreamConnectTimeout as the initialize handshake.
	// Without it, a squatter that completes initialize but never answers
	// tools/list would hang the bridge before any stdio serving begins,
	// defeating the fail-fast posture. The bound lives on this derived
	// ctx only; the long-lived session ctx stays unbounded so the
	// established session (forwarding tools/call) is never severed.
	listCtx, cancel := context.WithTimeout(ctx, DefaultUpstreamConnectTimeout)
	defer cancel()
	listed, err := upstream.ListTools(listCtx, &sdk.ListToolsParams{})
	if err != nil {
		return nil, err
	}

	local := sdk.NewServer(&sdk.Implementation{Name: "recall-mcp-stdio", Version: "1"}, nil)
	handler := forwardingHandler(upstream)
	for _, tool := range listed.Tools {
		// Re-register verbatim: name, description, and input/output
		// schemas travel exactly as the resident process reported them.
		// The untyped Server.AddTool takes the schemas as-is (no SDK
		// re-inference), preserving byte-parity of tools/list.
		local.AddTool(tool, handler)
	}

	// Register the tools/call forwarding middleware AFTER construction so
	// it wraps the SDK's own receiving middleware and thus runs OUTERMOST
	// in handleReceive — before per-method dispatch and before the local
	// Server.callTool "unknown tool" rejection. This is what lets a
	// hallucinated tool name reach the resident process instead of being
	// rejected bridge-local (SR-4.4).
	local.AddReceivingMiddleware(forwardCallToolMiddleware(upstream))

	return local, nil
}

// forwardCallToolMiddleware returns a receiving middleware for the local
// bridge server that forwards every tools/call upstream and lets all
// other methods (initialize, tools/list, …) fall through to the local
// handler chain untouched.
//
// It runs OUTERMOST in the receiving chain (registered after the SDK's
// own middleware), so tools/call is intercepted before the SDK dispatches
// to Server.callTool — the method that would otherwise reject any name
// absent from the mirrored set with a bridge-local "unknown tool" error.
// Relaying here means the resident process is the sole authority on the
// tool set for calls as well as for listing: hallucinated names, argument
// schemas, and result content all round-trip through upstream unchanged
// (SR-2.2, SR-4.4). No local schema validation runs for tools/call.
//
// The receiving-side params arrive as *sdk.CallToolParamsRaw; only Name
// and the verbatim raw Arguments cross upstream. req.Params.Meta is
// dropped per this file's "Accepted deviations" header.
func forwardCallToolMiddleware(upstream *sdk.ClientSession) sdk.Middleware {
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

			res, err := upstream.CallTool(ctx, &sdk.CallToolParams{
				Name:      params.Name,
				Arguments: params.Arguments,
			})
			if err != nil {
				// The client session's CallTool wraps an upstream JSON-RPC
				// error as fmt.Errorf("calling %q: %w", ...). Returning that
				// wrapper as-is would make the local outbound toWireError
				// synthesize a FRESH wire error: the "calling \"tools/call\":"
				// prefix would bake into Message and Data would be dropped
				// (toWireError only recovers Code via errors.As). Unwrap to
				// the bare *jsonrpc.Error (the exported alias of the jsonrpc2
				// WireError) so local serialization passes Code/Message/Data
				// through untouched and the stdio client sees the resident's
				// error object byte-identical to the Streamable HTTP path.
				// Non-JSON-RPC failures (context deadline, closed connection
				// — wrapped with %v, so errors.As does not match) return as-is.
				var wire *jsonrpc.Error
				if errors.As(err, &wire) {
					return nil, wire
				}
				return nil, err
			}
			return res, nil
		}
	}
}

// forwardingHandler is the non-nil handler each mirrored AddTool
// registration requires: AddTool panics on a nil input schema, and a
// nil handler would nil-panic if any future path reached it. It is
// UNREACHABLE for tools/call in normal operation — the receiving
// middleware (forwardCallToolMiddleware) intercepts tools/call
// outermost, before the SDK dispatches to the registered per-tool
// handler — and is retained solely to satisfy the SDK registration
// constraint. Its body still forwards Name and Arguments upstream (Meta
// dropped) so that, were it ever reached, behavior would match the
// middleware.
func forwardingHandler(upstream *sdk.ClientSession) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return upstream.CallTool(ctx, &sdk.CallToolParams{
			Name:      req.Params.Name,
			Arguments: req.Params.Arguments,
		})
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
// value is never printed (SR-11.4, SR-15.2): every fmt rendering of the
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
// "connection closed" so the surfaced message is never empty when the
// upstream simply went away without a protocol error.
func errOrClosed(err error) error {
	if err == nil {
		return fmt.Errorf("connection closed by the resident process")
	}
	return err
}
