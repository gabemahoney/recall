// Package mcp hosts the Model Context Protocol binding surface of
// the recall serve process (SR-7.1, SR-7.2). This file wires the
// SDK server built in server.go onto a loopback-only TCP listener
// serving the MCP Streamable HTTP transport under the surface-
// agnostic serve.Server lifecycle contract:
//
//   - bind a single TCP listener at LoopbackHost:port — the bind
//     host is hard-coded to 127.0.0.1, so no operator flag, config
//     file, or environment variable can move the listener off-host;
//   - mount go-sdk's NewStreamableHTTPHandler (returning the shared
//     newSDKServer handle), behind serve's own request-size check (see
//     "Request size"), on an http.Server so every HTTP session
//     is multiplexed by the SDK's own Streamable HTTP machinery —
//     no per-connection accept loop, no local listener file;
//   - close readyCh once the listener is bound (SR-7.2 readiness
//     contract), so a caller that observes readiness can safely
//     issue an MCP request;
//   - serve until the caller's ctx is cancelled or Shutdown is
//     called; on shutdown drain in-flight sessions cleanly, honoring
//     ctx as the drain deadline.
//
// # Request size
//
// Serve accepts MCP request bodies of up to MaxRequestBytes. It reads
// and size-checks each body itself (CheckRequestSize), at most the
// limit plus one byte, before the SDK handler sees it, and a body over
// the limit gets HTTP 413 with a JSON-RPC 2.0 error whose message is
// RequestTooLargeText. Serve does the check itself so that the refusal
// is an error a client can read and that names the limit; the SDK's own
// check answers with a plain-text 413 ("request body exceeds <n>
// bytes") that an MCP client surfaces as a bare transport failure. The
// SDK's limit is therefore disabled on purpose (a negative
// StreamableHTTPOptions.MaxRequestBodyBytes), so its plain-text 413 can
// never be sent: every body reaching the SDK has already passed this
// check.
//
// The error is code -32600 (Invalid Request). Its id is the request's
// own JSON-RPC id when one can be read unambiguously from the bytes
// already read, and null otherwise (JSON-RPC 2.0 answers a request whose
// id cannot be determined with a null id). The bytes already read are the
// limit plus one byte, except for a body whose declared length is already
// over the limit:
//
//   - if the request carries Expect: 100-continue, none of it is read and
//     the id is null. The client is still waiting for leave to send the
//     body, and the first read of it is that leave: Go's server answers
//     100 Continue, the client uploads the whole body, and the server
//     closes the connection after the refusal, so the client gets a
//     connection reset instead of the 413. Refusing before any read means
//     the client never sends the body and does get the 413. go-sdk never
//     sends Expect, so its clients take the next branch;
//   - otherwise only the first idPrefixBytes are read, to look for the id,
//     and the rest is never asked for.
//
// The id matters: an MCP client matches the error to its call by id, so
// it surfaces the message and keeps the session, whereas go-sdk clients
// treat a null-id 413 as a bare transport failure and close the session.
// To find the id, a streaming token walk over the buffered bytes (run
// only on the refusal path) reads the top-level members of a single JSON
// object, skipping each value, until the first "id" member (see
// requestID for the exact rules). The id is protocol metadata, not
// caller content. The refusal writes no invocation-log row and no log
// line: the SDK handler, and with it every tool handler, never runs, and
// nothing in a body that was not read in full safely identifies a tool;
// the body may also carry values. Apart from the id, the refusal echoes
// no header, body byte or caller declaration.
// Requests without a body (the standalone stream GET and the closing
// DELETE) and every response pass through unchanged.
//
// # One shared SDK server, session-multiplexed by the handler
//
// The SDK's StreamableHTTPHandler creates or looks up an MCP session
// per HTTP session, all against the SAME sdk.Server handle (tool set
// + implementation info are process-wide). Registration therefore
// lives once in server.go; this file only builds the handler over
// that shared handle and drives the HTTP lifecycle. Multiple
// concurrent clients each hold their own MCP session against the one
// server.
//
// # Loopback discipline is structural
//
// The constructor takes ONLY a port; the bind host is hard-coded to
// 127.0.0.1 (LoopbackHost). A grep for net.Listen in this package
// must return exactly one call, and it must hard-code the loopback
// host. Changing the bind host is a design-review event, not a
// routine edit — LoopbackHost is the single source of truth and no
// operator flag, config file, or environment variable can move the
// listener off-host.
//
// # Binding constraint
//
// The E10 charter pins this package's imports to
// core/coretype/config/serve/availability/stdlib + the MCP SDK
// (net/http permitted). The store handle and embedder reach the tool
// handlers through Deps closures the resident-process assembler
// (cmd/recall/serve.go) binds — this package never sees
// internal/store, internal/worker, internal/embed, or internal/llm
// directly.
package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/serve"
)

// LoopbackHost is the ONLY host this package will ever bind, and the
// canonical loopback-host source for MCP-related consumers. The
// package's import charter stays core/coretype/config/serve/
// availability/stdlib + MCP SDK; changing this value is a
// design-review event, not a routine edit.
const LoopbackHost = "127.0.0.1"

// PrincipalHeader is the HTTP request header that carries the caller's
// declaration on the Streamable HTTP transport (SR-11.1). It is the one
// spelling shared by serve (which reads it), the stdio bridge (which sets
// it on every upstream request) and testkit. Serve reads it per request in
// the recall_query and recall_annotate handlers and never caches it; an
// absent or empty header is no declaration. No tool takes an identity
// argument, so the model can neither see nor set it. Serve never logs
// request headers.
const PrincipalHeader = "X-Recall-Principal"

// UnrepresentablePrincipalText is the fixed refusal `recall mcp-stdio`
// gives at start when the declared caller cannot be sent as a
// PrincipalHeader value. It never echoes the value.
const UnrepresentablePrincipalText = "mcp-stdio: the declared caller cannot be sent in the " + PrincipalHeader +
	" header: it must not contain control characters or begin or end with whitespace; nothing was started"

// MaxResponseEventBytes is the largest server-sent event, in bytes, that
// recall's MCP clients accept from serve (128 MiB): the `recall mcp-stdio`
// bridge's upstream client and testkit's MCP dial helpers set it as
// StreamableClientTransport.MaxEventSize. They pin it so the bound is
// explicit and documented rather than an SDK default: go-sdk v1.8.0's
// streamable client applies no cap at all when that field is zero. It is
// the response-side headroom beside the request limit MaxRequestBytes,
// and covers the largest Topic page (1,000 values within their caps,
// JSON-escaped, carried in both structuredContent and the text content).
const MaxResponseEventBytes = 128 << 20

// DefaultReadHeaderTimeout bounds the header-read phase of an
// incoming request. An http.Server that never times out a slow
// client is a resource leak waiting for its first probe; a small
// default keeps the transport safe.
const DefaultReadHeaderTimeout = 10 * time.Second

// DefaultShutdownDrainTimeout bounds how long the ctx-watcher goroutine
// waits for in-flight MCP sessions to drain once ctx is cancelled before
// http.Server.Shutdown gives up. It is semantically distinct from
// DefaultReadHeaderTimeout (a per-request header-read bound) even though
// the value currently coincides; naming it separately lets the drain
// budget be tuned without perturbing the header-read guard.
const DefaultShutdownDrainTimeout = 10 * time.Second

// MaxRequestBytes is the largest MCP request body, in bytes, that serve's
// Streamable HTTP transport accepts (16 MiB). It covers the worst-case
// JSON encoding of a call carrying 1 MiB of value or alias text (at most
// 9 MiB) with room to spare for the call's other arguments. It is the one
// spelling of the limit: serve enforces it (CheckRequestSize), the
// `recall mcp-stdio` bridge refuses a call whose upstream request would
// exceed it, and testkit reads it from here.
const MaxRequestBytes = 16 << 20

// RequestTooLargeText is the refusal a request over MaxRequestBytes gets:
// the message of serve's JSON-RPC error and the text of the bridge's
// oversized-call tool error. It names the limit and echoes nothing of the
// request. Derived from MaxRequestBytes, so the two cannot drift; treat
// it as a constant.
var RequestTooLargeText = "MCP request too large: the limit is " + strconv.Itoa(MaxRequestBytes) + " bytes"

// idPrefixBytes is how much of a body whose declared length is already
// over MaxRequestBytes CheckRequestSize reads before refusing it (64 KiB),
// when the request did not send Expect: 100-continue: only enough to find
// the JSON-RPC id. go-sdk writes "jsonrpc" and "id" first, so the id is in
// the first few dozen bytes. A request that sent Expect: 100-continue has
// none of its body read (see expectsContinue).
const idPrefixBytes = 64 << 10

// requestTooLargeHead and requestTooLargeTail frame the id in serve's
// request-too-large error response (see requestTooLargeBody).
const requestTooLargeHead = `{"jsonrpc":"2.0","id":`

var requestTooLargeTail = func() []byte {
	errObj, err := json.Marshal(struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}{Code: jsonrpc.CodeInvalidRequest, Message: RequestTooLargeText})
	if err != nil {
		// A fixed struct of a string and an int always encodes.
		panic("mcp: encode the request-too-large error: " + err.Error())
	}
	return append(append([]byte(`,"error":`), errObj...), '}')
}()

// requestTooLargeBody is the JSON-RPC 2.0 error response serve answers an
// oversized request with: code -32600 (Invalid Request),
// RequestTooLargeText as the message, and id as the id. id is the
// request's own id exactly as requestID read it (a JSON number or string,
// re-encoded verbatim), or nil for a null id.
func requestTooLargeBody(id json.RawMessage) []byte {
	if id == nil {
		id = json.RawMessage("null")
	}
	body := make([]byte, 0, len(requestTooLargeHead)+len(id)+len(requestTooLargeTail))
	body = append(body, requestTooLargeHead...)
	body = append(body, id...)
	return append(body, requestTooLargeTail...)
}

// requestID returns the JSON-RPC id of an oversized request, read from
// body, the bytes CheckRequestSize already read (at most MaxRequestBytes
// plus one, or idPrefixBytes for a body declared over the limit, so
// possibly truncated; CheckRequestSize does not call it for a body declared
// over the limit with Expect: 100-continue, of which nothing was read). It
// returns nil, for a null id, unless the id can be
// read unambiguously:
//
//   - body must begin (after whitespace) with a JSON object; a batch
//     array or any other value has no single id;
//   - the walk reads that object's top-level member names in order and
//     skips each other member's value token by token, so it never builds
//     a value; any syntax error or the end of body before an "id" member
//     (including a value cut off by the truncation) gives nil;
//   - the first member named exactly "id" (after unescaping, compared
//     case-sensitively, as the SDK decodes it) ends the walk. Its value
//     must be a JSON string or number, else nil (null, true, false, an
//     object or an array is not a usable id);
//   - a number must be followed by at least one more byte of body: a
//     number that reaches the end of body may have been cut off by the
//     truncation (a string's closing quote already proves it whole).
//
// The walk stops at that first "id", so a duplicate "id" member later in
// the body is not detected (the SDK would take the last one); detecting it
// would mean walking the whole body.
func requestID(body []byte) json.RawMessage {
	dec := json.NewDecoder(bytes.NewReader(body))
	// Numbers stay json.Number, so a skipped number out of float64 range
	// is not an error.
	dec.UseNumber()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil
		}
		if key != "id" {
			if !skipJSONValue(dec) {
				return nil
			}
			continue
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil
		}
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 {
			return nil
		}
		switch c := raw[0]; {
		case c == '"':
			// The closing quote proves the string is whole.
			return raw
		case c == '-', c >= '0' && c <= '9':
			// A number is whole only if a byte follows it in body.
			if dec.InputOffset() >= int64(len(body)) {
				return nil
			}
			return raw
		}
		return nil
	}
	return nil
}

// skipJSONValue consumes the next value from dec one token at a time, so
// an object or array is skipped without being built. It reports whether
// the whole value was read.
func skipJSONValue(dec *json.Decoder) bool {
	depth := 0
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return true
		}
	}
}

// CheckRequestSize wraps next with serve's request-size check (see the
// file comment's "Request size"). For a request with a body it reads at
// most MaxRequestBytes plus one byte before next runs:
//
//   - when the declared length already exceeds MaxRequestBytes and the
//     request carries Expect: 100-continue, it refuses at once with a null
//     id and reads none of the body: reading would make Go's server send
//     100 Continue, the client would upload the whole body, and the
//     connection close after the refusal would reach the client as a
//     reset instead of the 413;
//   - when the declared length already exceeds MaxRequestBytes without
//     that Expect, it reads only the first idPrefixBytes of the body, to
//     look for the id, and refuses;
//   - when more than MaxRequestBytes arrived, it refuses;
//   - a refusal is HTTP 413 with a JSON content type and the JSON-RPC
//     error carrying RequestTooLargeText and the request's id when
//     requestID can read it from the bytes read (null otherwise); next is
//     never invoked and nothing is recorded;
//   - otherwise next gets a shallow copy of the request whose body yields
//     exactly the bytes read and whose declared length matches them.
//
// A body that fails to read for any other reason (the client went away
// mid-body) is handed to next as the bytes read followed by that error,
// so next answers it as it would have without the check. A request with
// no body passes through untouched, as does every response.
//
// Exported so that a test's fake upstream can apply serve's exact check.
func CheckRequestSize(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil || r.Body == http.NoBody {
			next.ServeHTTP(w, r)
			return
		}
		if r.ContentLength > MaxRequestBytes {
			if expectsContinue(r) {
				// The client has sent nothing yet; any read would invite
				// the whole body. Refuse with a null id.
				refuseTooLarge(w, nil)
				return
			}
			// Already over the limit: read just enough to find the id. A
			// short or failed read still refuses, with whatever arrived.
			prefix := make([]byte, idPrefixBytes)
			n, _ := io.ReadFull(r.Body, prefix)
			refuseTooLarge(w, requestID(prefix[:n]))
			return
		}
		body, err := readRequestBody(r.Body, r.ContentLength)
		if len(body) > MaxRequestBytes {
			refuseTooLarge(w, requestID(body))
			return
		}
		r2 := new(http.Request)
		*r2 = *r
		r2.TransferEncoding = nil
		if err != nil {
			r2.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), errReader{err}))
			r2.ContentLength = -1
		} else {
			r2.Body = io.NopCloser(bytes.NewReader(body))
			r2.ContentLength = int64(len(body))
		}
		next.ServeHTTP(w, r2)
	})
}

// expectsContinue reports whether r asks for 100 Continue before sending
// its body, by the rule Go's server uses to decide whether to send one:
// the first Expect header value contains the token "100-continue",
// compared case-insensitively, among tokens separated by spaces, tabs or
// commas.
func expectsContinue(r *http.Request) bool {
	for _, tok := range strings.FieldsFunc(r.Header.Get("Expect"), func(c rune) bool {
		return c == ' ' || c == '\t' || c == ','
	}) {
		if strings.EqualFold(tok, "100-continue") {
			return true
		}
	}
	return false
}

// readRequestBody reads body up to MaxRequestBytes plus one byte, the one
// byte that tells a body over the limit from one at it. declared is the
// request's declared length (-1 when unknown, as for a chunked body);
// when it is known and within the limit the buffer is allocated once, at
// the declared length plus that byte, and otherwise it grows as bytes
// arrive. CheckRequestSize never calls it for a declared length over the
// limit. It returns the bytes read and any read error other than the end
// of the body.
func readRequestBody(body io.Reader, declared int64) ([]byte, error) {
	lr := io.LimitReader(body, MaxRequestBytes+1)
	size := 512
	if declared > 0 && declared <= MaxRequestBytes {
		size = int(declared) + 1
	}
	buf := make([]byte, 0, size)
	for {
		if len(buf) == cap(buf) {
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := lr.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
	}
}

// refuseTooLarge writes serve's HTTP 413 refusal of an oversized request
// whose JSON-RPC id is id (nil for null).
func refuseTooLarge(w http.ResponseWriter, id json.RawMessage) {
	body := requestTooLargeBody(id)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusRequestEntityTooLarge)
	// The client may already be gone; there is nobody to tell.
	_, _ = w.Write(body)
}

// errReader is a body remainder that fails with err.
type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// Server is the MCP transport's lifecycle handle. Construct via
// [New]; the zero value is not usable. Server satisfies
// [serve.Server] so a [serve.Host] can drive it through the same
// lifecycle abstraction without either package knowing about the other.
type Server struct {
	port int

	// sdk is the modelcontextprotocol/go-sdk server whose tools were
	// registered in server.go. The Streamable HTTP handler returns
	// this shared handle for every HTTP session — tool set +
	// implementation info are process-wide, one MCP session per HTTP
	// session, all multiplexed by the SDK handler.
	sdk *sdk.Server

	// mu guards the http.Server / address assignment. Start writes
	// them once (before closing readyCh) and Shutdown/Addr read them.
	mu   sync.Mutex
	hs   *http.Server
	addr string
}

// Compile-time proof this type still satisfies the coordinator's
// Server contract.
var _ serve.Server = (*Server)(nil)

// New constructs an MCP transport Server bound to LoopbackHost:port
// whose SDK server exposes every tool in the canonical toolNames
// collection implemented against deps. Port 0 is a legitimate "pick an
// ephemeral port" value that tests use; the caller retrieves the
// resolved address via [Server.Addr] after readiness.
//
// Every required Deps closure (all but RecordRejection) must be non-nil
// — the underlying registration panics otherwise; a wiring bug should fail
// loud at construction rather than mid-request. The bind host stays
// hard-coded to LoopbackHost — no configuration path can move the
// bind off loopback.
func New(port int, deps Deps) *Server {
	return &Server{
		port: port,
		sdk:  newSDKServer(deps),
	}
}

// Name identifies this surface in serve.Host log lines and error
// prefixes.
func (s *Server) Name() string { return "mcp" }

// Addr returns the resolved listen address (host:port) once Start
// has bound the listener. Before Start completes bind it returns the
// empty string. Useful for tests that request port 0 and need to
// learn the ephemeral port.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Start binds LoopbackHost:port, closes readyCh, and serves the MCP
// Streamable HTTP handler until Shutdown is called or ctx is
// cancelled. Every HTTP session is dispatched to the shared SDK
// server via NewStreamableHTTPHandler mounted at the root path.
// Returns nil on graceful shutdown (http.ErrServerClosed absorbed);
// any other error is a genuine bind or serve failure.
func (s *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	// The sole net.Listen in this package, fed by the hard-coded
	// loopback host LoopbackHost (the literal "127.0.0.1"); no
	// configuration path can move the bind off loopback.
	addr := net.JoinHostPort(LoopbackHost, strconv.Itoa(s.port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("mcp: bind %s: %w", addr, err)
	}

	// One handler over the shared SDK server. getServer returns the
	// same handle for every request; the SDK handler multiplexes MCP
	// sessions internally. Mounted at the root path — the sole route,
	// so a testkit client points its Streamable transport Endpoint at
	// the bare base URL. The SDK's own body limit is disabled (negative)
	// and CheckRequestSize enforces MaxRequestBytes in front of it, so an
	// oversized body gets the JSON-RPC 413, never the SDK's plain-text
	// one (see the file comment's "Request size").
	//
	// trackRequestEnd is outermost, so it strips a client's RequestEndHeader
	// before anything else reads the request and gives each POST its token;
	// the Topic write handlers use it to cancel a call whose POST ended
	// (see requestend.go).
	handler := trackRequestEnd(CheckRequestSize(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server {
		return s.sdk
	}, &sdk.StreamableHTTPOptions{MaxRequestBodyBytes: -1})))
	hs := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	s.mu.Lock()
	s.hs = hs
	s.addr = ln.Addr().String()
	s.mu.Unlock()

	close(readyCh)

	// Watch ctx so a coordinator cancel unwinds the listener even if
	// Shutdown has not been called (steady-state failure path in
	// serve.Host). Shutdown honoring http.ErrServerClosed keeps the
	// two paths idempotent.
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), DefaultShutdownDrainTimeout)
		defer cancel()
		_ = hs.Shutdown(shutdownCtx)
	}()

	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("mcp: serve: %w", err)
	}
	return nil
}

// Shutdown stops accepting new connections and closes the listener,
// then drains in-flight MCP sessions. Honors ctx as the drain
// deadline: on ctx.Done() the underlying http.Server stops waiting
// and returns ctx.Err() while any still-in-flight connections keep
// running (their cancellation arrives separately via the ctx wired
// into each request through http.Server.BaseContext in Start).
//
// Safe to call multiple times: after the first successful call the
// underlying http.Server is closed and further Shutdown calls return
// nil. Tolerates the ctx-cancel + Shutdown two-signal pattern — the
// ctx-watcher goroutine in Start and an explicit Shutdown both drive
// hs.Shutdown, which is itself idempotent.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	hs := s.hs
	s.mu.Unlock()
	if hs == nil {
		return nil
	}
	return hs.Shutdown(ctx)
}
