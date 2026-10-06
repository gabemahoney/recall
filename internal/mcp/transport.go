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
//     newSDKServer handle) on an http.Server so every HTTP session
//     is multiplexed by the SDK's own Streamable HTTP machinery —
//     no per-connection accept loop, no local listener file;
//   - close readyCh once the listener is bound (SR-7.2 readiness
//     contract), so a caller that observes readiness can safely
//     issue an MCP request;
//   - serve until the caller's ctx is cancelled or Shutdown is
//     called; on shutdown drain in-flight sessions cleanly, honoring
//     ctx as the drain deadline.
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
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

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
// whose SDK server exposes the three recall tools (recall_query,
// recall_annotate, recall_status) implemented against deps. Port 0
// is a legitimate "pick an ephemeral port" value that tests use; the
// caller retrieves the resolved address via [Server.Addr] after
// readiness.
//
// deps.Query, deps.Annotate, and deps.Status must be non-nil — the
// underlying registration panics otherwise; a wiring bug should fail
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
	// the bare base URL.
	handler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server {
		return s.sdk
	}, nil)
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
