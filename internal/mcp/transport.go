// Package mcp hosts the Model Context Protocol binding surface of
// the recall serve process (SR-7.1, SR-7.2). This file wires the
// SDK server built in server.go onto a unix-domain-socket listener
// under the surface-agnostic serve.Server lifecycle contract:
//
//   - bind a unix socket at SocketPath(stateDir) — one canonical
//     path per state directory, colocated with recall.db so it
//     inherits the directory's ownership/permissions;
//   - close readyCh once the socket is bound (SR-7.2 readiness
//     contract), so a caller that observes readiness can safely
//     dial the socket;
//   - accept until the caller's ctx is cancelled or Shutdown is
//     called; each accepted connection gets its own MCP session
//     (SDK's Server.Run over an IOTransport on the conn);
//   - on shutdown, close the listener, close every live conn to
//     unblock its in-flight session, wait for the accept loop and
//     every session goroutine to return, then remove the socket
//     file so the next start does not fail on stale state.
//
// # Why one Server.Run per connection
//
// The SDK's Server.Run "runs the server over the given transport,
// which must be persistent … a convenience for servers that handle
// a single session (or one session at a time)". A unix socket
// yields one persistent stream per accept — the natural pairing.
// Multiple concurrent clients each hold their own session with the
// SAME sdk.Server handle (tool set + implementation info are
// shared), so registration lives once in server.go and every
// accepted conn is a bind-and-Run against the shared server.
//
// # Binding constraint
//
// The E10 charter pins this package's imports to
// core/coretype/config/serve/stdlib + the MCP SDK. The store handle
// and embedder reach the tool handlers through Deps closures the
// resident-process assembler (cmd/recall/serve.go) binds — this
// package never sees internal/store, internal/worker,
// internal/embed, or internal/llm directly.
package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/serve"
)

// SocketFileName is the socket basename inside the state directory.
// Chosen to sort adjacent to recall.db for operator-visible
// directory listings.
const SocketFileName = "mcp.sock"

// SocketPath returns the deterministic unix-socket path for a given
// resolved state directory. Callers (tests, MCP clients on the
// same box, log messages) share this one resolver.
func SocketPath(stateDir string) string {
	return filepath.Join(stateDir, SocketFileName)
}

// Server is the MCP transport's lifecycle handle. Construct via
// [New]; the zero value is not usable. Server satisfies
// [serve.Server] so a [serve.Host] can drive it alongside the REST
// surface without either package knowing about the other.
type Server struct {
	stateDir string
	path     string

	// sdk is the modelcontextprotocol/go-sdk server whose tools
	// were registered in server.go. Every accepted unix connection
	// spins up a Server.Run against this shared handle — tool set
	// + implementation info are process-wide, one session per conn.
	sdk *sdk.Server

	// sessionCtx / sessionCancel drive the ctx-cancel path into
	// every in-flight sdk.Server.Run. Shutdown cancels sessionCtx
	// so each Run sees ctx.Done() and closes its session; combined
	// with the conn-close below (which unblocks the underlying
	// IOTransport read) that gives a two-signal drain even when a
	// client leaves the socket idle mid-request.
	sessionCtx    context.Context
	sessionCancel context.CancelFunc

	// mu guards the listener + conns map. Start assigns them
	// (before closing readyCh); Shutdown consumes them.
	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}

	// closing is set by Shutdown (or by the ctx-watcher inside
	// Start) so the Accept loop distinguishes the expected "use of
	// closed network connection" from a genuine accept failure.
	// atomic so Accept-loop reads do not race Shutdown's write on
	// a fast shutdown path.
	closing atomic.Bool

	// wg tracks in-flight session goroutines. Shutdown waits on
	// this after closing the listener + all live conns so the
	// socket-file removal races nothing.
	wg sync.WaitGroup
}

// Compile-time proof this type still satisfies the coordinator's
// Server contract.
var _ serve.Server = (*Server)(nil)

// New constructs an MCP transport Server whose listener lives at
// SocketPath(stateDir) and whose SDK server exposes the two recall
// tools (recall_query, recall_annotate) implemented against deps.
//
// deps.Query and deps.Annotate must be non-nil — the underlying
// registration panics otherwise; a wiring bug should fail loud at
// construction rather than mid-request. The state directory MUST
// already exist (the caller's OpenRuntime / ResolveStateDir
// contract) — this constructor does no filesystem work; binding
// happens in Start.
func New(stateDir string, deps Deps) *Server {
	return &Server{
		stateDir: stateDir,
		path:     SocketPath(stateDir),
		sdk:      newSDKServer(deps),
		conns:    make(map[net.Conn]struct{}),
	}
}

// Name identifies this surface in serve.Host log lines and error
// prefixes.
func (s *Server) Name() string { return "mcp" }

// Addr returns the socket path this server binds to. Available
// before Start is called so tests can dial it after readiness.
func (s *Server) Addr() string { return s.path }

// Start removes any stale predecessor socket, binds the unix
// listener, closes readyCh, and accepts connections until ctx is
// cancelled or Shutdown is called. Each accepted connection gets
// its own SDK session via sdk.Server.Run over an IOTransport that
// reads/writes on the conn. Returns nil on graceful shutdown; any
// other error is a genuine bind or accept failure.
func (s *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	// Remove a stale socket from a crashed predecessor. os.Remove
	// on a non-existent path is not-exist, which we tolerate; any
	// other stat/permission error surfaces so the operator sees
	// the real reason bind will fail.
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("mcp: remove stale socket %q: %w", s.path, err)
	}

	ln, err := net.Listen("unix", s.path)
	if err != nil {
		return fmt.Errorf("mcp: bind unix %q: %w", s.path, err)
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.ln = ln
	s.sessionCtx = sessionCtx
	s.sessionCancel = sessionCancel
	s.mu.Unlock()

	close(readyCh)

	// Watch ctx so a coordinator cancel unwinds the accept loop
	// even if Shutdown has not been called. Setting closing before
	// closing the listener makes the Accept-loop error handling
	// deterministic: any Accept error observed after closing=true
	// is the expected "use of closed network connection" and Start
	// returns nil.
	go func() {
		<-ctx.Done()
		s.closing.Store(true)
		sessionCancel()
		_ = ln.Close()
		s.closeAllConns()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			return fmt.Errorf("mcp: accept: %w", err)
		}
		s.registerConn(conn)
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer s.unregisterConn(c)
			defer c.Close()
			transport := &sdk.IOTransport{
				Reader: nopReadCloser{c},
				Writer: nopWriteCloser{c},
			}
			// A session Run error is not a lifecycle failure of
			// the transport — a mis-framed client, an aborted
			// handshake, or a plain disconnect all surface as an
			// error here. The transport keeps accepting; the
			// coordinator only sees a lifecycle failure if the
			// Accept loop itself dies.
			_ = s.sdk.Run(sessionCtx, transport)
		}(conn)
	}
}

// Shutdown stops accepting new connections, cancels the shared
// session context (so every in-flight sdk.Server.Run sees
// ctx.Done()), closes every live conn (which unblocks the
// IOTransport's blocking Read even if the session's ctx-close
// dispatch has not yet reached the transport), waits for in-flight
// session goroutines to finish, and removes the socket file.
// Honors ctx as the drain deadline: on ctx.Done() the drain is
// abandoned and ctx.Err() is returned; the socket-file removal
// still runs so the next start does not fail on stale state.
//
// Safe to call multiple times: after the first successful call the
// listener is nil and further calls return nil.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	ln := s.ln
	s.ln = nil
	cancel := s.sessionCancel
	s.sessionCancel = nil
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	s.closing.Store(true)
	if cancel != nil {
		cancel()
	}
	closeErr := ln.Close()
	s.closeAllConns()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	var drainErr error
	select {
	case <-done:
	case <-ctx.Done():
		drainErr = ctx.Err()
	}

	// Best-effort socket file removal. A stale file at start-up is
	// expected and handled by Start; the removal here keeps
	// operator-visible directory listings tidy on the happy path.
	_ = os.Remove(s.path)

	if drainErr != nil {
		return drainErr
	}
	if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		return fmt.Errorf("mcp: close listener: %w", closeErr)
	}
	return nil
}

// registerConn / unregisterConn / closeAllConns keep a live set of
// accepted conns so Shutdown can force-close them. Closing the net
// conn is the fast path that guarantees the IOTransport's read
// unblocks — the sessionCancel drives the SDK's own shutdown
// discipline, but a mis-behaved session that never checks ctx would
// otherwise wedge the drain until its client disconnected.
func (s *Server) registerConn(c net.Conn) {
	s.mu.Lock()
	if s.conns != nil {
		s.conns[c] = struct{}{}
	}
	s.mu.Unlock()
}

func (s *Server) unregisterConn(c net.Conn) {
	s.mu.Lock()
	if s.conns != nil {
		delete(s.conns, c)
	}
	s.mu.Unlock()
}

func (s *Server) closeAllConns() {
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.conns = map[net.Conn]struct{}{}
	s.mu.Unlock()
}

// nopReadCloser / nopWriteCloser adapt a net.Conn to
// sdk.IOTransport's io.ReadCloser + io.WriteCloser fields WITHOUT
// letting either half close the conn independently. The per-session
// goroutine already closes the net.Conn once (defer c.Close()); if
// we passed the raw conn on both sides the transport's own close
// path could double-close and the Close error dance would need to
// tolerate that. Wrapping keeps the closer discipline single-source.
type nopReadCloser struct{ io.Reader }

func (nopReadCloser) Close() error { return nil }

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
