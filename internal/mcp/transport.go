// Package mcp hosts the Model Context Protocol binding surface of
// the recall serve process (SR-7.1, SR-7.2, E10 Task 1 subtask hk).
// This file lands the lifecycle-level transport scaffold only: bind
// a unix-domain socket at a deterministic per-state-directory path,
// accept incoming connections, close them immediately (SDK/tool
// wiring lands in E10 Task 2), and remove the socket file on
// shutdown. The accept loop is the piece under lifecycle control;
// it is the whole point of the Task 1 scaffold that the socket is
// bound and reachable so downstream tasks can be tested end-to-end.
//
// # Why a socket path derived from the state directory
//
// A unix socket lives in the filesystem; a resident recall process
// already owns its state directory (SR-1.1). Colocating the socket
// there means (a) there is exactly one canonical path per state
// directory (grep-visible: SocketPath is the one resolver), (b) the
// path inherits the directory's ownership/permissions, and (c) a
// stale socket from a crashed predecessor is trivially detectable
// and removable at start-up.
//
// # Binding constraint
//
// Per the E10 charter this package imports core/coretype/config/
// serve/stdlib only. It NEVER imports internal/store,
// internal/worker, or internal/ingest — the resident-process
// coordinator (internal/serve) passes any needed *store.Store handle
// to the SDK-facing tool implementations once those land in E10
// Task 2.
package mcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/gabemahoney/recall/internal/serve"
)

// SocketFileName is the socket basename inside the state directory.
// Chosen to sort adjacent to recall.db for operator-visible
// directory listings.
const SocketFileName = "mcp.sock"

// SocketPath returns the deterministic unix-socket path for a given
// resolved state directory. Callers (tests, future MCP clients on
// the same box, log messages) share this one resolver.
func SocketPath(stateDir string) string {
	return filepath.Join(stateDir, SocketFileName)
}

// Server is the MCP transport's lifecycle handle. Construct via
// New; the zero value is not usable. Server satisfies serve.Server
// so a serve.Host can drive it alongside the REST surface without
// either package knowing about the other.
type Server struct {
	stateDir string
	path     string

	// mu guards the listener assignment. Start writes once (before
	// closing readyCh); Shutdown reads.
	mu sync.Mutex
	ln net.Listener

	// closing is set by Shutdown to distinguish "expected accept
	// failure due to closed listener" from a genuine accept error
	// worth surfacing. atomic so Accept-loop reads do not race
	// Shutdown's write on a fast shutdown path.
	closing atomic.Bool

	// wg tracks in-flight per-connection goroutines. Shutdown
	// waits on this after closing the listener so the socket file
	// removal races nothing.
	wg sync.WaitGroup
}

// Compile-time proof this type still satisfies the coordinator's
// Server contract.
var _ serve.Server = (*Server)(nil)

// New constructs an MCP transport Server whose listener lives at
// SocketPath(stateDir). The state directory MUST already exist
// (the caller's OpenRuntime / ResolveStateDir contract) — this
// constructor does no filesystem work; binding happens in Start.
func New(stateDir string) *Server {
	return &Server{stateDir: stateDir, path: SocketPath(stateDir)}
}

// Name identifies this surface in serve.Host log lines and error
// prefixes.
func (s *Server) Name() string { return "mcp" }

// Addr returns the socket path this server binds to. Available
// before Start is called so tests can dial it after readiness.
func (s *Server) Addr() string { return s.path }

// Start removes any stale predecessor socket, binds the unix
// listener, closes readyCh, and accepts connections until ctx is
// cancelled or Shutdown is called. Returns nil on graceful
// shutdown; any other error is a genuine bind or accept failure.
//
// Per-connection handling is intentionally a no-op today: the SDK
// handshake and recall_query / recall_annotate tool dispatch land
// in E10 Task 2. Closing the connection immediately means a
// mis-wired probe against the socket fails fast rather than hanging
// on a half-open protocol.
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
	s.mu.Lock()
	s.ln = ln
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
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			return fmt.Errorf("mcp: accept: %w", err)
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			// E10 Task 2 replaces this with the modelcontextprotocol/
			// go-sdk server dispatch. Today: close immediately.
			_ = c.Close()
		}(conn)
	}
}

// Shutdown stops accepting new connections, waits for in-flight
// per-connection goroutines to finish, and removes the socket
// file. Honors ctx as the drain deadline: on ctx.Done() the drain
// is abandoned and ctx.Err() is returned; the socket file removal
// still runs so the next start does not fail on stale state.
//
// Safe to call multiple times: after the first successful call the
// listener is nil and further calls return nil.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	ln := s.ln
	s.ln = nil
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	s.closing.Store(true)
	closeErr := ln.Close()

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

	// Best-effort socket file removal. A stale file at start-up
	// is expected and handled by Start; the removal here keeps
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
