// Package rest hosts the loopback-only REST binding surface of the
// recall serve process (SR-7.1, SR-7.2, E10 Task 1 subtask hk). This
// file lands the lifecycle-level scaffold only: bind, serve, drain,
// shut down. Route handlers land in E10 Task 3; the empty
// http.ServeMux this file installs today is a deliberate placeholder
// whose only job is to make the listener's readiness observable
// (a bound socket is a bound socket regardless of what handler it
// dispatches to).
//
// # Loopback discipline is structural
//
// The constructor takes ONLY a port; the bind host is hard-coded
// to 127.0.0.1 (LoopbackHost). No operator flag, config file, or
// environment variable can move the listener off-host. This
// matches the E10 charter's phrasing: "REST bound to 127.0.0.1
// structurally — binding to a non-loopback address impossible, not
// merely default-off." A grep for `net.Listen` in this package
// must return exactly one call, and it must hard-code the loopback
// host. If a future maintainer wants to expose the service off-box,
// they must delete that hard-code — the change is auditable at a
// glance.
//
// # Binding constraint
//
// Per the E10 charter this package imports core/coretype/config/
// serve/stdlib only. It NEVER imports internal/store,
// internal/worker, or internal/ingest — the resident-process
// coordinator (internal/serve) passes any needed *store.Store handle
// to future handlers via constructor arguments once those handlers
// land.
package rest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/serve"
)

// LoopbackHost is the ONLY host this package will ever bind. Exported
// so tests can assert against the same constant that Start uses;
// changing it is a design-review event, not a routine edit.
const LoopbackHost = "127.0.0.1"

// DefaultReadHeaderTimeout bounds the header-read phase of an
// incoming request. Even with no handlers installed today, an
// http.Server that never times out a slow client is a resource leak
// waiting for its first probe; a small default here keeps the
// scaffold safe for E10 Task 3 to reuse.
const DefaultReadHeaderTimeout = 10 * time.Second

// Server is the REST binding surface's lifecycle handle. Construct
// via New; the zero value is not usable. Server satisfies
// serve.Server so a serve.Host can drive it alongside the MCP
// transport without either package knowing about the other.
type Server struct {
	port int
	deps Deps

	// mu guards the http.Server / listener assignment. Start writes
	// them once (before closing readyCh) and Shutdown reads them.
	mu   sync.Mutex
	hs   *http.Server
	ln   net.Listener
	addr string
}

// Compile-time proof this type still satisfies the coordinator's
// Server contract. Catches a signature drift at build time rather
// than at cmd/recall/serve.go's coordinator registration.
var _ serve.Server = (*Server)(nil)

// New constructs a REST Server bound to LoopbackHost:port with the
// two core closures deps carries. Port 0 is a legitimate "pick an
// ephemeral port" value that tests use; the caller retrieves the
// resolved address via Addr after readiness.
//
// deps.Query and deps.Annotate must be non-nil — the mux registration
// panics otherwise; a wiring bug should fail loud at construction
// rather than mid-request. The bind host stays hard-coded to
// LoopbackHost — deps intentionally carries no address knob.
func New(port int, deps Deps) *Server {
	if deps.Query == nil {
		panic("rest.New: Deps.Query is nil")
	}
	if deps.Annotate == nil {
		panic("rest.New: Deps.Annotate is nil")
	}
	if deps.Status == nil {
		panic("rest.New: Deps.Status is nil")
	}
	return &Server{port: port, deps: deps}
}

// Name identifies this surface in serve.Host log lines and error
// prefixes.
func (s *Server) Name() string { return "rest" }

// Addr returns the resolved listen address (host:port) once Start
// has bound the listener. Before Start completes bind it returns
// the empty string. Useful for tests that request port 0 and need
// to learn the ephemeral port.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Start binds LoopbackHost:port, closes readyCh, and serves the
// registered routes until Shutdown is called or ctx is cancelled.
// Returns nil on graceful shutdown (http.ErrServerClosed absorbed);
// any other error is a genuine bind or serve failure.
//
// Route registration (POST /v1/query, POST /v1/annotate) is applied
// via registerRoutes; unknown paths surface as 404.
func (s *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	addr := net.JoinHostPort(LoopbackHost, strconv.Itoa(s.port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("rest: bind %s: %w", addr, err)
	}
	mux := http.NewServeMux()
	registerRoutes(mux, s.deps)
	hs := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	s.mu.Lock()
	s.ln = ln
	s.hs = hs
	s.addr = ln.Addr().String()
	s.mu.Unlock()

	close(readyCh)

	// Watch ctx so a coordinator cancel unwinds the listener even
	// if Shutdown has not been called (steady-state failure path
	// in serve.Host). Shutdown honoring http.ErrServerClosed keeps
	// the two paths idempotent.
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), DefaultReadHeaderTimeout)
		defer cancel()
		_ = hs.Shutdown(shutdownCtx)
	}()

	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("rest: serve: %w", err)
	}
	return nil
}

// Shutdown stops accepting new connections, drains in-flight
// requests, and closes the listener. Honors ctx as the drain
// deadline: on ctx.Done() the underlying http.Server aborts open
// connections and returns ctx.Err().
//
// Safe to call multiple times: after the first successful call the
// underlying http.Server is closed and further Shutdown calls
// return nil.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	hs := s.hs
	s.mu.Unlock()
	if hs == nil {
		return nil
	}
	return hs.Shutdown(ctx)
}
