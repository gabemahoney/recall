// Package serve owns the surface-agnostic process lifecycle of the
// resident `recall serve` command (SR-7.2, E10 Task 1). It answers
// two orthogonal questions:
//
//  1. What is the shape of a hosted server? (Server interface, this file)
//  2. How does a set of hosted servers start, run, and shut down
//     together as a unit? (Host coordinator, host.go)
//
// The package is deliberately surface-agnostic: it never mentions
// MCP or REST, imports neither internal/mcp nor internal/rest, and
// exposes no protocol-specific knobs. The two concrete binding
// surfaces implement Server in their own packages, plug into a Host
// through NewHost, and the coordinator runs them behind a single
// context-driven lifecycle.
//
// # Why an interface at this seam
//
// Every hosted server has to (a) bind its listener, (b) tell the
// world it is ready to accept traffic, and (c) shut down honoring a
// bounded context. Everything else (protocol framing, request
// dispatch, wire format) varies wildly per surface. Elevating those
// three obligations into a small interface lets the coordinator
// treat MCP and REST identically for the purposes of startup
// ordering, error handling, and graceful shutdown — which is the
// whole point of the E10 lifecycle promise: either both surfaces
// are up together or neither is (SR-7.2).
//
// # Runtime split
//
// This package also owns internal/serve/runtime.go, which assembles
// the store handle + background workers. That file DOES import
// internal/store and internal/worker (it is the process host, not a
// binding surface) — the constraint the E10 charter pins is that
// binding surfaces (internal/rest, internal/mcp) may only reach the
// store/workers indirectly, through the *store.Store handle Runtime
// exposes. Keeping the assembly here means cmd/recall/serve.go
// stays pure wiring and cmd/ does not import store/worker directly
// (matches cmd/recall/main.go's "no store package under cmd/" rule).
package serve

import "context"

// Server is the surface-agnostic lifecycle contract every hosted
// server (MCP, REST, future) implements. The interface is
// intentionally minimal so a new surface can be added without
// re-negotiating with the coordinator.
//
// # Ready signaling
//
// Start is blocking. Once the server has successfully bound its
// listener (or otherwise reached a state where it is prepared to
// accept work), it MUST close readyCh exactly once. The Host
// coordinator gates its "all up" transition on that close so a
// caller can assume every reachable surface is genuinely reachable
// once Run returns from its startup phase.
//
// If Start returns before readyCh closes, the coordinator treats
// the return as a startup failure and propagates the error verbatim.
// A double-close of readyCh is a programmer error (Go will panic).
//
// # Shutdown discipline
//
// Shutdown is called by the coordinator on every server that
// signaled ready — either because the caller's context was
// cancelled (graceful path) or because a sibling server aborted
// startup (compensation path). Shutdown honors its own ctx as the
// hard deadline; on ctx.Done() the implementation may abort the
// drain and return ctx.Err(). Implementations must tolerate the
// two-signal pattern (context cancel on Start + Shutdown call)
// without deadlocking, since the coordinator drives both.
//
// # Naming
//
// Name returns a short, stable identifier used in coordinator
// error messages and operator-facing logs ("mcp", "rest"). It must
// not be empty and must not vary across the server's lifetime.
type Server interface {
	// Name identifies the server in log lines and error prefixes.
	Name() string

	// Start binds the listener and serves until ctx is cancelled
	// or an unrecoverable serving error occurs. It MUST close
	// readyCh once the server is ready to accept traffic; the
	// coordinator interprets a return-before-close as a startup
	// error and shuts down siblings that reached ready. On
	// graceful shutdown (ctx cancel followed by Shutdown), Start
	// returns nil.
	Start(ctx context.Context, readyCh chan<- struct{}) error

	// Shutdown stops accepting new work, drains in-flight
	// requests, and releases the listener. Callers pass a bounded
	// context — on ctx.Done() the implementation may abort the
	// drain and return ctx.Err(). Safe to call multiple times.
	Shutdown(ctx context.Context) error
}
