package serve

// Host coordinator: the surface-agnostic lifecycle owner for a set
// of registered Server implementations. Host does three things:
//
//  1. Startup: launch every registered server concurrently, wait
//     until every one closes its readiness channel. If any server's
//     Start returns before signaling ready, abort — shut down the
//     ones that did become ready and return the causal error.
//  2. Steady state: block until the caller's context is cancelled
//     or any server exits early. A steady-state exit is treated as
//     a fatal error for the whole host — one surface disappearing
//     violates the "all registered surfaces up together or none"
//     property, so we stop the peers and return the
//     causal error.
//  3. Shutdown: fan Shutdown out to every server in parallel with a
//     bounded per-server timeout, wait for all Start goroutines to
//     return, then Run returns.
//
// The coordinator never imports internal/mcp (or any binding
// package) — the Server interface is the entire coupling. This lets
// a test exercise Host with fake servers that record the ready/shutdown
// call sequence without any protocol machinery.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// DefaultShutdownTimeout bounds each server's Shutdown call. The
// coordinator uses this when NewHost is called without an explicit
// timeout. Ten seconds is generous for in-process drain of the
// small handful of surfaces recall hosts today; a stuck server
// still exits within a bounded budget rather than wedging the
// process indefinitely.
const DefaultShutdownTimeout = 10 * time.Second

// Host owns the lifecycle of a fixed set of Server implementations.
// Construct via NewHost; the zero value is not usable. Host is
// single-use — one Run call, then discard. This matches the resident
// process shape (one serve invocation → one Host lifetime) and
// keeps the state machine trivial.
type Host struct {
	servers         []Server
	shutdownTimeout time.Duration

	// Tests can hold a watcher's notification after its server signals ready.
	beforeReadyNotify func()
}

// NewHost builds a Host over a fixed server set. The slice order
// does not affect startup (which is concurrent) but is preserved
// as the enumeration order for shutdown fan-out and for error
// messages, so an operator reading a log sees a stable ordering.
//
// shutdownTimeout is the per-server budget for each Shutdown call.
// Pass 0 to accept the DefaultShutdownTimeout.
func NewHost(shutdownTimeout time.Duration, servers ...Server) *Host {
	if shutdownTimeout <= 0 {
		shutdownTimeout = DefaultShutdownTimeout
	}
	return &Host{servers: servers, shutdownTimeout: shutdownTimeout}
}

// Run drives the host through its lifecycle. It blocks until the
// process should exit and returns nil for a clean shutdown or an
// error describing the causal failure.
//
// Semantics:
//
//   - Empty server set: Run blocks on ctx and returns ctx.Err() on
//     cancellation (or nil if ctx is Background-derived and never
//     cancels). The empty case is not an error — a caller may set
//     up a serve host and disable both surfaces via configuration.
//
//   - Startup failure: if any server's Start returns before its
//     readiness signal, Run cancels the shared run context,
//     Shutdown-fans on every server that already reached ready,
//     drains the remaining Start goroutines, and returns an error
//     wrapping the causal server's failure. Servers that did NOT
//     reach ready are assumed to be aborting from ctx cancel and
//     are not sent Shutdown — the contract asks them to release
//     resources on ctx.Done inside Start itself.
//
//   - Steady-state failure: after all servers are ready, if any
//     server's Start returns (whether nil or error), Run treats
//     that as the shutdown trigger — one surface disappearing
//     mid-run violates the "up together" property, so peers are
//     stopped. A nil steady-state return propagates as nil.
//
//   - Graceful cancellation: if ctx is cancelled after readiness,
//     Run cancels the internal run context (letting each Start
//     unwind on its own terms), fans Shutdown, waits for all
//     Start returns, and returns nil. The ctx cancellation
//     itself is the operator's intent, not an error.
func (h *Host) Run(ctx context.Context) error {
	n := len(h.servers)
	if n == 0 {
		<-ctx.Done()
		if err := ctx.Err(); errors.Is(err, context.Canceled) {
			return nil
		}
		return ctx.Err()
	}

	runCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()

	type exit struct {
		idx int
		err error
	}
	exits := make(chan exit, n)
	readyIdx := make(chan int, n)
	readyState := make([]bool, n)
	readyChans := make([]chan struct{}, n)

	// Spawn one goroutine per server for Start and a lightweight
	// watcher that translates a readiness-channel close into an
	// index on the shared readyIdx channel. Two goroutines per
	// server keeps the select in the wait loop simple: it only
	// picks between "one server ready" and "one server exited".
	for i, srv := range h.servers {
		i, srv := i, srv
		readyCh := make(chan struct{})
		readyChans[i] = readyCh
		go func() {
			select {
			case <-readyCh:
			case <-runCtx.Done():
				return
			}
			if h.beforeReadyNotify != nil {
				h.beforeReadyNotify()
			}
			select {
			case readyIdx <- i:
			case <-runCtx.Done():
			}
		}()
		go func() {
			exits <- exit{idx: i, err: srv.Start(runCtx, readyCh)}
		}()
	}

	drainRemaining := func(alreadyReceived int) {
		for k := alreadyReceived; k < n; k++ {
			<-exits
		}
	}
	// A readiness close can precede an abort even when its watcher
	// has not delivered the index yet. Read the source channels before
	// compensating so those servers still receive Shutdown.
	refreshReady := func() {
		for i, readyCh := range readyChans {
			select {
			case <-readyCh:
				readyState[i] = true
			default:
			}
		}
	}

	// Phase 1: wait for every server to close its readiness
	// channel OR one server to exit before it does.
	readyCount := 0
	for readyCount < n {
		select {
		case i := <-readyIdx:
			if !readyState[i] {
				readyState[i] = true
				readyCount++
			}
		case r := <-exits:
			// Startup abort. Compensate the servers that reached
			// ready (Shutdown-fan), then wait for the remaining
			// Start goroutines to return via ctx cancel.
			cancelAll()
			refreshReady()
			h.shutdownReady(readyState, r.idx)
			drainRemaining(1)
			if r.err == nil {
				r.err = fmt.Errorf("%s: Start returned before signaling readiness", h.servers[r.idx].Name())
			}
			return fmt.Errorf("serve.Host: startup: %s: %w", h.servers[r.idx].Name(), r.err)
		case <-ctx.Done():
			cancelAll()
			refreshReady()
			h.shutdownReady(readyState, -1)
			drainRemaining(0)
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		}
	}

	// Phase 2: all ready. Block until ctx cancelled or any server
	// exits. A steady-state exit is treated as a fatal for the
	// whole host — one surface disappearing violates the "up
	// together" property.
	var runErr error
	received := 0
	select {
	case r := <-exits:
		received = 1
		cancelAll()
		if r.err != nil && !errors.Is(r.err, context.Canceled) {
			runErr = fmt.Errorf("serve.Host: %s: %w", h.servers[r.idx].Name(), r.err)
		}
	case <-ctx.Done():
		cancelAll()
		if err := ctx.Err(); !errors.Is(err, context.Canceled) {
			runErr = err
		}
	}

	// Shutdown-fan on every server (each already saw ctx cancel;
	// Shutdown gives it a bounded budget to finish draining). Then
	// wait for every Start to return.
	h.shutdownAll()
	drainRemaining(received)
	return runErr
}

// shutdownReady fans Shutdown out to every server that closed its
// readiness channel. skipIdx (>=0) marks the server whose Start
// return we already consumed — its Shutdown is not called because
// (a) it never claimed ready or (b) it is already unwinding on its
// own. Passing skipIdx=-1 shuts down every ready server.
func (h *Host) shutdownReady(ready []bool, skipIdx int) {
	var wg sync.WaitGroup
	for i, srv := range h.servers {
		if !ready[i] || i == skipIdx {
			continue
		}
		srv := srv
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), h.shutdownTimeout)
			defer cancel()
			_ = srv.Shutdown(ctx)
		}()
	}
	wg.Wait()
}

// shutdownAll fans Shutdown out to every server in the host. Used
// on the steady-state exit path where every server is presumed to
// have reached ready (Phase 2 only runs after full readiness).
// Errors are intentionally swallowed here — the coordinator's Run
// return value reports the causal failure; per-server Shutdown
// errors during compensation are best-effort.
func (h *Host) shutdownAll() {
	var wg sync.WaitGroup
	for _, srv := range h.servers {
		srv := srv
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), h.shutdownTimeout)
			defer cancel()
			_ = srv.Shutdown(ctx)
		}()
	}
	wg.Wait()
}
