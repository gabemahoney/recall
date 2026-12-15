package serve

// Host coordinator unit tests. Pins
// the four lifecycle-shaped promises the coordinator makes, using
// race-safe fake serve.Server implementations that never touch a
// listener, a socket, or a store. The whole point of the surface-
// agnostic Server interface is that Host can be exercised end-to-end
// without any protocol machinery — these tests are the proof.
//
// Scenarios pinned here:
//
//  1. Happy-path: every server reaches ready, ctx is cancelled, Run
//     returns nil and Shutdown fired on every server exactly once.
//  2. Startup failure: one server's Start returns error before
//     signaling ready — Run returns the wrapped causal error, and the
//     peer that DID reach ready gets Shutdown (compensation path).
//  3. Steady-state exit: after all servers ready, one server's Start
//     returns nil on its own — the coordinator treats it as fatal and
//     shuts down the peers ("up together" property).
//  4. Empty server set: Run blocks on ctx and returns nil when the
//     caller cancels — an empty host is a legitimate configuration,
//     not an error.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// fakeServer is a race-safe test double for serve.Server. It records
// how many times Start and Shutdown were called, whether readiness
// was signaled, and gives the test hooks to shape the behavior
// (fail-before-ready, steady-state exit after ready). Every field
// mutated after construction is either behind mu or an atomic.
type fakeServer struct {
	name string

	// Behavior knobs (set before Start; read from goroutines).
	failBeforeReady error           // if non-nil, Start returns this WITHOUT closing readyCh
	exitAfterReady  error           // if set, Start signals ready then returns this (steady-state exit)
	beforeStart     <-chan struct{} // gate before signaling ready (or failing)
	afterReady      func()          // hook after closing readyCh
	exitDelay       time.Duration   // delay between signaling ready and returning exitAfterReady

	// Recorded state.
	startCalls    atomic.Int32
	shutdownCalls atomic.Int32
	signaledReady atomic.Bool

	// stopCh unblocks Start on graceful shutdown (Shutdown or ctx
	// cancel after ready). Closed exactly once by whichever comes
	// first; mu guards the once-only close.
	mu     sync.Mutex
	stopCh chan struct{}
}

func newFakeServer(name string) *fakeServer {
	return &fakeServer{name: name, stopCh: make(chan struct{})}
}

func (f *fakeServer) Name() string { return f.name }

func (f *fakeServer) Start(ctx context.Context, readyCh chan<- struct{}) error {
	f.startCalls.Add(1)
	if f.beforeStart != nil {
		select {
		case <-f.beforeStart:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.failBeforeReady != nil {
		return f.failBeforeReady
	}
	close(readyCh)
	f.signaledReady.Store(true)
	if f.afterReady != nil {
		f.afterReady()
	}
	if f.exitAfterReady != nil {
		if f.exitDelay > 0 {
			select {
			case <-time.After(f.exitDelay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return f.exitAfterReady
	}
	// Block until Shutdown or ctx cancellation. Either is a graceful
	// return.
	select {
	case <-f.stopCh:
	case <-ctx.Done():
	}
	return nil
}

func (f *fakeServer) Shutdown(ctx context.Context) error {
	f.shutdownCalls.Add(1)
	f.mu.Lock()
	select {
	case <-f.stopCh:
	default:
		close(f.stopCh)
	}
	f.mu.Unlock()
	return nil
}

// TestHost_HappyPath_CtxCancel pins scenario 1: all servers reach
// ready, caller cancels ctx, coordinator drives Shutdown on every
// server, Run returns nil.
func TestHost_HappyPath_CtxCancel(t *testing.T) {
	t.Parallel()
	a := newFakeServer("alpha")
	b := newFakeServer("bravo")
	host := NewHost(time.Second, a, b)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(ctx) }()

	// Give both servers time to reach ready before cancelling. Poll
	// signaledReady rather than sleeping a fixed duration so the
	// test is robust under -race scheduling.
	waitFor(t, 2*time.Second, func() bool {
		return a.signaledReady.Load() && b.signaledReady.Load()
	}, "both servers signal ready")

	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run: unexpected error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s of ctx cancel")
	}

	if got := a.shutdownCalls.Load(); got != 1 {
		t.Errorf("alpha: Shutdown called %d times, want 1", got)
	}
	if got := b.shutdownCalls.Load(); got != 1 {
		t.Errorf("bravo: Shutdown called %d times, want 1", got)
	}
}

// TestHost_StartupFailure pins scenario 2: one server fails Start
// before readiness. Run returns the wrapped causal error; the peer
// that DID reach ready receives Shutdown so no listener is leaked.
// The failing server itself is NOT Shutdown — the coordinator treats
// its own Start return as its unwind.
func TestHost_StartupFailure(t *testing.T) {
	t.Parallel()
	fatalErr := errors.New("bind refused")
	good := newFakeServer("good")
	bad := newFakeServer("bad")
	bad.failBeforeReady = fatalErr
	goodReady := make(chan struct{})
	good.afterReady = func() { close(goodReady) }
	bad.beforeStart = goodReady

	host := NewHost(time.Second, good, bad)
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(context.Background()) }()

	select {
	case err := <-runErr:
		if err == nil {
			t.Fatal("Run: nil error, want startup failure")
		}
		if !errors.Is(err, fatalErr) {
			t.Errorf("Run: err=%v, want wrapping %v", err, fatalErr)
		}
		if !strings.Contains(err.Error(), "bad") {
			t.Errorf("Run: err=%q, want mention of failing server name 'bad'", err.Error())
		}
	case <-time.After(time.Minute):
		t.Fatal("Run did not return within a minute after startup failure")
	}

	if got := good.shutdownCalls.Load(); got != 1 {
		t.Errorf("good: Shutdown called %d times, want 1 (compensation on ready peer)", got)
	}
	if got := bad.shutdownCalls.Load(); got != 0 {
		t.Errorf("bad: Shutdown called %d times, want 0 (own Start return is its unwind)", got)
	}
}

// A closed ready channel must count for compensation even while its
// watcher has not yet delivered the notification to Host's startup loop.
func TestHost_StartupAbortBeforeReadyNotification(t *testing.T) {
	t.Parallel()
	for _, cancelStartup := range []bool{false, true} {
		name := "peer_failure"
		if cancelStartup {
			name = "cancellation"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				good := newFakeServer("good")
				// Keep Start from returning until Host starts draining,
				// so cancellation must take ctx.Done().
				releaseStart := make(chan struct{})
				good.afterReady = func() { <-releaseStart }
				servers := []Server{good}
				failPeer := make(chan struct{})
				fatalErr := errors.New("bind refused")
				var bad *fakeServer
				if !cancelStartup {
					bad = newFakeServer("bad")
					bad.beforeStart = failPeer
					bad.failBeforeReady = fatalErr
					servers = append(servers, bad)
				}
				host := NewHost(time.Second, servers...)
				notificationBlocked := make(chan struct{})
				releaseNotification := make(chan struct{})
				host.beforeReadyNotify = func() {
					close(notificationBlocked)
					<-releaseNotification
				}
				runErr := make(chan error, 1)
				go func() { runErr <- host.Run(ctx) }()
				synctest.Wait()
				<-notificationBlocked // good's ready channel is closed, but Host has not heard.

				if cancelStartup {
					cancel()
				} else {
					close(failPeer)
				}
				synctest.Wait()
				close(releaseStart)
				close(releaseNotification)
				synctest.Wait()
				err := <-runErr
				if got := good.shutdownCalls.Load(); got != 1 {
					t.Errorf("good: Shutdown called %d times, want 1", got)
				}
				if bad != nil {
					if got := bad.shutdownCalls.Load(); got != 0 {
						t.Errorf("bad: Shutdown called %d times, want 0", got)
					}
				}
				if cancelStartup {
					if err != nil {
						t.Errorf("Run: unexpected error: %v", err)
					}
				} else if !errors.Is(err, fatalErr) {
					t.Errorf("Run: err=%v, want wrapping %v", err, fatalErr)
				}
			})
		})
	}
}

// TestHost_SteadyStateExitAborts pins scenario 3: after all servers
// reach ready, one server's Start returns (whether nil or error). The
// coordinator treats that as a fatal for the whole host — the peer is
// stopped so the "up together" property is upheld.
func TestHost_SteadyStateExitAborts(t *testing.T) {
	t.Parallel()
	quitter := newFakeServer("quitter")
	// Steady-state exit with a distinctive error so we can assert
	// the coordinator surfaces it in Run's return.
	quitter.exitAfterReady = errors.New("mid-flight crash")
	// Delay the quitter's exit past its own ready signal so Phase 1
	// reliably counts both servers ready before Phase 2 observes the
	// exit — this is the whole point of the steady-state code path.
	quitter.exitDelay = 50 * time.Millisecond

	peer := newFakeServer("peer")

	host := NewHost(time.Second, peer, quitter)
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(context.Background()) }()

	select {
	case err := <-runErr:
		if err == nil {
			t.Fatal("Run: nil error, want steady-state failure")
		}
		if !strings.Contains(err.Error(), "quitter") {
			t.Errorf("Run: err=%q, want mention of 'quitter'", err.Error())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s after steady-state exit")
	}

	if got := peer.shutdownCalls.Load(); got != 1 {
		t.Errorf("peer: Shutdown called %d times, want 1 (peer aborted after quitter exit)", got)
	}
}

// TestHost_EmptyServers pins scenario 4: NewHost with zero servers is
// legitimate (a caller may disable both surfaces via configuration).
// Run blocks until ctx is cancelled, then returns nil.
func TestHost_EmptyServers(t *testing.T) {
	t.Parallel()
	host := NewHost(time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(ctx) }()

	// Confirm Run is actually blocked (not returning spuriously).
	select {
	case err := <-runErr:
		t.Fatalf("Run: returned prematurely with err=%v; expected block on ctx", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run: err=%v, want nil on ctx-cancel-driven exit", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Run did not return within 1s of ctx cancel on empty host")
	}
}

// waitFor polls cond every 5ms up to timeout and t.Fatals with msg on
// expiry. Extracted so the ready-wait step in the happy-path test
// stays a single line and does not obscure the assertion sequence.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, msg)
}
