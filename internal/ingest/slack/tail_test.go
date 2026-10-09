package slack

// Tests: supervised Socket Mode tail lifecycle (ticket t3.o7w.jy.qa.96).
//
// These are unit tests for tail.go's supervisor loop. Real Slack cannot
// be hit in unit tests; the tests drive Tail through the SocketFactory
// seam using a tiny fakeSocket that satisfies SocketConnection. No
// slack-go internals are exercised, no network is opened, and no wall-
// clock delays are baked into the assertions — synchronisation happens
// through channels (OnConnect hook, fake's Done channel) and bounded
// deadline polls guard against genuine deadlocks.
//
// # Backoff shrinkage
//
// Every TailOptions constructed here overrides InitialBackoff /
// MaxBackoff to 1ns so the "back off and retry" path runs at scheduler
// speed. BackoffFactor stays at 2 (the default). The point of these
// tests is topology / control flow, not backoff timing arithmetic;
// nextBackoff itself is exercised implicitly by the repeated-failure
// case which iterates the factory many times.
//
// # No-literals discipline
//
// The fakes and helpers here do NOT type any corpus channel / author /
// external-ID literal (SR-10.1). All fixture strings are Slack tail
// concepts only (event types come from slack-go's constants, not from
// literal strings) and stay inside this file. Naming collisions with
// testkit's deny-set are impossible because none of these names come
// from the seed corpus.

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack/socketmode"
)

// ---------------------------------------------------------------------
// fakeSocket — a minimal SocketConnection whose RunContext blocks until
// either the connection context cancels or the test calls Stop. Events
// is a plain buffered channel the test writes into to drive the tail's
// EventType-classification branches.
// ---------------------------------------------------------------------

// fakeEventBuffer sizes each fake's event channel. Large enough that a
// test can queue Connected + Disconnect without blocking on the fan-out
// consumer, small enough that a runaway sender fails visibly.
const fakeEventBuffer = 8

// sendTimeout bounds any test-side channel operation so a wedged
// supervisor turns into a t.Fatalf, not a hung `go test`. It's a
// safety net, a minute rather than a second so host load never uses
// it up: the happy path never approaches it.
const sendTimeout = time.Minute

// stateSettleTimeout bounds bounded-polling assertions that observe an
// atomic transition (TailConnected true→false, goroutine count return
// to baseline). Same purpose as sendTimeout: never hit on the happy
// path, hit means a real deadlock.
const stateSettleTimeout = time.Minute

type fakeSocket struct {
	events chan socketmode.Event

	stopOnce sync.Once
	stop     chan struct{} // close → RunContext returns nil

	doneOnce sync.Once
	done     chan struct{} // close → RunContext has returned
}

func newFakeSocket() *fakeSocket {
	return &fakeSocket{
		events: make(chan socketmode.Event, fakeEventBuffer),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// RunContext blocks until either the tail cancels its per-connection
// context (Disconnect, ctx.Done, shutdown) or the test calls Stop to
// simulate a Slack-side connection close. The `done` channel closes as
// the last act so a test can observe "RunContext returned" without
// racing on internal state.
func (f *fakeSocket) RunContext(ctx context.Context) error {
	defer f.doneOnce.Do(func() { close(f.done) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.stop:
		return nil
	}
}

func (f *fakeSocket) Events() <-chan socketmode.Event { return f.events }

// Stop simulates a graceful transport close from the Slack side.
// Idempotent — a test calling Stop twice is a no-op the second time.
func (f *fakeSocket) Stop() { f.stopOnce.Do(func() { close(f.stop) }) }

// send queues an event onto the fake's channel with a bounded timeout
// so a stalled supervisor surfaces as a test failure, not a hang.
func (f *fakeSocket) send(t *testing.T, ev socketmode.Event) {
	t.Helper()
	timer := time.NewTimer(sendTimeout)
	defer timer.Stop()
	select {
	case f.events <- ev:
	case <-timer.C:
		t.Fatalf("fakeSocket.send: timed out queuing event type=%q", ev.Type)
	}
}

// ---------------------------------------------------------------------
// factory helpers
// ---------------------------------------------------------------------

// scriptedFactory returns the supplied fakeSockets in order. Once
// exhausted it returns an error (which the supervisor treats as a
// transient factory failure and backs off on). Tests that expect a
// bounded call count either provide the exact number of fakes or
// combine with a ctx cancel that exits Run before exhaustion.
func scriptedFactory(sockets ...*fakeSocket) SocketFactory {
	var i int32
	return func() (SocketConnection, error) {
		idx := int(atomic.AddInt32(&i, 1)) - 1
		if idx >= len(sockets) {
			return nil, errors.New("scriptedFactory: no more fakes")
		}
		return sockets[idx], nil
	}
}

// failThenSucceedFactory returns errFactory on the first failCount
// calls and then yields the supplied fakes in order. Used to exercise
// the "repeated connect failure backs off without panic" path.
func failThenSucceedFactory(failCount int, errFactory error, sockets ...*fakeSocket) (SocketFactory, *int32) {
	var calls int32
	var failed int32
	return func() (SocketConnection, error) {
		n := atomic.AddInt32(&calls, 1)
		if int(n) <= failCount {
			atomic.AddInt32(&failed, 1)
			return nil, errFactory
		}
		idx := int(n) - failCount - 1
		if idx >= len(sockets) {
			return nil, errors.New("failThenSucceedFactory: exhausted")
		}
		return sockets[idx], nil
	}, &failed
}

// ---------------------------------------------------------------------
// test-side sync helpers
// ---------------------------------------------------------------------

// waitFor polls fn until it returns true or stateSettleTimeout elapses.
// runtime.Gosched yields to the supervisor's goroutines between polls
// so the test doesn't spin the scheduler in a tight loop.
func waitFor(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(stateSettleTimeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// waitClosed blocks on ch (typically an OnConnect signal channel or a
// fake's done channel) with a bounded deadline. A miss means a
// deadlock in the tail — the test's own responsibility to fail loudly.
func waitClosed(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	timer := time.NewTimer(stateSettleTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for: %s", what)
	}
}

// waitRunReturn blocks on runDone and returns Run's error. Surfaces a
// bounded-deadline test failure rather than hanging on shutdown bugs.
func waitRunReturn(t *testing.T, runDone <-chan error) error {
	t.Helper()
	timer := time.NewTimer(stateSettleTimeout)
	defer timer.Stop()
	select {
	case err := <-runDone:
		return err
	case <-timer.C:
		t.Fatalf("Run did not return within %s", stateSettleTimeout)
		return nil
	}
}

// sendObserved queues ev on fake and returns once the tail has
// forwarded it on Tail.Events. The tail runs observeEvent (the
// TailConnected update and the OnConnect hook) before the forward, so
// on return every effect of ev is in place and a test can assert on
// it directly, without polling. A test using it reads Tail.Events
// only through it (no drain), so it sees each forward in order.
func sendObserved(t *testing.T, tail *Tail, fake *fakeSocket, ev socketmode.Event) {
	t.Helper()
	fake.send(t, ev)
	timer := time.NewTimer(stateSettleTimeout)
	defer timer.Stop()
	select {
	case got, ok := <-tail.Events():
		if !ok {
			t.Fatalf("Tail.Events closed before the tail forwarded event type=%q", ev.Type)
		}
		if got.Type != ev.Type {
			t.Fatalf("tail forwarded event type=%q, want %q (events are forwarded in arrival order)", got.Type, ev.Type)
		}
	case <-timer.C:
		t.Fatalf("timed out waiting for the tail to forward event type=%q", ev.Type)
	}
}

// drain consumes Tail.Events on a background goroutine so a full fan-
// out buffer does not stall the supervisor. Tail.Run closes its events
// channel on exit (sync.Once) so the drain goroutine exits naturally
// on shutdown — the returned wait function blocks the caller until the
// drain has observed the close, giving the leak test a deterministic
// join point.
func drain(t *testing.T, tail *Tail) (waitClosed func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range tail.Events() {
			// intentionally empty: dispatch is out of scope for tail_test.
		}
	}()
	return func() {
		timer := time.NewTimer(stateSettleTimeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			t.Fatalf("drain goroutine did not observe Events() close within %s", stateSettleTimeout)
		}
	}
}

// tinyBackoffOptions returns a TailOptions with nanosecond-scale
// backoff so retry paths run at scheduler speed. OnConnect and
// EventBuffer are caller-supplied.
func tinyBackoffOptions(onConnect func(ctx context.Context), buf int) TailOptions {
	return TailOptions{
		InitialBackoff: time.Nanosecond,
		MaxBackoff:     time.Nanosecond,
		BackoffFactor:  2,
		OnConnect:      onConnect,
		EventBuffer:    buf,
	}
}

// connectedEvent returns a socketmode.Event of the Connected type. Kept
// as a helper so a test body never types the event constant inline.
func connectedEvent() socketmode.Event {
	return socketmode.Event{Type: socketmode.EventTypeConnected}
}

func disconnectEvent() socketmode.Event {
	return socketmode.Event{Type: socketmode.EventTypeDisconnect}
}

func connectionErrorEvent() socketmode.Event {
	return socketmode.Event{Type: socketmode.EventTypeConnectionError}
}

// connectingEvent returns a socketmode.Event of the Connecting type,
// which slack-go emits before every dial of a SocketConnection, the
// first one and each of its own redials included.
func connectingEvent() socketmode.Event {
	return socketmode.Event{Type: socketmode.EventTypeConnecting}
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

// TestTail_NewTail_RejectsNilFactory pins the constructor contract: a
// nil factory is a programmer error and must be rejected up front.
func TestTail_NewTail_RejectsNilFactory(t *testing.T) {
	if _, err := NewTail(nil, TailOptions{}); err == nil {
		t.Fatalf("NewTail(nil, ...) returned no error")
	}
}

// TestTail_SuccessfulConnect_SetsTailConnectedTrue covers the first
// acceptance criterion: after EventTypeConnected reaches the tail,
// TailConnected() is true and OnConnect fires exactly once for that
// connection.
func TestTail_SuccessfulConnect_SetsTailConnectedTrue(t *testing.T) {
	fake := newFakeSocket()
	connected := make(chan struct{})
	var onConnectCount int32
	opts := tinyBackoffOptions(func(ctx context.Context) {
		if atomic.AddInt32(&onConnectCount, 1) == 1 {
			close(connected)
		}
	}, 0)

	tail, err := NewTail(scriptedFactory(fake), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, connectedEvent())
	waitClosed(t, "OnConnect fired", connected)

	if !tail.TailConnected() {
		t.Fatalf("TailConnected == false after Connected event")
	}
	if got := atomic.LoadInt32(&onConnectCount); got != 1 {
		t.Fatalf("OnConnect fired %d times, want 1", got)
	}

	cancel()
	fake.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
	if tail.TailConnected() {
		t.Fatalf("TailConnected still true after shutdown")
	}
}

// TestTail_SimulatedDisconnect_TriggersReconnect covers the second
// acceptance criterion: a disconnect flips TailConnected false and the
// supervisor reconnects on the next iteration. Two fakes are provided
// so the second Connected event proves a fresh SocketConnection was
// built by the factory (i.e. the supervisor did retry, not just
// re-observe the same session).
func TestTail_SimulatedDisconnect_TriggersReconnect(t *testing.T) {
	fake1 := newFakeSocket()
	fake2 := newFakeSocket()

	connects := make(chan struct{}, 4)
	var onConnectCount int32
	opts := tinyBackoffOptions(func(ctx context.Context) {
		atomic.AddInt32(&onConnectCount, 1)
		connects <- struct{}{}
	}, 0)

	tail, err := NewTail(scriptedFactory(fake1, fake2), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	// First connect on fake1.
	fake1.send(t, connectedEvent())
	waitClosed(t, "OnConnect #1", connects)
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after first connect")
	}

	// Simulate a Slack-side disconnect: the tail classifies this as a
	// clean exit and iterates without backoff. Closing fake1.Stop
	// forces RunContext to return so runOnce actually exits.
	fake1.send(t, disconnectEvent())
	fake1.Stop()
	waitClosed(t, "fake1 RunContext returned", fake1.done)
	waitFor(t, "TailConnected false after disconnect", func() bool {
		return !tail.TailConnected()
	})

	// Second connect on fake2 (fresh SocketConnection from the factory).
	fake2.send(t, connectedEvent())
	waitClosed(t, "OnConnect #2", connects)
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after reconnect")
	}
	if got := atomic.LoadInt32(&onConnectCount); got != 2 {
		t.Fatalf("OnConnect fired %d times across reconnect, want 2", got)
	}

	cancel()
	fake2.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}

// TestTail_RepeatedFactoryFailures_BackoffAndRecover covers the third
// acceptance criterion: factory failures do not panic and the
// supervisor keeps retrying until a connection succeeds. Because the
// current tail swallows factory errors (see tail.go's runOnce/Run
// comments), the visible surface is "no panic + eventual OnConnect
// after the failure burst" — the test asserts both.
func TestTail_RepeatedFactoryFailures_BackoffAndRecover(t *testing.T) {
	const failBurst = 5
	fake := newFakeSocket()

	connected := make(chan struct{})
	opts := tinyBackoffOptions(func(ctx context.Context) { close(connected) }, 0)

	factoryErr := errors.New("simulated factory failure")
	factory, failedCount := failThenSucceedFactory(failBurst, factoryErr, fake)
	tail, err := NewTail(factory, opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, connectedEvent())
	waitClosed(t, "OnConnect after factory-failure burst", connected)

	if got := atomic.LoadInt32(failedCount); int(got) != failBurst {
		t.Fatalf("factory failed %d times, want %d", got, failBurst)
	}
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after recovery from factory failures")
	}

	cancel()
	fake.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}

// TestTail_ConnectionErrorEvent_TriggersReconnect exercises the error-
// event branch of runOnce (EventTypeConnectionError → exitError, backoff
// then retry). Distinct from the clean-disconnect case above, this
// proves the error-event classification does not panic and does drive
// a subsequent connect.
func TestTail_ConnectionErrorEvent_TriggersReconnect(t *testing.T) {
	fake1 := newFakeSocket()
	fake2 := newFakeSocket()

	connects := make(chan struct{}, 4)
	opts := tinyBackoffOptions(func(ctx context.Context) { connects <- struct{}{} }, 0)

	tail, err := NewTail(scriptedFactory(fake1, fake2), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake1.send(t, connectedEvent())
	waitClosed(t, "initial OnConnect", connects)

	fake1.send(t, connectionErrorEvent())
	fake1.Stop()
	waitClosed(t, "fake1 done after error", fake1.done)
	waitFor(t, "TailConnected false after connection error", func() bool {
		return !tail.TailConnected()
	})

	fake2.send(t, connectedEvent())
	waitClosed(t, "OnConnect after error-driven reconnect", connects)
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after reconnect from error")
	}

	cancel()
	fake2.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}

// TestTail_CtxCancelShutdown_NoGoroutineLeak covers the clean-shutdown
// acceptance: ctx cancellation exits Run with nil, TailConnected drops
// to false, Tail.Events() closes so any `for range` consumer exits,
// and the supervisor leaves no residual goroutines beyond the baseline.
// Baseline is captured BEFORE any tail-owned goroutines are spawned
// so drain+RunContext+runErr+Run itself all have to reap for the
// assertion to hold.
func TestTail_CtxCancelShutdown_NoGoroutineLeak(t *testing.T) {
	fake := newFakeSocket()
	connected := make(chan struct{})
	opts := tinyBackoffOptions(func(ctx context.Context) { close(connected) }, 0)

	tail, err := NewTail(scriptedFactory(fake), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}

	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	waitDrainClosed := drain(t, tail)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, connectedEvent())
	waitClosed(t, "OnConnect", connected)

	cancel()
	fake.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
	// Run must have closed t.events on exit — drain observes the close
	// and returns. Missing close would trip stateSettleTimeout.
	waitDrainClosed()

	// Allow finalizer / GC bookkeeping goroutines a small slack, same
	// shape as testkit/chunk_harness_test.go's NumGoroutine check.
	const slack = 2
	waitFor(t, "goroutine count returns to baseline", func() bool {
		return runtime.NumGoroutine() <= baseline+slack
	})
}

// TestTail_EventsChannelClosesOnRunExit pins that Tail.Run closes its
// Events() fan-out channel when Run returns — the contract that lets
// serve.go's placeholder drain (and any future `for range` consumer)
// exit without a goroutine leak. Asserted independently of the leak
// test so the failure message is unambiguous.
func TestTail_EventsChannelClosesOnRunExit(t *testing.T) {
	fake := newFakeSocket()
	connected := make(chan struct{})
	opts := tinyBackoffOptions(func(ctx context.Context) { close(connected) }, 0)

	tail, err := NewTail(scriptedFactory(fake), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, connectedEvent())
	waitClosed(t, "OnConnect", connected)

	// Drain what's already queued so the connected event does not block
	// the supervisor's forward. Reading via the exported Events method
	// mirrors the production consumer contract.
	select {
	case <-tail.Events():
	default:
	}

	cancel()
	fake.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}

	// After Run returns the channel must be closed. A closed channel
	// yields zero-value + ok=false immediately; drain any remaining
	// buffered events first, then assert the sentinel receive.
	timer := time.NewTimer(stateSettleTimeout)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-tail.Events():
			if !ok {
				return // channel closed — contract satisfied
			}
			// Still-buffered event; keep draining.
		case <-timer.C:
			t.Fatalf("Tail.Events() did not close within %s of Run return", stateSettleTimeout)
		}
	}
}

// TestTail_InvalidAuth_TerminalErrorNoRetry covers the must-fix contract:
// an EventTypeInvalidAuth event from Slack short-circuits the supervisor
// loop with a TerminalAuthError naming AppTokenEnvVar. No further factory
// calls are attempted (a bad token retried forever is exactly what the
// fix prevents). The factory is scripted with a SECOND fake that must
// remain unused; if the supervisor retried, the second fake would be
// consumed and the test would deadlock on its unread Events channel,
// which the bounded waitRunReturn turns into a clear failure.
func TestTail_InvalidAuth_TerminalErrorNoRetry(t *testing.T) {
	fake := newFakeSocket()
	unused := newFakeSocket()

	var onConnectCount int32
	opts := tinyBackoffOptions(func(ctx context.Context) {
		atomic.AddInt32(&onConnectCount, 1)
	}, 0)

	var factoryCalls int32
	factory := func() (SocketConnection, error) {
		n := atomic.AddInt32(&factoryCalls, 1)
		switch n {
		case 1:
			return fake, nil
		case 2:
			return unused, nil
		default:
			return nil, errors.New("factory called beyond first fake — supervisor retried after terminal auth")
		}
	}

	tail, err := NewTail(factory, opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	waitDrainClosed := drain(t, tail)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, socketmode.Event{Type: socketmode.EventTypeInvalidAuth})

	runErr := waitRunReturn(t, runDone)
	if runErr == nil {
		t.Fatalf("Run returned nil, want TerminalAuthError")
	}
	var termErr *TerminalAuthError
	if !errors.As(runErr, &termErr) {
		t.Fatalf("Run returned %v (%T), want *TerminalAuthError", runErr, runErr)
	}
	if termErr.EnvVar != AppTokenEnvVar {
		t.Fatalf("TerminalAuthError.EnvVar = %q, want %q", termErr.EnvVar, AppTokenEnvVar)
	}
	if termErr.Reason == "" {
		t.Fatalf("TerminalAuthError.Reason is empty; want a non-empty descriptor for operator debugging")
	}

	if got := atomic.LoadInt32(&factoryCalls); got != 1 {
		t.Fatalf("factory called %d times, want 1 (no retry after terminal auth)", got)
	}
	if got := atomic.LoadInt32(&onConnectCount); got != 0 {
		t.Fatalf("OnConnect fired %d times before invalid_auth, want 0", got)
	}
	if tail.TailConnected() {
		t.Fatalf("TailConnected true after terminal auth failure")
	}
	// Unused fake's RunContext must never have been called; releasing
	// its stop is a no-op guarding against goroutine leaks in the fake.
	unused.Stop()
	fake.Stop()

	// Events channel must close on Run exit even for the terminal path.
	waitDrainClosed()
}

// TestTail_DisconnectReconnect_ControlCycle covers the Disconnect /
// Reconnect control seam (E15 upgrade-window pause). A single Tail is
// taken offline via Disconnect, IsPaused observed, then re-attached via
// Reconnect on a fresh SocketConnection. TailConnected traces the
// expected true → false → true arc.
func TestTail_DisconnectReconnect_ControlCycle(t *testing.T) {
	fake1 := newFakeSocket()
	fake2 := newFakeSocket()

	connects := make(chan struct{}, 4)
	opts := tinyBackoffOptions(func(ctx context.Context) { connects <- struct{}{} }, 0)

	tail, err := NewTail(scriptedFactory(fake1, fake2), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake1.send(t, connectedEvent())
	waitClosed(t, "initial OnConnect", connects)

	// Pause. Disconnect cancels the per-connection ctx; fake1 sees it
	// via RunContext returning ctx.Err(). IsPaused must be true
	// immediately (synchronous ctrlMu).
	tail.Disconnect()
	if !tail.IsPaused() {
		t.Fatalf("IsPaused false immediately after Disconnect")
	}
	waitClosed(t, "fake1 done after Disconnect", fake1.done)
	waitFor(t, "TailConnected false after Disconnect", func() bool {
		return !tail.TailConnected()
	})

	// Idempotency: a second Disconnect while paused is a no-op — must
	// not panic, must not shift IsPaused.
	tail.Disconnect()
	if !tail.IsPaused() {
		t.Fatalf("IsPaused false after redundant Disconnect")
	}

	// Resume onto fake2.
	tail.Reconnect()
	if tail.IsPaused() {
		t.Fatalf("IsPaused still true after Reconnect")
	}

	fake2.send(t, connectedEvent())
	waitClosed(t, "OnConnect after Reconnect", connects)
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after Reconnect")
	}

	// Idempotency: a second Reconnect while running is a no-op.
	tail.Reconnect()
	if tail.IsPaused() {
		t.Fatalf("IsPaused true after redundant Reconnect")
	}

	cancel()
	fake2.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}

// TestTail_OnConnectFiresPerReconnect pins that OnConnect is invoked
// once per successful (re)connect, not just once per Tail lifetime. The
// gap-repair trigger (future E13 subtask) hangs off this hook; missing
// a fire on a reconnect would silently skip a gap-repair pass.
func TestTail_OnConnectFiresPerReconnect(t *testing.T) {
	const cycles = 3
	fakes := make([]*fakeSocket, cycles)
	for i := range fakes {
		fakes[i] = newFakeSocket()
	}

	connects := make(chan struct{}, cycles*2)
	opts := tinyBackoffOptions(func(ctx context.Context) { connects <- struct{}{} }, 0)

	tail, err := NewTail(scriptedFactory(fakes...), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	for i, fake := range fakes {
		fake.send(t, connectedEvent())
		waitClosed(t, "OnConnect for cycle", connects)
		if !tail.TailConnected() {
			t.Fatalf("TailConnected false in cycle %d", i)
		}
		// End this session cleanly so the supervisor iterates. Skip on
		// the last cycle — that one is torn down by ctx cancel below.
		if i < cycles-1 {
			fake.send(t, disconnectEvent())
			fake.Stop()
			waitClosed(t, "fake done after disconnect", fake.done)
			waitFor(t, "TailConnected false between cycles", func() bool {
				return !tail.TailConnected()
			})
		}
	}

	cancel()
	fakes[cycles-1].Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}

// TestTail_SlackGoEventSequences_OnConnectOncePerConnect — b.taw.
// slack-go (v0.29.0) redials on its own inside one SocketConnection,
// on the same ctx, after a Slack `disconnect` request, a ping timeout
// or an unexpected close, and for such a redial emits only Connecting
// and then Connected. Each case feeds one fake SocketConnection a
// sequence of slack-go events and checks, after each event, the
// TailConnected signal and the number of OnConnect calls so far: every
// successful connect, those redials included, fires OnConnect exactly
// once, a failed dial fires nothing, and TailConnected is false from
// each Connecting until the dial's Connected. Every OnConnect receives
// the same connection ctx, still live, and the factory is called once,
// so no case goes through the supervisor's own reconnect.
func TestTail_SlackGoEventSequences_OnConnectOncePerConnect(t *testing.T) {
	type step struct {
		ev socketmode.EventType
		// Expected TailConnected and OnConnect call count once the
		// tail has handled ev.
		connected  bool
		onConnects int
	}
	cases := []struct {
		name  string
		steps []step
	}{
		{
			name: "first connect fires OnConnect once",
			steps: []step{
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnected, true, 1},
				{socketmode.EventTypeHello, true, 1},
			},
		},
		{
			name: "first dial fails, the retry connects: OnConnect fires once",
			steps: []step{
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnectionError, false, 0},
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnected, true, 1},
			},
		},
		{
			name: "slack-go redials after a disconnect request, ping timeout or unexpected close: each fires OnConnect",
			steps: []step{
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnected, true, 1},
				{socketmode.EventTypeHello, true, 1},
				{socketmode.EventTypeConnecting, false, 1},
				{socketmode.EventTypeConnected, true, 2},
				{socketmode.EventTypeHello, true, 2},
				{socketmode.EventTypeConnecting, false, 2},
				{socketmode.EventTypeConnected, true, 3},
			},
		},
		{
			name: "slack-go redial whose first dial fails: OnConnect fires once for it",
			steps: []step{
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnected, true, 1},
				{socketmode.EventTypeConnecting, false, 1},
				{socketmode.EventTypeConnectionError, false, 1},
				{socketmode.EventTypeConnecting, false, 1},
				{socketmode.EventTypeConnected, true, 2},
			},
		},
		{
			name: "slack-go redial after a forwarded incoming error: OnConnect fires once for it",
			steps: []step{
				{socketmode.EventTypeConnecting, false, 0},
				{socketmode.EventTypeConnected, true, 1},
				{socketmode.EventTypeIncomingError, false, 1},
				{socketmode.EventTypeConnecting, false, 1},
				{socketmode.EventTypeConnected, true, 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeSocket()
			var factoryCalls atomic.Int32
			scripted := scriptedFactory(fake)
			factory := func() (SocketConnection, error) {
				factoryCalls.Add(1)
				return scripted()
			}

			// OnConnect runs on the tail's event goroutine; the mutex
			// hands what it recorded to the test goroutine.
			var mu sync.Mutex
			var hookCtxs []context.Context
			var hookCtxErrs []error
			onConnects := func() int {
				mu.Lock()
				defer mu.Unlock()
				return len(hookCtxs)
			}
			opts := tinyBackoffOptions(func(ctx context.Context) {
				mu.Lock()
				defer mu.Unlock()
				hookCtxs = append(hookCtxs, ctx)
				hookCtxErrs = append(hookCtxErrs, ctx.Err())
			}, 0)

			tail, err := NewTail(factory, opts)
			if err != nil {
				t.Fatalf("NewTail: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			runDone := make(chan error, 1)
			go func() { runDone <- tail.Run(ctx) }()

			for i, s := range tc.steps {
				sendObserved(t, tail, fake, socketmode.Event{Type: s.ev})
				if got := tail.TailConnected(); got != s.connected {
					t.Errorf("step %d (%s): TailConnected = %v, want %v", i, s.ev, got, s.connected)
				}
				if got := onConnects(); got != s.onConnects {
					t.Errorf("step %d (%s): OnConnect calls = %d, want %d", i, s.ev, got, s.onConnects)
				}
			}

			if n := factoryCalls.Load(); n != 1 {
				t.Errorf("factory calls = %d, want 1 (every event comes from one SocketConnection)", n)
			}
			mu.Lock()
			for i := range hookCtxs {
				if hookCtxs[i] != hookCtxs[0] {
					t.Errorf("OnConnect call %d got a different ctx from call 0; want the same connection ctx (slack-go redials inside one SocketConnection)", i)
				}
				if hookCtxErrs[i] != nil {
					t.Errorf("OnConnect call %d got a ctx already done (%v); want it live", i, hookCtxErrs[i])
				}
			}
			mu.Unlock()

			cancel()
			if err := waitRunReturn(t, runDone); err != nil {
				t.Fatalf("Run returned: %v", err)
			}
			if tail.TailConnected() {
				t.Errorf("TailConnected still true after shutdown")
			}
		})
	}
}

// TestTail_ReconnectWhileRunning_IsNoOp double-checks the Reconnect
// idempotency contract in isolation: calling Reconnect on a Tail that
// never paused must not panic, block, or shift IsPaused.
func TestTail_ReconnectWhileRunning_IsNoOp(t *testing.T) {
	fake := newFakeSocket()
	connected := make(chan struct{})
	opts := tinyBackoffOptions(func(ctx context.Context) { close(connected) }, 0)

	tail, err := NewTail(scriptedFactory(fake), opts)
	if err != nil {
		t.Fatalf("NewTail: %v", err)
	}
	stopDrain := drain(t, tail)
	defer stopDrain()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(ctx) }()

	fake.send(t, connectedEvent())
	waitClosed(t, "OnConnect", connected)

	if tail.IsPaused() {
		t.Fatalf("IsPaused true on running Tail")
	}
	tail.Reconnect()
	if tail.IsPaused() {
		t.Fatalf("IsPaused true after redundant Reconnect")
	}
	if !tail.TailConnected() {
		t.Fatalf("TailConnected false after redundant Reconnect")
	}

	cancel()
	fake.Stop()
	if err := waitRunReturn(t, runDone); err != nil {
		t.Fatalf("Run returned: %v", err)
	}
}
