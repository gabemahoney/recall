package slack

// Supervised Socket Mode run loop (E13 t3.o7w.jy.qa.4a).
//
// # What this file owns
//
//   - The connect/reconnect supervisor that drives a SocketConnection
//     (client.go seam) for the lifetime of a serve session, with
//     exponential backoff after failed or dropped attempts.
//   - The thread-safe TailConnected() bool signal the future E14
//     ingest-health aggregator (design decision D5) reads. It is one
//     of the two booleans the composite health signal is built from
//     — the other, GapRepairComplete, lives outside E13 scope.
//   - A Stop/Disconnect control that takes the tail offline WITHOUT
//     tearing down the process. E15 (the upgrade window) will use
//     this to drain the tail, hold it disconnected while cutover
//     runs, and re-attach the same Tail instance afterwards. Serve
//     shutdown uses ctx cancellation instead — Stop is the graceful
//     "pause" path.
//   - An OnConnect hook and an events pass-through channel exposed
//     so the next E13 subtasks (dispatch, gap repair trigger) can
//     plug in without re-touching the supervisor. Those subtasks are
//     out of scope here; the extension points are named so they
//     are hard to miss.
//
// # What this file does NOT own
//
//   - Event → ingest.Event mapping (mapping.go, already shipped).
//   - Gap-repair trigger implementation (later E13 subtask).
//   - The credential validation constructor (client.go).
//
// # Testability seam
//
// The supervisor consumes SocketConnection via a SocketFactory. The
// factory is supplied by *Client.Factory() in production or by an
// Options.SocketFactory override in tests. A test writer implements a
// tiny fake SocketConnection (RunContext + Events) and hands the tail
// a factory that returns it — no network, no slack-go internals, no
// timing dependence on the WebSocket keepalive. tail_test.go (a
// separate subtask) drives connect / graceful disconnect / dropped-
// connection reconnect scenarios through this seam.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/availability"
)

// Compile-time assertion: *Tail satisfies availability.TailControl
// (the E15 D5 pause/release seam) via its existing Disconnect /
// Reconnect methods. Method-set drift on either side breaks the build
// here rather than at a distant serve wiring call site.
var _ availability.TailControl = (*Tail)(nil)

// DefaultInitialBackoff is the first sleep between a failed connect
// attempt and the next retry. Small enough that a transient network
// hiccup recovers quickly; the exponential ramp handles longer
// outages without hammering Slack.
const DefaultInitialBackoff = 500 * time.Millisecond

// DefaultMaxBackoff caps the exponential ramp. Slack Socket Mode
// happily accepts reconnects at a steady 30s interval during an
// extended outage without rate-limit friction, so this bounds the
// dead-air window an operator sees after a network partition.
const DefaultMaxBackoff = 30 * time.Second

// DefaultBackoffFactor doubles the sleep on each successive failure
// until DefaultMaxBackoff. Standard exponential-backoff shape; no
// jitter here because the supervisor is per-process (one dialer) —
// coordinated thundering herd is not a concern at recall's scale.
const DefaultBackoffFactor = 2.0

// TailOptions tunes the supervised run loop. The zero value is a
// production-sensible default; tests override the backoff constants
// to keep test wall-clock time bounded.
type TailOptions struct {
	// InitialBackoff overrides DefaultInitialBackoff. Zero → default.
	InitialBackoff time.Duration
	// MaxBackoff overrides DefaultMaxBackoff. Zero → default.
	MaxBackoff time.Duration
	// BackoffFactor overrides DefaultBackoffFactor. Zero → default.
	BackoffFactor float64
	// OnConnect is invoked once per successful Socket Mode connect
	// (EventTypeConnected), including each reconnect slack-go makes
	// on its own inside one SocketConnection (see observeEvent). This
	// is the extension point the gap-repair trigger plugs into; a nil
	// hook is a no-op. The hook receives the context of the tail's
	// current SocketConnection, cancelled on serve shutdown and when
	// the supervisor replaces the connection, but NOT by slack-go's
	// own reconnects: those fire the hook again with the same ctx. It
	// runs synchronously on the event goroutine; implementations must
	// not block indefinitely.
	OnConnect func(ctx context.Context)
	// EventBuffer sizes the outbound Events channel Tail exposes to
	// dispatch. Zero → a small default. The channel is drained by
	// the future dispatch layer; the buffer absorbs a brief consumer
	// lag without dropping.
	EventBuffer int
}

// DefaultEventBuffer sizes Tail.Events when TailOptions.EventBuffer is
// zero. Sized to absorb a short GC pause on the consumer side without
// wedging the tail; the consumer (future dispatch) is expected to be
// a fast fan-out.
const DefaultEventBuffer = 64

// Tail is the supervised Socket Mode run loop. Construct with
// NewTail; a Tail is single-use in the sense that its Run method
// blocks for the tail's lifetime and returns once Run's context is
// cancelled (or Stop is invoked and Run is not restarted). Between
// disconnects and reconnects the same Tail is reused — the whole
// point of the supervisor.
//
// Concurrency: Run runs on the caller's goroutine and starts one
// helper goroutine per active connection attempt for event consumption.
// TailConnected, Disconnect, and Reconnect are safe to call from any
// goroutine. Events is a fan-out channel; a single consumer is the
// expected shape (the future dispatch layer).
type Tail struct {
	factory SocketFactory
	opts    resolvedTailOptions

	// connected is the atomic backing for TailConnected(). Set to
	// true on EventTypeConnected, reset to false when slack-go starts
	// a (re)dial (EventTypeConnecting) and on any disconnect /
	// connection error / factory failure. atomic.Bool keeps the read
	// side lock-free — the E14 aggregator polls this signal.
	connected atomic.Bool

	// events is the outbound event fan-out. Sized by
	// TailOptions.EventBuffer. See Events() for the consumer contract.
	events chan socketmode.Event

	// disconnect mediates the pause/reconnect control. A send on
	// pauseCh asks the supervisor to abort the current connection
	// (if any) and wait; a send on resumeCh asks it to resume. Guarded
	// by ctrlMu so concurrent Disconnect/Reconnect calls are serialised.
	ctrlMu   sync.Mutex
	paused   bool
	pauseCh  chan struct{}
	resumeCh chan struct{}

	// eventsCloseOnce guards the deferred close of t.events on Run
	// return. sync.Once so a defensive re-Run cannot panic on
	// double-close (the contract is single-use; this is belt-and-braces).
	eventsCloseOnce sync.Once
}

type resolvedTailOptions struct {
	initialBackoff time.Duration
	maxBackoff     time.Duration
	backoffFactor  float64
	onConnect      func(ctx context.Context)
	eventBuffer    int
}

// NewTail constructs a Tail bound to the given SocketFactory. The
// factory is the transport seam (client.go) — production callers pass
// (*Client).Factory(); tests pass a fake factory that returns a
// SocketConnection stub.
//
// NewTail does not open a connection. Call Run to start the
// supervisor.
func NewTail(factory SocketFactory, opts TailOptions) (*Tail, error) {
	if factory == nil {
		return nil, errors.New("slack: NewTail requires a SocketFactory")
	}
	resolved := resolveTailOptions(opts)
	t := &Tail{
		factory:  factory,
		opts:     resolved,
		events:   make(chan socketmode.Event, resolved.eventBuffer),
		pauseCh:  make(chan struct{}, 1),
		resumeCh: make(chan struct{}, 1),
	}
	return t, nil
}

func resolveTailOptions(opts TailOptions) resolvedTailOptions {
	r := resolvedTailOptions{
		initialBackoff: opts.InitialBackoff,
		maxBackoff:     opts.MaxBackoff,
		backoffFactor:  opts.BackoffFactor,
		onConnect:      opts.OnConnect,
		eventBuffer:    opts.EventBuffer,
	}
	if r.initialBackoff <= 0 {
		r.initialBackoff = DefaultInitialBackoff
	}
	if r.maxBackoff <= 0 {
		r.maxBackoff = DefaultMaxBackoff
	}
	if r.backoffFactor <= 1 {
		r.backoffFactor = DefaultBackoffFactor
	}
	if r.eventBuffer <= 0 {
		r.eventBuffer = DefaultEventBuffer
	}
	return r
}

// TailConnected reports whether the supervisor currently holds an
// active Socket Mode session (i.e. saw EventTypeConnected since the
// last redial / disconnect / error / pause). This is the E14 D5 signal —
// call from any goroutine, cost is a single atomic read.
func (t *Tail) TailConnected() bool { return t.connected.Load() }

// Events returns the fan-out channel of raw socketmode.Event values
// the tail publishes while connected. The next E13 subtask (dispatch)
// will consume from this channel; leaving the extension point exported
// here means dispatch lands as a pure consumer without re-touching the
// supervisor. A serve deployment that has not landed dispatch yet MUST
// still drain this channel (or configure a large enough buffer) — the
// tail intentionally does not drop events on a slow consumer.
//
// For E13 scope BEFORE dispatch lands: serve integration launches a
// small drain goroutine so the buffer never fills. See the wiring in
// cmd/recall/serve.go for the placeholder consumer.
func (t *Tail) Events() <-chan socketmode.Event { return t.events }

// Disconnect asks the supervisor to abort the current connection
// (if any) and hold offline until Reconnect is called. TailConnected
// returns false as soon as the current connection's RunContext
// returns. Safe to call concurrently and idempotent — a second
// Disconnect while already paused is a no-op.
//
// This is the E15 upgrade-window seam. Serve shutdown uses ctx
// cancellation instead; Disconnect is the "pause without process
// exit" control.
func (t *Tail) Disconnect() {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if t.paused {
		return
	}
	t.paused = true
	// Non-blocking send: a pending pauseCh already means the
	// supervisor will observe the pause on its next iteration.
	select {
	case t.pauseCh <- struct{}{}:
	default:
	}
}

// Reconnect releases a Disconnect. If the tail is currently running
// its supervised loop and paused, the loop will re-enter the connect
// path on the next iteration. Idempotent — a Reconnect when not
// paused is a no-op.
func (t *Tail) Reconnect() {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if !t.paused {
		return
	}
	t.paused = false
	select {
	case t.resumeCh <- struct{}{}:
	default:
	}
}

// IsPaused reports whether Disconnect has been called without a
// matching Reconnect. Exposed for the E14 aggregator and tests so a
// paused tail can be distinguished from a temporarily-disconnected
// one on the signal side (both report TailConnected() == false).
func (t *Tail) IsPaused() bool {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	return t.paused
}

// Run drives the supervised connect/reconnect loop until ctx is
// cancelled. Returns nil on graceful shutdown (ctx cancelled). Never
// returns while ctx is live; disconnects trigger backoff-and-retry.
//
// Loop shape (one iteration = one connection attempt):
//
//  1. If paused, wait for Reconnect or ctx.Done.
//  2. Build a fresh SocketConnection from the factory. Factory
//     failures back off and retry (they are treated as transient —
//     credential-level errors were caught by NewClient at startup).
//  3. Launch the connection's RunContext in a helper goroutine,
//     drain its Events channel synchronously, and translate
//     EventTypeConnecting / EventTypeConnected / EventTypeDisconnect
//     / EventTypeInvalidAuth / EventTypeConnectionError into
//     TailConnected transitions (see observeEvent) and backoff-reset
//     semantics.
//  4. When RunContext returns (ctx cancel, drop, auth reject),
//     clear TailConnected and either exit (ctx done) or backoff
//     and iterate.
func (t *Tail) Run(ctx context.Context) (retErr error) {
	// The events channel is the fan-out to the future dispatch layer
	// (and to serve.go's placeholder drain today). Closing it on Run
	// return unblocks any `for range` consumer so serve's teardown
	// path completes without a goroutine leak and goleak-style tests
	// see clean exits. sync.Once so a repeat Run (contract-forbidden
	// but defensively cheap) does not panic on double-close.
	defer t.eventsCloseOnce.Do(func() { close(t.events) })

	backoff := t.opts.initialBackoff
	for {
		if err := ctx.Err(); err != nil {
			return t.exitReason(err)
		}
		// Honor a pending Disconnect BEFORE the next dial.
		if t.awaitResumeIfPaused(ctx) {
			return nil
		}

		conn, err := t.factory()
		if err != nil {
			// Factory failure is transient by contract (credential
			// errors were rejected by NewClient). Backoff and retry,
			// matching the "reconnects within the configured backoff
			// window without crashing" acceptance criterion.
			if !t.sleepWithBackoff(ctx, backoff) {
				return nil
			}
			backoff = t.nextBackoff(backoff)
			continue
		}

		// One connection attempt. runOnce returns when the
		// connection has fully torn down (Run goroutine returned).
		// Reason categorises the exit so the loop can reset or
		// grow the backoff correctly.
		reason, fatalErr := t.runOnce(ctx, conn)
		t.connected.Store(false)

		switch reason {
		case exitCtxDone:
			return nil
		case exitPaused:
			// The pause handler will block the next iteration on
			// resumeCh; no backoff needed because the operator is
			// in control of the resume moment.
			backoff = t.opts.initialBackoff
			continue
		case exitClean:
			// Successful session that ended cleanly — reset the
			// backoff so the next attempt starts fresh.
			backoff = t.opts.initialBackoff
			continue
		case exitFatal:
			// Terminal handshake failure (invalid_auth). Retry-forever
			// against a token Slack has rejected would violate the
			// AC ("rejected token exits non-zero naming the Slack
			// error"); surface the error so `recall serve` exits.
			// fatalErr is non-nil for this branch by construction.
			return fatalErr
		default:
			// exitError: transient network / write failure. Backoff
			// and retry — a Slack-side outage or brief TCP reset
			// recovers on its own without operator intervention.
			if !t.sleepWithBackoff(ctx, backoff) {
				return nil
			}
			backoff = t.nextBackoff(backoff)
		}
	}
}

// runExit encodes why a single connection attempt ended. The values
// are internal — the outer loop reads them to decide backoff / exit.
type runExit int

const (
	exitError   runExit = iota // network drop, write err — retry with backoff
	exitClean                  // clean disconnect event — retry immediately
	exitCtxDone                // outer Run ctx cancelled — exit nil
	exitPaused                 // Disconnect() called mid-session — pause
	exitFatal                  // terminal handshake failure (invalid_auth) — exit non-nil
)

// TerminalAuthError is returned by Tail.Run when Slack rejects the
// Socket Mode handshake with an invalid-auth signal. The error is
// terminal by contract: the supervisor does NOT retry, so `recall
// serve` exits non-zero and the operator sees which credential Slack
// rejected instead of watching the tail loop forever against a bad
// token. This is the runtime counterpart to CredentialError (which
// covers structural / pre-connect rejection in NewClient) — same
// operator-facing shape, different origin.
//
// EnvVar names the Slack credential Slack most likely rejected. We
// pick RECALL_SLACK_APP_TOKEN because the Socket Mode handshake fails
// on the app-level token first; a bot-token rejection surfaces on the
// first Web API call, not on this event. The Reason field carries the
// slack-go event's stringified form for operator debugging.
type TerminalAuthError struct {
	EnvVar string
	Reason string
}

// Error renders the terminal auth error for a `recall serve` exit line.
func (e *TerminalAuthError) Error() string {
	if e.Reason == "" {
		return fmt.Sprintf("slack: %s: rejected by Slack (invalid_auth)", e.EnvVar)
	}
	return fmt.Sprintf("slack: %s: rejected by Slack: %s", e.EnvVar, e.Reason)
}

// runOnce drives a single SocketConnection to completion. It launches
// the connection's RunContext in a goroutine and consumes its Events
// channel synchronously so the connected / disconnected transitions
// can be observed and TailConnected() updated in place.
//
// The returned runExit categorises WHY the connection ended; the
// outer supervisor uses it to decide whether to reset backoff, sleep,
// or exit. Events are also forwarded to Tail.events (the dispatch
// seam) on a best-effort basis — a slow consumer blocks briefly but
// never drops.
func (t *Tail) runOnce(ctx context.Context, conn SocketConnection) (runExit, error) {
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	runErr := make(chan error, 1)
	go func() {
		runErr <- conn.RunContext(connCtx)
	}()

	exit := exitError
	var fatal error
	for {
		select {
		case <-ctx.Done():
			cancelConn()
			<-runErr
			return exitCtxDone, nil
		case <-t.pauseCh:
			cancelConn()
			<-runErr
			return exitPaused, nil
		case ev, ok := <-conn.Events():
			if !ok {
				// Events channel closed — connection is done.
				<-runErr
				return exit, fatal
			}
			t.observeEvent(connCtx, ev)
			// Forward the event to the dispatch seam. The forward
			// respects the connection context so a shutdown does
			// not wedge on a slow consumer.
			select {
			case t.events <- ev:
			case <-connCtx.Done():
			}
			// Classify the event for the exit-reason decision.
			switch ev.Type {
			case socketmode.EventTypeConnected:
				exit = exitClean
			case socketmode.EventTypeDisconnect:
				// Slack asked us to disconnect (e.g. server-side
				// reconnect signal). Treat as clean so the outer
				// loop retries without backoff — slack-go's own
				// reconnect behavior expects a fast turnaround here.
				exit = exitClean
			case socketmode.EventTypeInvalidAuth:
				// Terminal: Slack rejected the credential. Do not
				// retry — cancel this connection and hand the outer
				// loop a fatal error naming the credential so `recall
				// serve` exits non-zero (kv AC2). The app-level token
				// is what Socket Mode negotiates on, so it is the
				// credential Slack rejected here.
				exit = exitFatal
				fatal = &TerminalAuthError{
					EnvVar: AppTokenEnvVar,
					Reason: describeEventData(ev),
				}
				cancelConn()
				<-runErr
				return exit, fatal
			case socketmode.EventTypeConnectionError,
				socketmode.EventTypeIncomingError,
				socketmode.EventTypeErrorWriteFailed,
				socketmode.EventTypeErrorBadMessage:
				exit = exitError
			}
		case <-runErr:
			// RunContext returned; drain any remaining buffered events
			// then exit with the current classification.
			return exit, fatal
		}
	}
}

// describeEventData renders the slack-go event's Data field for the
// TerminalAuthError.Reason so operators see whatever detail Slack
// (or slack-go) attached. Format is deliberately loose — this is a
// human-facing string, not something callers parse.
func describeEventData(ev socketmode.Event) string {
	if ev.Data == nil {
		return string(ev.Type)
	}
	return fmt.Sprintf("%s (%v)", ev.Type, ev.Data)
}

// observeEvent updates the TailConnected atomic on connect / disconnect
// events and fires the OnConnect hook once per successful connect.
// Kept as a small helper so runOnce stays legible.
//
// OnConnect fires on a connected false→true transition, so every
// connect must be preceded by a reset. slack-go (v0.29.0) reconnects
// on its own inside one RunContext, on the same ctx, after a Slack
// `disconnect` request, a ping timeout or an unexpected close; for
// those it emits EventTypeConnecting and then EventTypeConnected but
// none of the other events below reliably (it consumes Slack's
// `disconnect` request itself, so EventTypeDisconnect never reaches
// the tail). slack-go emits EventTypeConnecting before every dial, the
// first one included, and EventTypeConnected only after a dial
// succeeds, so resetting on EventTypeConnecting makes each connection
// fire OnConnect exactly once, before any Slack event it delivers, and
// keeps TailConnected false while slack-go redials (b.taw).
func (t *Tail) observeEvent(ctx context.Context, ev socketmode.Event) {
	switch ev.Type {
	case socketmode.EventTypeConnected:
		if !t.connected.Swap(true) {
			if t.opts.onConnect != nil {
				// Run synchronously; OnConnect is expected to be
				// non-blocking (spawn its own goroutine if needed).
				// The gap-repair trigger fires from here.
				t.opts.onConnect(ctx)
			}
		}
	case socketmode.EventTypeConnecting,
		socketmode.EventTypeDisconnect,
		socketmode.EventTypeInvalidAuth,
		socketmode.EventTypeConnectionError,
		socketmode.EventTypeIncomingError,
		socketmode.EventTypeErrorWriteFailed:
		t.connected.Store(false)
	}
}

// awaitResumeIfPaused blocks on resumeCh when paused, returning true
// when ctx cancels before the resume arrives. Called at the top of
// each supervisor iteration.
func (t *Tail) awaitResumeIfPaused(ctx context.Context) (ctxDone bool) {
	if !t.IsPaused() {
		return false
	}
	for {
		select {
		case <-ctx.Done():
			return true
		case <-t.resumeCh:
			return false
		case <-t.pauseCh:
			// Repeated pause signal while already paused — drain and
			// keep waiting so the resume path is not shadowed.
			continue
		}
	}
}

// sleepWithBackoff sleeps for d or returns false when ctx cancels
// first. A one-liner today; kept as a helper so future jitter /
// telemetry hooks land in one place.
func (t *Tail) sleepWithBackoff(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-t.pauseCh:
		// A pause during backoff short-circuits the wait so the
		// operator observes the paused state immediately.
		return true
	}
}

// nextBackoff advances the backoff sleep toward the ceiling.
func (t *Tail) nextBackoff(current time.Duration) time.Duration {
	next := time.Duration(float64(current) * t.opts.backoffFactor)
	if next > t.opts.maxBackoff {
		next = t.opts.maxBackoff
	}
	if next <= 0 {
		next = t.opts.initialBackoff
	}
	return next
}

// exitReason renders a context error into the Run return value. A
// cancelled context is a graceful shutdown (nil); any other error
// propagates verbatim so serve can log it.
func (t *Tail) exitReason(err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return fmt.Errorf("slack: tail: %w", err)
}
