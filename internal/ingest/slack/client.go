package slack

// Socket Mode client wrapper + credential-validating constructor
// (E13 t3.o7w.jy.qa.kv).
//
// # Scope of this file
//
// This file owns TWO orthogonal things:
//
//  1. Credential validation at construction time. NewClient inspects
//     the TokenConfig, refuses missing or structurally invalid tokens
//     with a typed CredentialError naming the offending env var, and
//     never opens a network connection. `recall serve` treats the
//     returned error as fatal so the operator sees a fail-fast exit
//     with a specific message instead of a silent disconnected process.
//
//  2. A small SocketConnection SEAM that the supervised run loop
//     (tail.go) drives. The real implementation wraps
//     *socketmode.Client from github.com/slack-go/slack; a test writer
//     supplies a fake connection through the SocketFactory seam so
//     tail_test.go can exercise connect/disconnect/reconnect logic
//     without a live WebSocket.
//
// The dispatch of individual Slack events into ingest.Event values is
// NOT this file's job — it lives in mapping.go (already shipped by
// E12 Task 1) and will be called from the tail's event loop in a
// later E13 subtask. This file's seam is deliberately "give me events
// off the wire"; interpretation belongs to the ingester.
//
// # Why the seam looks like this
//
// The slack-go/slack `socketmode.Client` bundles connect, reconnect,
// heartbeat, and event decode into one type. That is convenient in
// production but hostile to unit tests: it wants a real HTTPS endpoint
// to open a Socket Mode session. The SocketConnection interface is
// exactly what the tail's run loop needs — a context-scoped Run and
// a receive-only event channel — so a fake can be a five-line struct
// and the tail's supervised loop can be exercised against it.

import (
	"context"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
)

// SocketConnection is the transport seam the tail's supervised run
// loop drives. One connection = one Socket Mode session; the tail
// constructs a fresh SocketConnection per (re)connect attempt via a
// SocketFactory.
//
// Semantics mirror socketmode.Client:
//
//   - RunContext blocks, driving the WebSocket read/write loops. It
//     returns nil on graceful close (ctx cancelled) and a non-nil
//     error on unrecoverable failure. Internal auto-reconnect inside
//     the slack-go client is intentionally trusted for the happy
//     path; the tail's supervised loop is what covers the case where
//     RunContext itself returns (auth rejection, dial failure, ctx
//     cancel).
//
//   - Events is receive-only and delivers socketmode.Event values in
//     the order slack-go dispatches them. Consumers select on this
//     channel and the run context. When RunContext returns the
//     channel is no longer written to; callers must not block on it
//     past RunContext's return.
//
// The seam is exported so tail_test.go (a later subtask) can implement
// a fake SocketConnection without importing anything from
// slack-go/slack. Every method the tail needs is on this interface —
// do NOT reach through it to *socketmode.Client at call sites.
type SocketConnection interface {
	// RunContext drives the connection until ctx is cancelled or an
	// unrecoverable error occurs.
	RunContext(ctx context.Context) error
	// Events returns the event channel the connection publishes to.
	// Same channel every call; safe to read from multiple goroutines
	// though the tail uses a single reader.
	Events() <-chan socketmode.Event
}

// SocketFactory builds a fresh SocketConnection for a (re)connect
// attempt. The tail calls the factory each time it needs to dial —
// this way credential rotation, WebSocket URL refresh, and per-attempt
// jitter all live inside the factory and the tail stays agnostic.
//
// The factory returns an error when construction fails before any
// network I/O (e.g. an internal misconfiguration). Network-level
// failures at dial time are surfaced through RunContext, not through
// the factory return.
//
// Tests inject a fake SocketFactory via NewClient's Options to drive
// deterministic connect/disconnect sequences. See tail.go for the
// consumer side.
type SocketFactory func() (SocketConnection, error)

// Client is the Socket Mode client wrapper `recall serve` holds for
// the lifetime of a serve session. It owns the validated credentials
// and the SocketFactory the tail uses to (re)connect.
//
// A constructed Client has NOT touched the network. Opening the
// Socket Mode session is the tail's job (subtask t3.o7w.jy.qa.4a).
type Client struct {
	cfg     TokenConfig
	factory SocketFactory
}

// Options tunes NewClient. All fields are optional — the zero value
// yields a Client backed by the production slack-go/slack Socket Mode
// factory.
type Options struct {
	// SocketFactory overrides the transport factory. Tests inject a
	// fake here; production callers leave it nil so NewClient wires
	// the slack-go/slack backed factory. When non-nil, credentials
	// are still validated — the factory replaces the transport, not
	// the credential-checking contract.
	SocketFactory SocketFactory
}

// NewClient validates the Slack credentials in cfg and returns a
// Client wired with a SocketFactory (production or test).
//
// Validation is structural only: both tokens must be present and
// carry their canonical prefix (xapp- for the app-level token,
// xoxb- for the bot token). A structural failure returns a
// *CredentialError naming the offending env var so `recall serve`
// can exit non-zero with a message identifying the credential.
//
// A rejected-but-well-formed token (Slack returns invalid_auth at
// connect time) is NOT this function's concern — it manifests as an
// EventTypeInvalidAuth-derived error inside the tail's run loop and
// surfaces to `recall serve` through that path. The two-phase design
// keeps constructor errors deterministic and off the network.
func NewClient(cfg TokenConfig, opts Options) (*Client, error) {
	if err := validateTokens(cfg); err != nil {
		return nil, err
	}
	factory := opts.SocketFactory
	if factory == nil {
		factory = defaultSocketFactory(cfg)
	}
	return &Client{cfg: cfg, factory: factory}, nil
}

// TokenConfig returns the validated credential bundle. Exposed so the
// tail can log a redacted summary and future dispatch code can hand
// the bot token to Web API helpers without reaching into private
// fields. Callers must not log the raw values.
func (c *Client) TokenConfig() TokenConfig { return c.cfg }

// Factory returns the SocketFactory NewClient wired. The tail calls
// this at (re)connect time. Exposed (rather than kept private with a
// Dial method on Client) so tail.go can hold the factory directly
// and swap the whole Client seam for tests without a wrapper layer.
func (c *Client) Factory() SocketFactory { return c.factory }

// validateTokens checks the structural credential requirements.
// Kept as a package-private helper so config_test.go can exercise the
// same rules via NewClient without a second exported entry point.
func validateTokens(cfg TokenConfig) error {
	if cfg.AppToken == "" {
		return &CredentialError{EnvVar: AppTokenEnvVar, Reason: "app-level token is required (connections:write)"}
	}
	if !hasPrefix(cfg.AppToken, AppTokenPrefix) {
		return &CredentialError{EnvVar: AppTokenEnvVar, Reason: "app-level token must start with " + AppTokenPrefix}
	}
	if cfg.BotToken == "" {
		return &CredentialError{EnvVar: BotTokenEnvVar, Reason: "bot token is required for Web API calls"}
	}
	if !hasPrefix(cfg.BotToken, BotTokenPrefix) {
		return &CredentialError{EnvVar: BotTokenEnvVar, Reason: "bot token must start with " + BotTokenPrefix}
	}
	return nil
}

// defaultSocketFactory wires the production slack-go/slack backed
// Socket Mode client. A fresh slack.Client + socketmode.Client pair
// is built on each call so token rotation (a future concern) does not
// require re-plumbing at the tail.
func defaultSocketFactory(cfg TokenConfig) SocketFactory {
	return func() (SocketConnection, error) {
		api := slack.New(cfg.BotToken, slack.OptionAppLevelToken(cfg.AppToken))
		sm := socketmode.New(api)
		return &realSocketConnection{sm: sm}, nil
	}
}

// realSocketConnection adapts *socketmode.Client to SocketConnection.
// The adapter is tiny by design — every method just forwards. Its
// existence is the whole point of the seam: without it, tail.go would
// have to import socketmode and the fake would have to satisfy the
// concrete type, which is impossible.
type realSocketConnection struct {
	sm *socketmode.Client
}

// RunContext delegates to socketmode.Client.RunContext.
func (r *realSocketConnection) RunContext(ctx context.Context) error {
	return r.sm.RunContext(ctx)
}

// Events exposes the slack-go client's Events channel as a receive-only
// view. The underlying channel is a chan Event on the client struct;
// slack-go writes to it from its internal goroutines.
func (r *realSocketConnection) Events() <-chan socketmode.Event {
	return r.sm.Events
}

// hasPrefix avoids importing strings for a one-liner; keeps the
// dependency list on this file minimal.
func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
