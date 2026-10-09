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
	"fmt"
	"sync"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
)

// SocketConnection is the transport seam the tail's supervised run
// loop drives. The tail gets a fresh SocketConnection from its
// SocketFactory for the first connect and for each supervisor
// reconnect. slack-go's own redials stay inside one SocketConnection,
// so one connection may be several Socket Mode sessions.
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

// SocketFactory builds a fresh SocketConnection. The tail's supervisor
// calls it for the first connect and for each supervisor reconnect
// (including the one after an upgrade-window pause) — this way
// credential rotation, WebSocket URL refresh, and per-attempt jitter
// all live inside the factory and the tail stays agnostic. slack-go's
// own redials do not call the factory: they stay inside one
// SocketConnection, which may thus be several Socket Mode sessions.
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

	// api is the Web API handle backed by the validated bot token.
	// Exposed via API() so dispatch code (conversations.info cache,
	// auth.test workspace-URL probe) can share ONE slack.Client rather
	// than each caller instantiating its own from cfg.BotToken. Nil is
	// legal — a test that injects an Options.SocketFactory but no bot
	// token would still construct a Client, and API() returns nil so a
	// nil-safe caller (the cached channel resolver) can be tested
	// without a Slack Web API dependency.
	api *slack.Client

	// workspaceOnce guards a one-shot auth.test probe used by
	// WorkspaceURL to derive the base URL for permalink construction
	// (D1). auth.test is idempotent; caching its result forever inside
	// the process is the least-ceremony option — permalink correctness
	// does not depend on picking up a workspace-URL change mid-run
	// (Slack does not rename workspaces without operator intervention,
	// and a restart is an acceptable moment to re-probe).
	workspaceOnce sync.Once
	workspaceURL  string
	workspaceErr  error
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
	// The bot-token Web API handle is always constructed from the
	// validated credentials so dispatch code (conversations.info,
	// auth.test) has one shared handle regardless of whether tests
	// override SocketFactory. slack.New does no I/O.
	var api *slack.Client
	if cfg.BotToken != "" {
		api = slack.New(cfg.BotToken, slack.OptionAppLevelToken(cfg.AppToken))
	}
	factory := opts.SocketFactory
	if factory == nil {
		factory = defaultSocketFactoryWith(api, cfg)
	}
	return &Client{cfg: cfg, factory: factory, api: api}, nil
}

// API returns the bot-token-backed slack.Client the dispatch layer uses
// for conversations.info / auth.test. May be nil if NewClient was
// constructed without a bot token (a test path); callers must nil-check.
func (c *Client) API() *slack.Client { return c.api }

// WorkspaceURL returns the workspace base URL (e.g. "https://acme.slack.com")
// as reported by Slack's auth.test API. Cached for the process lifetime
// after the first successful probe; subsequent calls are lock-free once
// the sync.Once has completed. A probe failure is cached too — the
// permalinker treats an empty base URL as "skip permalink", and the
// dispatch wiring logs the underlying error so an operator can see why
// SourceRef values are missing.
//
// Callers pass a context so a ctx cancellation on serve shutdown does
// not wedge inside auth.test; slack-go's AuthTestContext honours it.
func (c *Client) WorkspaceURL(ctx context.Context) (string, error) {
	if c.api == nil {
		return "", fmt.Errorf("slack: WorkspaceURL: bot token not configured")
	}
	c.workspaceOnce.Do(func() {
		resp, err := c.api.AuthTestContext(ctx)
		if err != nil {
			c.workspaceErr = fmt.Errorf("slack: auth.test: %w", err)
			return
		}
		c.workspaceURL = resp.URL
	})
	return c.workspaceURL, c.workspaceErr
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

// defaultSocketFactoryWith wires the production slack-go/slack backed
// Socket Mode client. It prefers to reuse the *slack.Client NewClient
// already constructed for the Web API (so auth.test / conversations.info
// share the same underlying HTTP client and token) but falls back to a
// fresh slack.Client when no shared handle is available. Token rotation
// (a future concern) is still expressible: a caller wanting fresh
// credentials on reconnect can override with Options.SocketFactory.
func defaultSocketFactoryWith(api *slack.Client, cfg TokenConfig) SocketFactory {
	return func() (SocketConnection, error) {
		effective := api
		if effective == nil {
			effective = slack.New(cfg.BotToken, slack.OptionAppLevelToken(cfg.AppToken))
		}
		sm := socketmode.New(effective)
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
