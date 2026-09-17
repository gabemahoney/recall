// Package slack is the Slack Ingester implementation of the E1 seam
// defined in internal/ingest.
//
// # Scope of this file
//
// This file is the ingester SCAFFOLD only: a concrete struct that
// satisfies ingest.Ingester at compile time, plus the config surface
// (token handle + disallow-list handle) the transport implementation
// will consume. The actual event source — Socket Mode tail (E13) and
// bulk backfill (later task in this epic) — is deliberately NOT wired
// here. That coordination lands in the next task; keeping the seam
// minimal now prevents that later work from having to unbuild
// premature machinery.
//
// The value split with mapping.go is: this file owns "how do we run",
// mapping.go owns "given a Slack payload, what ingest.Event does it
// become". Both the future backfill parser and the E13 tail will call
// the mapping functions, so keeping them free of transport concerns is
// load-bearing.
//
// # Non-goals
//
//   - No HTTP or Socket Mode client here (later task).
//   - No pagination / cursor bookkeeping (later task).
//   - No storage side effects — E1 architecture forbids ingesters from
//     importing internal/store; see ingest.go.
package slack

import (
	"context"
	"errors"

	"github.com/gabemahoney/recall/internal/ingest"
)

// TokenSource is the seam through which the ingester acquires the
// Slack bot token and app-level token at run time. It is an interface
// (not a plain string) so the wiring layer can back it with whatever
// secret store the deployment uses without dragging that dependency
// into this package. A trivial static implementation is provided as
// StaticTokens for tests and local runs.
//
// BotToken authorizes conversations.* / users.* REST calls; AppToken
// authorizes the Socket Mode transport. See slack-app-manifest.yml at
// the repo root for the exact scopes each token carries.
type TokenSource interface {
	BotToken(ctx context.Context) (string, error)
	AppToken(ctx context.Context) (string, error)
}

// StaticTokens is a zero-dependency TokenSource backed by literal
// strings. It exists so the ingester can be constructed and its
// interface compliance exercised without a secret store.
type StaticTokens struct {
	Bot string
	App string
}

// BotToken returns the configured bot token.
func (s StaticTokens) BotToken(context.Context) (string, error) { return s.Bot, nil }

// AppToken returns the configured app-level token.
func (s StaticTokens) AppToken(context.Context) (string, error) { return s.App, nil }

// DisallowFunc is the seam for the channel/user disallow list. It
// answers a single question — "should recall ignore this channel?" —
// given a channel ID that the transport has just observed. It is a
// function type (not an interface) because the disallow component
// itself lands in a later task in this epic; a func lets the caller
// wire whatever shape that component ends up being with zero adapter
// code, and lets tests pass a literal closure.
//
// Semantics: return true to SKIP the channel entirely (no items, no
// edits, no deletes). A nil DisallowFunc means "allow everything",
// which is the correct default for the scaffold.
type DisallowFunc func(channelID string) bool

// Config is what the wiring layer hands the ingester at construction
// time. It is deliberately small: everything the future transport
// needs and nothing it does not.
type Config struct {
	// Tokens supplies bot + app tokens on demand. Required.
	Tokens TokenSource
	// Disallow, when non-nil, filters channels the ingester should
	// ignore. See DisallowFunc. Optional; nil means allow all.
	Disallow DisallowFunc
}

// Ingester is the Slack ingest.Ingester. It is currently a scaffold —
// Run does not yet drive a Slack transport — but it exists as a real
// type so downstream code (the E13 dispatch layer, the backfill
// coordinator) can depend on the concrete symbol and its Config shape.
//
// The event-producing logic lives in mapping.go and is already
// callable; adding the transport is a matter of feeding parsed Slack
// message payloads into MapMessage and forwarding the resulting
// ingest.Event to the sink.
type Ingester struct {
	cfg Config
}

// New constructs an Ingester from Config. It does not touch the
// network. A nil Tokens source is rejected so the misconfiguration
// surfaces at wiring time rather than during Run.
func New(cfg Config) (*Ingester, error) {
	if cfg.Tokens == nil {
		return nil, errors.New("slack: Config.Tokens is required")
	}
	return &Ingester{cfg: cfg}, nil
}

// Config returns the ingester's configuration. Exposed so the future
// transport wiring (kept out of this scaffold on purpose) can read
// tokens and disallow without reaching into private state.
func (i *Ingester) Config() Config { return i.cfg }

// ErrNotWired is returned by Run until the Slack transport is landed
// in the next task. It is a named sentinel so integration harnesses
// can distinguish "scaffold" from a real runtime failure.
var ErrNotWired = errors.New("slack: transport not yet wired (scaffold)")

// Run is the ingest.Ingester entry point. The transport implementation
// lives in a follow-up task; until it is landed Run refuses cleanly
// rather than pretending to work. Ctx cancellation is honoured so a
// harness that constructs and runs the ingester as a smoke test sees
// context.Canceled first if the ctx is already done.
func (i *Ingester) Run(ctx context.Context, sink ingest.Sink) error {
	if sink == nil {
		return errors.New("slack: nil sink")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNotWired
}

// Compile-time interface check — the SR-2.1 guarantee that the Slack
// source plugs into the E1 seam without any query/filter code changing.
var _ ingest.Ingester = (*Ingester)(nil)
