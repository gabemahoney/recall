package slack

// Socket Mode credential configuration (E13 t3.o7w.jy.qa.kv).
//
// This file owns the operator-facing env-var surface for the Slack
// tail's credentials AND the small struct the tail constructor
// (client.go) consumes. Splitting env-loading from the client
// constructor keeps NewClient testable with literal tokens and lets
// `recall serve` fail fast on missing/invalid env with a clear
// message that names the missing credential.
//
// # Why two tokens
//
// Socket Mode uses two distinct credentials:
//
//   - App-level token (xapp-…) — authorizes the WebSocket connection
//     via connections:write. Without it the Socket Mode client cannot
//     open a session.
//   - Bot token (xoxb-…) — authorizes the Web API calls the ingester
//     makes to resolve users, channels, and message threads.
//
// Both are required for a functional tail. The E12 backfill path
// (cmd/recall/serve.go, BackfillTokenEnvVar) reuses only the bot token
// via slackdump; the app token is exclusive to the Socket Mode tail
// so its env var name is likewise Socket-Mode-specific.
//
// # Precedence
//
// Environment variables only, for now — the tail has no flag surface
// (unlike TEI/LLM endpoints, which do). If a flag surface becomes
// desirable later, add a `flag` string arg to LoadTokenConfigFromEnv
// mirroring the ResolveTEIEndpoint pattern in internal/config/tei.go.

import (
	"fmt"
	"os"
	"strings"
)

// AppTokenEnvVar names the env var that carries the Slack app-level
// token (xapp-…) used to open the Socket Mode WebSocket.
const AppTokenEnvVar = "RECALL_SLACK_APP_TOKEN"

// BotTokenEnvVar names the env var that carries the Slack bot token
// (xoxb-…) used for Web API calls made off the tail (users.info,
// conversations.info, conversations.replies, …).
const BotTokenEnvVar = "RECALL_SLACK_BOT_TOKEN"

// BackfillTokenEnvVar names the env var that carries the bot token the
// backfill path (cmd/recall/serve.go) hands to slackdump. It is read only
// by serve's backfill, never by the Socket Mode tail.
const BackfillTokenEnvVar = "RECALL_SLACK_TOKEN"

// AppTokenPrefix is the canonical prefix on a Slack app-level token.
// A value present but not carrying this prefix is almost certainly the
// wrong credential (an operator pasted a bot token in the app slot);
// the constructor rejects it up front with a clear message so `recall
// serve` fails at startup, not at first WebSocket open.
const AppTokenPrefix = "xapp-"

// BotTokenPrefix is the canonical prefix on a Slack bot token. Same
// rationale as AppTokenPrefix.
const BotTokenPrefix = "xoxb-"

// TokenConfig is the credential bundle the Socket Mode client wrapper
// (client.go) consumes at construction time. It carries literal token
// values rather than a fetcher because the client constructor validates
// them synchronously — a fetcher indirection would only add scope for
// the validation to race with startup.
//
// The existing TokenSource interface (ingester.go) is a distinct
// concept for the ingester scaffold and any future rotating-secret
// source; NewClient takes TokenConfig directly to keep credential
// checking a stack-local operation.
type TokenConfig struct {
	// AppToken authorizes the Socket Mode WebSocket (connections:write).
	// Required.
	AppToken string
	// BotToken authorizes the Slack Web API calls the tail makes off
	// the WebSocket. Required.
	BotToken string
}

// Configured reports whether either credential is set. The serve
// wiring uses this to distinguish "Slack tail disabled" (neither
// value present — legitimate for non-Slack deployments) from
// "Slack tail misconfigured" (partial or malformed values — a startup
// error so `recall serve` fails fast per E13 ticket).
func (c TokenConfig) Configured() bool {
	return strings.TrimSpace(c.AppToken) != "" || strings.TrimSpace(c.BotToken) != ""
}

// LoadTokenConfigFromEnv reads RECALL_SLACK_APP_TOKEN and
// RECALL_SLACK_BOT_TOKEN from the process environment and returns
// the raw values as a TokenConfig. Values are trimmed of surrounding
// whitespace because copy-paste from a secret manager routinely
// leaves a trailing newline. No validation is performed here — that
// belongs to NewClient so the same rules apply whether the caller
// sourced tokens from env, a flag, or a secret store.
func LoadTokenConfigFromEnv() TokenConfig {
	return TokenConfig{
		AppToken: strings.TrimSpace(os.Getenv(AppTokenEnvVar)),
		BotToken: strings.TrimSpace(os.Getenv(BotTokenEnvVar)),
	}
}

// CredentialError is returned by NewClient when a Slack token is
// missing or fails structural validation. It names the specific
// credential (the operator-facing env-var name) so `recall serve`'s
// exit message reads unambiguously — the operator does not have to
// spelunk logs to learn WHICH token is wrong.
//
// This is a structural check only: prefix + presence. A token that
// passes structural validation but is rejected by Slack at connect
// time is surfaced by the tail's run loop as a distinct
// EventTypeInvalidAuth-derived error; that path lives in tail.go
// (subtask t3.o7w.jy.qa.4a).
type CredentialError struct {
	// EnvVar names the operator-facing env variable for the offending
	// credential (e.g. "RECALL_SLACK_APP_TOKEN"). Callers include this
	// verbatim in exit messages.
	EnvVar string
	// Reason is a short human-readable description (missing / wrong
	// prefix / …). Not a stable format — do not parse it.
	Reason string
}

// Error renders the credential error in a form suitable for direct
// use as a `recall serve` exit line.
func (e *CredentialError) Error() string {
	return fmt.Sprintf("slack: %s: %s", e.EnvVar, e.Reason)
}
