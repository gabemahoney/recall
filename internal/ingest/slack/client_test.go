package slack

// Tests: credential fail-fast for NewClient + LoadTokenConfigFromEnv
// (ticket t3.o7w.jy.qa.kv acceptance verified under 96 scope).
//
// This file pins the operator-facing failure surface for Slack Socket
// Mode credentials:
//
//   - NewClient must reject missing / wrong-prefix tokens with a
//     *CredentialError whose EnvVar names the exact env variable the
//     operator has to set. `recall serve` prints Error() verbatim as
//     its exit line; a wrong EnvVar there means the operator debugs
//     the wrong credential.
//   - LoadTokenConfigFromEnv must read the process env cleanly, trim
//     surrounding whitespace (secret-manager copy-paste artifact), and
//     leave validation to NewClient — the "one place to fail" rule.
//
// No network is opened by any test here. Structural validation is
// synchronous, in-process, and independent of slack-go internals.
//
// # No-literals discipline
//
// Fixture strings are fake tokens carrying the canonical prefixes plus
// a nonsense body ("xapp-fixture-*", "xoxb-fixture-*"). They do not
// collide with any testkit corpus deny-set entry (SR-10.1) because
// none of these strings are corpus channels, authors, or external IDs;
// they are Slack credential fixtures scoped to this file.

import (
	"errors"
	"os"
	"strings"
	"testing"
)

// ---------------------------------------------------------------------
// Fixture constants — the only place literals live in this file.
// ---------------------------------------------------------------------

const (
	// Fake but structurally valid Slack tokens. The bodies after the
	// canonical prefix are nonsense — Slack would reject them at
	// handshake time, but NewClient's structural check accepts them by
	// design (deferred rejection is the tail's terminal-auth path).
	fixAppTokenValid = AppTokenPrefix + "fixture-app-token-body"
	fixBotTokenValid = BotTokenPrefix + "fixture-bot-token-body"

	// Wrong-prefix tokens: bodies that look plausibly Slack-shaped but
	// carry the OTHER canonical prefix, mimicking the common operator
	// mistake of pasting the bot token into the app slot (or vice
	// versa). validateTokens flags these on the prefix check.
	fixAppTokenWrongPrefix = BotTokenPrefix + "wrong-prefix-in-app-slot"
	fixBotTokenWrongPrefix = AppTokenPrefix + "wrong-prefix-in-bot-slot"

	// Non-Slack-shaped garbage — no canonical prefix at all. Same
	// rejection branch as the wrong-prefix case; kept as a separate
	// fixture so a subtest name reads unambiguously.
	fixTokenNoPrefix = "no-canonical-prefix-here"

	// Whitespace probe: leading + trailing spaces + trailing newline
	// (the shape a paste from a secret-manager UI usually has). Load
	// must strip these before handing to validation.
	fixWhitespacePad = "  \t"
	fixTrailingLF    = "\n"
)

// TestNewClient_MissingAppToken pins that an empty app-level token is
// rejected with a CredentialError naming AppTokenEnvVar. The bot token
// is present-and-valid so the failure is unambiguously about the app
// token slot — a wrong-EnvVar report here would mislead the operator.
func TestNewClient_MissingAppToken(t *testing.T) {
	_, err := NewClient(TokenConfig{
		AppToken: "",
		BotToken: fixBotTokenValid,
	}, Options{})
	assertCredentialError(t, err, AppTokenEnvVar)
}

// TestNewClient_MissingBotToken is the mirror case: app token valid,
// bot token empty, error must name BotTokenEnvVar.
func TestNewClient_MissingBotToken(t *testing.T) {
	_, err := NewClient(TokenConfig{
		AppToken: fixAppTokenValid,
		BotToken: "",
	}, Options{})
	assertCredentialError(t, err, BotTokenEnvVar)
}

// TestNewClient_WrongPrefixAppToken pins the "operator pasted a bot
// token into the app slot" case: the value is non-empty but does not
// carry AppTokenPrefix, so validateTokens rejects it with the app-slot
// env var name.
func TestNewClient_WrongPrefixAppToken(t *testing.T) {
	_, err := NewClient(TokenConfig{
		AppToken: fixAppTokenWrongPrefix,
		BotToken: fixBotTokenValid,
	}, Options{})
	assertCredentialError(t, err, AppTokenEnvVar)
}

// TestNewClient_WrongPrefixBotToken is the mirror wrong-prefix case
// on the bot-token slot.
func TestNewClient_WrongPrefixBotToken(t *testing.T) {
	_, err := NewClient(TokenConfig{
		AppToken: fixAppTokenValid,
		BotToken: fixBotTokenWrongPrefix,
	}, Options{})
	assertCredentialError(t, err, BotTokenEnvVar)
}

// TestNewClient_NoPrefixAppToken covers the "garbage in the app slot"
// case — a value with no canonical prefix at all. Same rejection
// branch as wrong-prefix but distinct enough that a subtest reads
// unambiguously.
func TestNewClient_NoPrefixAppToken(t *testing.T) {
	_, err := NewClient(TokenConfig{
		AppToken: fixTokenNoPrefix,
		BotToken: fixBotTokenValid,
	}, Options{})
	assertCredentialError(t, err, AppTokenEnvVar)
}

// TestNewClient_AcceptsStructurallyValidTokens is the happy-path pin:
// with both tokens present and correctly prefixed, NewClient returns a
// non-nil Client and no error — no network is opened because the
// factory is not invoked until Tail.Run. TokenConfig() must round-trip
// the input verbatim so the tail can log a redacted summary later.
func TestNewClient_AcceptsStructurallyValidTokens(t *testing.T) {
	cfg := TokenConfig{
		AppToken: fixAppTokenValid,
		BotToken: fixBotTokenValid,
	}
	client, err := NewClient(cfg, Options{})
	if err != nil {
		t.Fatalf("NewClient returned unexpected error: %v", err)
	}
	if client == nil {
		t.Fatalf("NewClient returned nil client with no error")
	}
	if got := client.TokenConfig(); got != cfg {
		t.Fatalf("client.TokenConfig() = %+v, want %+v", got, cfg)
	}
	if client.Factory() == nil {
		t.Fatalf("client.Factory() == nil; want a wired SocketFactory")
	}
}

// TestNewClient_UsesInjectedSocketFactory pins that Options.SocketFactory
// (the test-injection seam Tail relies on) replaces the production
// factory when non-nil. Structural credential validation still runs —
// injecting a factory does not disable the credential-fail-fast rule.
func TestNewClient_UsesInjectedSocketFactory(t *testing.T) {
	sentinel := errors.New("sentinel-injected-factory-called")
	injected := SocketFactory(func() (SocketConnection, error) {
		return nil, sentinel
	})
	client, err := NewClient(TokenConfig{
		AppToken: fixAppTokenValid,
		BotToken: fixBotTokenValid,
	}, Options{SocketFactory: injected})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, got := client.Factory()(); !errors.Is(got, sentinel) {
		t.Fatalf("client.Factory() call returned err=%v; want the injected sentinel", got)
	}
}

// TestNewClient_InjectedFactoryStillValidatesCredentials guards the
// "Options.SocketFactory replaces transport, not credential checking"
// contract explicitly: a non-nil injected factory must not paper over
// a missing app token.
func TestNewClient_InjectedFactoryStillValidatesCredentials(t *testing.T) {
	injected := SocketFactory(func() (SocketConnection, error) {
		return nil, nil
	})
	_, err := NewClient(TokenConfig{
		AppToken: "",
		BotToken: fixBotTokenValid,
	}, Options{SocketFactory: injected})
	assertCredentialError(t, err, AppTokenEnvVar)
}

// TestLoadTokenConfigFromEnv_ReadsBothEnvVars pins the happy path of
// the env loader: both env vars set, TokenConfig fields match, trimming
// leaves canonical prefixes intact.
func TestLoadTokenConfigFromEnv_ReadsBothEnvVars(t *testing.T) {
	t.Setenv(AppTokenEnvVar, fixAppTokenValid)
	t.Setenv(BotTokenEnvVar, fixBotTokenValid)

	got := LoadTokenConfigFromEnv()
	if got.AppToken != fixAppTokenValid {
		t.Errorf("AppToken = %q, want %q", got.AppToken, fixAppTokenValid)
	}
	if got.BotToken != fixBotTokenValid {
		t.Errorf("BotToken = %q, want %q", got.BotToken, fixBotTokenValid)
	}
	if !got.Configured() {
		t.Errorf("Configured() = false with both tokens set")
	}
}

// TestLoadTokenConfigFromEnv_TrimsWhitespace pins the paste-safety
// contract: leading/trailing whitespace and trailing newlines (the
// canonical secret-manager copy-paste artifact) must be stripped so
// NewClient's prefix check sees the raw credential.
func TestLoadTokenConfigFromEnv_TrimsWhitespace(t *testing.T) {
	t.Setenv(AppTokenEnvVar, fixWhitespacePad+fixAppTokenValid+fixTrailingLF)
	t.Setenv(BotTokenEnvVar, fixWhitespacePad+fixBotTokenValid+fixTrailingLF)

	got := LoadTokenConfigFromEnv()
	if got.AppToken != fixAppTokenValid {
		t.Errorf("AppToken not trimmed: %q, want %q", got.AppToken, fixAppTokenValid)
	}
	if got.BotToken != fixBotTokenValid {
		t.Errorf("BotToken not trimmed: %q, want %q", got.BotToken, fixBotTokenValid)
	}
	// Round-trip through NewClient to prove the trimmed values pass
	// structural validation — the whole point of trimming.
	if _, err := NewClient(got, Options{}); err != nil {
		t.Fatalf("NewClient rejected trimmed-from-env config: %v", err)
	}
}

// TestLoadTokenConfigFromEnv_NeitherSet pins the "Slack tail disabled"
// posture: with both env vars unset, Configured() returns false so
// serve wiring silently skips the tail (legitimate for non-Slack
// deployments) rather than tripping the credential-fail-fast path.
func TestLoadTokenConfigFromEnv_NeitherSet(t *testing.T) {
	// Unset explicitly so a developer with real Slack env vars in
	// their shell does not confuse the test.
	if err := os.Unsetenv(AppTokenEnvVar); err != nil {
		t.Fatalf("os.Unsetenv(%s): %v", AppTokenEnvVar, err)
	}
	if err := os.Unsetenv(BotTokenEnvVar); err != nil {
		t.Fatalf("os.Unsetenv(%s): %v", BotTokenEnvVar, err)
	}

	got := LoadTokenConfigFromEnv()
	if got.AppToken != "" || got.BotToken != "" {
		t.Fatalf("LoadTokenConfigFromEnv with neither env set = %+v; want zero-value", got)
	}
	if got.Configured() {
		t.Fatalf("Configured() true with neither env var set")
	}
}

// TestConfigured_PartialConfig pins the "partial → misconfigured"
// posture the serve wiring depends on: if EITHER token is set, the
// operator intended a tail, and Configured() must report so NewClient
// runs and surfaces the missing-credential CredentialError.
func TestConfigured_PartialConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  TokenConfig
	}{
		{"app-only", TokenConfig{AppToken: fixAppTokenValid}},
		{"bot-only", TokenConfig{BotToken: fixBotTokenValid}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if !tc.cfg.Configured() {
				t.Fatalf("Configured() false for partial config %+v; want true", tc.cfg)
			}
		})
	}
}

// TestCredentialError_ErrorMessageNamesEnvVar pins the Error() string
// contract: the message must contain the env-var name so `recall serve`'s
// exit line points the operator at the right credential without extra
// prose. Kept as a substring assertion because the exact format is not
// a stable API.
func TestCredentialError_ErrorMessageNamesEnvVar(t *testing.T) {
	e := &CredentialError{EnvVar: AppTokenEnvVar, Reason: "missing for fixture"}
	msg := e.Error()
	if !strings.Contains(msg, AppTokenEnvVar) {
		t.Errorf("CredentialError.Error() = %q; missing EnvVar %q", msg, AppTokenEnvVar)
	}
	if !strings.Contains(msg, "missing for fixture") {
		t.Errorf("CredentialError.Error() = %q; missing Reason", msg)
	}
}

// ---------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------

// assertCredentialError fails the test if err is not a *CredentialError
// or if its EnvVar does not match the expected env var. The whole point
// of the CredentialError type is operator-facing precision; a helper
// that checks BOTH shape and env var keeps every rejection subtest
// unambiguous.
func assertCredentialError(t *testing.T, err error, wantEnvVar string) {
	t.Helper()
	if err == nil {
		t.Fatalf("NewClient returned nil error; want *CredentialError naming %s", wantEnvVar)
	}
	var credErr *CredentialError
	if !errors.As(err, &credErr) {
		t.Fatalf("NewClient returned %v (%T); want *CredentialError", err, err)
	}
	if credErr.EnvVar != wantEnvVar {
		t.Fatalf("CredentialError.EnvVar = %q; want %q (msg=%q)", credErr.EnvVar, wantEnvVar, credErr.Error())
	}
	if credErr.Reason == "" {
		t.Fatalf("CredentialError.Reason is empty; operator needs a hint (env var was %q)", credErr.EnvVar)
	}
}
