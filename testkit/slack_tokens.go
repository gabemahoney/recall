package testkit

// Run-time Slack token values. Every token-shaped
// value a test uses comes from here: generated at run time with
// crypto/rand, held in a TestSecret (so every rendering is
// TestSecretMarker), written only through WriteSecretsFile's Tokens or
// handed to the fake Slack Web API (testkit/fakeslack) with Reveal. No
// tracked file holds a token-shaped value; only the prefixes appear, and
// a prefix alone is not a token.
//
// NewSlackBotToken supplies accepted bot-shaped values. Wrong-shape values
// cover user, rotating, app, empty, whitespace and malformed bot tokens.
// NewSlackUserToken supplies the rejected user-token shape.
//
// LegacySlackEnvVars names the variables the removed legacy Slack path
// read, for tests that prove nothing reads them any more.

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

// Prefixes alone are not credentials. Only bot-shaped values are accepted.
const (
	SlackUserTokenPrefix = "xoxp-"
	SlackBotTokenPrefix  = "xoxb-"
	SlackAppTokenPrefix  = "xapp-"
)

// LegacySlackEnvVars are the names of the environment variables the
// removed legacy Slack path read: the Socket Mode tail's
// app-level and bot tokens, the slackdump backfill's token and binary,
// and the channel disallow list. Nothing in recall reads them any more;
// tests set them to prove that nothing does. Callers must not modify the
// slice.
var LegacySlackEnvVars = []string{
	"RECALL_SLACK_APP_TOKEN",
	"RECALL_SLACK_BOT_TOKEN",
	"RECALL_SLACK_TOKEN",
	"RECALL_SLACK_DISALLOW",
	"RECALL_SLACKDUMP_BIN",
}

// Random lengths of a generated user token's parts.
const (
	slackTokenTeamDigits  = 11
	slackTokenUserDigits  = 12
	slackTokenThirdDigits = 13
	slackTokenHexBytes    = 16
)

// slackTokenWhitespace is SlackTokenWhitespace's value.
const slackTokenWhitespace = "  \t "

// NewSlackBotToken returns a fresh bot-shaped credential.
func NewSlackBotToken(tb testing.TB) TestSecret {
	tb.Helper()
	return newTestSecret(SlackBotTokenPrefix + slackTokenBody(tb))
}

// NewSlackUserToken returns a fresh user token with the `xoxp-`
// structure.
func NewSlackUserToken(tb testing.TB) TestSecret {
	tb.Helper()
	return newTestSecret(SlackUserTokenPrefix + slackTokenBody(tb))
}

// slackTokenBody is a fresh `<digits>-<digits>-<digits>-<hex>` body.
func slackTokenBody(tb testing.TB) string {
	tb.Helper()
	return strings.Join([]string{
		randomDigits(tb, slackTokenTeamDigits),
		randomDigits(tb, slackTokenUserDigits),
		randomDigits(tb, slackTokenThirdDigits),
		hex.EncodeToString(randomBytes(tb, slackTokenHexBytes)),
	}, "-")
}

// randomDigits returns n random decimal digits, the first non-zero.
func randomDigits(tb testing.TB, n int) string {
	tb.Helper()
	b := make([]byte, n)
	for i := range b {
		lo := 0
		if i == 0 {
			lo = 1
		}
		b[i] = byte('0' + lo + randomIndex(tb, 10-lo))
	}
	return string(b)
}

// SlackTokenShape is the one reason a wrong-shape token fails the
// structural bot-token check.
type SlackTokenShape int

// Wrong token shapes; see the file comment.
const (
	SlackTokenApp SlackTokenShape = iota + 1
	SlackTokenEmpty
	SlackTokenWhitespace
	SlackTokenUser
	SlackTokenRotating
	SlackTokenMalformed
)

// SlackWrongShapes lists every SlackTokenShape in a fixed order.
var SlackWrongShapes = []SlackTokenShape{
	SlackTokenUser,
	SlackTokenRotating,
	SlackTokenMalformed,
	SlackTokenApp,
	SlackTokenEmpty,
	SlackTokenWhitespace,
}

// slackTokenShapeNames are the subtest names.
var slackTokenShapeNames = map[SlackTokenShape]string{
	SlackTokenUser:       "user_token_prefix",
	SlackTokenRotating:   "rotating_token_prefix",
	SlackTokenMalformed:  "malformed_bot_token",
	SlackTokenApp:        "app_token_prefix",
	SlackTokenEmpty:      "empty",
	SlackTokenWhitespace: "whitespace_only",
}

// String returns the shape's subtest name.
func (k SlackTokenShape) String() string {
	if s, ok := slackTokenShapeNames[k]; ok {
		return s
	}
	return fmt.Sprintf("SlackTokenShape(%d)", int(k))
}

// NewSlackWrongShapeToken returns a fresh value of the given wrong
// shape.
func NewSlackWrongShapeToken(tb testing.TB, shape SlackTokenShape) TestSecret {
	tb.Helper()
	switch shape {
	case SlackTokenUser:
		return NewSlackUserToken(tb)
	case SlackTokenRotating:
		return newTestSecret("xoxe." + slackTokenBody(tb))
	case SlackTokenMalformed:
		return newTestSecret(SlackBotTokenPrefix + slackTokenBody(tb) + " malformed")
	case SlackTokenApp:
		return newTestSecret(SlackAppTokenPrefix + slackTokenBody(tb))
	case SlackTokenEmpty:
		return newTestSecret("")
	case SlackTokenWhitespace:
		return newTestSecret(slackTokenWhitespace)
	default:
		tb.Fatalf("testkit.NewSlackWrongShapeToken: unknown shape %d", int(shape))
		return TestSecret{}
	}
}
