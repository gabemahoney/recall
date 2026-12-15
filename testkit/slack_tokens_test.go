package testkit

// Tests: the run-time Slack token generators in slack_tokens.go:
// NewSlackBotToken yields a fresh bot-shaped value;
// NewSlackWrongShapeToken yields each wrong shape
// SlackWrongShapes lists, for exactly the reason it names; every value
// renders as the redaction marker.
//
// Not here: writing tokens to a secrets file and rotating them
// (secrets_test.go), the fake Slack Web API that accepts them
// (testkit/fakeslack), and the connector's own structural token check
// (internal/ingest/slack/slackconn).

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// slackTokenBodyPattern is the `<digits>-<digits>-<digits>-<hex>` body
// every generated token-structured value carries after its prefix.
var slackTokenBodyPattern = fmt.Sprintf("[1-9][0-9]{%d}-[1-9][0-9]{%d}-[1-9][0-9]{%d}-[0-9a-f]{%d}",
	slackTokenTeamDigits-1, slackTokenUserDigits-1, slackTokenThirdDigits-1, 2*slackTokenHexBytes)

// tokenShape matches prefix followed by the generated body, whole.
func tokenShape(prefix string) *regexp.Regexp {
	return regexp.MustCompile("^" + regexp.QuoteMeta(prefix) + slackTokenBodyPattern + "$")
}

func TestNewSlackBotToken_Shape(t *testing.T) {
	t.Parallel()
	shape := tokenShape(SlackBotTokenPrefix)
	seen := map[string]bool{}
	for i := 0; i < 20; i++ {
		tok := NewSlackBotToken(t)
		if !shape.MatchString(tok.Reveal()) {
			t.Fatalf("NewSlackBotToken: value is not %s<digits>-<digits>-<digits>-<32 hex>", SlackBotTokenPrefix)
		}
		if seen[tok.Reveal()] {
			t.Fatalf("NewSlackBotToken returned a value twice")
		}
		seen[tok.Reveal()] = true
		for _, out := range []string{tok.String(), fmt.Sprint(tok), fmt.Sprintf("%+v %q %#v", tok, tok, tok)} {
			if CountSecretMatches([]byte(out), tok) != 0 || !strings.Contains(out, TestSecretMarker) {
				t.Fatalf("a rendering of the token shows its value instead of %q", TestSecretMarker)
			}
		}
	}
}

func TestNewSlackWrongShapeToken_Shapes(t *testing.T) {
	t.Parallel()
	shapes := map[SlackTokenShape]func(v string) bool{
		SlackTokenUser:     tokenShape(SlackUserTokenPrefix).MatchString,
		SlackTokenRotating: tokenShape("xoxe.").MatchString,
		SlackTokenMalformed: func(v string) bool {
			return strings.HasPrefix(v, SlackBotTokenPrefix) && strings.ContainsAny(v, " \t\r\n")
		},
		SlackTokenApp: tokenShape(SlackAppTokenPrefix).MatchString,
		SlackTokenEmpty: func(v string) bool {
			return v == ""
		},
		SlackTokenWhitespace: func(v string) bool {
			return v != "" && strings.TrimSpace(v) == ""
		},
	}
	if len(shapes) != len(SlackWrongShapes) {
		t.Fatalf("shape table covers %d shapes, SlackWrongShapes lists %d",
			len(shapes), len(SlackWrongShapes))
	}
	names := map[string]bool{}
	for _, shape := range SlackWrongShapes {
		names[shape.String()] = true
		t.Run(shape.String(), func(t *testing.T) {
			t.Parallel()
			tok := NewSlackWrongShapeToken(t, shape)
			if tok.IsZero() {
				t.Fatalf("value is the zero TestSecret; want a generated one (even when empty)")
			}
			if !shapes[shape](tok.Reveal()) {
				t.Fatalf("value does not have the %s shape", shape)
			}
			if tokenShape(SlackBotTokenPrefix).MatchString(tok.Reveal()) {
				t.Fatalf("a wrong-shape value has the accepted bot-token shape")
			}
			if fmt.Sprint(tok) != TestSecretMarker {
				t.Fatalf("value renders as something other than %q", TestSecretMarker)
			}
		})
	}
	if len(names) != len(SlackWrongShapes) {
		t.Errorf("shape names are not distinct: %v", names)
	}
	if got := SlackTokenShape(0).String(); got != "SlackTokenShape(0)" {
		t.Errorf("unknown shape String = %q", got)
	}
}
