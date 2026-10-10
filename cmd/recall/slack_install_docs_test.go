package main

// Slack install docs pin: the docs ask for the xoxp- user token only
// (b.d7b), and the legacy Socket Mode tail is gone from them (b.u26).
//
// Scope: README.md and docs/operator/setup.md, the path a new installer
// reads end to end. The Slack connector needs one credential, its app's
// user token (xoxp-). b.d7b moved the legacy Socket Mode tail's bot
// (xoxb-) and app-level (xapp-) tokens and its variables into a setup.md
// appendix, after setup.md had given them as numbered install sections
// and installers concluded xoxb- and xapp- were required. b.u26 removed
// the tail, its slackdump backfill and their variables
// (testkit.LegacySlackEnvVars) from the code, and the appendix with them,
// so no doc may tell an installer to set any of them.
//
// What is pinned (slackInstallDocViolations):
//   - setup.md has no legacy appendix heading (legacyAppendixHeading).
//   - No fenced code block names a legacy token prefix, variable or kind
//     ("bot token", "app-level token", any case), no text assigns a
//     legacy variable, and every sentence that names one is a negative
//     statement (no, not, never, unset, ...): a doc may name them only
//     to rule them out.
//   - README.md names xoxp-, the one Slack credential.
//
// The connector's token prefix comes from the code that reads it; the
// legacy variable names come from testkit.LegacySlackEnvVars, since no
// code reads them any more.
// Wording, section numbers and other anchors are not pinned. The
// negative test feeds the checker mutated copies of the real docs and
// asserts each offender is named.

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
)

// readmeDocPath is README.md, relative like setupDocPath.
const readmeDocPath = "../../README.md"

// legacyAppendixHeading is the setup.md heading the legacy Socket Mode
// tail lived under until b.u26 removed the tail.
const legacyAppendixHeading = "## Appendix: Legacy Socket Mode tail"

// legacySlackTokenPrefixes are the token kinds the connector never uses.
var legacySlackTokenPrefixes = []string{testkit.SlackBotTokenPrefix, testkit.SlackAppTokenPrefix}

var (
	legacySlackVarAssignRE = regexp.MustCompile(`\b(` + strings.Join(testkit.LegacySlackEnvVars, "|") + `)\s*=`)
	legacySlackVarRE       = regexp.MustCompile(`\b(` + strings.Join(testkit.LegacySlackEnvVars, "|") + `)\b`)
	// legacyTokenKindRE matches a legacy token named in words, with no
	// prefix or variable ("the bot token can see").
	legacyTokenKindRE = regexp.MustCompile(`(?i)\b(bot|app-level)\s+tokens?\b`)
	// negationRE marks a sentence that rules something out.
	negationRE = regexp.MustCompile(`(?i)\b(no|not|never|none|neither|nor|without|unset)\b|n't\b`)
	// sentenceEndRE ends a sentence: terminal punctuation, any closing
	// markup, then whitespace or the end of the unit.
	sentenceEndRE = regexp.MustCompile(`[.!?][*_"')\]]*(\s+|$)`)
	// unitStartRE opens a new prose unit: a table row, heading or list item.
	unitStartRE = regexp.MustCompile(`^\s*(\||#|[-*+] |\d+\. )`)
)

// TestSlackInstallDocs_UserTokenOnly runs every check against the
// shipped README.md and setup.md.
func TestSlackInstallDocs_UserTokenOnly(t *testing.T) {
	readme, setup := readSlackInstallDocs(t)
	for _, v := range slackInstallDocViolations(readme, setup) {
		t.Error(v)
	}
}

// TestSlackInstallDocs_ViolationsNameOffender proves the checker fails
// on each way the docs can ask for a legacy credential again, naming the
// offender. Each case mutates the real docs.
func TestSlackInstallDocs_ViolationsNameOffender(t *testing.T) {
	readme, setup := readSlackInstallDocs(t)
	bot, app := testkit.SlackBotTokenPrefix, testkit.SlackAppTokenPrefix
	appended := func(s, extra string) string { return s + "\n" + extra + "\n" }
	cases := []struct {
		name   string
		mutate func(readme, setup string) (string, string)
		want   []string // every substring must appear among the violations
	}{
		{"legacy appendix back in setup.md",
			func(r, s string) (string, string) {
				return r, appended(s, legacyAppendixHeading+" (not needed for new installs)")
			},
			[]string{setupDocPath + ": has a \"" + legacyAppendixHeading}},
		{"export of a bot token",
			func(r, s string) (string, string) {
				return r, appended(s, "```\nexport RECALL_SLACK_BOT_TOKEN="+bot+"...\n```")
			},
			[]string{setupDocPath, "code block names RECALL_SLACK_BOT_TOKEN", "code block names " + bot}},
		{"inline assignment of a legacy variable",
			func(r, s string) (string, string) {
				return appended(r, "Point serve at the file with `RECALL_SLACK_DISALLOW=/path/to/disallow.txt`."), s
			},
			[]string{readmeDocPath, "sets RECALL_SLACK_DISALLOW"}},
		{"affirmative app-level token step in prose",
			func(r, s string) (string, string) {
				return r, appended(s, "Generate an app-level token. It begins with `"+app+"`.")
			},
			[]string{setupDocPath, "names " + app + " without ruling it out"}},
		{"bot token named in words, no prefix (the pre-fix default-scope line)",
			func(r, s string) (string, string) {
				return r, appended(s, "By default recall ingests every channel the bot token can see.")
			},
			[]string{setupDocPath, "names bot token without ruling it out"}},
		{"app-level token named in words, any case",
			func(r, s string) (string, string) {
				return r, appended(s, "Under **App-Level Tokens**, click **Generate Token and Scopes**.")
			},
			[]string{setupDocPath, "names app-level token without ruling it out"}},
		{"README never names the user token",
			func(r, s string) (string, string) {
				return strings.ReplaceAll(r, slackconn.UserTokenPrefix, ""), s
			},
			[]string{readmeDocPath + " names no " + slackconn.UserTokenPrefix}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := slackInstallDocViolations(tc.mutate(readme, setup))
			joined := strings.Join(violations, "\n")
			for _, w := range tc.want {
				if !strings.Contains(joined, w) {
					t.Errorf("want a violation containing %q; got:\n%s", w, joined)
				}
			}
		})
	}
}

// slackInstallDocViolations returns one message per breach of the pin,
// each naming its doc, line and offender. Empty means the docs conform.
func slackInstallDocViolations(readme, setup string) []string {
	var out []string
	for i, line := range proseLines(setup) {
		if strings.HasPrefix(line, legacyAppendixHeading) {
			out = append(out, fmt.Sprintf("%s: has a %q heading at line %d; the legacy Socket Mode tail was removed (b.u26)", setupDocPath, legacyAppendixHeading, i+1))
		}
	}
	out = append(out, legacyCredentialViolations(readmeDocPath, 1, readme)...)
	out = append(out, legacyCredentialViolations(setupDocPath, 1, setup)...)
	if !strings.Contains(readme, slackconn.UserTokenPrefix) {
		out = append(out, fmt.Sprintf("%s names no %s; its Slack step must say the %s user token is the only Slack credential", readmeDocPath, slackconn.UserTokenPrefix, slackconn.UserTokenPrefix))
	}
	return out
}

// legacyCredentialViolations checks a doc's text (firstLine is its first
// line's number in the doc): no fenced code block names a legacy
// credential (legacyCredentialsIn), no prose assigns a legacy variable,
// and every prose sentence naming a legacy credential rules it out.
func legacyCredentialViolations(doc string, firstLine int, text string) []string {
	var out []string
	inFence := false
	unit, unitLine := "", 0
	flush := func() {
		for _, s := range sentenceEndRE.Split(unit, -1) {
			if named := legacyCredentialsIn(s); len(named) > 0 && !negationRE.MatchString(s) {
				out = append(out, fmt.Sprintf("%s:%d: names %s without ruling it out (a legacy Slack credential may only be declared not needed): %q", doc, unitLine, strings.Join(named, ", "), strings.TrimSpace(s)))
			}
		}
		unit = ""
	}
	for i, line := range strings.Split(text, "\n") {
		n := firstLine + i
		if strings.HasPrefix(strings.TrimSpace(line), "```") || strings.HasPrefix(strings.TrimSpace(line), "~~~") {
			flush()
			inFence = !inFence
			continue
		}
		if inFence {
			for _, name := range legacyCredentialsIn(line) {
				out = append(out, fmt.Sprintf("%s:%d: code block names %s, an install step for the removed legacy Socket Mode tail", doc, n, name))
			}
			continue
		}
		for _, m := range legacySlackVarAssignRE.FindAllStringSubmatch(line, -1) {
			out = append(out, fmt.Sprintf("%s:%d: sets %s, a removed legacy Socket Mode tail variable", doc, n, m[1]))
		}
		if strings.TrimSpace(line) == "" {
			flush()
			continue
		}
		if unitStartRE.MatchString(line) {
			flush()
		}
		if unit == "" {
			unitLine = n
		}
		unit += line + " "
	}
	flush()
	return out
}

// legacyCredentialsIn returns the legacy token prefixes, variables and
// token kinds in words ("bot token", "app-level token") s names, in that
// order.
func legacyCredentialsIn(s string) []string {
	var named []string
	for _, p := range legacySlackTokenPrefixes {
		if strings.Contains(s, p) {
			named = append(named, p)
		}
	}
	for _, m := range legacySlackVarRE.FindAllString(s, -1) {
		named = append(named, m)
	}
	for _, m := range legacyTokenKindRE.FindAllStringSubmatch(s, -1) {
		named = append(named, strings.ToLower(m[1])+" token")
	}
	return named
}

// proseLines splits text into lines with fenced code blocks blanked, so
// a "#" comment in a code block is never read as a heading.
func proseLines(text string) []string {
	lines := strings.Split(text, "\n")
	inFence := false
	for i, line := range lines {
		fence := strings.HasPrefix(strings.TrimSpace(line), "```") || strings.HasPrefix(strings.TrimSpace(line), "~~~")
		if fence {
			inFence = !inFence
		}
		if fence || inFence {
			lines[i] = ""
		}
	}
	return lines
}

func readSlackInstallDocs(t *testing.T) (readme, setup string) {
	t.Helper()
	r, err := os.ReadFile(readmeDocPath)
	if err != nil {
		t.Fatalf("read %s: %v", readmeDocPath, err)
	}
	s, err := os.ReadFile(setupDocPath)
	if err != nil {
		t.Fatalf("read %s: %v", setupDocPath, err)
	}
	return string(r), string(s)
}
