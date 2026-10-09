package main

// Slack install docs pin: the install path asks for the xoxp- user token
// only (b.d7b).
//
// Scope: README.md plus docs/operator/setup.md up to its legacy appendix
// heading (legacyAppendixHeading), the path a new installer reads end to
// end. The Slack connector needs one credential, its app's user token
// (xoxp-). The legacy Socket Mode tail's bot (xoxb-) and app-level
// (xapp-) tokens and its variables (legacySlackVars) belong only in that
// appendix. b.d7b: setup.md gave the legacy tail's provisioning and
// exports as numbered install sections, so installers concluded xoxb-
// and xapp- were required.
//
// What is pinned (slackInstallDocViolations):
//   - setup.md has the legacy appendix heading, and only appendices
//     follow it, so no install section comes after it.
//   - The appendix's lead, before its first subheading, names xoxp-,
//     xoxb- and xapp-, and says the latter two are not needed.
//   - On the install path no fenced code block names a legacy token
//     prefix, variable or kind ("bot token", "app-level token", any
//     case), no text assigns a legacy variable, and every sentence that
//     names one is a negative statement (no, not, never, unset, ...): the
//     path may name them only to rule them out. The same sentence rule
//     holds in the appendix lead.
//   - README.md names xoxp-, xoxb- and xapp-, so it says outright that
//     the user token is the only Slack credential.
//
// The token prefixes and variable names come from the code that reads
// them. Wording, section numbers and other anchors are not pinned; the
// appendix heading is, since other docs link to its anchor. The negative
// test feeds the checker mutated copies of the real docs and asserts each
// offender is named. The legacy tail's own behavior is tested in
// internal/ingest/slack.

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
)

// readmeDocPath is README.md, relative like setupDocPath.
const readmeDocPath = "../../README.md"

// legacyAppendixHeading is the setup.md heading the legacy Socket Mode
// tail lives under.
const legacyAppendixHeading = "## Appendix: Legacy Socket Mode tail (not needed for new installs)"

// legacySlackVars are the variables only the legacy Socket Mode tail and
// its slackdump backfill read.
var legacySlackVars = []string{
	slack.AppTokenEnvVar,
	slack.BotTokenEnvVar,
	slack.BackfillTokenEnvVar,
	SlackBackfillBinaryEnvVar,
	SlackDisallowPathEnvVar,
}

// legacySlackTokenPrefixes are the token kinds the connector never uses.
var legacySlackTokenPrefixes = []string{slack.BotTokenPrefix, slack.AppTokenPrefix}

// slackTokenPrefixes are the token kinds README and the appendix lead
// must each name: the one needed, then the two ruled out.
var slackTokenPrefixes = append([]string{slackconn.UserTokenPrefix}, legacySlackTokenPrefixes...)

var (
	legacySlackVarAssignRE = regexp.MustCompile(`\b(` + strings.Join(legacySlackVars, "|") + `)\s*=`)
	legacySlackVarRE       = regexp.MustCompile(`\b(` + strings.Join(legacySlackVars, "|") + `)\b`)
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
// on each way the install path can ask for a legacy credential again,
// naming the offender. Each case mutates the real docs.
func TestSlackInstallDocs_ViolationsNameOffender(t *testing.T) {
	readme, setup := readSlackInstallDocs(t)
	// replace fails the case when its anchor is gone, so a doc edit
	// cannot turn a case into a silent pass.
	replace := func(t *testing.T, s, anchor, repl string) string {
		t.Helper()
		if !strings.Contains(s, anchor) {
			t.Fatalf("mutation anchor %q not found", anchor)
		}
		return strings.Replace(s, anchor, repl, 1)
	}
	beforeAppendix := func(t *testing.T, s, extra string) string {
		return replace(t, s, "\n"+legacyAppendixHeading+"\n", "\n"+extra+"\n"+legacyAppendixHeading+"\n")
	}
	cases := []struct {
		name   string
		mutate func(t *testing.T, readme, setup string) (string, string)
		want   []string // every substring must appear among the violations
	}{
		{"legacy tail sections back in the install flow (the b.d7b layout)",
			func(t *testing.T, r, s string) (string, string) {
				return r, replace(t, s, legacyAppendixHeading, "## 6. Slack app provisioning")
			},
			[]string{"no \"" + legacyAppendixHeading, "code block names " + slack.AppTokenEnvVar, "names " + slack.AppTokenPrefix + " without ruling it out"}},
		{"export of a bot token before the appendix",
			func(t *testing.T, r, s string) (string, string) {
				return r, beforeAppendix(t, s, "```\nexport "+slack.BotTokenEnvVar+"="+slack.BotTokenPrefix+"...\n```\n")
			},
			[]string{setupDocPath, "code block names " + slack.BotTokenEnvVar, "code block names " + slack.BotTokenPrefix}},
		{"inline assignment of a legacy variable",
			func(t *testing.T, r, s string) (string, string) {
				return r + "\nPoint serve at the file with `" + SlackDisallowPathEnvVar + "=/path/to/disallow.txt`.\n", s
			},
			[]string{readmeDocPath, "sets " + SlackDisallowPathEnvVar}},
		{"affirmative app-level token step in prose",
			func(t *testing.T, r, s string) (string, string) {
				return r, beforeAppendix(t, s, "Generate an app-level token. It begins with `"+slack.AppTokenPrefix+"`.\n")
			},
			[]string{setupDocPath, "names " + slack.AppTokenPrefix + " without ruling it out"}},
		{"bot token named in words, no prefix (the pre-fix §8 default-scope line)",
			func(t *testing.T, r, s string) (string, string) {
				return r, beforeAppendix(t, s, "By default recall ingests every channel the bot token can see.\n")
			},
			[]string{setupDocPath, "names bot token without ruling it out"}},
		{"app-level token named in words, any case",
			func(t *testing.T, r, s string) (string, string) {
				return r, beforeAppendix(t, s, "Under **App-Level Tokens**, click **Generate Token and Scopes**.\n")
			},
			[]string{setupDocPath, "names app-level token without ruling it out"}},
		{"appendix lead names every token but makes the legacy ones affirmative",
			func(t *testing.T, r, s string) (string, string) {
				return r, replace(t, s,
					"It needs no `"+slack.BotTokenPrefix+"` bot token and no `"+slack.AppTokenPrefix+"` app-level\ntoken.",
					"You need an `"+slack.BotTokenPrefix+"` bot token and an `"+slack.AppTokenPrefix+"` token alongside the `"+slackconn.UserTokenPrefix+"` token.")
			},
			[]string{"(legacy appendix lead)", "names " + slack.BotTokenPrefix}},
		{"install section after the appendix",
			func(t *testing.T, r, s string) (string, string) {
				return r, s + "\n## 9. Starting `recall serve`\n"
			},
			[]string{"\"## 9. Starting `recall serve`\" follows the legacy appendix"}},
		{"appendix lead without the not-needed line",
			func(t *testing.T, r, s string) (string, string) {
				return r, replace(t, s, legacyAppendixHeading+"\n", legacyAppendixHeading+"\n\n### Overview\n")
			},
			[]string{"lead names no " + slack.BotTokenPrefix, "lead names no " + slack.AppTokenPrefix}},
		{"README never rules out the app-level token",
			func(t *testing.T, r, s string) (string, string) {
				return strings.ReplaceAll(r, slack.AppTokenPrefix, ""), s
			},
			[]string{readmeDocPath + " names no " + slack.AppTokenPrefix}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := slackInstallDocViolations(tc.mutate(t, readme, setup))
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
	installSetup := setup
	if at := strings.Index(setup, "\n"+legacyAppendixHeading+"\n"); at < 0 {
		out = append(out, fmt.Sprintf("%s: no %q heading; the legacy Socket Mode tail belongs there, out of the install flow", setupDocPath, legacyAppendixHeading))
	} else {
		installSetup = setup[:at+1]
		firstLine := strings.Count(installSetup, "\n") + 2 // the line after the heading
		lead, leadDone := "", false
		for i, line := range proseLines(setup[at+len(legacyAppendixHeading)+2:]) {
			if strings.HasPrefix(line, "#") {
				leadDone = true
			}
			if !leadDone {
				lead += line + "\n"
			}
			if strings.HasPrefix(line, "## ") && !strings.HasPrefix(line, "## Appendix") {
				out = append(out, fmt.Sprintf("%s:%d: %q follows the legacy appendix; install sections go before it", setupDocPath, firstLine+i, line))
			}
		}
		for _, p := range slackTokenPrefixes {
			if !strings.Contains(lead, p) {
				out = append(out, fmt.Sprintf("%s: legacy appendix lead names no %s; it must open by saying the connector needs only %s, no %s and no %s", setupDocPath, p, slackconn.UserTokenPrefix, slack.BotTokenPrefix, slack.AppTokenPrefix))
			}
		}
		out = append(out, legacyCredentialViolations(setupDocPath+" (legacy appendix lead)", firstLine, lead)...)
	}
	out = append(out, legacyCredentialViolations(readmeDocPath, 1, readme)...)
	out = append(out, legacyCredentialViolations(setupDocPath, 1, installSetup)...)
	for _, p := range slackTokenPrefixes {
		if !strings.Contains(readme, p) {
			out = append(out, fmt.Sprintf("%s names no %s; its Slack step must say the %s user token is the only Slack credential, no %s and no %s", readmeDocPath, p, slackconn.UserTokenPrefix, slack.BotTokenPrefix, slack.AppTokenPrefix))
		}
	}
	return out
}

// legacyCredentialViolations checks text on the install path (firstLine
// is its first line's number in the doc): no fenced code block names a
// legacy credential (legacyCredentialsIn), no prose assigns a legacy
// variable, and every prose sentence naming a legacy credential rules it
// out.
func legacyCredentialViolations(doc string, firstLine int, text string) []string {
	var out []string
	inFence := false
	unit, unitLine := "", 0
	flush := func() {
		for _, s := range sentenceEndRE.Split(unit, -1) {
			if named := legacyCredentialsIn(s); len(named) > 0 && !negationRE.MatchString(s) {
				out = append(out, fmt.Sprintf("%s:%d: names %s without ruling it out (on the install path a legacy Slack credential may only be declared not needed): %q", doc, unitLine, strings.Join(named, ", "), strings.TrimSpace(s)))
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
				out = append(out, fmt.Sprintf("%s:%d: code block names %s, an install step for the legacy Socket Mode tail", doc, n, name))
			}
			continue
		}
		for _, m := range legacySlackVarAssignRE.FindAllStringSubmatch(line, -1) {
			out = append(out, fmt.Sprintf("%s:%d: sets %s, a legacy Socket Mode tail variable", doc, n, m[1]))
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
