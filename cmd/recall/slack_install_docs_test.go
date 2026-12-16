package main

// Slack install docs pins cover README.md and docs/operator/setup.md:
// Reader bot-token instructions are allowed, the README names the bot
// prefix, and app-level credentials and the removed Socket Mode install
// steps remain forbidden. Negative prose may explain unused credentials.
// The setup guide owns the exact nine Reader scopes, checked as a set with
// duplicate detection in its dedicated "Reader scopes" section. Ordinary
// prose, section numbering and scope order are not pinned. Both checks
// share one document reader; their altered inputs stay in memory.

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// readmeDocPath is README.md, relative like setupDocPath.
const readmeDocPath = "../../README.md"

// legacyAppendixHeading is the setup.md heading the legacy Socket Mode
// tail lived under until the tail was removed.
const legacyAppendixHeading = "## Appendix: Legacy Socket Mode tail"

// legacySlackTokenPrefixes are the token kinds the connector never uses.
var legacySlackTokenPrefixes = []string{testkit.SlackAppTokenPrefix}

var (
	legacySlackVarAssignRE = regexp.MustCompile(`\b(` + strings.Join(testkit.LegacySlackEnvVars, "|") + `)\s*=`)
	legacySlackVarRE       = regexp.MustCompile(`\b(` + strings.Join(testkit.LegacySlackEnvVars, "|") + `)\b`)
	// legacyTokenKindRE matches a legacy token named in words, with no
	// prefix or variable ("generate an app-level token").
	legacyTokenKindRE = regexp.MustCompile(`(?i)\b(app-level)\s+tokens?\b`)
	// negationRE marks a sentence that rules something out.
	negationRE = regexp.MustCompile(`(?i)\b(no|not|never|none|neither|nor|without|unset)\b|n't\b`)
	// sentenceEndRE ends a sentence: terminal punctuation, any closing
	// markup, then whitespace or the end of the unit.
	sentenceEndRE = regexp.MustCompile(`[.!?][*_"')\]]*(\s+|$)`)
	// unitStartRE opens a new prose unit: a table row, heading or list item.
	unitStartRE = regexp.MustCompile(`^\s*(\||#|[-*+] |\d+\. )`)
)

// TestSlackInstallDocs_ReaderTokens checks the shipped installation path.
func TestSlackInstallDocs_ReaderTokens(t *testing.T) {
	readme, setup := readSlackInstallDocs(t)
	for _, v := range slackInstallDocViolations(readme, setup) {
		t.Error(v)
	}
}

// TestSlackInstallDocs_ViolationsNameOffender distinguishes valid Reader
// instructions from removed install steps, naming each document/offender.
func TestSlackInstallDocs_ViolationsNameOffender(t *testing.T) {
	bot, app := testkit.SlackBotTokenPrefix, testkit.SlackAppTokenPrefix
	readme := "Use a Reader bot token (`" + bot + "`).\n\n```text\n" + bot + "\n```\n"
	setup := "Copy each bot token.\n\n```text\n" + bot + "\n```\n" +
		"No app-level token (`" + app + "`) is needed.\n" +
		"Never set " + strings.Join(testkit.LegacySlackEnvVars, ", ") + ".\n"
	type docCase struct {
		name, readme, setup string
		want                []string
	}
	cases := []docCase{
		{"Reader instructions and negative legacy prose", readme, setup, nil},
		{"legacy appendix", readme, setup + legacyAppendixHeading + " (not needed)\n",
			[]string{setupDocPath, "has a \"" + legacyAppendixHeading}},
		{"app prefix in prose", readme, setup + "Generate `" + app + "`.\n",
			[]string{setupDocPath, "names " + app + " without ruling it out"}},
		{"app token in words", readme + "Generate an **App-Level Token**.\n", setup,
			[]string{readmeDocPath, "names app-level token without ruling it out"}},
		{"app prefix in fence", readme, setup + "~~~text\n" + app + "\n~~~\n",
			[]string{setupDocPath, "code block names " + app}},
		{"app token words in fence", readme, setup + "```text\nApp-Level Tokens\n```\n",
			[]string{setupDocPath, "code block names app-level token"}},
		{"README missing bot prefix", strings.ReplaceAll(readme, bot, ""), setup,
			[]string{readmeDocPath + " names no " + bot}},
	}
	for _, name := range testkit.LegacySlackEnvVars {
		cases = append(cases,
			docCase{
				"inline assignment " + name, readme + "Set `" + name + "=placeholder`.\n", setup,
				[]string{readmeDocPath, "sets " + name}},
			docCase{
				"fenced variable " + name, readme, setup + "```sh\n" + name + "=placeholder\n```\n",
				[]string{setupDocPath, "code block names " + name}},
			docCase{
				"prose variable " + name, readme, setup + "Set " + name + " before starting.\n",
				[]string{setupDocPath, "names " + name + " without ruling it out"}},
		)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.want != nil && tc.readme == readme && tc.setup == setup {
				t.Fatal("mutation did not change its input")
			}
			violations := slackInstallDocViolations(tc.readme, tc.setup)
			if tc.want == nil && len(violations) != 0 {
				t.Fatalf("valid Reader instructions rejected: %v", violations)
			}
			joined := strings.Join(violations, "\n")
			for _, w := range tc.want {
				if !strings.Contains(joined, w) {
					t.Errorf("want a violation containing %q; got:\n%s", w, joined)
				}
			}
		})
	}
}

// Reader scopes are public Slack API identifiers, not corpus fixture values.
var readerAppScopes = []string{
	"channels:history", "groups:history", "im:history", "mpim:history",
	"channels:read", "groups:read", "im:read", "mpim:read", "users:read",
}

// TestSlackInstallDocs_ReaderScopes pins the authoritative list, rather
// than scope names scattered through examples or surrounding prose.
func TestSlackInstallDocs_ReaderScopes(t *testing.T) {
	_, setup := readSlackInstallDocs(t)
	for _, v := range slackReaderScopeViolations(setup) {
		t.Error(v)
	}
}

func TestSlackInstallDocs_ReaderScopeViolations(t *testing.T) {
	base := "### Reader scopes\n\n- `" + strings.Join(readerAppScopes, "`\n- `") + "`\n\n### Next step\n"
	cases := []struct {
		name, old, replacement, want string
	}{
		{"reordered scopes and prose", "- `channels:history`\n", "Prose may change.\n", ""},
		{"missing scope despite prose", "- `mpim:read`", "Remember `mpim:read`.", "missing scope mpim:read"},
		{"extra scope", "### Next step", "- `chat:write`\n### Next step", "extra scope chat:write"},
		{"misspelled scope", "- `im:read`", "- `im:raed`", "extra scope im:raed"},
		{"repeated scope", "- `users:read`", "- `users:read`\n- `users:read`", "duplicate scope users:read"},
		{"missing section", "### Reader scopes", "### Other instructions", "expected one Reader scopes section"},
		{"unrecognizable list", "- `", "`", "missing scope"},
		{"malformed item", "- `users:read`", "- `users:read", "missing scope users:read"},
		{"fenced list", "### Reader scopes", "### Reader scopes\n```text", "missing scope"},
		{"scope beyond section", "- `users:read`", "### Other instructions\n- `users:read`", "missing scope users:read"},
		{"ambiguous section", "### Next step", "### Reader scopes", "expected one Reader scopes section"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.ReplaceAll(base, tc.old, tc.replacement)
			if tc.want == "" {
				input = strings.ReplaceAll(input, "### Next step", "* channels:history\n### Next step")
			}
			if input == base {
				t.Fatal("mutation did not change its input")
			}
			violations := slackReaderScopeViolations(input)
			if tc.want == "" {
				if len(violations) != 0 {
					t.Fatalf("valid scope list rejected: %v", violations)
				}
			} else if joined := strings.Join(violations, "\n"); !strings.Contains(joined, setupDocPath) || !strings.Contains(joined, tc.want) {
				t.Fatalf("want %s and %q in violations; got %v", setupDocPath, tc.want, violations)
			}
		})
	}
}

var readerScopeHeadingRE = regexp.MustCompile(`(?i)^(#{1,6})\s+Reader scopes\s*#*\s*$`)
var markdownHeadingRE = regexp.MustCompile(`^(#{1,6})\s+`)
var readerScopeItemRE = regexp.MustCompile(`^[-*+]\s+(.+?)\s*$`)

// slackReaderScopeViolations recognizes an ATX heading "Reader scopes"
// at any level (setup.md#reader-scopes), with one plain or backticked scope
// per unordered-list item. Its section ends at the next heading of the
// same or a higher level. Prose and fences never supply missing entries.
func slackReaderScopeViolations(setup string) []string {
	lines := proseLines(setup)
	start, level, sections := 0, 0, 0
	for i, line := range lines {
		if m := readerScopeHeadingRE.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			start, level = i+1, len(m[1])
			sections++
		}
	}
	if sections != 1 {
		return []string{fmt.Sprintf("%s: expected one Reader scopes section, got %d", setupDocPath, sections)}
	}
	var out []string
	seen := map[string]bool{}
	for i := start; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if m := markdownHeadingRE.FindStringSubmatch(line); m != nil && len(m[1]) <= level {
			break
		}
		if m := readerScopeItemRE.FindStringSubmatch(line); m != nil {
			scope := m[1]
			if strings.HasPrefix(scope, "`") && strings.HasSuffix(scope, "`") {
				scope = strings.TrimSuffix(strings.TrimPrefix(scope, "`"), "`")
			}
			if seen[scope] {
				out = append(out, fmt.Sprintf("%s:%d: duplicate scope %s", setupDocPath, i+1, scope))
			}
			seen[scope] = true
			if !slices.Contains(readerAppScopes, scope) {
				out = append(out, fmt.Sprintf("%s:%d: extra scope %s", setupDocPath, i+1, scope))
			}
		}
	}
	for _, scope := range readerAppScopes {
		if !seen[scope] {
			out = append(out, fmt.Sprintf("%s: missing scope %s in Reader scopes list", setupDocPath, scope))
		}
	}
	return out
}

// slackInstallDocViolations returns one message per breach of the pin,
// each naming its doc, line and offender. Empty means the docs conform.
func slackInstallDocViolations(readme, setup string) []string {
	var out []string
	for i, line := range proseLines(setup) {
		if strings.HasPrefix(line, legacyAppendixHeading) {
			out = append(out, fmt.Sprintf("%s: has a %q heading at line %d; the legacy Socket Mode tail was removed", setupDocPath, legacyAppendixHeading, i+1))
		}
	}
	out = append(out, legacyCredentialViolations(readmeDocPath, 1, readme)...)
	out = append(out, legacyCredentialViolations(setupDocPath, 1, setup)...)
	if !strings.Contains(readme, testkit.SlackBotTokenPrefix) {
		out = append(out, fmt.Sprintf("%s names no %s; its Slack step must name the Reader bot token", readmeDocPath, testkit.SlackBotTokenPrefix))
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
// token kinds in words ("app-level token") s names, in that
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
