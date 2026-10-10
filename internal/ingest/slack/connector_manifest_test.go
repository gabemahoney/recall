package slack

// Tests: connector app manifest pin (t3.4oh.pw.o7.cq, SR-5.1).
//
// Scope: this file pins slack-connector-app-manifest.yml, the manifest
// for the recall-owned internal app the Slack connector reads through.
//
// What is pinned (SR-5.1):
//   - oauth_config.scopes.user equals exactly connectorUserScopes
//     (set equality; duplicates also fail).
//   - Forbidden: any scope block other than user (a bot scope block
//     in particular), any mpim scope, any :write scope, any app-level
//     token scope, a bot user, event subscriptions, Socket Mode
//     enabled, an interactivity block, org-wide deployment enabled,
//     token rotation enabled, a Marketplace listing block, and any
//     distribution key.
//   - The removed legacy Socket Mode tail's manifest
//     (slack-app-manifest.yml) is gone from beside it (b.u26).
//
// Every check is a pure function of the manifest text
// (connectorManifestViolations), so the negative tests below feed it
// mutated copies of the real file and assert each offender is named.
//
// Parsing: block-style YAML only (go.mod has no yaml dependency). Flow
// style is rejected so a scope list cannot hide in `user: [...]`. The
// manifest is found by walking up from this file to the module root
// (manifestPath).

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

const connectorManifestFileName = "slack-connector-app-manifest.yml"

// connectorUserScopes is the exact user scope set SR-5.1 requires.
// Scope names are Slack API identifiers, not fixture IDs, so they live
// here as a named constant rather than in testkit.
var connectorUserScopes = []string{
	"channels:history",
	"groups:history",
	"channels:read",
	"groups:read",
	"users:read",
	"im:history",
	"im:read",
}

// connectorAppLevelScopes are the scopes Slack grants only to
// app-level tokens. SR-5.1: the connector uses no app-level token, so
// none may appear anywhere in the manifest's values.
var connectorAppLevelScopes = []string{
	"connections:write",
	"authorizations:read",
	"app_configurations:write",
}

// connectorForbiddenBlocks are manifest paths that must be absent in
// any form (present with children, as a scalar, or empty).
var connectorForbiddenBlocks = []string{
	"features.bot_user",
	"settings.event_subscriptions",
	"settings.interactivity",
	"app_directory", // Slack Marketplace listing: public distribution
}

// connectorFalseOrAbsent are boolean settings that must be false when
// present. Absent is Slack's default (false).
var connectorFalseOrAbsent = []string{
	"settings.socket_mode_enabled",
	"settings.org_deploy_enabled",
	// Rotation issues expiring xoxe.xoxp- tokens (breaking the
	// structural xoxp- check) and cannot be turned off once on.
	"settings.token_rotation_enabled",
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

// TestConnectorManifest_Pinned runs every SR-5.1 check against the
// shipped connector manifest.
func TestConnectorManifest_Pinned(t *testing.T) {
	src := readConnectorManifest(t)
	for _, v := range connectorManifestViolations(src) {
		t.Errorf("%s: %s", connectorManifestFileName, v)
	}
}

// legacyManifestFileName is the removed legacy Socket Mode tail's app
// manifest, which sat beside the connector's at the module root.
const legacyManifestFileName = "slack-app-manifest.yml"

// TestConnectorManifest_LegacyManifestGone pins b.u26: the connector's
// manifest is the only Slack app manifest at the module root, so an
// installer cannot paste the removed legacy tail's (whose header still
// called it the one app recall uses) in its place.
func TestConnectorManifest_LegacyManifestGone(t *testing.T) {
	legacy := filepath.Join(filepath.Dir(manifestPath(t)), legacyManifestFileName)
	if _, err := os.Lstat(legacy); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s is present (stat error %v); the legacy Socket Mode tail's manifest was removed with the tail (b.u26), "+
			"and %s is the one Slack app manifest", legacy, err, connectorManifestFileName)
	}
}

// TestConnectorManifest_ViolationsNameOffender proves the checker
// fails on each scope change and forbidden setting, naming the
// offender. Each case mutates the real manifest text.
func TestConnectorManifest_ViolationsNameOffender(t *testing.T) {
	base := readConnectorManifest(t)
	if !strings.HasSuffix(base, "\n") {
		base += "\n"
	}
	// replace applies one textual mutation and fails the case if it
	// did not match, so a manifest reformat cannot turn a case into a
	// silent pass.
	replace := func(old, new string) func(*testing.T, string) string {
		return func(t *testing.T, s string) string {
			t.Helper()
			if !strings.Contains(s, old) {
				t.Fatalf("mutation anchor %q not found in %s", old, connectorManifestFileName)
			}
			return strings.Replace(s, old, new, 1)
		}
	}
	appendText := func(extra string) func(*testing.T, string) string {
		return func(_ *testing.T, s string) string { return s + extra }
	}
	const scopesHdr = "  scopes:\n"
	const userHdr = "    user:\n"

	cases := []struct {
		name   string
		mutate func(*testing.T, string) string
		want   []string // every substring must appear among the violations
	}{
		{"scope removed", replace("      - im:read\n", ""),
			[]string{"missing", "im:read"}},
		{"scope added", replace(userHdr, userHdr+"      - reactions:read\n"),
			[]string{"extra", "reactions:read"}},
		{"scope renamed", replace("- channels:read\n", "- channel:read\n"),
			[]string{"channels:read", "channel:read"}},
		{"scope duplicated", replace(userHdr, userHdr+"      - users:read\n"),
			[]string{"duplicate", "users:read"}},
		{"bot scope block", replace(scopesHdr, scopesHdr+"    bot:\n      - channels:history\n"),
			[]string{"oauth_config.scopes.bot"}},
		{"empty bot scope block", replace(scopesHdr, scopesHdr+"    bot:\n"),
			[]string{"oauth_config.scopes.bot"}},
		{"mpim scope", replace(userHdr, userHdr+"      - mpim:history\n"),
			[]string{"forbidden mpim scope \"mpim:history\""}},
		{"write scope", replace(userHdr, userHdr+"      - chat:write\n"),
			[]string{"forbidden write scope \"chat:write\""}},
		{"app-level token scope", replace(userHdr, userHdr+"      - authorizations:read\n"),
			[]string{"forbidden app-level token scope \"authorizations:read\""}},
		{"bot user", appendText("features:\n  bot_user:\n    display_name: recall\n"),
			[]string{"features.bot_user"}},
		{"event subscriptions", appendText("  event_subscriptions:\n    user_events:\n      - message.channels\n"),
			[]string{"settings.event_subscriptions"}},
		{"socket mode enabled", replace("socket_mode_enabled: false", "socket_mode_enabled: true"),
			[]string{"settings.socket_mode_enabled"}},
		{"socket mode not a bool", replace("socket_mode_enabled: false", "socket_mode_enabled: maybe"),
			[]string{"settings.socket_mode_enabled"}},
		{"interactivity block", appendText("  interactivity:\n    is_enabled: false\n"),
			[]string{"settings.interactivity"}},
		{"org-wide deployment", replace("org_deploy_enabled: false", "org_deploy_enabled: true"),
			[]string{"settings.org_deploy_enabled"}},
		{"token rotation enabled", replace("token_rotation_enabled: false", "token_rotation_enabled: true"),
			[]string{"settings.token_rotation_enabled"}},
		{"distribution key", appendText("  public_distribution: true\n"),
			[]string{"settings.public_distribution"}},
		{"marketplace listing", appendText("app_directory:\n  app_directory_categories:\n    - productivity\n"),
			[]string{"app_directory"}},
		{"flow-style scope list", replace(userHdr, "    user: [channels:history]\n    other:\n"),
			[]string{"flow style"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := connectorManifestViolations(tc.mutate(t, base))
			if !violationsContainAll(violations, tc.want) {
				t.Errorf("want violations containing all of %q; got %q", tc.want, violations)
			}
		})
	}
}

// -----------------------------------------------------------------------
// Checker
// -----------------------------------------------------------------------

// connectorManifestViolations returns one message per SR-5.1 breach in
// src, each naming its offender. An empty result means the manifest
// conforms.
func connectorManifestViolations(src string) []string {
	entries, err := parseConnectorManifest(src)
	if err != nil {
		return []string{"parse: " + err.Error()}
	}
	var out []string

	// User scopes: exact set, no duplicates.
	const userPath = "oauth_config.scopes.user"
	var userScopes []string
	seen := map[string]bool{}
	for _, e := range entries {
		if e.item && e.path == userPath {
			if seen[e.value] {
				out = append(out, fmt.Sprintf("%s: duplicate scope %q (line %d)", userPath, e.value, e.line))
			}
			seen[e.value] = true
			userScopes = append(userScopes, e.value)
		}
	}
	missing, extra := setDiff(connectorUserScopes, userScopes)
	if len(missing) > 0 {
		out = append(out, fmt.Sprintf("%s: missing scopes: %s", userPath, strings.Join(missing, ", ")))
	}
	if len(extra) > 0 {
		out = append(out, fmt.Sprintf("%s: extra scopes: %s", userPath, strings.Join(extra, ", ")))
	}

	// Scope blocks other than user (bot, or anything else).
	reported := map[string]bool{}
	for _, e := range entries {
		rest, ok := strings.CutPrefix(e.path, "oauth_config.scopes.")
		if !ok {
			continue
		}
		block := "oauth_config.scopes." + strings.SplitN(rest, ".", 2)[0]
		if block != userPath && !reported[block] {
			reported[block] = true
			out = append(out, fmt.Sprintf("forbidden scope block %s (line %d); only %s is allowed", block, e.line, userPath))
		}
	}

	// Scope-shaped values anywhere in the manifest.
	appLevel := toSet(connectorAppLevelScopes)
	for _, e := range entries {
		v := e.value
		if v == "" {
			continue
		}
		if strings.HasPrefix(v, "mpim:") {
			out = append(out, fmt.Sprintf("forbidden mpim scope %q at %s (line %d)", v, e.path, e.line))
		}
		if strings.HasSuffix(v, ":write") {
			out = append(out, fmt.Sprintf("forbidden write scope %q at %s (line %d)", v, e.path, e.line))
		}
		if _, ok := appLevel[v]; ok {
			out = append(out, fmt.Sprintf("forbidden app-level token scope %q at %s (line %d)", v, e.path, e.line))
		}
	}

	// Blocks that must be absent in any form.
	for _, block := range connectorForbiddenBlocks {
		for _, e := range entries {
			if e.path == block || strings.HasPrefix(e.path, block+".") {
				out = append(out, fmt.Sprintf("forbidden %s present (line %d)", block, e.line))
				break
			}
		}
	}

	// Any distribution key, at any depth.
	for _, e := range entries {
		if e.item {
			continue
		}
		last := e.path[strings.LastIndex(e.path, ".")+1:]
		if strings.Contains(strings.ToLower(last), "distribut") {
			out = append(out, fmt.Sprintf("forbidden distribution key %s (line %d)", e.path, e.line))
		}
	}

	// Booleans that must be false when present.
	for _, path := range connectorFalseOrAbsent {
		for _, e := range entries {
			if e.item || e.path != path {
				continue
			}
			b, err := parseBool(e.value)
			switch {
			case err != nil:
				out = append(out, fmt.Sprintf("%s must be false; %v (line %d)", path, err, e.line))
			case b:
				out = append(out, fmt.Sprintf("%s must be false; got %q (line %d)", path, e.value, e.line))
			}
		}
	}
	return out
}

// connectorManifestEntry is one parsed manifest line: a map key (value
// empty for a nested-map opener, the scalar otherwise) or a list item
// (item true, path is the enclosing key's path).
type connectorManifestEntry struct {
	path  string
	value string
	item  bool
	line  int
}

// parseConnectorManifest flattens block-style YAML into dotted-path
// entries. Everything after '#' on a line is dropped as a comment. Tabs
// and flow style are errors.
func parseConnectorManifest(src string) ([]connectorManifestEntry, error) {
	type frame struct {
		indent int
		key    string
	}
	var stack []frame
	path := func() string {
		parts := make([]string, len(stack))
		for i, f := range stack {
			parts[i] = f.key
		}
		return strings.Join(parts, ".")
	}
	var out []connectorManifestEntry
	for i, raw := range strings.Split(src, "\n") {
		lineNo := i + 1
		if j := strings.Index(raw, "#"); j >= 0 {
			raw = raw[:j]
		}
		line := strings.TrimRight(raw, " \t\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		if strings.Contains(line, "\t") {
			return nil, fmt.Errorf("line %d: tab not supported", lineNo)
		}
		indent := leadingSpaces(line)
		body := line[indent:]

		if body == "-" || strings.HasPrefix(body, "- ") {
			for len(stack) > 0 && stack[len(stack)-1].indent >= indent {
				stack = stack[:len(stack)-1]
			}
			val := unquoteScalar(strings.TrimSpace(strings.TrimPrefix(body, "-")))
			if isFlow(val) {
				return nil, fmt.Errorf("line %d: flow style not supported: %q", lineNo, val)
			}
			out = append(out, connectorManifestEntry{path: path(), value: val, item: true, line: lineNo})
			continue
		}

		colon := strings.Index(body, ":")
		if colon < 0 {
			return nil, fmt.Errorf("line %d: expected 'key:' got %q", lineNo, body)
		}
		key := unquoteScalar(strings.TrimSpace(body[:colon]))
		val := unquoteScalar(strings.TrimSpace(body[colon+1:]))
		if isFlow(val) {
			return nil, fmt.Errorf("line %d: flow style not supported: %s: %s", lineNo, key, val)
		}
		for len(stack) > 0 && stack[len(stack)-1].indent >= indent {
			stack = stack[:len(stack)-1]
		}
		stack = append(stack, frame{indent: indent, key: key})
		out = append(out, connectorManifestEntry{path: path(), value: val, line: lineNo})
		if val != "" {
			stack = stack[:len(stack)-1] // a scalar leaf parents nothing
		}
	}
	return out, nil
}

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

func readConnectorManifest(t *testing.T) string {
	t.Helper()
	path := manifestPath(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

// manifestPath resolves <modroot>/slack-connector-app-manifest.yml by
// walking up from this test file's own directory (via runtime.Caller)
// until a go.mod is found, so the test works from any checkout location
// and any working directory.
func manifestPath(t *testing.T) string {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("runtime.Caller: could not locate this file")
	}
	dir := filepath.Dir(self)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, connectorManifestFileName)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("walked past filesystem root without finding go.mod (started from %s)", filepath.Dir(self))
		}
		dir = parent
	}
}

// leadingSpaces counts the run of ASCII spaces at the start of s. Tabs
// are rejected upstream so this only needs to handle spaces.
func leadingSpaces(s string) int {
	n := 0
	for n < len(s) && s[n] == ' ' {
		n++
	}
	return n
}

// parseBool accepts the YAML 1.1 boolean literals the Slack manifest
// spec actually uses. Anything else is an error so a typo doesn't
// silently coerce to false.
func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "yes", "on":
		return true, nil
	case "false", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("not a bool: %s", s)
}

// toSet builds a set from a slice; duplicate entries collapse.
func toSet(xs []string) map[string]struct{} {
	out := make(map[string]struct{}, len(xs))
	for _, x := range xs {
		out[x] = struct{}{}
	}
	return out
}

// setDiff returns the sorted members of want absent from got, and of
// got absent from want.
func setDiff(want, got []string) (missing, extra []string) {
	w, g := toSet(want), toSet(got)
	for k := range w {
		if _, ok := g[k]; !ok {
			missing = append(missing, k)
		}
	}
	for k := range g {
		if _, ok := w[k]; !ok {
			extra = append(extra, k)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	return missing, extra
}

func unquoteScalar(s string) string {
	if len(s) >= 2 && (s[0] == '"' || s[0] == '\'') && s[len(s)-1] == s[0] {
		return s[1 : len(s)-1]
	}
	return s
}

func isFlow(s string) bool {
	return strings.HasPrefix(s, "[") || strings.HasPrefix(s, "{")
}

func violationsContainAll(violations, subs []string) bool {
	joined := strings.Join(violations, "\n")
	for _, s := range subs {
		if !strings.Contains(joined, s) {
			return false
		}
	}
	return len(violations) > 0
}
