package slack

// Tests: manifest shape assertions (t3.o7w.ve.78.qi).
//
// This file pins the exact shape of slack-app-manifest.yml at the repo
// root. The manifest is a contract with Slack: missing scopes break
// the ingester at install time; extra write or DM-family scopes silently
// violate recall's read-only / no-DM posture. Prose review is not
// enough — this test fails LOUDLY whenever a required entry is removed
// or a forbidden one is added.
//
// # Binding shape (from t3.o7w.ve.78.qi acceptance criteria)
//
//   - oauth_config.scopes.bot MUST equal exactly {channels:history,
//     groups:history, channels:read, groups:read, users:read}.
//   - The app-level scope connections:write MUST be documented in the
//     manifest file as raw text. Slack's manifest schema has no field
//     for app-level token scopes (they are provisioned out-of-band via
//     an app-level token), so the scope is asserted as a substring in
//     the file — usually in the header comment block — rather than as
//     a structured key. Paired with:
//   - settings.socket_mode_enabled MUST be true. This is what makes the
//     connections:write scope operationally meaningful for the ingester.
//   - settings.event_subscriptions.bot_events MUST equal exactly
//     {message.channels, message.groups}.
//   - Forbidden in oauth_config.scopes.bot: im:history, mpim:history.
//   - Forbidden in oauth_config.scopes.bot: any *:write scope.
//   - Forbidden: a settings.interactivity block, present or absent
//     of a value. The recall ingest app is read-only and exposes no
//     request URL / shortcut surface, so the block MUST be absent.
//
// # Why hand-rolled parsing
//
// The repo has no yaml import in go.mod and this test must not add
// one just to read a five-key file. The manifest's shape is stable and
// indent-based, so a small state machine keyed off "PARENT: " lines and
// "  - VALUE" list entries is enough. The parser here is scoped to
// what this test needs and is not exported.
//
// # File location
//
// runtime.Caller anchors the search: the test walks up from its own
// source file until it finds go.mod, then reads
// <modroot>/slack-app-manifest.yml. No absolute paths, no working-
// directory assumption, no network.

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

// -----------------------------------------------------------------------
// Named constants
//
// The scope / event names are file-level constants (not string literals
// in test bodies) so the assertion messages, the required-set, and the
// forbidden-set all point at the same source of truth. Repeats of the
// same string across sets are intentional: the required-set is what the
// bot MUST have; the forbidden-set is what MUST NEVER appear anywhere.
// -----------------------------------------------------------------------

const (
	manifestFileName = "slack-app-manifest.yml"

	scopeChannelsHistory = "channels:history"
	scopeGroupsHistory   = "groups:history"
	scopeChannelsRead    = "channels:read"
	scopeGroupsRead      = "groups:read"
	scopeUsersRead       = "users:read"
	scopeConnectionsW    = "connections:write"

	scopeIMHistory   = "im:history"
	scopeMPIMHistory = "mpim:history"

	eventMessageChannels = "message.channels"
	eventMessageGroups   = "message.groups"

	writeScopeSuffix = ":write"
)

// requiredBotScopes is the exact set expected under oauth_config.scopes.bot.
// Order is fixed so failure diffs are stable; the assertion uses a set
// comparison so manifest reordering is fine.
var requiredBotScopes = []string{
	scopeChannelsHistory,
	scopeGroupsHistory,
	scopeChannelsRead,
	scopeGroupsRead,
	scopeUsersRead,
}

// requiredBotEvents is the exact set expected under
// settings.event_subscriptions.bot_events. Channel + private-group
// message streams only; no DM / group-DM stream.
var requiredBotEvents = []string{
	eventMessageChannels,
	eventMessageGroups,
}

// forbiddenAnywhereScopes are DM-family scopes that must not appear in
// ANY scope list in the manifest. Their presence would silently open
// the DM ingest surface — a posture violation, not a correctness bug,
// so the test guards it explicitly.
var forbiddenAnywhereScopes = []string{
	scopeIMHistory,
	scopeMPIMHistory,
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

// TestManifest_BotScopesExact pins the bot scope set. Any add or remove
// against requiredBotScopes fails here.
func TestManifest_BotScopesExact(t *testing.T) {
	m := loadManifest(t)
	assertSetEqual(t, "oauth_config.scopes.bot", requiredBotScopes, m.botScopes)
}

// TestManifest_DocumentsConnectionsWrite asserts the app-level Socket
// Mode transport scope is documented in the manifest file. Slack's
// manifest schema has no field for app-level token scopes — the
// operator creates the app-level token bearing connections:write
// out-of-band after creating the app from this file — so this test
// checks the string is present anywhere in the raw file (typically in
// the header comment block that documents the app-level grant). Paired
// with TestManifest_SocketModeEnabled below to pin the actual operating
// mode that makes connections:write meaningful.
func TestManifest_DocumentsConnectionsWrite(t *testing.T) {
	raw := loadManifestRaw(t)
	if !strings.Contains(raw, scopeConnectionsW) {
		t.Errorf("manifest must document the app-level %q scope "+
			"(usually in the header comment block); substring not found",
			scopeConnectionsW)
	}
}

// TestManifest_SocketModeEnabled asserts settings.socket_mode_enabled
// is true. The ingester transport is Socket Mode; a manifest that
// disabled it would break the ingester at install time.
func TestManifest_SocketModeEnabled(t *testing.T) {
	m := loadManifest(t)
	if !m.socketModeEnabled {
		t.Errorf("settings.socket_mode_enabled must be true; the recall " +
			"ingester consumes messages over Socket Mode")
	}
}

// TestManifest_BotEventsExact pins the event subscription set. Adding
// message.im or message.mpim (or removing either required event) fails.
func TestManifest_BotEventsExact(t *testing.T) {
	m := loadManifest(t)
	assertSetEqual(t, "settings.event_subscriptions.bot_events", requiredBotEvents, m.botEvents)
}

// TestManifest_NoDMFamilyScopes forbids im:history / mpim:history in
// ANY scope list. Belt-and-braces relative to the bot-scopes exact
// check: catches the case where a future author adds a user-scopes
// section or a second scope block and drops the DM scope there.
func TestManifest_NoDMFamilyScopes(t *testing.T) {
	m := loadManifest(t)
	for _, forbidden := range forbiddenAnywhereScopes {
		for section, scopes := range m.allScopeSections() {
			for _, s := range scopes {
				if s == forbidden {
					t.Errorf("forbidden DM-family scope %q found in %s", forbidden, section)
				}
			}
		}
	}
}

// TestManifest_NoUnexpectedWriteScopes forbids any *:write scope other
// than connections:write. Enforces the read-only posture: the only
// write grant the app needs is the Socket Mode transport token.
func TestManifest_NoUnexpectedWriteScopes(t *testing.T) {
	m := loadManifest(t)
	for section, scopes := range m.allScopeSections() {
		for _, s := range scopes {
			if !strings.HasSuffix(s, writeScopeSuffix) {
				continue
			}
			if s == scopeConnectionsW {
				continue
			}
			t.Errorf("unexpected write scope %q found in %s (only %q is allowed)",
				s, section, scopeConnectionsW)
		}
	}
}

// TestManifest_InteractivityBlockAbsent asserts settings.interactivity
// is not present in any form. The recall ingest app is read-only and
// exposes no request URL / shortcut surface, so an interactivity block
// — enabled or not — is a shape violation. A disabled block would
// invite a future edit that flips is_enabled to true without touching
// the surrounding structure; forbidding the block outright removes
// that failure mode.
func TestManifest_InteractivityBlockAbsent(t *testing.T) {
	m := loadManifest(t)
	if m.interactivityPresent {
		t.Errorf("settings.interactivity block must be absent entirely; " +
			"the recall ingest app is read-only and exposes no request URL")
	}
}

// -----------------------------------------------------------------------
// Manifest loader
// -----------------------------------------------------------------------

// manifest holds the shape-relevant projection of slack-app-manifest.yml.
// Only the fields the tests assert on are extracted; every other key
// is ignored by design so an unrelated future manifest addition (e.g.
// display_information tweaks) does not cascade into a spurious failure.
type manifest struct {
	botScopes            []string
	userScopes           []string
	botEvents            []string
	socketModeEnabled    bool
	interactivityPresent bool
}

// allScopeSections returns every parsed scope list keyed by its dotted
// path. Used by the belt-and-braces "forbidden anywhere" checks so a
// future scope block outside oauth_config.scopes.bot is still swept.
func (m *manifest) allScopeSections() map[string][]string {
	return map[string][]string{
		"oauth_config.scopes.bot":  m.botScopes,
		"oauth_config.scopes.user": m.userScopes,
	}
}

// loadManifestRaw returns the manifest file bytes as-is (comments and
// all). Used by assertions that must look at the original text — the
// connections:write substring documentation check in particular.
func loadManifestRaw(t *testing.T) string {
	t.Helper()
	path := manifestPath(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

// loadManifest reads and parses the manifest. Fatal on read/parse
// failure — the whole file is a test prerequisite; there is no useful
// partial-shape assertion to run if it cannot be loaded.
func loadManifest(t *testing.T) *manifest {
	t.Helper()
	path := manifestPath(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	m, err := parseManifest(string(data))
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return m
}

// manifestPath resolves <modroot>/slack-app-manifest.yml by walking up
// from this test file's own directory (via runtime.Caller) until a
// go.mod is found. Mirrors the pattern in testkit/lint_test.go so the
// test works from any checkout location and any working directory.
func manifestPath(t *testing.T) string {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("runtime.Caller: could not locate this file")
	}
	dir := filepath.Dir(self)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, manifestFileName)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("walked past filesystem root without finding go.mod (started from %s)", filepath.Dir(self))
		}
		dir = parent
	}
}

// -----------------------------------------------------------------------
// Minimal YAML shape parser
//
// Scope of ambition: read exactly the subset of Slack manifest YAML
// this test needs — nested maps of maps of lists-of-scalars, plus a
// single bool leaf for interactivity.is_enabled. NOT a general YAML
// parser: no anchors, no flow style, no multi-line scalars, no quoted
// keys. Any of those would fail the acceptance criteria's "shape is
// pinned" intent anyway, because the manifest is authored by hand and
// intentionally simple.
//
// Algorithm: track a stack of (indent, key) frames. On a "key:" line
// push; on a "- value" line append to the top frame's list under a
// derived dotted path. Bool leaves are handled inline.
// -----------------------------------------------------------------------

// parseManifest walks the YAML text and extracts the shape-relevant
// projection into a manifest. Errors are returned rather than t.Fatal'd
// so the parser is testable in isolation if we ever add a unit test
// for it.
func parseManifest(src string) (*manifest, error) {
	m := &manifest{}

	// Frame stack: each frame is (indent-of-key, key). The dotted
	// path of the current context is the join of the frame keys.
	type frame struct {
		indent int
		key    string
	}
	var stack []frame

	// currentPath joins the frame keys with '.'. Used both for
	// dispatching list appends and for the interactivity leaf.
	currentPath := func() string {
		parts := make([]string, len(stack))
		for i, f := range stack {
			parts[i] = f.key
		}
		return strings.Join(parts, ".")
	}

	// pushKey adjusts the stack so that a new key at the given
	// indent becomes the new tip. Any deeper frames (indent >=
	// this key's indent) are popped, since YAML block structure
	// says a shallower or equal-indent key ends its siblings.
	pushKey := func(indent int, key string) {
		for len(stack) > 0 && stack[len(stack)-1].indent >= indent {
			stack = stack[:len(stack)-1]
		}
		stack = append(stack, frame{indent: indent, key: key})
	}

	for lineNo, raw := range strings.Split(src, "\n") {
		// Strip comments. A '#' inside a quoted string would break
		// this — but the manifest has no such strings by shape rule.
		if i := strings.Index(raw, "#"); i >= 0 {
			raw = raw[:i]
		}
		// Preserve indent; trim only the right side.
		line := strings.TrimRight(raw, " \t")
		if strings.TrimSpace(line) == "" {
			continue
		}
		indent := leadingSpaces(line)
		body := line[indent:]

		switch {
		case strings.HasPrefix(body, "- "):
			val := strings.TrimSpace(body[2:])
			path := currentPath()
			switch path {
			case "oauth_config.scopes.bot":
				m.botScopes = append(m.botScopes, val)
			case "oauth_config.scopes.user":
				m.userScopes = append(m.userScopes, val)
			case "settings.event_subscriptions.bot_events":
				m.botEvents = append(m.botEvents, val)
			}
			// Other list contexts (bot_users, etc.) are shape-
			// irrelevant; ignore silently.

		default:
			// Expect "key:" or "key: value". Slack manifests
			// use spaces, not tabs; a tab is a parse error.
			if strings.Contains(body, "\t") {
				return nil, parseErr(lineNo, "tab in indentation not supported")
			}
			colon := strings.Index(body, ":")
			if colon < 0 {
				return nil, parseErr(lineNo, "expected 'key:' — got %q", body)
			}
			key := strings.TrimSpace(body[:colon])
			rest := strings.TrimSpace(body[colon+1:])
			if rest == "" {
				// Nested map opener. Track interactivity
				// presence BEFORE pushing, so a block with
				// no children still trips the assertion.
				pushKey(indent, key)
				if currentPath() == "settings.interactivity" {
					m.interactivityPresent = true
				}
				continue
			}
			// Scalar leaf. Adjust the stack so the leaf is a
			// child of the correct parent, then dispatch on
			// the fully-qualified path.
			pushKey(indent, key)
			path := currentPath()
			// Pop the leaf frame — a scalar leaf isn't a
			// parent for anything below it.
			stack = stack[:len(stack)-1]

			switch path {
			case "settings.socket_mode_enabled":
				b, err := parseBool(rest)
				if err != nil {
					return nil, parseErr(lineNo, "socket_mode_enabled: %v", err)
				}
				m.socketModeEnabled = b
			case "settings.interactivity":
				// Rare form: interactivity written as a
				// scalar (e.g. `interactivity: null`).
				// Still counts as "block present" for
				// the absence assertion.
				m.interactivityPresent = true
			}
			// Other scalar leaves (display_name, background_color,
			// etc.) are shape-irrelevant; ignore.
		}
	}

	return m, nil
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
// spec actually uses. Anything else is a parse error so a typo doesn't
// silently coerce to false.
func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "yes", "on":
		return true, nil
	case "false", "no", "off":
		return false, nil
	}
	return false, &parseError{Msg: "not a bool: " + s}
}

// parseError / parseErr give the manifest parser its own error type so
// t.Fatalf messages read "parse <path>: line N: ..." without dragging
// fmt into the parser hot path.
type parseError struct {
	Line int
	Msg  string
}

func (e *parseError) Error() string {
	if e.Line == 0 {
		return e.Msg
	}
	return "line " + itoaLine(e.Line) + ": " + e.Msg
}

func parseErr(lineIdx int, format string, args ...any) error {
	msg := format
	if len(args) > 0 {
		msg = sprintf(format, args...)
	}
	return &parseError{Line: lineIdx + 1, Msg: msg}
}

// sprintf is a tiny wrapper so parseErr can stay allocation-shy and
// avoid importing fmt just for two error paths. Only handles %q, %v,
// and %d in the order they appear.
func sprintf(format string, args ...any) string {
	var b strings.Builder
	ai := 0
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		if ai >= len(args) {
			b.WriteByte('%')
			b.WriteByte(format[i])
			continue
		}
		switch format[i] {
		case 'q':
			b.WriteByte('"')
			if s, ok := args[ai].(string); ok {
				b.WriteString(s)
			}
			b.WriteByte('"')
		case 'v':
			switch v := args[ai].(type) {
			case string:
				b.WriteString(v)
			case error:
				b.WriteString(v.Error())
			}
		case 'd':
			if n, ok := args[ai].(int); ok {
				b.WriteString(itoaLine(n))
			}
		default:
			b.WriteByte('%')
			b.WriteByte(format[i])
		}
		ai++
	}
	return b.String()
}

// itoaLine mirrors testkit's stdlib-free int→string used in lint_test.go.
func itoaLine(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// -----------------------------------------------------------------------
// Assertion helpers
// -----------------------------------------------------------------------

// assertSetEqual compares two string lists as sets and emits a clear
// missing/extra diff. Failure message names the manifest field so a
// reader sees "oauth_config.scopes.bot" instead of "list mismatch".
func assertSetEqual(t *testing.T, field string, want, got []string) {
	t.Helper()
	wantSet := toSet(want)
	gotSet := toSet(got)

	var missing []string
	for k := range wantSet {
		if _, ok := gotSet[k]; !ok {
			missing = append(missing, k)
		}
	}
	var extra []string
	for k := range gotSet {
		if _, ok := wantSet[k]; !ok {
			extra = append(extra, k)
		}
	}
	if len(missing) == 0 && len(extra) == 0 {
		return
	}
	sort.Strings(missing)
	sort.Strings(extra)

	msg := field + ": shape mismatch"
	if len(missing) > 0 {
		msg += "\n  missing: " + strings.Join(missing, ", ")
	}
	if len(extra) > 0 {
		msg += "\n  extra:   " + strings.Join(extra, ", ")
	}
	t.Error(msg)
}

// toSet builds a set from a slice; duplicate list entries in the
// manifest collapse silently, which is the correct behavior for a
// SHAPE comparison (a duplicate would be caught by a separate lint if
// we ever add one — not this test's job).
func toSet(xs []string) map[string]struct{} {
	out := make(map[string]struct{}, len(xs))
	for _, x := range xs {
		out[x] = struct{}{}
	}
	return out
}
