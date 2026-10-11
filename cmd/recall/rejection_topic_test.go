package main

// The rejection rows of the Topic commands (SR-13.3, SR-8.1), driven
// in-process through Execute under isolate() over an enforced connector
// deployment (the topic_test.go fixtures).
//
// A tier-1 failure of any command under `recall topic` writes one
// invocation_log row: surface cli, class cli_parse (cli_validation for the
// caller-flag rule, --principal with --principal-env), NULL tool_name,
// error_text the printed fixed text, and raw_input made by the Topic
// keep-rule alone. The rule keeps recall's own names (the command path, a
// defined flag's name, `--`) and replaces every other token with
// core.CallerPlaceholder: positionals, the value after a flag (--state-dir,
// --principal and --principal-env included), the part after `=` (the
// recorded token is `--name=` plus the placeholder), an undefined flag and
// the token after it, and everything after `--`. A stray name under the
// group is replaced and the argv cut after it. Every expected raw_input
// below is written out token by token from those rules, over run-time
// tokens (runToken) whose absence from the row shows nothing typed leaked.
//
// Every later error (the topics.yaml, deployment, identity, admin and
// validation tiers) is unstamped and writes no row, and neither does a
// success.
//
// Not here: the unknown-name rows of the other commands
// (rejection_unknown_name_test.go), the printed texts (topic_test.go) and
// the funnel's classification of the other commands
// (rejection_classify_test.go).

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// TestRejectionTopic_Tier1RowsAreKeepRuled: each tier-1 shape writes one
// cli_parse row holding only recall's own names.
func TestRejectionTopic_Tier1RowsAreKeepRuled(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	ph := core.CallerPlaceholder
	group := testkit.TopicGroupCommand()[0]
	op := testkit.TopicCommand(testkit.TopicOpUsage)
	usage := strings.Join(op, " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	asJSON := testkit.TopicJSONFlag
	principal, principalEnv := "--"+principalFlagName, "--"+principalEnvFlagName
	a, b := runToken(t), runToken(t)
	unknownFlag := usage + `: unknown flag; a value that begins with "-" goes after "--"`
	unknownSub := group + ": unknown subcommand (want one of: " + op[1] + ")"
	stateDir := "--state-dir"
	tooMany := usage + ": too many arguments"
	flagLike, nameLike := asJSON, usage

	cases := []struct {
		name string
		args []string // after --state-dir <dir>
		raw  []string // the recorded argv, --state-dir pair included
		text string
		// own, when set, is the whole argv for the state directory (no
		// leading --state-dir pair), and class is the expected rejection
		// class (cli_parse when empty).
		own   func(dir string) []string
		class core.RejectionClass
	}{
		{"an unknown flag and the token after it", join(op, "--"+a, b),
			join(stateDir, ph, op, ph, ph), unknownFlag, nil, ""},
		{"an unknown flag with =", join(op, "--"+a+"="+b),
			join(stateDir, ph, op, ph), unknownFlag, nil, ""},
		{"a positional", join(op, a),
			join(stateDir, ph, op, ph), usage + ": too many arguments", nil, ""},
		{"a positional after --", join(op, "--", a),
			join(stateDir, ph, op, "--", ph), usage + ": too many arguments", nil, ""},
		{"--owner with no value", join(op, owner),
			join(stateDir, ph, op, owner), usage + ": flag " + owner + " needs a value", nil, ""},
		{"an invalid --json value", join(op, owner, a, asJSON+"="+b),
			join(stateDir, ph, op, owner, ph, asJSON+"="+ph), usage + ": invalid value for flag " + asJSON, nil, ""},
		{"a stray name under the group", join(group, a, b),
			join(stateDir, ph, group, ph), unknownSub, nil, ""},
		{"a stray name then a flag error", join(group, a, "--"+b),
			join(stateDir, ph, group, ph), unknownSub, nil, ""},
		{"--principal before the command", join(principal, testkit.RosterBotFresh.Poster, op, "--"+a),
			join(stateDir, ph, principal, ph, op, ph), unknownFlag, nil, ""},
		{"--principal-env before the command", join(principalEnv, adminVarTT, op, a),
			join(stateDir, ph, principalEnv, ph, op, ph), usage + ": too many arguments", nil, ""},
		{name: "a flag value spelled like a flag, separate", args: join(op, owner, flagLike, a),
			raw: join(stateDir, ph, op, owner, ph, ph), text: tooMany},
		{name: "a flag value spelled like a command, separate", args: join(op, owner, nameLike, a),
			raw: join(stateDir, ph, op, owner, ph, ph), text: tooMany},
		{name: "a flag value spelled like a command, with =", args: join(op, owner+"="+nameLike, a),
			raw: join(stateDir, ph, op, owner+"="+ph, ph), text: tooMany},
		{name: "a root flag after the command path",
			raw:  join(op, ph, stateDir, ph),
			text: tooMany,
			own:  func(dir string) []string { return join(op, a, stateDir, dir) }},
		{name: "--principal and --principal-env together",
			raw:   join(op, principal, ph, principalEnv, ph, owner+"="+ph, stateDir, ph),
			text:  errCallerFlagsExclusive.Error(),
			class: core.RejectionCLIValidation,
			own: func(dir string) []string {
				return join(op, principal, testkit.RosterBotFresh.Poster, principalEnv, adminVarTT, owner+"="+b, stateDir, dir)
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			dir := copyStateTT(t, tpl)
			argv := append([]string{stateDir, dir}, tc.args...)
			if tc.own != nil {
				argv = tc.own(dir)
			}
			wantClass := core.RejectionCLIParse
			if tc.class != "" {
				wantClass = tc.class
			}
			code, stdout, stderr := runBounded(t, argv...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.text, w, a, b)

			rows := rowsIn(t, dir)
			if len(rows) != 1 {
				t.Fatalf("%d rows, want 1: %+v", len(rows), rows)
			}
			row := rows[0]
			wantRaw, err := json.Marshal(tc.raw)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if row.RawInput != string(wantRaw) {
				t.Errorf("raw_input = %s, want %s", row.RawInput, wantRaw)
			}
			if row.RejectionClass != wantClass || row.Surface != core.SurfaceCLI || row.ToolName.Valid {
				t.Errorf("row class %q, surface %q, tool_name valid %v; want %q, cli, NULL", row.RejectionClass, row.Surface, row.ToolName.Valid, wantClass)
			}
			if row.ErrorText != tc.text {
				t.Errorf("error_text = %q, want the printed text %q", row.ErrorText, tc.text)
			}
			for _, tok := range []string{a, b, dir, testkit.RosterBotFresh.Poster, adminVarTT, w.AdminSecret.Reveal()} {
				if strings.Contains(row.RawInput, tok) || strings.Contains(row.ErrorText, tok) {
					t.Errorf("the row holds %q: raw_input=%s error_text=%q", tok, row.RawInput, row.ErrorText)
				}
			}
		})
	}
}

// join flattens strings and string slices into one argv.
func join(parts ...any) []string {
	var out []string
	for _, p := range parts {
		switch v := p.(type) {
		case string:
			out = append(out, v)
		case []string:
			out = append(out, v...)
		}
	}
	return out
}

// TestRejectionTopic_LaterErrorsAndSuccessWriteNoRow: a refusal past tier 1
// is unstamped, and a success is not a rejection, so neither writes a row.
func TestRejectionTopic_LaterErrorsAndSuccessWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)

	cases := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		decl   []string
		extra  []string
		code   int
	}{
		{"tier 3, no caller", nil, nil, nil, 1},
		{"tier 4, admin without an owner", nil, declAdminTT, nil, 1},
		{"tier 5, a malformed owner", nil, declAdminTT, []string{owner, runToken(t)}, 1},
		{"an invalid topics.yaml", func() *testkit.TopicsConfigFixture { f := testkit.TopicsConfigInvalidNotPositive(); return &f }(), declBotTT, nil, 1},
		{"a success", nil, declBotTT, nil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			code, _, stderr := runBounded(t, topicArgvTT(dir, tc.decl, tc.extra...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}
