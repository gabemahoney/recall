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
// `topic add` adds positionals (the key and the values), --values-file with
// its path (or - for standard input) and --owner with its target to those
// shapes: each defined flag's name is kept and its value is the placeholder.
//
// `topic remove` and `topic delete` follow the same rule: remove's key, values,
// --values-file (its path or -), --owner and --intent targets and delete's key
// and targets are the placeholder, with each flag's name kept; delete has no
// --values-file, so that name is an undefined flag.
//
// Every later error (the topics.yaml, deployment, identity, admin and
// validation tiers) is unstamped and writes no row, and neither does a
// success. For add that covers an invalid topics.yaml, an invalid
// RECALL_QUERY_LOG and an unreadable --values-file (all before tier 2) and
// tiers 2 to 9 (TestRejectionTopic_AddLaterErrorsWriteNoRow); remove and
// delete are covered in TestRejectionTopic_RemoveDeleteLaterErrorsWriteNoRow.
//
// Not here: the unknown-name rows of the other commands
// (rejection_unknown_name_test.go), the printed texts (topic_test.go) and
// the funnel's classification of the other commands
// (rejection_classify_test.go).

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// tier1CaseTT is one tier-1 shape of a Topic command: the arguments, the
// recorded argv and the printed text.
type tier1CaseTT struct {
	name string
	args []string // after --state-dir <dir>
	raw  []string // the recorded argv, --state-dir pair included
	text string
	// own, when set, is the whole argv for the state directory (no
	// leading --state-dir pair), and class is the expected rejection
	// class (cli_parse when empty).
	own   func(dir string) []string
	class core.RejectionClass
}

// aliasTier1CasesTT are the tier-1 shapes of alias-add and alias-remove: the
// key, every alias, the values of --aliases-file, --owner and --intent and
// every token after -- are the placeholder, with each flag's name kept; an
// alias spelled like a flag or a command name is the placeholder too, and
// --values-file is an undefined flag.
func aliasTier1CasesTT(a, b, c string) []tier1CaseTT {
	ph := core.CallerPlaceholder
	stateDir := "--state-dir"
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	intentFlag := testkit.TopicFlag(testkit.TopicParamIntent)
	aliasesFlag := testkit.TopicFlag(testkit.TopicParamAliases)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	asJSON := testkit.TopicJSONFlag
	var out []tier1CaseTT
	for _, o := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		op := testkit.TopicCommand(o)
		s := strings.Join(op, " ")
		unknown := s + `: unknown flag; a value that begins with "-" goes after "--"`
		needs := func(flag string) string { return s + ": flag " + flag + " needs a value" }
		invalidJSON := s + ": invalid value for flag " + asJSON
		out = append(out,
			tier1CaseTT{name: s + ": positionals, an unknown flag and the token after it", args: join(op, a, b, "--"+c, a),
				raw: join(stateDir, ph, op, ph, ph, ph, ph), text: unknown},
			tier1CaseTT{name: s + ": --aliases-file spaced keeps the flag and drops the path", args: join(op, a, aliasesFlag, b, "--"+c),
				raw: join(stateDir, ph, op, ph, aliasesFlag, ph, ph), text: unknown},
			tier1CaseTT{name: s + ": --aliases-file= keeps the flag and drops the path", args: join(op, a, aliasesFlag+"="+b, "--"+c),
				raw: join(stateDir, ph, op, ph, aliasesFlag+"="+ph, ph), text: unknown},
			tier1CaseTT{name: s + ": --aliases-file reading standard input", args: join(op, a, aliasesFlag, "-", "--"+c),
				raw: join(stateDir, ph, op, ph, aliasesFlag, ph, ph), text: unknown},
			tier1CaseTT{name: s + ": --aliases-file with no value", args: join(op, a, aliasesFlag),
				raw: join(stateDir, ph, op, ph, aliasesFlag), text: needs(aliasesFlag)},
			tier1CaseTT{name: s + ": --owner and --intent targets", args: join(op, a, owner, b, intentFlag, c, aliasesFlag),
				raw: join(stateDir, ph, op, ph, owner, ph, intentFlag, ph, aliasesFlag), text: needs(aliasesFlag)},
			tier1CaseTT{name: s + ": --owner= and --intent= targets", args: join(op, a, owner+"="+b, intentFlag+"="+c, aliasesFlag),
				raw: join(stateDir, ph, op, ph, owner+"="+ph, intentFlag+"="+ph, aliasesFlag), text: needs(aliasesFlag)},
			tier1CaseTT{name: s + ": tokens after --", args: join(op, asJSON+"="+a, "--", b, c),
				raw: join(stateDir, ph, op, asJSON+"="+ph, "--", ph, ph), text: invalidJSON},
			tier1CaseTT{name: s + ": an alias spelled like a flag name after --", args: join(op, asJSON+"="+a, "--", a, aliasesFlag, asJSON),
				raw: join(stateDir, ph, op, asJSON+"="+ph, "--", ph, ph, ph), text: invalidJSON},
			tier1CaseTT{name: s + ": an alias spelled like a subcommand name", args: join(op, a, op[1], asJSON+"="+b),
				raw: join(stateDir, ph, op, ph, ph, asJSON+"="+ph), text: invalidJSON},
			tier1CaseTT{name: s + ": a flag value spelled like a flag name", args: join(op, aliasesFlag, aliasesFlag, "--"+a),
				raw: join(stateDir, ph, op, aliasesFlag, ph, ph), text: unknown},
			tier1CaseTT{name: s + ": --values-file is not defined", args: join(op, a, valuesFlag, b),
				raw: join(stateDir, ph, op, ph, ph, ph), text: unknown},
		)
	}
	return out
}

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
	unknownSub := testkit.TopicUnknownSubcommandText()
	stateDir := "--state-dir"
	tooMany := usage + ": too many arguments"
	flagLike, nameLike := asJSON, usage
	addOp := testkit.TopicCommand(testkit.TopicOpAdd)
	addS := strings.Join(addOp, " ")
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	c := runToken(t)
	addUnknown := addS + `: unknown flag; a value that begins with "-" goes after "--"`
	addNeeds := func(flag string) string { return addS + ": flag " + flag + " needs a value" }
	rmOp, delOp := testkit.TopicCommand(testkit.TopicOpRemove), testkit.TopicCommand(testkit.TopicOpDelete)
	rmS, delS := strings.Join(rmOp, " "), strings.Join(delOp, " ")
	rmUnknown := rmS + `: unknown flag; a value that begins with "-" goes after "--"`
	intentFlag := testkit.TopicFlag(testkit.TopicParamIntent)

	cases := []tier1CaseTT{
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
		// --- topic add: its positionals, --values-file and the rest ---
		{name: "add: positionals, an unknown flag and the token after it", args: join(addOp, a, b, "--"+c, a),
			raw: join(stateDir, ph, addOp, ph, ph, ph, ph), text: addUnknown},
		{name: "add: --values-file with no value", args: join(addOp, a, valuesFlag),
			raw: join(stateDir, ph, addOp, ph, valuesFlag), text: addNeeds(valuesFlag)},
		{name: "add: --values-file spaced keeps the flag and drops the path", args: join(addOp, a, valuesFlag, b, "--"+c),
			raw: join(stateDir, ph, addOp, ph, valuesFlag, ph, ph), text: addUnknown},
		{name: "add: --values-file= keeps the flag and drops the path", args: join(addOp, a, valuesFlag+"="+b, "--"+c),
			raw: join(stateDir, ph, addOp, ph, valuesFlag+"="+ph, ph), text: addUnknown},
		{name: "add: --values-file reading standard input", args: join(addOp, a, valuesFlag, "-", "--"+c),
			raw: join(stateDir, ph, addOp, ph, valuesFlag, ph, ph), text: addUnknown},
		{name: "add: an --owner target", args: join(addOp, a, owner, b, valuesFlag),
			raw: join(stateDir, ph, addOp, ph, owner, ph, valuesFlag), text: addNeeds(valuesFlag)},
		{name: "add: an --owner target with =", args: join(addOp, a, owner+"="+b, valuesFlag),
			raw: join(stateDir, ph, addOp, ph, owner+"="+ph, valuesFlag), text: addNeeds(valuesFlag)},
		{name: "add: tokens after --", args: join(addOp, asJSON+"="+a, "--", b, c),
			raw: join(stateDir, ph, addOp, asJSON+"="+ph, "--", ph, ph), text: addS + ": invalid value for flag " + asJSON},
		{name: "add: a value spelled like a command name", args: join(addOp, addOp[1], valuesFlag),
			raw: join(stateDir, ph, addOp, ph, valuesFlag), text: addNeeds(valuesFlag)},
		{name: "add: a flag value spelled like a command name", args: join(addOp, owner, addOp[1], asJSON+"="+a),
			raw: join(stateDir, ph, addOp, owner, ph, asJSON+"="+ph), text: addS + ": invalid value for flag " + asJSON},
		{name: "add: a flag value spelled like a flag name", args: join(addOp, valuesFlag, valuesFlag, "--"+a),
			raw: join(stateDir, ph, addOp, valuesFlag, ph, ph), text: addUnknown},
		// --- topic remove and delete: the same keep-rule ---
		{name: "remove: positionals, an unknown flag and the token after it", args: join(rmOp, a, b, "--"+c, a),
			raw: join(stateDir, ph, rmOp, ph, ph, ph, ph), text: rmUnknown},
		{name: "remove: --values-file spaced keeps the flag and drops the path", args: join(rmOp, a, valuesFlag, b, "--"+c),
			raw: join(stateDir, ph, rmOp, ph, valuesFlag, ph, ph), text: rmUnknown},
		{name: "remove: --values-file= keeps the flag and drops the path", args: join(rmOp, a, valuesFlag+"="+b, "--"+c),
			raw: join(stateDir, ph, rmOp, ph, valuesFlag+"="+ph, ph), text: rmUnknown},
		{name: "remove: --values-file with no value", args: join(rmOp, a, valuesFlag),
			raw: join(stateDir, ph, rmOp, ph, valuesFlag), text: rmS + ": flag " + valuesFlag + " needs a value"},
		{name: "remove: --owner and --intent targets", args: join(rmOp, a, owner, b, intentFlag, c, valuesFlag),
			raw:  join(stateDir, ph, rmOp, ph, owner, ph, intentFlag, ph, valuesFlag),
			text: rmS + ": flag " + valuesFlag + " needs a value"},
		{name: "remove: tokens after --", args: join(rmOp, asJSON+"="+a, "--", b, c),
			raw: join(stateDir, ph, rmOp, asJSON+"="+ph, "--", ph, ph), text: rmS + ": invalid value for flag " + asJSON},
		{name: "remove: a value spelled like a command name", args: join(rmOp, rmOp[1], valuesFlag),
			raw: join(stateDir, ph, rmOp, ph, valuesFlag), text: rmS + ": flag " + valuesFlag + " needs a value"},
		{name: "delete: two positionals", args: join(delOp, a, b),
			raw: join(stateDir, ph, delOp, ph, ph), text: delS + ": too many arguments"},
		{name: "delete: a positional after --", args: join(delOp, a, "--", b),
			raw: join(stateDir, ph, delOp, ph, "--", ph), text: delS + ": too many arguments"},
		{name: "delete: an unknown flag and the token after it", args: join(delOp, a, "--"+b, c),
			raw: join(stateDir, ph, delOp, ph, ph, ph), text: delS + `: unknown flag; a value that begins with "-" goes after "--"`},
		{name: "delete: --values-file is not defined", args: join(delOp, a, valuesFlag, b),
			raw: join(stateDir, ph, delOp, ph, ph, ph), text: delS + `: unknown flag; a value that begins with "-" goes after "--"`},
		{name: "delete: --owner with no value", args: join(delOp, a, owner),
			raw: join(stateDir, ph, delOp, ph, owner), text: delS + ": flag " + owner + " needs a value"},
		{name: "delete: --intent= keeps the flag and drops the text", args: join(delOp, a, intentFlag+"="+b, asJSON+"="+c),
			raw: join(stateDir, ph, delOp, ph, intentFlag+"="+ph, asJSON+"="+ph), text: delS + ": invalid value for flag " + asJSON},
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
	cases = append(cases, aliasTier1CasesTT(a, b, c)...)
	cases = append(cases, mergeTier1CasesTT(a, b, c)...)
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
			for _, tok := range []string{a, b, c, dir, testkit.RosterBotFresh.Poster, adminVarTT, w.AdminSecret.Reveal()} {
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

// TestRejectionTopic_AddLaterErrorsWriteNoRow: every refusal of `topic add`
// past tier 1 is unstamped and writes no row: the topics.yaml, the
// RECALL_QUERY_LOG and an unreadable --values-file (all read before tier 2),
// then tiers 2 to 5, 7 and 9; and a success writes none.
func TestRejectionTopic_AddLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	key, value := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst
	limits := testkit.TopicAddCallLimitCases()
	lowered := testkit.TopicAddLoweredTopicCap()
	loweredCap := testkit.TopicsConfigWith(testkit.TopicsCapsSpec{MaxTopics: testkit.TopicsCap(lowered.Limit)})
	invalid := testkit.TopicsConfigInvalidNotPositive()
	missing := filepath.Join(t.TempDir(), "no-such-input")

	cases := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		qlog   bool // an invalid RECALL_QUERY_LOG (the query log stays on otherwise)
		dbDown bool
		decl   []string
		// args follow `topic add`; file, when set, is written under the
		// state's temp directory and passed to --values-file.
		args []string
		file []byte
		// priors are earlier adds of other keys, which must succeed.
		priors [][]string
		code   int
	}{
		{name: "an invalid topics.yaml", topics: &invalid, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "an invalid RECALL_QUERY_LOG", qlog: true, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "an unreadable --values-file", decl: declBotTT, args: []string{key, valuesFlag, missing}, code: 1},
		{name: "tier 2, the database is down", dbDown: true, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "tier 3, no caller", args: []string{key, value}, code: 1},
		{name: "tier 4, a bot supplies an owner", decl: declBotTT, args: []string{key, value, owner, runToken(t)}, code: 1},
		{name: "tier 4, admin names no owner", decl: declAdminTT, args: []string{key, value}, code: 1},
		{name: "tier 5, no key", decl: declBotTT, args: nil, code: 1},
		{name: "tier 5, no values", decl: declBotTT, args: []string{key}, code: 1},
		{name: "tier 5, an invalid value", decl: declBotTT, args: []string{key, "a\xffb"}, code: 1},
		{name: "tier 7, past the per-call limit", decl: declBotTT, args: []string{key}, file: joinItemsTT(limits.OverByOne), code: 1},
		{name: "tier 9, past the Topic cap", topics: &loweredCap, decl: declBotTT, args: []string{lowered.Keys[lowered.Limit], value},
			priors: [][]string{{lowered.Keys[0], value}, {lowered.Keys[1], value}}, code: 1},
		{name: "a success", decl: declBotTT, args: []string{key, value}, code: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			for _, p := range tc.priors {
				if code, _, stderr := runBounded(t, addArgvTT(dir, declBotTT, p...)...); code != 0 {
					t.Fatalf("test-setup: add of %v: exit %d, stderr %q", p, code, stderr)
				}
			}
			if tc.dbDown {
				dbDownTT(t, dir)
			}
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			if tc.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			args := tc.args
			if tc.file != nil {
				args = append(append([]string(nil), args...), valuesFlag, valuesFileTT(t, tc.file))
			}
			before := snapTT(t, dir)
			code, _, stderr := runBounded(t, addArgvTT(dir, tc.decl, args...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if tc.dbDown {
				// No log can be read, and none could be written: the
				// directory is unchanged.
				if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
					t.Errorf("the state directory changed: %v", diff)
				}
				return
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}

// TestRejectionTopic_RemoveDeleteLaterErrorsWriteNoRow: every refusal of
// `topic remove` and `topic delete` past tier 1 is unstamped and writes no
// row (the topics.yaml, the RECALL_QUERY_LOG and remove's unreadable
// --values-file, all read before tier 2, then tiers 2 to 5 and remove's tier
// 7), and a success writes none.
func TestRejectionTopic_RemoveDeleteLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	key, value := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst
	limits := testkit.TopicAddCallLimitCases()
	invalid := testkit.TopicsConfigInvalidNotPositive()
	missing := filepath.Join(t.TempDir(), "no-such-input")
	rm, del := testkit.TopicOpRemove, testkit.TopicOpDelete

	cases := []struct {
		name   string
		op     testkit.TopicOp
		topics *testkit.TopicsConfigFixture
		qlog   bool // an invalid RECALL_QUERY_LOG (the query log stays on otherwise)
		dbDown bool
		decl   []string
		args   []string
		file   []byte // written to a file and passed to --values-file
		code   int
	}{
		{name: "remove: an invalid topics.yaml", op: rm, topics: &invalid, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "remove: an invalid RECALL_QUERY_LOG", op: rm, qlog: true, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "remove: an unreadable --values-file", op: rm, decl: declBotTT, args: []string{key, valuesFlag, missing}, code: 1},
		{name: "remove: tier 2, the database is down", op: rm, dbDown: true, decl: declBotTT, args: []string{key, value}, code: 1},
		{name: "remove: tier 3, no caller", op: rm, args: []string{key, value}, code: 1},
		{name: "remove: tier 4, a bot supplies an owner", op: rm, decl: declBotTT, args: []string{key, value, owner, runToken(t)}, code: 1},
		{name: "remove: tier 4, admin names no owner", op: rm, decl: declAdminTT, args: []string{key, value}, code: 1},
		{name: "remove: tier 5, no key", op: rm, decl: declBotTT, code: 1},
		{name: "remove: tier 5, no values", op: rm, decl: declBotTT, args: []string{key}, code: 1},
		{name: "remove: tier 5, an invalid value", op: rm, decl: declBotTT, args: []string{key, "a\xffb"}, code: 1},
		{name: "remove: tier 7, past the per-call limit", op: rm, decl: declBotTT, args: []string{key}, file: joinItemsTT(limits.OverByOne), code: 1},
		{name: "remove: a success", op: rm, decl: declBotTT, args: []string{key, value}, code: 0},
		{name: "delete: an invalid topics.yaml", op: del, topics: &invalid, decl: declBotTT, args: []string{key}, code: 1},
		{name: "delete: an invalid RECALL_QUERY_LOG", op: del, qlog: true, decl: declBotTT, args: []string{key}, code: 1},
		{name: "delete: tier 2, the database is down", op: del, dbDown: true, decl: declBotTT, args: []string{key}, code: 1},
		{name: "delete: tier 3, no caller", op: del, args: []string{key}, code: 1},
		{name: "delete: tier 4, a bot supplies an owner", op: del, decl: declBotTT, args: []string{key, owner, runToken(t)}, code: 1},
		{name: "delete: tier 4, admin names no owner", op: del, decl: declAdminTT, args: []string{key}, code: 1},
		{name: "delete: tier 5, no key", op: del, decl: declBotTT, code: 1},
		{name: "delete: tier 5, an invalid key", op: del, decl: declBotTT, args: []string{"a\xffb"}, code: 1},
		{name: "delete: a success", op: del, decl: declBotTT, args: []string{key}, code: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			if tc.dbDown {
				dbDownTT(t, dir)
			}
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			if tc.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			args := tc.args
			if tc.file != nil {
				args = append(append([]string(nil), args...), valuesFlag, valuesFileTT(t, tc.file))
			}
			before := snapTT(t, dir)
			code, _, stderr := runBounded(t, opArgvTT(tc.op, dir, tc.decl, args...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if tc.dbDown {
				// No log can be read, and none could be written: the
				// directory is unchanged.
				if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
					t.Errorf("the state directory changed: %v", diff)
				}
				return
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}

// aliasLaterRowTT is one later-tier case of an alias command.
type aliasLaterRowTT struct {
	name   string
	op     testkit.TopicOp
	topics *testkit.TopicsConfigFixture
	qlog   bool // an invalid RECALL_QUERY_LOG (the query log stays on otherwise)
	dbDown bool
	decl   []string
	args   []string
	file   []byte // written to a file and passed to --aliases-file
	seeds  [][]string
	want   string // the printed text, when the case pins one
	code   int
}

// TestRejectionTopic_AliasLaterErrorsWriteNoRow: every refusal of `topic
// alias-add` and `topic alias-remove` past tier 1 is unstamped and writes no
// row: the topics.yaml, the RECALL_QUERY_LOG and an unreadable --aliases-file
// (all read before tier 2), then tiers 2 to 5 and 7, alias add's tier-7 key
// cap, tier-8 conflict and tier-9 storage cap, and alias remove's tier-8 last
// key; and a success writes none. A row that names its text must print it, so
// the refusal under test is the one reached.
func TestRejectionTopic_AliasLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	aliasesFlag := testkit.TopicFlag(testkit.TopicParamAliases)
	keys := testkit.TopicAddKeys(2)
	key, other, alias := keys[0], keys[1], testkit.TopicAliasWombat
	limits := testkit.TopicAliasCallLimitCases()
	invalid := testkit.TopicsConfigInvalidNotPositive()
	keyCap := testkit.TopicsConfigWith(testkit.TopicsCapsSpec{MaxKeyBytes: testkit.TopicsCap(1)})
	storageCap := testkit.TopicsConfigWith(testkit.TopicsCapsSpec{MaxStorageBytes: testkit.TopicsCap(testkit.TopicAliasTinyStorage)})
	missing := filepath.Join(t.TempDir(), "no-such-input")
	overLimit := make([][]byte, len(limits.Over))
	for i, it := range limits.Over {
		overLimit[i] = []byte(it)
	}
	add, rm := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove

	// shared are the cases both commands get.
	shared := []aliasLaterRowTT{
		{name: "an invalid topics.yaml", topics: &invalid, decl: declBotTT, args: []string{key, alias}, code: 1},
		{name: "an invalid RECALL_QUERY_LOG", qlog: true, decl: declBotTT, args: []string{key, alias}, code: 1},
		{name: "an unreadable --aliases-file", decl: declBotTT, args: []string{key, aliasesFlag, missing}, code: 1},
		{name: "tier 2, the database is down", dbDown: true, decl: declBotTT, args: []string{key, alias}, code: 1},
		{name: "tier 3, no caller", args: []string{key, alias}, want: core.ErrTopicCallerIdentityRequired.Error(), code: 1},
		{name: "tier 4, a bot supplies an owner", decl: declBotTT, args: []string{key, alias, owner, runToken(t)}, code: 1},
		{name: "tier 4, admin names no owner", decl: declAdminTT, args: []string{key, alias}, code: 1},
		{name: "tier 5, no key", decl: declBotTT, want: core.ErrTopicKeyRequired.Error(), code: 1},
		{name: "tier 5, no aliases", decl: declBotTT, args: []string{key}, want: core.ErrTopicAliasesNoneGiven.Error(), code: 1},
		{name: "tier 5, an empty alias", decl: declBotTT, args: []string{key, alias, ""},
			want: core.TopicAliasError(1, topickey.RuleEmpty).Error(), code: 1},
		{name: "tier 5, an invalid alias", decl: declBotTT, args: []string{key, "a\xffb"},
			want: core.TopicAliasError(0, topickey.RuleInvalidUTF8).Error(), code: 1},
		{name: "tier 7, past the per-call limit", decl: declBotTT, args: []string{key}, file: joinItemsTT(overLimit),
			want: core.TopicAliasesOverCallLimitError(limits.OverTotal).Error(), code: 1},
		{name: "a success on a Topic that is not found", decl: declBotTT, args: []string{key, alias}, code: 0},
		{name: "a success on a Topic", decl: declBotTT, args: []string{key, alias}, seeds: [][]string{{key, testkit.TopicAliasValue}}, code: 0},
	}
	seeded := [][]string{{key, testkit.TopicAliasValue}}
	var rows []aliasLaterRowTT
	for _, op := range []testkit.TopicOp{add, rm} {
		for _, c := range shared {
			c.name, c.op = string(op)+": "+c.name, op
			rows = append(rows, c)
		}
	}
	rows = append(rows,
		aliasLaterRowTT{name: "alias-add: tier 7, an alias over the key cap", op: add, topics: &keyCap, decl: declBotTT,
			args: []string{key, alias}, seeds: seeded, want: core.TopicAliasTooLargeError(0, int64(len(alias)), 1).Error(), code: 1},
		aliasLaterRowTT{name: "alias-add: tier 8, an alias that is a key of another Topic", op: add, decl: declBotTT,
			args: []string{key, other, alias}, seeds: [][]string{{key, testkit.TopicAliasValue}, {other, testkit.TopicAliasValue}},
			want: core.TopicAliasConflictError(0).Error(), code: 1},
		aliasLaterRowTT{name: "alias-add: tier 9, past the storage cap", op: add, topics: &storageCap, decl: declBotTT,
			args: []string{key, alias}, seeds: seeded,
			want: core.TopicCapStorageError(int64(len(key)+len(testkit.TopicAliasValue)), testkit.TopicAliasTinyStorage).Error(), code: 1},
		aliasLaterRowTT{name: "alias-remove: tier 8, the last key", op: rm, decl: declBotTT,
			args: []string{key, key}, seeds: seeded, want: core.ErrTopicAliasesLastKey.Error(), code: 1},
	)
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			for _, s := range tc.seeds {
				seedTopicTT(t, dir, s[0], s[1:]...)
			}
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			if tc.dbDown {
				dbDownTT(t, dir)
			}
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			if tc.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			args := tc.args
			if tc.file != nil {
				args = append(append([]string(nil), args...), aliasesFlag, valuesFileTT(t, tc.file))
			}
			before := snapTT(t, dir)
			code, _, stderr := runBounded(t, opArgvTT(tc.op, dir, tc.decl, args...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if tc.want != "" && stderr != "recall: "+tc.want+"\n" {
				t.Errorf("stderr %q; want %q", stderr, "recall: "+tc.want+"\n")
			}
			if tc.dbDown {
				// No log can be read, and none could be written: the
				// directory is unchanged.
				if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
					t.Errorf("the state directory changed: %v", diff)
				}
				return
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}

// mergeTier1CasesTT exercises the two positional keys and the defined flags.
func mergeTier1CasesTT(a, b, c string) []tier1CaseTT {
	op := testkit.TopicCommand(testkit.TopicOpMerge)
	ph := core.CallerPlaceholder
	owner, intent := testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicFlag(testkit.TopicParamIntent)
	cmd := strings.Join(op, " ")
	return []tier1CaseTT{
		{name: "merge too many keys", args: join(op, a, b, c), raw: join("--state-dir", ph, op, ph, ph, ph), text: cmd + ": too many arguments"},
		{name: "merge unknown flag", args: join(op, a, b, "--"+c), raw: join("--state-dir", ph, op, ph, ph, ph), text: cmd + `: unknown flag; a value that begins with "-" goes after "--"`},
		{name: "merge targets are redacted", args: join(op, a, b, owner, c, intent, a, testkit.TopicJSONFlag+"="+b), raw: join("--state-dir", ph, op, ph, ph, owner, ph, intent, ph, testkit.TopicJSONFlag+"="+ph), text: cmd + ": invalid value for flag " + testkit.TopicJSONFlag},
		{name: "merge tokens after separator", args: join(op, "--", owner, intent, op[1]), raw: join("--state-dir", ph, op, "--", ph, ph, ph), text: cmd + ": too many arguments"},
	}
}

func TestRejectionTopic_MergeLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	keys := testkit.TopicAddKeys(2)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	invalid := testkit.TopicsConfigInvalidNotPositive()
	cases := []aliasLaterRowTT{
		{name: "config before database", topics: &invalid, decl: declBotTT, args: keys, code: 1},
		{name: "query log config", qlog: true, decl: declBotTT, args: keys, code: 1},
		{name: "database", dbDown: true, decl: declBotTT, args: keys, code: 1},
		{name: "identity", args: keys, want: core.ErrTopicCallerIdentityRequired.Text(), code: 1},
		{name: "targeting", decl: declBotTT, args: append(slices.Clone(keys), owner, testkit.TopicUsageBotTwo.Owner), want: core.ErrTopicAdminCallerRequired.Text(), code: 1},
		{name: "admin owner", decl: declAdminTT, args: keys, want: core.ErrTopicOwnerRequired.Text(), code: 1},
		{name: "into absent", decl: declBotTT, want: core.ErrTopicIntoKeyRequired.Text(), code: 1},
		{name: "from absent", decl: declBotTT, args: keys[:1], want: core.ErrTopicFromKeyRequired.Text(), code: 1},
		{name: "not found", decl: declBotTT, args: keys, code: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			if tc.dbDown {
				dbDownTT(t, dir)
			}
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			if tc.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			before := snapTT(t, dir)
			code, _, stderr := runBounded(t, opArgvTT(testkit.TopicOpMerge, dir, tc.decl, tc.args...)...)
			if code != tc.code {
				t.Fatalf("exit %d want %d", code, tc.code)
			}
			if tc.want != "" && stderr != "recall: "+tc.want+"\n" {
				t.Fatalf("stderr %q want %q", stderr, tc.want)
			}
			if tc.dbDown {
				if len(before.Diff(snapTT(t, dir))) != 0 {
					t.Error("database refusal changed state")
				}
				return
			}
			if len(rowsIn(t, dir)) != 0 {
				t.Error("later merge result wrote an invocation row")
			}
		})
	}
}

func TestRejectionTopic_MergeBoundAndSuccessWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	for _, accepted := range []bool{false, true} {
		for _, asJSON := range []bool{false, true} {
			t.Run(fmt.Sprint("accepted-", accepted, "/json-", asJSON), func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				sc := testkit.TopicMergeBoundScenario(accepted)
				testkit.SeedTopicMergeBoundState(t, dir, testkit.RosterBotFresh.Poster, sc)
				t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
				args := []string{sc.IntoKeys[0], sc.FromKeys[0]}
				if asJSON {
					args = append(args, testkit.TopicJSONFlag)
				}
				code, _, stderr := runBounded(t, opArgvTT(testkit.TopicOpMerge, dir, declBotTT, args...)...)
				if accepted {
					if code != 0 || stderr != "" {
						t.Fatal("merge success refused")
					}
				} else if code != 1 || stderr != "recall: "+core.TopicMergeBoundError(sc.Size).Text()+"\n" {
					t.Fatal("merge did not return its bound refusal")
				}
				if len(rowsIn(t, dir)) != 0 {
					t.Error("merge result/refusal wrote an invocation row")
				}
			})
		}
	}
}
