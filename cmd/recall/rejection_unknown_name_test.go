package main

// What a CLI rejection row records when the invocation names an unknown
// command (SR-13.3; SR-15.2 part). An unknown name at the root, or an
// unknown subcommand under a recognized group, records argv only up to and
// including that name, with --principal values redacted as everywhere
// (redactPrincipalArgs). Its error_text is the printed message when cobra
// printed its own unknown-command message, and the fixed form
// `unknown command "<name>" for "<command path>"` when cobra reported a
// flag error, whose message can carry text typed after the name. Every
// other rejection records its whole redacted argv and the printed message.
//
// Two layers:
//   - TestRejectionRowInput tables rejectionRowInput (principal.go)
//     directly: how it reads argv as cobra's resolver does, given the
//     resolved command, the flag-error state and the printed text, and
//     under a runnable group (secrets, supervise) with no flag error, as
//     pflag reads it; the _GroupFlags and _RunnableGroupFlags tables pin
//     flag shapes recall's own tree lacks on small trees of their own;
//   - TestRejectionRow_UnknownName drives Execute in process for the full
//     case matrix and reads the row back with
//     testkit.ReadInvocationLogStateDir: the exact raw_input JSON array,
//     class, NULL tool_name and exact error_text, that no run-time token
//     typed after the name reaches either column, and the directory the
//     row lands in.
//
// Tokens typed after a name are generated at run time, so their absence is
// meaningful; unknown names are generic words typed here, never testkit
// fixture literals.
//
// NOT in scope (owned elsewhere — do not duplicate here):
//   - classification, exit codes and printed bytes of these shapes
//     (rejection_classify_test.go, rejection_byte_identity_test.go);
//   - the state-directory choice per argv (rejection_state_dir_test.go);
//   - the real-binary pins and the demo witness
//     (test/acceptance/invocation_log_cli_rows_test.go).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// unknownRootName is a root command recall does not have.
	unknownRootName = "nosuchgroup"
	// unknownSubName is a subcommand no recall group has.
	unknownSubName = "nosuchsub"
	// callerVarName is a --principal-env variable name; names are kept.
	callerVarName = "NO_SUCH_CALLER_VAR"
	// printedText stands for the printed message in the direct table.
	printedText = "printed message"
)

// topicName is recall's Topic group name.
var topicName = testkit.TopicGroupCommand()[0]

// unknownCommandText is cobra's unknown-command wording, which the fixed
// form reuses.
func unknownCommandText(name, path string) string {
	return fmt.Sprintf("unknown command %q for %q", name, path)
}

// resolvedFor returns the command cobra's resolver settles on for args in a
// freshly built recall tree, as ExecuteC does before it runs anything.
func resolvedFor(t *testing.T, args []string) *cobra.Command {
	t.Helper()
	root, _, _ := buildRootCmd(io.Discard, io.Discard)
	cmd, _, _ := root.Find(args)
	if cmd == nil {
		t.Fatalf("Find(%q) resolved no command", args)
	}
	return cmd
}

// TestRejectionRowInput pins rejectionRowInput's answer per argv over the
// real command tree. printedText stands for the printed message, so each
// case shows whether the printed text or the fixed form is recorded.
func TestRejectionRowInput(t *testing.T) {
	const n, s = unknownRootName, unknownSubName
	ph := core.CallerPlaceholder
	owner := testkit.ContractPosterID
	cases := []struct {
		name      string
		args      []string
		flagError bool
		wantArgs  []string
		wantText  string
	}{
		// Unknown root command: argv up to and including it.
		{"root_alone", []string{n}, false, []string{n}, printedText},
		{"root_then_tokens", []string{n, "x", "--y", "--", "z"}, false, []string{n}, printedText},
		{"root_after_state_dir_bare", []string{"--state-dir", "/a", n, "x"}, false, []string{"--state-dir", "/a", n}, printedText},
		{"root_after_state_dir_equals", []string{"--state-dir=/a", n, "x"}, false, []string{"--state-dir=/a", n}, printedText},
		{"root_after_principal_bare_redacted", []string{"--principal", owner, n, "x"}, false, []string{"--principal", ph, n}, printedText},
		{"root_after_principal_equals_redacted", []string{"--principal=" + owner, n, "x"}, false, []string{"--principal=" + ph, n}, printedText},
		{"root_after_principal_env_name_kept", []string{"--principal-env", callerVarName, n, "x"}, false, []string{"--principal-env", callerVarName, n}, printedText},
		// A flag's value is never read as the name, even when it is one.
		{"principal_value_spelled_as_command", []string{"--principal", "query", n, "x"}, false, []string{"--principal", ph, n}, printedText},
		{"state_dir_value_spelled_as_command", []string{"--state-dir", "status", n, "x"}, false, []string{"--state-dir", "status", n}, printedText},
		// An undefined flag takes a value too: a two-character shorthand
		// or a `--name` without `=`; a longer cluster or `=` form does not.
		{"undefined_shorthand_takes_value", []string{"-q", n, "x", "y"}, false, []string{"-q", n, "x"}, printedText},
		{"shorthand_cluster_takes_no_value", []string{"-qz", n, "x"}, false, []string{"-qz", n}, printedText},
		{"undefined_equals_flag_takes_no_value", []string{"--no-such=v", n, "x"}, false, []string{"--no-such=v", n}, printedText},
		// A value-taking flag with at most one token after it ends the
		// reading: no name, so the whole redacted argv.
		{"flag_with_last_token_as_value", []string{"--principal", n}, false, []string{"--principal", ph}, printedText},
		// An empty token is never a name; `--` ends the reading.
		{"empty_token_skipped", []string{"", n, "x"}, false, []string{"", n}, printedText},
		{"double_dash_before_name", []string{"--", n, "x"}, false, []string{"--", n, "x"}, printedText},
		// Unknown subcommand of a group. recall has no group under a group
		// since `ingest slack` was removed (b.u26), so a group that does not
		// run (conversation) stands in for it.
		{"secrets_unknown_sub", []string{"secrets", s, "x"}, false, []string{"secrets", s}, printedText},
		{"supervise_unknown_sub", []string{"supervise", s, "x"}, false, []string{"supervise", s}, printedText},
		{"non_runnable_group_unknown_sub", []string{"conversation", s, "x"}, false, []string{"conversation", s}, printedText},
		{"group_flag_before_sub", []string{"--state-dir", "/a", "poster", s, "x"}, false, []string{"--state-dir", "/a", "poster", s}, printedText},
		// A runnable group (secrets, supervise) with no flag error: the name
		// is pflag's first positional. After `--` the next token is the
		// name, so the `--` is kept; "" and "-" are names.
		{"secrets_double_dash_then_sub", []string{"secrets", "--", s, "x", "y"}, false, []string{"secrets", "--", s}, printedText},
		{"supervise_double_dash_then_sub", []string{"supervise", "--", s, "x"}, false, []string{"supervise", "--", s}, printedText},
		{"supervise_empty_token_is_name", []string{"supervise", "", s, "x"}, false, []string{"supervise", ""}, printedText},
		{"supervise_dash_is_name", []string{"supervise", "-", "x"}, false, []string{"supervise", "-"}, printedText},
		{"supervise_double_dash_no_name_whole_argv", []string{"supervise", "--"}, false, []string{"supervise", "--"}, printedText},
		{"root_flag_before_group_then_double_dash", []string{"--state-dir", "/a", "supervise", "--", s, "x"}, false, []string{"--state-dir", "/a", "supervise", "--", s}, printedText},
		// Root persistent flags after the group, in both forms, read as
		// pflag reads them: `=` takes no further token, the bare form takes
		// the next one, and --principal's value is redacted.
		{"group_state_dir_equals_then_double_dash", []string{"supervise", "--state-dir=/a", "--", s, "x"}, false, []string{"supervise", "--state-dir=/a", "--", s}, printedText},
		{"group_state_dir_bare_then_double_dash", []string{"supervise", "--state-dir", "/a", "--", s, "x"}, false, []string{"supervise", "--state-dir", "/a", "--", s}, printedText},
		{"group_principal_then_double_dash_redacted", []string{"secrets", "--principal", owner, "--", s, "x"}, false, []string{"secrets", "--principal", ph, "--", s}, printedText},
		{"group_state_dir_value_spelled_as_dash", []string{"supervise", "--state-dir", "--", s, "x"}, false, []string{"supervise", "--state-dir", "--", s}, printedText},
		// A flag error under a runnable group: the resolver's reading and
		// the fixed form, as before.
		{"flag_error_runnable_group", []string{"supervise", s, "x", "--y"}, true, []string{"supervise", s}, unknownCommandText(s, "recall supervise")},
		{"flag_error_runnable_group_undefined_flag_takes_double_dash", []string{"secrets", "--y", "--", s, "x"}, true, []string{"secrets", "--y", "--", s}, unknownCommandText(s, "recall secrets")},
		// A flag error with an unknown name: the fixed form, never the
		// printed text.
		{"flag_error_root", []string{n, "x", "--y"}, true, []string{n}, unknownCommandText(n, "recall")},
		{"flag_error_group", []string{"poster", s, "x", "--y"}, true, []string{"poster", s}, unknownCommandText(s, "recall poster")},
		{"flag_error_non_runnable_group", []string{"conversation", s, "x", "--y"}, true, []string{"conversation", s}, unknownCommandText(s, "recall conversation")},
		// No unknown name: whole redacted argv, printed text, flag error
		// or not.
		{"leaf_extra_argument", []string{"status", "x", "y"}, false, []string{"status", "x", "y"}, printedText},
		{"nested_leaf_extra_argument", []string{"supervise", "run", "x"}, false, []string{"supervise", "run", "x"}, printedText},
		{"known_leaf_flag_error", []string{"query", "--y", "x"}, true, []string{"query", "--y", "x"}, printedText},
		{"known_leaf_principal_redacted", []string{"--principal", owner, "status", "x"}, false, []string{"--principal", ph, "status", "x"}, printedText},
		{"group_no_name", []string{"poster", "--y"}, true, []string{"poster", "--y"}, printedText},
		{"empty_argv", []string{}, false, []string{}, printedText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotArgs, gotText := rejectionRowInput(tc.args, resolvedFor(t, tc.args), tc.flagError, printedText)
			if !slices.Equal(gotArgs, tc.wantArgs) || gotText != tc.wantText {
				t.Errorf("rejectionRowInput(%q, flagError=%v) = (%q, %q), want (%q, %q)",
					tc.args, tc.flagError, gotArgs, gotText, tc.wantArgs, tc.wantText)
			}
		})
	}
}

// TestRejectionRowInput_GroupFlags pins how a group's own flags are read,
// on a small tree of its own (no recall group defines a flag): a flag
// with a no-option default (a bool) takes no value, so the next token is
// the name; cobra's help flag, though it has one, takes a value, as the
// resolver reads it before cobra adds the flag.
func TestRejectionRowInput_GroupFlags(t *testing.T) {
	newTree := func() *cobra.Command {
		root := &cobra.Command{Use: "tool"}
		grp := &cobra.Command{Use: "grp"}
		grp.Flags().Bool("all", false, "a bool flag")
		grp.Flags().String("name", "", "a string flag")
		grp.InitDefaultHelpFlag()
		grp.AddCommand(&cobra.Command{Use: "known", Run: func(*cobra.Command, []string) {}})
		root.AddCommand(grp)
		return root
	}
	cases := []struct {
		name     string
		args     []string
		wantArgs []string
	}{
		{"bool_flag_takes_no_value", []string{"grp", "--all", "x", "y"}, []string{"grp", "--all", "x"}},
		{"string_flag_takes_value", []string{"grp", "--name", "x", "y", "z"}, []string{"grp", "--name", "x", "y"}},
		{"help_flag_takes_value", []string{"grp", "--help", "x", "y", "z"}, []string{"grp", "--help", "x", "y"}},
		{"help_shorthand_takes_value", []string{"grp", "-h", "x", "y", "z"}, []string{"grp", "-h", "x", "y"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd, _, _ := newTree().Find(tc.args)
			if cmd == nil || cmd.Name() != "grp" {
				t.Fatalf("Find(%q) resolved %v, want grp", tc.args, cmd)
			}
			gotArgs, gotText := rejectionRowInput(tc.args, cmd, false, printedText)
			if !slices.Equal(gotArgs, tc.wantArgs) || gotText != printedText {
				t.Errorf("rejectionRowInput(%q) = (%q, %q), want (%q, %q)",
					tc.args, gotArgs, gotText, tc.wantArgs, printedText)
			}
		})
	}
}

// TestRejectionRowInput_RunnableGroupFlags pins how a runnable group's
// tokens are read with no flag error, on a small tree of its own: recall's
// runnable groups define no flag, and its persistent flags have neither a
// shorthand nor a bool. The unknown name is pflag's first positional, so
// each token is read as pflag reads it: a shorthand cluster one letter at
// a time, `=` forms taking no further token, persistent flags found up the
// parent chain, an undefined help flag read as cobra's bool, and
// DisableFlagParsing making every token positional. A token the parse
// would reject (an undefined flag, bad syntax, a missing value) falls back
// to the resolver's reading.
func TestRejectionRowInput_RunnableGroupFlags(t *testing.T) {
	// newTree returns a fresh tree and its two runnable groups. The groups
	// are used as built, never resolved with Find first, so a persistent
	// flag is still only in its parent's set, as before cobra runs them.
	newTree := func() (root, rgrp, dgrp *cobra.Command) {
		run := func(*cobra.Command, []string) {}
		root = &cobra.Command{Use: "tool"}
		root.PersistentFlags().StringP("dir", "d", "", "a persistent string flag")
		root.PersistentFlags().BoolP("verbose", "v", false, "a persistent bool flag")
		rgrp = &cobra.Command{Use: "rgrp", Run: run}
		rgrp.Flags().BoolP("all", "a", false, "a bool flag")
		rgrp.Flags().BoolP("brief", "b", false, "a bool flag")
		rgrp.Flags().StringP("name", "n", "", "a string flag")
		rgrp.AddCommand(&cobra.Command{Use: "known", Run: run})
		dgrp = &cobra.Command{Use: "dgrp", Run: run, DisableFlagParsing: true}
		dgrp.Flags().BoolP("all", "a", false, "a bool flag")
		dgrp.AddCommand(&cobra.Command{Use: "known", Run: run})
		root.AddCommand(rgrp, dgrp)
		return root, rgrp, dgrp
	}
	cases := []struct {
		name     string
		args     []string
		wantArgs []string
	}{
		{"double_dash_then_name", []string{"rgrp", "--", "x", "y"}, []string{"rgrp", "--", "x"}},
		{"empty_token_is_name", []string{"rgrp", "", "x"}, []string{"rgrp", ""}},
		{"dash_is_name", []string{"rgrp", "-", "x"}, []string{"rgrp", "-"}},
		{"string_flag_takes_double_dash_as_value", []string{"rgrp", "--name", "--", "x", "y"}, []string{"rgrp", "--name", "--", "x"}},
		{"long_equals_then_double_dash", []string{"rgrp", "--name=v", "--", "x", "y"}, []string{"rgrp", "--name=v", "--", "x"}},
		{"cluster_last_letter_takes_next", []string{"rgrp", "-an", "x", "y", "z"}, []string{"rgrp", "-an", "x", "y"}},
		{"cluster_bools_then_double_dash", []string{"rgrp", "-ab", "--", "x", "y"}, []string{"rgrp", "-ab", "--", "x"}},
		{"cluster_letter_takes_rest_as_value", []string{"rgrp", "-nab", "--", "x", "y"}, []string{"rgrp", "-nab", "--", "x"}},
		{"shorthand_equals_takes_no_more", []string{"rgrp", "-n=v", "--", "x", "y"}, []string{"rgrp", "-n=v", "--", "x"}},
		{"cluster_ending_in_equals_value", []string{"rgrp", "-bn=v", "--", "x", "y"}, []string{"rgrp", "-bn=v", "--", "x"}},
		{"persistent_bool_shorthand_from_parent", []string{"rgrp", "-v", "x", "y"}, []string{"rgrp", "-v", "x"}},
		{"persistent_cluster_from_parent", []string{"rgrp", "-vd", "v", "x", "y"}, []string{"rgrp", "-vd", "v", "x"}},
		{"undefined_help_reads_as_bool", []string{"rgrp", "--help", "x", "y"}, []string{"rgrp", "--help", "x"}},
		{"undefined_help_shorthand_reads_as_bool", []string{"rgrp", "-h", "x", "y"}, []string{"rgrp", "-h", "x"}},
		{"test_dot_cluster_skipped", []string{"rgrp", "-test.v", "--", "x", "y"}, []string{"rgrp", "-test.v", "--", "x"}},
		{"disable_flag_parsing_first_token", []string{"dgrp", "--all", "x"}, []string{"dgrp", "--all"}},
		// Fallback: the resolver's reading, as before.
		{"fallback_undefined_long_flag", []string{"rgrp", "--nope", "--", "x", "y"}, []string{"rgrp", "--nope", "--", "x"}},
		{"fallback_undefined_letter_in_cluster", []string{"rgrp", "-az", "x", "y"}, []string{"rgrp", "-az", "x"}},
		{"fallback_bad_flag_syntax", []string{"rgrp", "--=v", "x", "y"}, []string{"rgrp", "--=v", "x"}},
		{"fallback_missing_value", []string{"rgrp", "-an"}, []string{"rgrp", "-an"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, rgrp, dgrp := newTree()
			cmd := rgrp
			if tc.args[0] == dgrp.Name() {
				cmd = dgrp
			}
			findRoot, _, _ := newTree()
			if found, _, _ := findRoot.Find(tc.args); found == nil || found.Name() != cmd.Name() {
				t.Fatalf("Find(%q) resolved %v, want %s", tc.args, found, cmd.Name())
			}
			gotArgs, gotText := rejectionRowInput(tc.args, cmd, false, printedText)
			if !slices.Equal(gotArgs, tc.wantArgs) || gotText != printedText {
				t.Errorf("rejectionRowInput(%q) = (%q, %q), want (%q, %q)",
					tc.args, gotArgs, gotText, tc.wantArgs, printedText)
			}
		})
	}
}

// Markers in a TestRejectionRow_UnknownName case's argv, expected raw
// input and expected error text. Each subtest replaces them (anywhere in a
// token) with its own state directory and run-time tokens.
const (
	markStateDir = "<state-dir>"
	markA        = "<token-a>"
	markB        = "<token-b>"
	markC        = "<token-c>"
)

// runToken returns a token no fixture or recall name can contain.
func runToken(t *testing.T) string {
	t.Helper()
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("generate run-time token: %v", err)
	}
	return "tok" + hex.EncodeToString(b)
}

// rowsIn returns the invocation_log rows in dir, or nil when dir does not
// exist (nothing was recorded there).
func rowsIn(t *testing.T, dir string) []testkit.InvocationLogEntry {
	t.Helper()
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), dir)
	if err != nil {
		t.Fatalf("read invocation_log in %s: %v", dir, err)
	}
	return rows
}

// TestRejectionRow_UnknownName drives Execute in process for each case and
// reads the row it records. RECALL_STATE_DIR names a test-owned directory;
// a case whose argv holds --state-dir expects its row only in the flag's
// directory, and nothing in RECALL_STATE_DIR's, wherever the flag stands.
func TestRejectionRow_UnknownName(t *testing.T) {
	const n, s = unknownRootName, unknownSubName
	ph := core.CallerPlaceholder
	owner := testkit.ContractPosterID
	cases := []struct {
		name string
		args []string
		// noRow: the invocation writes no row anywhere; wantCode is its
		// exit code. Every other case exits 1.
		noRow    bool
		wantCode int
		wantRaw  []string
		wantText string
		// fixed: wantText is the fixed form, which must differ from the
		// printed message; otherwise the two are equal.
		fixed bool
		// class is the expected class; "" means cli_parse.
		class core.RejectionClass
		// absent lists the markers whose tokens must reach neither column.
		absent []string
	}{
		// --- Unknown root command: the name only ---
		{
			name:     "root/alone",
			args:     []string{n},
			wantRaw:  []string{n},
			wantText: unknownCommandText(n, "recall"),
		},
		{
			name:     "root/then_positionals_flags_and_double_dash",
			args:     []string{n, markA, "--" + markB, "--", markC},
			wantRaw:  []string{n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA, markB, markC},
		},
		{
			name:     "root/after_state_dir_bare",
			args:     []string{"--state-dir", markStateDir, n, markA},
			wantRaw:  []string{"--state-dir", markStateDir, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			name:     "root/after_state_dir_equals",
			args:     []string{"--state-dir=" + markStateDir, n, markA},
			wantRaw:  []string{"--state-dir=" + markStateDir, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			name:     "root/after_principal_bare_redacted",
			args:     []string{"--principal", owner, n, markA},
			wantRaw:  []string{"--principal", ph, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			name:     "root/after_principal_equals_redacted",
			args:     []string{"--principal=" + owner, n, markA},
			wantRaw:  []string{"--principal=" + ph, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			name:     "root/after_principal_env_name_kept",
			args:     []string{"--principal-env", callerVarName, n, markA},
			wantRaw:  []string{"--principal-env", callerVarName, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			// The --principal value spells a command name: redacted, and
			// the cut is at the real unknown name after it.
			name:     "root/principal_value_spelled_as_command",
			args:     []string{"--principal", "query", n, markA},
			wantRaw:  []string{"--principal", ph, n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			// --principal and --state-dir after the name are not recorded,
			// yet the row lands where that --state-dir points.
			name:     "root/principal_and_state_dir_after_name",
			args:     []string{n, markA, "--principal", owner, "--state-dir", markStateDir},
			wantRaw:  []string{n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		{
			name:     "root/state_dir_equals_after_name",
			args:     []string{n, markA, "--state-dir=" + markStateDir},
			wantRaw:  []string{n},
			wantText: unknownCommandText(n, "recall"),
			absent:   []string{markA},
		},
		// --- topic ---
		{
			// The Topic group's keep-rule cuts after the unknown subcommand
			// and replaces the name with the placeholder (rejection_topic_test.go
			// owns the rest of its rules); the printed text is the one recorded.
			name:     "topic/unknown_subcommand_name_replaced",
			args:     []string{topicName, markA, markB},
			wantRaw:  []string{topicName, ph},
			wantText: topicName + ": unknown subcommand (want one of: " + testkit.TopicCommand(testkit.TopicOpUsage)[1] + ")",
			absent:   []string{markA, markB},
		},
		// --- Runnable groups: the group and the name, printed text ---
		{
			name:     "group/secrets_unknown_subcommand",
			args:     []string{"secrets", s, markA, markB},
			wantRaw:  []string{"secrets", s},
			wantText: unknownCommandText(s, "recall secrets"),
			absent:   []string{markA, markB},
		},
		{
			name:     "group/supervise_unknown_subcommand",
			args:     []string{"supervise", s, markA, markB},
			wantRaw:  []string{"supervise", s},
			wantText: unknownCommandText(s, "recall supervise"),
			absent:   []string{markA, markB},
		},
		{
			// After `--` the next token is the name; the `--` is kept.
			name:     "group/secrets_double_dash_then_name",
			args:     []string{"secrets", "--", s, markA, markB},
			wantRaw:  []string{"secrets", "--", s},
			wantText: unknownCommandText(s, "recall secrets"),
			absent:   []string{markA, markB},
		},
		{
			// "-" is a positional, so it is the name.
			name:     "group/supervise_dash_is_the_name",
			args:     []string{"supervise", "-", markA},
			wantRaw:  []string{"supervise", "-"},
			wantText: unknownCommandText("-", "recall supervise"),
			absent:   []string{markA},
		},
		{
			name:     "group/root_state_dir_before_group_then_double_dash",
			args:     []string{"--state-dir", markStateDir, "supervise", "--", s, markA, markB},
			wantRaw:  []string{"--state-dir", markStateDir, "supervise", "--", s},
			wantText: unknownCommandText(s, "recall supervise"),
			absent:   []string{markA, markB},
		},
		{
			// A persistent flag's `=` form after the group takes no further
			// token.
			name:     "group/state_dir_equals_after_group_then_double_dash",
			args:     []string{"supervise", "--state-dir=" + markStateDir, "--", s, markA},
			wantRaw:  []string{"supervise", "--state-dir=" + markStateDir, "--", s},
			wantText: unknownCommandText(s, "recall supervise"),
			absent:   []string{markA},
		},
		// --- Flag error after an unknown name: the fixed form ---
		{
			// A flag error under a runnable group: the resolver's reading,
			// as before.
			name:     "flag_error/supervise",
			args:     []string{"supervise", s, markA, "--" + markB},
			wantRaw:  []string{"supervise", s},
			wantText: unknownCommandText(s, "recall supervise"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		{
			name:     "flag_error/poster",
			args:     []string{"poster", s, markA, "--" + markB},
			wantRaw:  []string{"poster", s},
			wantText: unknownCommandText(s, "recall poster"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		{
			name:     "flag_error/conversation",
			args:     []string{"conversation", s, markA, "--" + markB},
			wantRaw:  []string{"conversation", s},
			wantText: unknownCommandText(s, "recall conversation"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		{
			name:     "flag_error/secrets",
			args:     []string{"secrets", s, markA, "--" + markB},
			wantRaw:  []string{"secrets", s},
			wantText: unknownCommandText(s, "recall secrets"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		{
			// pflag quotes the whole shorthand cluster, token included.
			name:     "flag_error/shorthand_cluster",
			args:     []string{"poster", s, markA, "-z" + markB},
			wantRaw:  []string{"poster", s},
			wantText: unknownCommandText(s, "recall poster"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		{
			name:     "flag_error/after_state_dir",
			args:     []string{"--state-dir", markStateDir, "poster", s, markA, "--" + markB},
			wantRaw:  []string{"--state-dir", markStateDir, "poster", s},
			wantText: unknownCommandText(s, "recall poster"),
			fixed:    true,
			absent:   []string{markA, markB},
		},
		// --- No row ---
		{
			// A stray name under a non-runnable group with no flag error
			// prints help and exits 0.
			name:     "no_row/non_runnable_group_unknown_subcommand",
			args:     []string{"poster", s, markA},
			noRow:    true,
			wantCode: 0,
		},
		{
			// `--` before any command name: help, exit 0.
			name:     "no_row/double_dash_before_name",
			args:     []string{"--", n, markA},
			noRow:    true,
			wantCode: 0,
		},
		// --- Accepted edge cases: argv as the resolver read it ---
		{
			// --help takes `n` as its value, so markA is the unknown name.
			name:     "edge/help_flag_before_name",
			args:     []string{"--help", n, markA, markB},
			wantRaw:  []string{"--help", n, markA},
			wantText: unknownCommandText(markA, "recall"),
			absent:   []string{markB},
		},
		{
			// An undefined flag takes `n` as its value, which is kept.
			name:     "edge/undefined_flag_before_name",
			args:     []string{"--no-such-flag", n, markA, markB},
			wantRaw:  []string{"--no-such-flag", n, markA},
			wantText: unknownCommandText(markA, "recall"),
			absent:   []string{markB},
		},
		{
			// Nothing left after the flag's value: no unknown name, so the
			// whole argv and pflag's message.
			name:     "edge/undefined_flag_then_name_only",
			args:     []string{"--no-such-flag", n},
			wantRaw:  []string{"--no-such-flag", n},
			wantText: "unknown flag: --no-such-flag",
		},
		{
			// Edge cases 4 and 5, superseded by the PM finding: under a
			// runnable group the name is pflag's first positional, the token
			// after `--`, so the `--` is kept and the cut is after markA.
			name:     "edge/supervise_double_dash_cut_after_name",
			args:     []string{"supervise", "--", markA, markB},
			wantRaw:  []string{"supervise", "--", markA},
			wantText: unknownCommandText(markA, "recall supervise"),
			absent:   []string{markB},
		},
		{
			// The empty token is pflag's first positional: it is the name.
			name:     "edge/supervise_empty_token_is_the_name",
			args:     []string{"supervise", "", markA, markB},
			wantRaw:  []string{"supervise", ""},
			wantText: unknownCommandText("", "recall supervise"),
			absent:   []string{markA, markB},
		},
		{
			// --help takes markA as its value: no unknown name.
			name:     "edge/poster_help_before_name_not_cut",
			args:     []string{"poster", "--help", markA, "--" + markB},
			wantRaw:  []string{"poster", "--help", markA, "--" + markB},
			wantText: "unknown flag: --" + markB,
		},
		// --- Controls: the whole redacted argv and the printed text ---
		{
			name:     "control/status_extra_argument",
			args:     []string{"status", markA},
			wantRaw:  []string{"status", markA},
			wantText: unknownCommandText(markA, "recall status"),
		},
		{
			name:     "control/supervise_run_extra_argument",
			args:     []string{"supervise", "run", markA},
			wantRaw:  []string{"supervise", "run", markA},
			wantText: unknownCommandText(markA, "recall supervise run"),
		},
		{
			name:     "control/leaf_extra_argument_principal_redacted",
			args:     []string{"--principal", owner, "status", markA},
			wantRaw:  []string{"--principal", ph, "status", markA},
			wantText: unknownCommandText(markA, "recall status"),
		},
		{
			name:     "control/query_too_many_positionals",
			args:     []string{"query", markA, markB},
			wantRaw:  []string{"query", markA, markB},
			wantText: "accepts at most 1 arg(s), received 2",
		},
		{
			name:     "control/query_unknown_flag",
			args:     []string{"query", "--" + markA},
			wantRaw:  []string{"query", "--" + markA},
			wantText: "unknown flag: --" + markA,
		},
		{
			name:     "control/query_missing_flag_value",
			args:     []string{"query", "--k"},
			wantRaw:  []string{"query", "--k"},
			wantText: "flag needs an argument: --k",
		},
		{
			name:     "control/query_bad_flag_value",
			args:     []string{"query", "--k", markA},
			wantRaw:  []string{"query", "--k", markA},
			wantText: fmt.Sprintf("invalid argument %q for \"--k\" flag: strconv.ParseInt: parsing %q: invalid syntax", markA, markA),
		},
		{
			name:     "control/cli_validation",
			args:     []string{"query", "--k", "0"},
			wantRaw:  []string{"query", "--k", "0"},
			wantText: "--k: must be >= 1 (got 0)",
			class:    core.RejectionCLIValidation,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			envDir := filepath.Join(t.TempDir(), "env-state")
			flagDir := filepath.Join(t.TempDir(), "flag-state")
			t.Setenv(config.StateDirEnvVar, envDir)
			tokens := map[string]string{markA: runToken(t), markB: runToken(t), markC: runToken(t)}
			subst := func(in []string) []string {
				out := make([]string, len(in))
				for i, a := range in {
					a = strings.ReplaceAll(a, markStateDir, flagDir)
					for m, tok := range tokens {
						a = strings.ReplaceAll(a, m, tok)
					}
					out[i] = a
				}
				return out
			}
			args := subst(tc.args)
			flagGiven := slices.ContainsFunc(tc.args, func(a string) bool { return strings.Contains(a, markStateDir) })

			code, _, stderr := run(t, args...)

			if tc.noRow {
				if code != tc.wantCode {
					t.Fatalf("exit %d, want %d (stderr %q)", code, tc.wantCode, stderr)
				}
				for _, dir := range []string{envDir, flagDir} {
					if rows := rowsIn(t, dir); len(rows) != 0 {
						t.Fatalf("%d rows in %s, want none: %+v", len(rows), dir, rows)
					}
				}
				return
			}
			if code != 1 {
				t.Fatalf("exit %d, want 1 (stderr %q)", code, stderr)
			}
			rowDir, otherDir := envDir, flagDir
			if flagGiven {
				rowDir, otherDir = flagDir, envDir
			}
			if rows := rowsIn(t, otherDir); len(rows) != 0 {
				t.Fatalf("%d rows in %s, want none there: %+v", len(rows), otherDir, rows)
			}
			rows := rowsIn(t, rowDir)
			if len(rows) != 1 {
				t.Fatalf("%d rows in %s, want 1: %+v", len(rows), rowDir, rows)
			}
			row := rows[0]

			wantRaw, _ := json.Marshal(subst(tc.wantRaw))
			if row.RawInput != string(wantRaw) {
				t.Errorf("raw_input = %s, want %s", row.RawInput, wantRaw)
			}
			wantClass := tc.class
			if wantClass == "" {
				wantClass = core.RejectionCLIParse
			}
			if row.RejectionClass != wantClass {
				t.Errorf("rejection_class = %q, want %q", row.RejectionClass, wantClass)
			}
			if row.Surface != core.SurfaceCLI {
				t.Errorf("surface = %q, want %q", row.Surface, core.SurfaceCLI)
			}
			if row.ToolName.Valid {
				t.Errorf("tool_name = %q, want NULL", row.ToolName.String)
			}
			wantText := subst([]string{tc.wantText})[0]
			if row.ErrorText != wantText {
				t.Errorf("error_text = %q, want %q", row.ErrorText, wantText)
			}
			first, _, _ := strings.Cut(stderr, "\n")
			printed, ok := strings.CutPrefix(first, "recall: ")
			if !ok {
				t.Fatalf("stderr does not open with the recall: line: %q", stderr)
			}
			if tc.fixed && row.ErrorText == printed {
				t.Errorf("error_text %q equals the printed message; want the fixed form", row.ErrorText)
			}
			if !tc.fixed && row.ErrorText != printed {
				t.Errorf("error_text %q differs from the printed message %q", row.ErrorText, printed)
			}
			for _, m := range tc.absent {
				tok := tokens[m]
				if strings.Contains(row.RawInput, tok) || strings.Contains(row.ErrorText, tok) {
					t.Errorf("a token typed after the name (%s) reached the row: raw_input=%s error_text=%q", m, row.RawInput, row.ErrorText)
				}
			}
		})
	}
}
