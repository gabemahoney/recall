package main

// The refusal of a --state-dir given with no usable value (statedirflag.go;
// driven in process through Execute.
//
// Every run of the wired tree sits in a hermetic tree (isolateSDF): HOME,
// so the default state directory, the working directory and the
// RECALL_STATE_DIR path all sit under one root, and a snapshot of that
// root shows anything a run created at the default, at RECALL_STATE_DIR
// or below the working directory (where a whitespace-only value would
// resolve). Each such case runs in two legs, RECALL_STATE_DIR unset and
// set to a path that does not exist yet. The Run-only case runs a
// synthetic tree whose bodies touch nothing.
//
// Covered:
//   - every runnable command outside `supervise` (query, fetch, annotate,
//     status, serve, mcp-stdio, the poster and conversation leaves,
//     secrets check-exposure, topic usage, the hidden install
//     helper, and the secrets, install and topic groups, whose body
//     prints help), given --state-dir empty (an empty argument or the `=` form),
//     spaces only or a tab, before or after the command: exit 1, exactly
//     the errStateDirFlagEmpty line on stderr, nothing on stdout
//     (os.Stdout included, which the mcp-stdio transport binds), and
//     nothing created anywhere in the tree, so no state directory, no
//     database and no invocation-log row;
//   - that table covers the wired tree: every runnable command outside
//     `supervise` has a row, and every other command (bare recall and the
//     poster and conversation groups, which have no
//     body) has a row of the help table, so a command added later fails
//     here until it is covered;
//   - those commands with no body run nothing, so they print the same
//     help with an empty --state-dir as without it, exit 0 and write
//     nothing;
//   - a Run-only command (none in the wired tree today) is checked too:
//     refused without running its body, and run when given a value.
//
// Not here: supervise's own refusal of the flag whatever its value
// (supervise_test.go, TestSupervise_StateDirFlagRefused), the precedence
// of a non-empty flag over RECALL_STATE_DIR and the default (main_test.go,
// internal/config config_test.go), the choice of a rejection row's state
// directory per argv and parse shape, an empty or whitespace-only value
// included (rejection_state_dir_test.go), and the real binary's rejection
// rows (test/acceptance/invocation_log_cli_rows_test.go).

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// envSDF is one run's hermetic tree (see the file comment): the default
// state directory, RECALL_STATE_DIR when set (a path not created yet) and
// the working directory all sit below root.
type envSDF struct {
	root string
}

// legsSDF are the two environment legs: RECALL_STATE_DIR unset, so a
// fallback would land at the default, and set.
var legsSDF = []struct {
	name   string
	envSet bool
}{
	{"state dir env unset", false},
	{"state dir env set", true},
}

// isolateSDF is isolate (the sidecar endpoints stay on TestMain's closed
// pin) with HOME and the working directory moved under a fresh root, and
// RECALL_STATE_DIR pointed under it when envSet.
func isolateSDF(t *testing.T, envSet bool) envSDF {
	t.Helper()
	isolate(t)
	root := t.TempDir()
	home, cwd := filepath.Join(root, "home"), filepath.Join(root, "cwd")
	for _, d := range []string{home, cwd} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatalf("test-setup: %v", err)
		}
	}
	t.Setenv("HOME", home)
	t.Chdir(cwd)
	def, err := config.DefaultStateDir()
	if err != nil || !strings.HasPrefix(def, home+string(filepath.Separator)) {
		t.Fatalf("test-setup: default state dir %q (err %v) is not below HOME %q", def, err, home)
	}
	if envSet {
		t.Setenv(config.StateDirEnvVar, filepath.Join(root, "env-state"))
	}
	return envSDF{root: root}
}

// assertUnchanged fails if anything was created, removed or changed under
// the root before this flag validation.
func (e envSDF) assertUnchanged(t *testing.T, before testkit.DirSnapshot) {
	t.Helper()
	if diffs := before.Diff(testkit.SnapshotDir(t, e.root)); len(diffs) > 0 {
		t.Errorf("the run wrote under HOME, RECALL_STATE_DIR or the working directory:\n  %s", strings.Join(diffs, "\n  "))
	}
}

// emptyValuesSDF are the --state-dir argv fragments with no usable value.
var emptyValuesSDF = []struct {
	name string
	flag []string
}{
	{"empty argument", []string{"--" + stateDirFlagName, ""}},
	{"= form, empty", []string{"--" + stateDirFlagName + "="}},
	{"spaces", []string{"--" + stateDirFlagName, "   "}},
	{"tab", []string{"--" + stateDirFlagName, "\t"}},
	{"= form, spaces and a tab", []string{"--" + stateDirFlagName + "= \t "}},
}

// commandSDF is one command of the refusal table.
type commandSDF struct {
	name string
	args []string
	// setup, when set, runs before the command.
	setup func(t *testing.T)
}

// commandsSDF are the runnable commands outside `supervise`, as argv; the
// tree walk (TestStateDirFlag_TablesCoverTheTree) keeps the list whole.
// port is a loopback port nothing listens on. mcp-stdio runs with stdin at
// EOF (runBridgeAtEOF), so even a bridge that got past the check would
// exit at once without dialling. serve carries a tripwire: an invalid
// connector base URL, which serve checks right after resolving its state
// directory, so a serve that got past the check fails there rather than
// start serving.
func commandsSDF(port int) []commandSDF {
	portArg := strconv.Itoa(port)
	return []commandSDF{
		{name: "query", args: []string{"query"}},
		{name: "fetch", args: []string{"fetch", "1"}},
		{name: "annotate", args: []string{"annotate", "1", "--tag", "sdf"}},
		{name: "status", args: []string{"status"}},
		{name: "serve", args: []string{"serve", "--mcp-port", portArg}, setup: func(t *testing.T) {
			t.Setenv(config.ConnectorBaseURLEnvVar, "https://example.invalid")
		}},
		{name: "mcp-stdio", args: []string{"mcp-stdio", "--mcp-port", portArg}},
		{name: "poster list", args: []string{"poster", "list"}},
		{name: "poster get", args: []string{"poster", "get", testkit.ContractPosterID}},
		{name: "poster lookup", args: []string{"poster", "lookup", testkit.NameLookupQueryLadder}},
		{name: "poster conversations", args: []string{"poster", "conversations", testkit.ContractPosterID}},
		{name: "conversation members", args: []string{"conversation", "members", testkit.NonexistentConversation}},
		// The secrets and install groups have a body (it prints help), so
		// they are checked like any other runnable command.
		{name: "secrets", args: []string{"secrets"}},
		{name: "secrets check-exposure", args: []string{"secrets", "check-exposure"}},
		{name: "install", args: []string{installGroupCmdName}},
		{name: "install visibility-config", args: []string{installGroupCmdName, installVisibilityCmdName}},
		// The topic group has a body too (it prints help).
		{name: "topic", args: testkit.TopicGroupCommand()},
		{name: "topic usage", args: testkit.TopicCommand(testkit.TopicOpUsage)},
		{name: "topic add", args: testkit.TopicCommand(testkit.TopicOpAdd)},
		{name: "topic remove", args: testkit.TopicCommand(testkit.TopicOpRemove)},
		{name: "topic delete", args: testkit.TopicCommand(testkit.TopicOpDelete)},
		{name: "topic get", args: testkit.TopicCommand(testkit.TopicOpGet)},
		{name: "topic list", args: testkit.TopicCommand(testkit.TopicOpList)},
		{name: "topic owners", args: testkit.TopicCommand(testkit.TopicOpOwners)},
		{name: "topic search", args: testkit.TopicCommand(testkit.TopicOpSearch)},
		{name: "topic alias-add", args: testkit.TopicCommand(testkit.TopicOpAliasAdd)},
		{name: "topic alias-remove", args: testkit.TopicCommand(testkit.TopicOpAliasRemove)},
		{name: "topic merge", args: testkit.TopicCommand(testkit.TopicOpMerge)},
	}
}

// groupsSDF are the commands with no body outside `supervise`, as argv:
// bare recall and the grouping commands. Cobra prints their help without
// running anything, so the check does not apply (statedirflag.go). Bare
// recall's argv is empty, not nil: cobra reads os.Args for nil.
var groupsSDF = []struct {
	name string
	args []string
}{
	{"bare recall", []string{}},
	{"poster", []string{"poster"}},
	{"conversation", []string{"conversation"}},
}

// TestStateDirFlag_EmptyValueRefusedWritingNothing: every command refuses
// a --state-dir given with no usable value, in either position, with the
// one fixed line, and writes nothing anywhere, under either leg.
func TestStateDirFlag_EmptyValueRefusedWritingNothing(t *testing.T) {
	const stable = "--state-dir: empty value"
	if !strings.HasPrefix(errStateDirFlagEmpty.Error(), stable) {
		t.Fatalf("errStateDirFlagEmpty = %q, want it to start %q", errStateDirFlagEmpty, stable)
	}
	wantStderr := "recall: " + errStateDirFlagEmpty.Error() + "\n"
	port := testkit.ReserveClosedPort(t)

	for _, leg := range legsSDF {
		for _, c := range commandsSDF(port) {
			for _, v := range emptyValuesSDF {
				for _, before := range []bool{true, false} {
					name := leg.name + "/" + c.name + "/" + v.name + "/flag after command"
					args := append(append([]string(nil), c.args...), v.flag...)
					if before {
						name = leg.name + "/" + c.name + "/" + v.name + "/flag before command"
						args = append(append([]string(nil), v.flag...), c.args...)
					}
					t.Run(name, func(t *testing.T) {
						e := isolateSDF(t, leg.envSet)
						if c.setup != nil {
							c.setup(t)
						}
						snap := testkit.SnapshotDir(t, e.root)

						got := runBridgeAtEOF(t, args...)
						if got.code != 1 || got.stdout != "" || got.stderr != wantStderr {
							t.Errorf("%q: got exit %d, stdout %q, stderr %q\nwant exit 1, no stdout, stderr %q",
								args, got.code, got.stdout, got.stderr, wantStderr)
						}
						e.assertUnchanged(t, snap)
					})
				}
			}
		}
	}
}

// TestStateDirFlag_TablesCoverTheTree walks the wired tree: every runnable
// command (Run or RunE) outside `supervise` is a row of commandsSDF, and
// every other command a row of groupsSDF. A command added later fails here
// until it has a row, and a group that gains a body (or loses one) must
// move table.
func TestStateDirFlag_TablesCoverTheTree(t *testing.T) {
	root := newRootCmd(nil, nil)
	rows := map[*cobra.Command]string{}
	addRow := func(table, name string, args []string) {
		cmd, _, err := root.Find(args)
		if err != nil {
			t.Fatalf("test-setup: %s row %q (%q) names no command: %v", table, name, args, err)
		}
		if prev, dup := rows[cmd]; dup {
			t.Fatalf("test-setup: %s row %q names %s, already a row of %s", table, name, cmd.CommandPath(), prev)
		}
		rows[cmd] = table
	}
	for _, c := range commandsSDF(0) {
		addRow("commandsSDF", c.name, c.args)
	}
	for _, g := range groupsSDF {
		addRow("groupsSDF", g.name, g.args)
	}

	walkCommandTree(root, func(cmd *cobra.Command) {
		if path := strings.Fields(cmd.CommandPath()); len(path) > 1 && path[1] == "supervise" {
			return
		}
		want := "groupsSDF"
		if cmd.Runnable() {
			want = "commandsSDF"
		}
		switch got := rows[cmd]; got {
		case want:
		case "":
			t.Errorf("%s (runnable: %v) has no row; add one to %s", cmd.CommandPath(), cmd.Runnable(), want)
		default:
			t.Errorf("%s (runnable: %v) is a row of %s; move it to %s", cmd.CommandPath(), cmd.Runnable(), got, want)
		}
	})
}

// TestStateDirFlag_GroupsWithNoBodyPrintHelp: a command with no body runs
// nothing, so an empty --state-dir is not checked there: it prints the
// same help as without the flag, exits 0 and writes nothing.
func TestStateDirFlag_GroupsWithNoBodyPrintHelp(t *testing.T) {
	for _, leg := range legsSDF {
		for _, g := range groupsSDF {
			t.Run(leg.name+"/"+g.name, func(t *testing.T) {
				e := isolateSDF(t, leg.envSet)
				code, wantStdout, stderr := run(t, g.args...)
				if code != 0 || !strings.Contains(wantStdout, "Usage:") || stderr != "" {
					t.Fatalf("test-setup: %q without the flag: exit %d, stdout %q, stderr %q; want 0 and help",
						g.args, code, wantStdout, stderr)
				}
				snap := testkit.SnapshotDir(t, e.root)

				args := append(append([]string(nil), emptyValuesSDF[0].flag...), g.args...)
				code, stdout, stderr := run(t, args...)
				if code != 0 || stdout != wantStdout || stderr != "" {
					t.Errorf("%q: got exit %d, stdout %q, stderr %q\nwant exit 0, the help printed without the flag, no stderr",
						args, code, stdout, stderr)
				}
				e.assertUnchanged(t, snap)
			})
		}
	}
}

// TestInstallStateDirFlagValidation_RunOnlyCommand: a command with only a
// Run body (the wired tree has none today) is checked like a RunE one,
// through installStateDirFlagValidation over a synthetic tree: refused
// with errStateDirFlagEmpty before its body runs, and run when the flag
// carries a value or is absent.
func TestInstallStateDirFlagValidation_RunOnlyCommand(t *testing.T) {
	execute := func(args ...string) (ran bool, err error) {
		flags := &rootFlags{}
		root := &cobra.Command{Use: "root", SilenceErrors: true}
		root.PersistentFlags().StringVar(&flags.stateDir, stateDirFlagName, "", "")
		root.AddCommand(&cobra.Command{Use: "plain", Run: func(*cobra.Command, []string) { ran = true }})
		root.SetOut(new(bytes.Buffer))
		root.SetErr(new(bytes.Buffer))
		installStateDirFlagValidation(root, flags)
		root.SetArgs(args)
		err = root.Execute()
		return ran, err
	}

	for _, v := range emptyValuesSDF {
		t.Run(v.name, func(t *testing.T) {
			ran, err := execute(append([]string{"plain"}, v.flag...)...)
			if !errors.Is(err, errStateDirFlagEmpty) || ran {
				t.Errorf("err %v, body ran %v; want errStateDirFlagEmpty and the body not run", err, ran)
			}
		})
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"value given", []string{"plain", "--" + stateDirFlagName, t.TempDir()}},
		{"flag absent", []string{"plain"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if ran, err := execute(tc.args...); err != nil || !ran {
				t.Errorf("err %v, body ran %v; want nil and the body run", err, ran)
			}
		})
	}
}
