package main

// A --state-dir given with no value is refused (bug b.qsm).
//
// The global --state-dir names the state directory a command reads and
// writes. Absent, the state directory follows recall's precedence
// (RECALL_STATE_DIR, else the documented default; config.ResolveStateDir).
// Given with an empty or whitespace-only value, which is what a script's
// `--state-dir "$DIR"` passes when DIR is unset, the command refuses: the
// caller asked for a state directory and named none, and falling back to
// RECALL_STATE_DIR or the default (possibly a live deployment's) would
// break the isolation callers use the flag for.
//
// # One check for every command
//
// installStateDirFlagValidation wraps the RunE (or Run) of every runnable
// command in the tree with validateStateDirFlag, so a command added later
// is covered with no code at its definition, and no non-root persistent
// pre-run is needed (persistentprerun_guard_test.go). buildRootCmd
// installs it last, so it is the outermost wrapper: it runs after cobra's
// parse and the root PersistentPreRun (the execution-reached marker), and
// before the caller-flag validation (principal.go), the admin gate
// (admingate.go) and the command's own body. Nothing resolves, creates or
// opens a state directory or database before it.
//
// # The refusal
//
// errStateDirFlagEmpty, stamped cli_validation, rendered by the execute
// seam as `recall: --state-dir: empty value; ...` on stderr, exit code 1
// (the CLI's code for every refusal), nothing on stdout. The rejection
// funnel (recordCLIRejection, main.go) writes no invocation-log row for
// it: a row is written only under a usable --state-dir
// (rejectionStateDirFlag), and an empty or whitespace-only value is not
// one, so nothing is written anywhere.
//
// # Not checked
//
//   - `recall supervise …` (stateDirFlagNotAppliedAnnotation): the flag
//     does not apply there, and its actions refuse it whatever its value
//     (supervise.go), so that refusal stays the answer.
//   - Commands with no body (bare `recall` and the grouping commands
//     that set neither Run nor RunE: `poster`, `conversation`, `ingest`,
//     `ingest slack`) and cobra's help and completion commands, which
//     cobra adds at execution, after the wrapping: they print help or a
//     script and resolve no state directory. A grouping command whose
//     body prints help (`secrets`, `install`) is runnable, so it is
//     checked like any other.
//
// internal/config keeps "" meaning "no flag" (config.ResolveStateDir,
// config.StateDirPath) for its own callers: only here, where cobra knows
// whether the flag was given, is an empty value told apart from an absent
// one.

import (
	"errors"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// stateDirFlagNotAppliedAnnotation marks a command (and its subtree) to
// which the global --state-dir does not apply: it refuses the flag
// itself, whatever its value, so validateStateDirFlag leaves it alone.
// Set by the `recall supervise` group.
const stateDirFlagNotAppliedAnnotation = "recall/state-dir-not-applied"

// errStateDirFlagEmpty is the fixed cli_validation text for a --state-dir
// given with an empty or whitespace-only value.
var errStateDirFlagEmpty = errors.New("--" + stateDirFlagName + ": empty value; give a state directory, " +
	"or omit the flag to use " + config.StateDirEnvVar + " or the default")

// installStateDirFlagValidation wraps every runnable command under root
// so validateStateDirFlag runs first. A Run-only command is converted to
// a RunE so it is checked too. Commands with no body (bare root and the
// grouping commands that set neither Run nor RunE) are not wrapped; a
// grouping command whose RunE prints help (`secrets`, `install`) is.
// cobra's lazily-added help and completion commands are not yet in the
// tree.
func installStateDirFlagValidation(root *cobra.Command, flags *rootFlags) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		checkStateDirFlag(cmd, flags)
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root)
}

// checkStateDirFlag puts cmd's body behind validateStateDirFlag when cmd
// is runnable.
func checkStateDirFlag(cmd *cobra.Command, flags *rootFlags) {
	run := cmd.RunE
	if run == nil && cmd.Run != nil {
		plain := cmd.Run
		run = func(c *cobra.Command, args []string) error {
			plain(c, args)
			return nil
		}
		cmd.Run = nil
	}
	if run == nil {
		return
	}
	cmd.RunE = func(c *cobra.Command, args []string) error {
		if err := validateStateDirFlag(c, flags); err != nil {
			// Nothing reaches stdout: cobra would print the usage
			// block there for a RunE error.
			c.SilenceUsage = true
			return err
		}
		return run(c, args)
	}
}

// validateStateDirFlag refuses a --state-dir the invocation gave with no
// usable value (see the file comment). An absent flag, or a command
// carrying stateDirFlagNotAppliedAnnotation, passes.
func validateStateDirFlag(cmd *cobra.Command, flags *rootFlags) error {
	if !cmd.Flags().Changed(stateDirFlagName) || stateDirFlagNotApplied(cmd) {
		return nil
	}
	if stateDirValueEmpty(flags.stateDir) {
		return &rejectionError{class: core.RejectionCLIValidation, err: errStateDirFlagEmpty}
	}
	return nil
}

// stateDirFlagNotApplied reports whether cmd or an ancestor carries
// stateDirFlagNotAppliedAnnotation.
func stateDirFlagNotApplied(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if _, ok := c.Annotations[stateDirFlagNotAppliedAnnotation]; ok {
			return true
		}
	}
	return false
}

// stateDirValueEmpty reports whether a --state-dir value names no
// directory: empty or whitespace only. A value with any other character
// is taken as given, surrounding whitespace included.
func stateDirValueEmpty(v string) bool {
	return strings.TrimSpace(v) == ""
}
