// Command recall is the semantic-recall service CLI.
//
// This package is a binding layer per SR-7.1: it parses arguments and
// renders results only. All data-touching work is dispatched through
// internal/core. No package under cmd/ may import a store package directly.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
)

// Execute builds the root command with the given I/O and runs it against
// args. It returns a process exit code. Tests drive the CLI in-process
// through this entry point; main() is a thin wrapper.
func Execute(args []string, stdout, stderr io.Writer) int {
	root := newRootCmd(stdout, stderr)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	cmd, err := root.ExecuteC()
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, "recall:", err)
	// Cobra only prints usage automatically for RunE errors (and to stdout).
	// For argument-parsing errors (unknown command, unknown flag) it prints
	// nothing, so surface a usage block on stderr here to help the operator.
	if isUsageError(err) {
		fmt.Fprint(stderr, cmd.UsageString())
	}
	return 1
}

// SR-3.2 classification determination (durable anchor; empirically pinned on
// cobra v1.10.2 by cmd/recall/parse_shape_probe_test.go — read that file's
// docstring and table first, it is the source of truth). The discriminator
// classifying a parse/validation outcome applies these rules IN ORDER:
//
//  1. err == nil                          => no row emitted.
//  2. flag-error hook (SetFlagErrorFunc) stamped => cli_parse.
//  3. err != nil AND root PersistentPreRun marker UNSET => cli_parse
//     (cobra never reached execution).
//  4. err != nil AND marker SET => classify ONLY by typed-error stamp:
//     cli_validation when stamped; unstamped => no row.
//
// Which discriminator half observes each real shape this CLI can produce:
//   - Flag-error hook: pflag ParseFlags failures — unknown flag, missing flag
//     value, invalid int value (--k IntVar), invalid float value
//     (--half-life-days Float64Var).
//   - Unset-marker rule (marker stays unset because these fire BEFORE the root
//     PersistentPreRun loop on v1.10.2): unknown command (rejected in
//     Find/legacyArgs before Command.execute) AND every Args-validator
//     rejection — cobra.NoArgs (status, serve, mcp-stdio), ExactArgs(1) on the
//     `ingest slack forget <channel-id>` LEAF (too-few and too-many), and
//     cobra.MaximumNArgs(1) (query, annotate). ValidateArgs runs after
//     ParseFlags (flag hook never sees it) but before the PersistentPreRun
//     loop (marker stays unset) — the ordering is asserted by
//     TestParseShapeProbe_ArgsRejectionBeforePersistentPreRun as a canary.
//
// No-error paths that return a nil error and so CANNOT misfire the marker rule
// (rule 1 short-circuits before the marker is consulted): bare recall, --help,
// help, help <badtopic> (help's Run prints "Unknown help topic" but returns
// nil), completion, completion <badshell> (resolves to the non-runnable
// completion parent, prints usage, returns nil), __complete, and bare
// non-runnable grouping commands (e.g. `ingest`).
//
// Hazard pin: the marker mechanism is guarded by the SRD option (a) approach —
// a root PersistentPreRun guard (see persistentprerun_guard_test.go) — chosen
// over EnableTraverseRunHooks, which is process-global and would leak across
// invocations.
//
// Task t2.d9w.4i.eg carries this determination to the mechanism site.
//
// isUsageError reports whether err came from cobra's subcommand resolver
// (unknown command). Flag-parsing errors already emit their own usage
// block via pflag, so we only augment the cases where cobra stays silent.
func isUsageError(err error) bool {
	return strings.HasPrefix(err.Error(), "unknown command")
}

func main() {
	os.Exit(Execute(os.Args[1:], os.Stdout, os.Stderr))
}

// rootFlags holds parsed global flags available to every subcommand.
type rootFlags struct {
	stateDir string
}

// newRootCmd wires the root command, its global flags, and the subcommand
// tree. `query` and `annotate` are registered here; sibling subcommands
// (status, serve, ingest ...) land in later Epics and slot in without
// restructuring.
func newRootCmd(stdout, stderr io.Writer) *cobra.Command {
	flags := &rootFlags{}

	root := &cobra.Command{
		Use:           "recall",
		Short:         "Semantic recall service",
		Long:          "recall is a local semantic-recall service backed by a single SQLite database.",
		SilenceErrors: true,
	}

	root.PersistentFlags().StringVar(&flags.stateDir, "state-dir", "",
		"path to the recall state directory (overrides "+config.StateDirEnvVar+")")

	root.AddCommand(newQueryCmd(flags, stdout, stderr))
	root.AddCommand(newAnnotateCmd(flags, stdout, stderr))
	root.AddCommand(newServeCmd(flags, stdout, stderr))
	root.AddCommand(newIngestCmd(flags, stdout, stderr))
	root.AddCommand(newStatusCmd(flags, stdout, stderr))
	root.AddCommand(newMCPStdioCmd(flags, stdout, stderr))
	return root
}

// resolveStateDir is the single call site binding packages use to turn the
// global flag into a validated absolute state directory. Keeping it here
// (a) prevents scattered resolution and (b) keeps cmd/ out of the store.
func resolveStateDir(flags *rootFlags) (string, error) {
	return config.ResolveStateDir(flags.stateDir)
}
