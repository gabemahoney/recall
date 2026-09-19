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
