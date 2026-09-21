// Command recall is the semantic-recall service CLI.
//
// This package is a binding layer per SR-7.1: it parses arguments and
// renders results only. All data-touching work is dispatched through
// internal/core. No package under cmd/ may import a store package directly.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// rejectionError is the cmd/recall binding-layer typed stamp that carries a
// core.RejectionClass alongside the underlying error (SR-3.1). It is the ONLY
// mechanism by which a parse/validation outcome names its class: the class is
// stamped as data at the hook site (SR-2.2 default-deny), never derived from
// error prose. Error() returns the wrapped error's text byte-for-byte so the
// stamp is invisible to operators — the "recall: <err>" line is unchanged —
// and Unwrap()/errors.As reach the class and the underlying error.
//
// Validation-layer stamping (t2.d9w.4i.7z, SR-3.3): pre-core input-validation
// raise sites are stamped core.RejectionCLIValidation at the point the error
// value is constructed — inside parse helpers (query.go parseTimeFlag/
// parseFilterPairs, annotate.go parseAnnotateRef/parseSetEntries) or at the
// RunE raise site for inline checks with no helper (query.go --cursor
// exclusivity, --k, --max-total, --half-life-days; ingest.go empty channel
// ID). Environment resolution, core-call errors, and post-core reshapes stay
// UNWRAPPED (SR-2.2 default-deny: no stamp => no row). Audit result: status.go,
// serve.go, and mcpstdio.go contain NO pre-core input validation — nothing to
// stamp there, so a future subcommand author touching them adds none.
type rejectionError struct {
	class core.RejectionClass
	err   error
}

// Error returns exactly the wrapped error's text (SR-3.1: byte-identical). The
// stamp adds classification data, never a prefix or suffix.
func (e *rejectionError) Error() string { return e.err.Error() }

// Unwrap exposes the underlying error so errors.Is/errors.As traverse to it.
func (e *rejectionError) Unwrap() error { return e.err }

// classOf reports the RejectionClass an errors.As match on *rejectionError
// yields, if the error (or anything it wraps) is a stamp. When no stamp is
// present, ok is false and the caller applies SR-2.2 default-deny (no class).
func classOf(err error) (class core.RejectionClass, ok bool) {
	var re *rejectionError
	if errors.As(err, &re) {
		return re.class, true
	}
	return "", false
}

// classification is the outcome the package-internal seam returns alongside
// the exit code. When present is false there is no class (SR-2.2 default-deny:
// nil error, or an unstamped error under a set marker). Epic t1.d9w.i8's
// funnel write consumes this outcome (class + verbatim argv + printed error
// text); its shape is designed so that later write can attach at the seam
// without restructuring.
type classification struct {
	class   core.RejectionClass
	present bool
}

// invocationMarker is PER-INVOCATION execution-reached state. The root
// PersistentPreRun sets reached=true, which proves cobra advanced past parse
// and Args validation into the run phase for this one invocation. It is NEVER
// process-global: a fresh marker is threaded through the same construction
// path that threads stdout/stderr (buildRootCmd), so main_test.go's in-process
// pattern (many Execute calls in one process) stays valid.
type invocationMarker struct {
	reached bool
}

// Execute builds the root command with the given I/O and runs it against
// args. It returns a process exit code. Tests drive the CLI in-process
// through this entry point; main() is a thin wrapper. Execute is itself a thin
// wrapper over execute, the package-internal seam that also yields the SR-3.2
// classification outcome.
func Execute(args []string, stdout, stderr io.Writer) int {
	code, _ := execute(args, stdout, stderr)
	return code
}

// execute is the package-internal seam: it runs the REAL ExecuteC path with
// the per-invocation marker and flag-error hook installed and returns the exit
// code PLUS the SR-3.2 classification outcome. Execute wraps it for callers
// that only want the exit code; same-package tests observe classification
// here; epic t1.d9w.i8 attaches its funnel write here (it needs the class, the
// verbatim argv, and the printed error text — all reachable at this seam).
func execute(args []string, stdout, stderr io.Writer) (int, classification) {
	root, marker := buildRootCmd(stdout, stderr)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	cmd, err := root.ExecuteC()
	if err == nil {
		return 0, classification{}
	}
	fmt.Fprintln(stderr, "recall:", err)
	// Cobra only prints usage automatically for RunE errors (and to stdout).
	// For argument-parsing errors (unknown command, unknown flag) it prints
	// nothing, so surface a usage block on stderr here to help the operator.
	//
	// usageAugmentPrefix is a USAGE-PRINTING check ONLY — it is deliberately
	// NOT the classifier (SR-3.1 bans prose from the classification path). It
	// exists because unknown-command and positional-Args rejections are
	// mechanically indistinguishable (both marker-unset, unstamped) yet only
	// unknown-command gets a usage block today; the prefix keeps that byte-
	// exact split. See classifyOutcome for the real, data-driven classifier.
	if usageAugmentPrefix(err) {
		fmt.Fprint(stderr, cmd.UsageString())
	}
	return 1, classifyOutcome(marker, err)
}

// classifyOutcome implements the SR-3.2 three-way rule as data-driven reads —
// no string/prefix/substring inspection anywhere in this classification path.
//
// SR-3.2 classification determination (durable anchor; empirically pinned on
// cobra v1.10.2 by cmd/recall/parse_shape_probe_test.go — read that file's
// docstring and table first, it is the source of truth). The rule applies IN
// ORDER:
//
//  1. err == nil                          => no class (SR-2.2 default-deny).
//  2. marker UNSET (execution not reached) AND err != nil => cli_parse. This
//     covers pflag ParseFlags failures (also stamped cli_parse at the flag-
//     error hook), unknown command (rejected in Find/legacyArgs before
//     Command.execute), and every positional-Args rejection (ValidateArgs runs
//     after ParseFlags but before the PersistentPreRun loop on v1.10.2, so the
//     marker stays unset).
//  3. marker SET => classify ONLY by the typed stamp via errors.As:
//     cli_validation (or whatever class a run function stamped) when stamped;
//     unstamped => no class (SR-2.2 default-deny).
//
// Which real shapes each half observes:
//   - Flag-error hook (SetFlagErrorFunc, wired in buildRootCmd) stamps
//     cli_parse for pflag ParseFlags failures — unknown flag, missing flag
//     value, invalid int value (--k IntVar), invalid float value
//     (--half-life-days Float64Var).
//   - Unset-marker rule: unknown command AND every Args-validator rejection —
//     cobra.NoArgs (status, serve, mcp-stdio), ExactArgs(1) on the
//     `ingest slack forget <channel-id>` LEAF (too-few and too-many), and
//     cobra.MaximumNArgs(1) (query, annotate). The ordering is asserted by
//     TestParseShapeProbe_ArgsRejectionBeforePersistentPreRun as a canary.
//
// No-error paths that return nil and so CANNOT misfire the marker rule (rule 1
// short-circuits before the marker is consulted): bare recall, --help, help,
// help <badtopic> (help's Run prints "Unknown help topic" but returns nil),
// completion, completion <badshell> (resolves to the non-runnable completion
// parent, prints usage, returns nil), __complete, and bare non-runnable
// grouping commands (e.g. `ingest`).
//
// Hazard pin: the marker mechanism is guarded by the SRD option (a) approach —
// a root PersistentPreRun guard (see persistentprerun_guard_test.go) — chosen
// over EnableTraverseRunHooks, which is process-global and would leak across
// invocations. Validation-layer cli_validation stamping lives at the pre-core
// raise sites in the subcommand files (query.go/annotate.go/ingest.go); see the
// rejectionError doc comment.
func classifyOutcome(marker *invocationMarker, err error) classification {
	if err == nil {
		return classification{}
	}
	if !marker.reached {
		return classification{class: core.RejectionCLIParse, present: true}
	}
	if class, ok := classOf(err); ok {
		return classification{class: class, present: true}
	}
	return classification{}
}

// usageAugmentPrefix reports whether err came from cobra's subcommand resolver
// (unknown command), for USAGE PRINTING ONLY. Flag-parsing errors already emit
// their own usage block via pflag, and positional-Args rejections deliberately
// get NO usage block, so we augment only the unknown-command case where cobra
// stays silent. THIS IS NOT THE CLASSIFIER — the classifier is classifyOutcome
// and is entirely data-driven; this prefix check exists solely to preserve the
// byte-exact usage-block split (SR-3.1 bans prose only as the classification
// mechanism, not for output shaping).
func usageAugmentPrefix(err error) bool {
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
// tree, including the SR-3.2 flag-error hook and per-invocation marker. It
// returns only the command; callers that need the marker (the execute seam)
// use buildRootCmd. This narrower signature is what the SR-3.2 guard test
// (persistentprerun_guard_test.go) walks. `query` and `annotate` are
// registered here; sibling subcommands (status, serve, ingest ...) slot in
// without restructuring.
func newRootCmd(stdout, stderr io.Writer) *cobra.Command {
	root, _ := buildRootCmd(stdout, stderr)
	return root
}

// buildRootCmd wires the root command AND returns the per-invocation marker it
// installs, so the execute seam can read execution-reached state after
// ExecuteC. The marker and hook are threaded through the same construction
// path that threads stdout/stderr — never process-global — so repeated
// in-process invocations stay independent.
func buildRootCmd(stdout, stderr io.Writer) (*cobra.Command, *invocationMarker) {
	flags := &rootFlags{}
	marker := &invocationMarker{}

	root := &cobra.Command{
		Use:           "recall",
		Short:         "Semantic recall service",
		Long:          "recall is a local semantic-recall service backed by a single SQLite database.",
		SilenceErrors: true,
		// Execution-reached marker (SR-3.2). Running proves cobra advanced past
		// parse and Args validation into the run phase. Kept on the ROOT only:
		// the guard test forbids any non-root PersistentPreRun (option (a) over
		// the process-global EnableTraverseRunHooks — see classifyOutcome).
		PersistentPreRun: func(_ *cobra.Command, _ []string) {
			marker.reached = true
		},
	}

	// Flag-error hook (SR-3.2): stamp every pflag ParseFlags failure with
	// cli_parse as DATA. Mechanical — it never inspects error text. Cobra calls
	// FlagErrorFunc()(c, err) only from the ParseFlags failure branch of
	// Command.execute; setting it on the root covers every subcommand because
	// FlagErrorFunc() walks to the parent when a child has none.
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return &rejectionError{class: core.RejectionCLIParse, err: err}
	})

	root.PersistentFlags().StringVar(&flags.stateDir, "state-dir", "",
		"path to the recall state directory (overrides "+config.StateDirEnvVar+")")

	root.AddCommand(newQueryCmd(flags, stdout, stderr))
	root.AddCommand(newAnnotateCmd(flags, stdout, stderr))
	root.AddCommand(newServeCmd(flags, stdout, stderr))
	root.AddCommand(newIngestCmd(flags, stdout, stderr))
	root.AddCommand(newStatusCmd(flags, stdout, stderr))
	root.AddCommand(newMCPStdioCmd(flags, stdout, stderr))
	return root, marker
}

// resolveStateDir is the single call site binding packages use to turn the
// global flag into a validated absolute state directory. Keeping it here
// (a) prevents scattered resolution and (b) keeps cmd/ out of the store.
func resolveStateDir(flags *rootFlags) (string, error) {
	return config.ResolveStateDir(flags.stateDir)
}
