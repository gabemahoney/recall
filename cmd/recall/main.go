// Command recall is the semantic-recall service CLI.
//
// This package is a binding layer: it parses arguments and
// renders results only. All data-touching work is dispatched through
// internal/core. No package under cmd/ may import a store package directly.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// rejectionError is the cmd/recall binding-layer typed stamp that carries a
// core.RejectionClass alongside the underlying error. It is the ONLY
// mechanism by which a parse/validation outcome names its class: the class is
// stamped as data at the hook site (default-deny), never derived from
// error prose. Error() returns the wrapped error's text byte-for-byte so the
// stamp is invisible to operators — the "recall: <err>" line is unchanged —
// and Unwrap()/errors.As reach the class and the underlying error.
//
// Validation-layer stamping: pre-core input-validation
// raise sites are stamped core.RejectionCLIValidation at the point the error
// value is constructed — inside parse helpers (query.go parseTimeFlag/
// parseFilterPairs, annotate.go parseAnnotateRef/parseSetEntries) or at the
// RunE raise site for inline checks with no helper (query.go --cursor
// exclusivity, --k, --max-total, --half-life-days; poster.go
// posterCLIValidationError, which restates the core's exposed
// poster validation; principal.go's caller-flag checks, which run before every
// command's RunE; statedirflag.go's refusal of a --state-dir given empty, which
// runs before those; mcpstdio.go's refusal of an unsendable declaration, via
// principal.go's errPrincipalNotSendable). Environment resolution, core-call errors, and post-core reshapes stay
// UNWRAPPED (default-deny: no stamp => no row). Audit result: status.go
// and serve.go contain NO pre-core input validation of their own — nothing to
// stamp there, so a future subcommand author touching them adds none.
type rejectionError struct {
	class core.RejectionClass
	err   error
}

// Error returns exactly the wrapped error's text (byte-identical). The
// stamp adds classification data, never a prefix or suffix.
func (e *rejectionError) Error() string { return e.err.Error() }

// Unwrap exposes the underlying error so errors.Is/errors.As traverse to it.
func (e *rejectionError) Unwrap() error { return e.err }

// classOf reports the RejectionClass an errors.As match on *rejectionError
// yields, if the error (or anything it wraps) is a stamp. When no stamp is
// present, ok is false and the caller applies default-deny (no class).
func classOf(err error) (class core.RejectionClass, ok bool) {
	var re *rejectionError
	if errors.As(err, &re) {
		return re.class, true
	}
	return "", false
}

// reportedError marks an error whose operator-facing text the command
// already wrote itself (supervise.go's reportLine on stderr, or the
// secrets exposure report on stdout, secrets.go); the execute seam
// prints nothing more for it and exits 1. It carries no rejection
// class: like any unstamped error after the run phase is reached, it
// records nothing (default-deny).
type reportedError struct {
	err error
}

// Error returns the wrapped error's text.
func (e *reportedError) Error() string { return e.err.Error() }

// Unwrap exposes the wrapped error.
func (e *reportedError) Unwrap() error { return e.err }

// classification is the outcome the package-internal seam returns alongside
// the exit code. When present is false there is no class (default-deny:
// nil error, or an unstamped error under a set marker). The funnel write
// (Execute) consumes this outcome together with the row rejectionRowInput
// derives (redacted argv, cut after an unknown name, and the error text).
type classification struct {
	class   core.RejectionClass
	present bool
}

// invocationMarker is PER-INVOCATION parse/execution state. The root
// PersistentPreRun sets reached=true, which proves cobra advanced past parse
// and Args validation into the run phase for this one invocation. The
// flag-error hook sets flagError=true, which proves the flag parse stopped at
// a bad token, so argv after it was never parsed. It is NEVER
// process-global: a fresh marker is threaded through the same construction
// path that threads stdout/stderr (buildRootCmd), so main_test.go's in-process
// pattern (many Execute calls in one process) stays valid.
type invocationMarker struct {
	reached   bool
	flagError bool
}

// parsedStateDir is what cobra's parse of one invocation left of the global
// --state-dir flag: the input rejectionStateDirFlag picks a rejection row's
// state dir from.
type parsedStateDir struct {
	// value is the parsed flag value; "" when the flag was not parsed or was
	// given empty. A whitespace-only value is kept as given.
	value string
	// changed reports that the parse set the flag from argv
	// (Flags().Changed): an empty value was given, not defaulted.
	changed bool
	// complete reports that cobra parsed the whole command line: it found
	// the command and ran the flag parse to the end without a flag error.
	// When false, argv holds tokens the parser never reached.
	complete bool
}

// rejectionRow is what a rejection's invocation-log row records, as
// rejectionRowInput (principal.go) derives it from the parse: the argv,
// --principal values redacted (for a Topic command, recall's own names
// only, by the Topic keep-rule), and the error text.
type rejectionRow struct {
	args      []string
	errorText string
}

// Execute builds the root command with the given I/O and runs it against
// args. It returns a process exit code. Tests drive the CLI in-process
// through this entry point; main() is a thin wrapper. Execute is the PUBLIC
// funnel and the SOLE CLI invocation-log write site: after the
// package-internal seam has run and printed, and INDEPENDENTLY of that print,
// it records a classified rejection through the core state-dir seam. The write
// never changes the exit code or stdout. A dropped read-only log row adds
// one stderr diagnostic.
//
// The row records argv with --principal values redacted, as before, and the
// printed message, except when the invocation names an unknown command at
// the root or an unknown subcommand of a group, whatever error cobra
// reported: argv is then cut after the unknown name, and a flag
// error's message is replaced by a fixed unknown-command form
// (rejectionRowInput). A rejection of a Topic command (the `topic`
// subtree, topic.go) records instead argv with every token but recall's
// own names replaced by the placeholder, and its printed fixed text
// (rejectionRowInput's Topic keep-rule, topicRejectionArgs). The state
// directory is still read from the whole argv (rejectionStateDirFlag).
//
// Exception: a rejection of a command carrying invocationLogExemptAnnotation
// (the hidden install group and its helper, installvisibility.go) is never
// recorded, so no path of that command opens, creates or migrates the state
// database. Its classification is unchanged; only the write is skipped.
func Execute(args []string, stdout, stderr io.Writer) int {
	code, cls, row, stateDir, exempt := executeWithDetails(args, stdout, stderr)
	if !exempt {
		recordCLIRejection(args, cls, row, stateDir, stderr)
	}
	return code
}

// invocationLogExemptAnnotation marks a command (and its subtree) whose
// rejections the funnel never records (Execute): the record write opens
// the state database, creating and migrating it when absent, and the
// marked command must never do that. Set only by the hidden `recall install`
// group and its helper `recall install visibility-config`, which `make
// install` runs before any database may exist.
const invocationLogExemptAnnotation = "recall/invocation-log-exempt"

// invocationLogExempt reports whether cmd or an ancestor carries
// invocationLogExemptAnnotation. A nil cmd is not exempt.
func invocationLogExempt(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if _, ok := c.Annotations[invocationLogExemptAnnotation]; ok {
			return true
		}
	}
	return false
}

// execute is the package-internal classification seam: it returns the exit
// code PLUS the classification outcome and nothing else. It stays
// write-free so same-package classification tests (rejection_classify_test.go)
// need no store. It is a thin wrapper over executeWithDetails; Execute uses the
// extended seam directly for the funnel write.
func execute(args []string, stdout, stderr io.Writer) (int, classification) {
	code, cls, _, _, _ := executeWithDetails(args, stdout, stderr)
	return code, cls
}

// executeWithDetails is the extended package-internal seam: it runs the REAL
// ExecuteC path with the per-invocation marker and flag-error hook installed
// and returns the exit code, the classification outcome, the row a
// rejection records (rejectionRowInput, from the printed error text — the
// message after the "recall: " prefix, the typed stamp's Error() being
// byte-identical to the wrapped text — the resolved command and the marker's
// flag-error state; for a Topic command, the Topic keep-rule's argv and the
// printed fixed text), what the parse left of --state-dir (parsedStateDirOf;
// the value is threaded out of buildRootCmd's per-invocation rootFlags, never
// process-global), and whether the command cobra resolved is exempt from the
// funnel write (invocationLogExempt). It stays write-free; the funnel write
// lives in the PUBLIC Execute wrapper. On the no-error path the row is empty
// and the state-dir parse is still returned (unused when there is no class).
func executeWithDetails(args []string, stdout, stderr io.Writer) (int, classification, rejectionRow, parsedStateDir, bool) {
	root, marker, flags := buildRootCmd(stdout, stderr)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	cmd, err := root.ExecuteC()
	exempt := invocationLogExempt(cmd)
	stateDir := parsedStateDirOf(cmd, marker, flags)
	if err == nil {
		return 0, classification{}, rejectionRow{}, stateDir, exempt
	}
	var row rejectionRow
	row.args, row.errorText = rejectionRowInput(args, cmd, marker.flagError, err.Error())
	// A command that already wrote its own operator-facing line (the
	// supervisor config refusal) exits 1 with nothing added: no
	// "recall:" line, no usage block.
	var reported *reportedError
	if errors.As(err, &reported) {
		return 1, classifyOutcome(marker, err), row, stateDir, exempt
	}
	fmt.Fprintln(stderr, "recall:", err)
	// Cobra only prints usage automatically for RunE errors (and to stdout).
	// For argument-parsing errors (unknown command, unknown flag) it prints
	// nothing, so surface a usage block on stderr here to help the operator.
	//
	// usageAugmentPrefix is a USAGE-PRINTING check ONLY — it is deliberately
	// NOT the classifier (the classification path forbids prose inspection). It
	// exists because unknown-command and positional-Args rejections are
	// mechanically indistinguishable (both marker-unset, unstamped) yet only
	// unknown-command gets a usage block today; the prefix keeps that byte-
	// exact split. See classifyOutcome for the real, data-driven classifier.
	if usageAugmentPrefix(err) {
		fmt.Fprint(stderr, cmd.UsageString())
	}
	// err.Error() is exactly the text printed after the "recall: " prefix
	// above (fmt.Fprintln adds only the prefix and trailing newline); the typed
	// stamp's Error() returns the wrapped text byte-for-byte. The row
	// records it unless rejectionRowInput replaced it for an unknown name.
	return 1, classifyOutcome(marker, err), row, stateDir, exempt
}

// parsedStateDirOf reads what cobra's parse left of --state-dir, given the
// command ExecuteC returned. The parse is complete when the flag set was
// parsed (cobra rejects an unknown command before running the flag parse)
// and the flag-error hook did not fire (a flag error stops the parse at the
// bad token).
func parsedStateDirOf(cmd *cobra.Command, marker *invocationMarker, flags *rootFlags) parsedStateDir {
	p := parsedStateDir{value: flags.stateDir}
	if cmd == nil {
		return p
	}
	p.changed = cmd.Flags().Changed(stateDirFlagName)
	p.complete = cmd.Flags().Parsed() && !marker.flagError
	return p
}

// recordCLIRejection is the funnel write: the SOLE CLI invocation-log write
// site. It runs AFTER and INDEPENDENTLY of the stderr print in Execute and
// adds no output on writable destinations (nil diagnostics); an unwritable
// state directory produces one dropped-row diagnostic on stderr. Recording
// otherwise swallows failures (store open, write, close). Each configuration/argument gating step below skips on failure: no
// output, no exit-code change. Only a present class is a candidate;
// default-deny (no class) never records.
//
// The row's argv and error text are row, from rejectionRowInput: argv with
// every --principal value replaced by core.CallerPlaceholder
// (redactPrincipalArgs, unchanged); --principal-env variable names
// are kept, and argv without --principal is recorded verbatim. Its error
// text is the printed message. When the invocation names an unknown command
// at the root or an unknown subcommand of a group, whatever error
// cobra reported, argv is recorded only up to and including that name, and
// a flag error's message is replaced by `unknown command "<name>" for
// "<command path>"`, so no text typed after the name reaches the row.
//
// A rejection of a Topic command is recorded by the Topic
// keep-rule (topicRejectionArgs, called from rejectionRowInput): argv read
// as the parser reads it, keeping only recall's own names (the command
// path, defined flag names where a flag can stand, `--`) and replacing
// every other token with core.CallerPlaceholder; an unrecognized
// subcommand under `topic` is recorded as `topic`, the placeholder and
// nothing after it. Its error text is the printed fixed tier-1 text
// (topic.go). Only tier-1 Topic rejections carry a class: every Topic
// error from the state directory on (an invalid topics.yaml, an invalid
// RECALL_QUERY_LOG, tiers 2 to 9) is unstamped and writes no row.
//
// args is the whole argv, read only for the state directory.
//
// The row goes to the caller's state dir (rejectionStateDirFlag): when the
// invocation gave --state-dir, only ever the directory it names, never
// RECALL_STATE_DIR or the default, even when cobra rejected the invocation
// before parsing that flag.
//
// Implementer note: RECALL_QUERY_LOG defaults to enabled and
// config.ResolveStateDir creates the directory if missing, so a rejection under
// the default env may create a state dir/DB where none existed. Byte-identity
// still holds on writable state, and this is the same posture as
// the query path, which also creates the state dir on a one-shot run. The one
// command for which that is not acceptable, the install helper, never reaches
// this function (Execute, invocationLogExemptAnnotation).
func recordCLIRejection(args []string, cls classification, row rejectionRow, parsed parsedStateDir, stderr io.Writer) {
	if !cls.present {
		return // default-deny: no class, no row.
	}
	// (1) Query-log switch, resolved per invocation exactly as query.go does.
	// Disabled OR a resolution error => skip entirely; no store is opened.
	enabled, err := config.ResolveQueryLogging()
	if err != nil || !enabled {
		return
	}
	// (2) Retention cap. A malformed RECALL_INVOCATION_LOG_CAP => skip the
	// write SILENTLY. This deliberately CONTRASTS with serve.go, which
	// hard-fails startup on the same malformed value: the one-shot CLI never
	// lets a bad cap disturb the rejection it is already reporting.
	cap, err := config.ResolveInvocationLogCap()
	if err != nil {
		return
	}
	// (3) State dir: the caller's --state-dir (rejectionStateDirFlag), resolved
	// via the read-aware resolver, so a failed write probe diagnoses a dropped
	// row without opening or creating a database. A --state-dir given with no
	// usable value (empty or whitespace-only, including the statedirflag.go
	// refusal of exactly that) => skip silently rather than fall back to
	// RECALL_STATE_DIR or the default. Unresolvable (including a bad
	// --state-dir being ITSELF the rejection being recorded) => skip silently.
	flagVal, ok := rejectionStateDirFlag(args, parsed)
	if !ok {
		return
	}
	stateDir, readOnly, err := config.ResolveReadStateDir(flagVal)
	if err != nil {
		return
	}
	// argv serialized to a JSON array AT THE FUNNEL: the core seam takes raw
	// input as a string and its {} normalization is an MCP rule (no
	// arguments, and every mcp_dispatch row). Empty argv marshals to "[]" (non-empty), so the {} normalization
	// can never fire on a CLI row. Marshaling a []string cannot error.
	// row.args is already redacted and, for an unknown name, cut
	// by rejectionRowInput.
	rawInput, _ := json.Marshal(row.args)
	var diag io.Writer
	if readOnly {
		diag = stderr
	}
	core.RecordRejectionStateDir(context.Background(), stateDir, diag, core.InvocationLogInputs{
		Surface:        core.SurfaceCLI,
		RejectionClass: cls.class,
		// ToolName stays empty ⇒ SQL NULL tool_name (CLI rows carry no tool).
		RawInput:  string(rawInput),
		ErrorText: row.errorText,
		Timestamp: time.Now().Unix(),
		Cap:       cap,
	}, core.StateDirReadOnly(readOnly))
}

// rejectionStateDirFlag returns the --state-dir value a rejection row is
// written under, given argv and what cobra's parse left of the flag. ok is
// false when the row must not be written at all. Whatever the source, a
// --state-dir given with no usable value (empty or whitespace-only, per
// stateDirValueEmpty, or a trailing bare flag) yields ok=false: the caller
// asked for a state dir and none is usable, so nothing is written rather
// than falling back to RECALL_STATE_DIR or the default, or creating a
// whitespace-named directory under the working directory. Otherwise "" with
// ok=true (no --state-dir) leaves resolution to the environment or the
// default, exactly as the command itself resolves it.
//
// When the parse set the flag, or parsed the whole command line, its answer
// is the caller's: the parsed value, or, when the flag was absent, "" with
// ok=true. argv is not read then, so a token that only looks like
// --state-dir (another flag's value, a positional after `--`) never picks
// the directory.
//
// Otherwise cobra never reached the flag: it rejects an unknown command
// before running the flag parse, and a flag error stops the parse at the bad
// token. Only then is argv itself read, in every position (including after
// `--`, as the parser never got there to tell): the token after a bare
// `--state-dir` (whatever it is, as the flag parser would take it) or the
// part after `--state-dir=`, the last occurrence winning as it does in the
// parser.
func rejectionStateDirFlag(args []string, parsed parsedStateDir) (value string, ok bool) {
	if parsed.changed || parsed.complete {
		if parsed.changed && stateDirValueEmpty(parsed.value) {
			return "", false
		}
		return parsed.value, true
	}
	const bare = "--" + stateDirFlagName
	const withValue = bare + "="
	present := false
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == bare:
			present, value = true, ""
			if i+1 < len(args) {
				value = args[i+1]
				i++
			}
		case strings.HasPrefix(args[i], withValue):
			present, value = true, strings.TrimPrefix(args[i], withValue)
		}
	}
	if present && stateDirValueEmpty(value) {
		return "", false
	}
	return value, true
}

// classifyOutcome implements the three-way rule as data-driven reads —
// no string/prefix/substring inspection anywhere in this classification path.
//
// Classification determination (durable anchor; empirically pinned on
// cobra v1.10.2 by cmd/recall/parse_shape_probe_test.go — read that file's
// docstring and table first, it is the source of truth). The rule applies IN
// ORDER:
//
//  1. err == nil => no class (default-deny).
//  2. marker UNSET (execution not reached) AND err != nil => cli_parse. This
//     covers pflag ParseFlags failures (also stamped cli_parse at the flag-
//     error hook), unknown command (rejected in Find/legacyArgs before
//     Command.execute), and every positional-Args rejection (ValidateArgs runs
//     after ParseFlags but before the PersistentPreRun loop on v1.10.2, so the
//     marker stays unset).
//  3. marker SET => classify ONLY by the typed stamp via errors.As:
//     cli_validation (or whatever class a run function stamped) when stamped;
//     unstamped => no class (default-deny).
//
// Which real shapes each half observes:
//   - Flag-error hook (SetFlagErrorFunc, wired in buildRootCmd) stamps
//     cli_parse for pflag ParseFlags failures — unknown flag, missing flag
//     value, invalid int value (--k IntVar), invalid float value
//     (--half-life-days Float64Var).
//   - Unset-marker rule: unknown command AND every Args-validator rejection —
//     cobra.NoArgs (status, serve, mcp-stdio), ExactArgs(1) on the
//     `poster get <poster-id>` LEAF (too-few and too-many), and
//     cobra.MaximumNArgs(1) (query, annotate). The ordering is asserted by
//     TestParseShapeProbe_ArgsRejectionBeforePersistentPreRun as a canary.
//
// No-error paths that return nil and so CANNOT misfire the marker rule (rule 1
// short-circuits before the marker is consulted): bare recall, --help, help,
// help <badtopic> (help's Run prints "Unknown help topic" but returns nil),
// completion, completion <badshell> (resolves to the non-runnable completion
// parent, prints usage, returns nil), __complete, and bare non-runnable
// grouping commands (e.g. `poster`).
//
// Hazard pin: the marker mechanism uses a signature guard —
// a root PersistentPreRun guard (see persistentprerun_guard_test.go) — chosen
// over EnableTraverseRunHooks, which is process-global and would leak across
// invocations. Validation-layer cli_validation stamping lives at the pre-core
// raise sites in the subcommand files (query.go/annotate.go/poster.go); see the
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
// byte-exact usage-block split (prose inspection is forbidden for classification,
// but allowed for output shaping).
func usageAugmentPrefix(err error) bool {
	return strings.HasPrefix(err.Error(), "unknown command")
}

func main() {
	os.Exit(Execute(os.Args[1:], os.Stdout, os.Stderr))
}

// stateDirFlagName is the name of the global --state-dir flag (buildRootCmd),
// without the leading dashes. Every command refuses it given empty or
// whitespace-only (statedirflag.go); `recall supervise` refuses it whatever
// its value (supervise.go).
const stateDirFlagName = "state-dir"

// rootFlags holds parsed global flags available to every subcommand.
type rootFlags struct {
	// stateDir is the raw --state-dir value, "" when the flag is absent. A
	// value given empty or whitespace-only is refused before any command
	// body reads it (statedirflag.go).
	stateDir string
	// principal and principalEnv are the raw --principal value and the
	// --principal-env variable name. Neither is ever printed.
	principal    string
	principalEnv string
	// declared is the caller's declaration, resolved once per invocation
	// by validateCallerFlags before the command runs: the --principal
	// value, or the value of the variable --principal-env names, and ""
	// when nothing is declared. Its only readers are callerDeclaration
	// (the caller-aware commands) and the stdio bridge's header; it is
	// never printed.
	declared string
}

// callerDeclaration returns the invocation's declaration as the core
// type, whose renderings never show the value.
func (f *rootFlags) callerDeclaration() core.CallerDeclaration {
	return core.DeclareCaller(f.declared)
}

// newRootCmd wires the root command, its global flags, and the subcommand
// tree, including the flag-error hook and per-invocation marker. It
// returns only the command; callers that need the marker (the execute seam)
// use buildRootCmd. This narrower signature is what the guard test
// (persistentprerun_guard_test.go) walks. `query` and `annotate` are
// registered here; sibling subcommands (status, serve, ...) slot in
// without restructuring.
func newRootCmd(stdout, stderr io.Writer) *cobra.Command {
	root, _, _ := buildRootCmd(stdout, stderr)
	return root
}

// buildRootCmd wires the root command AND returns the per-invocation marker it
// installs plus the per-invocation rootFlags it binds, so the execute seam can
// read execution-reached state AND the raw parsed --state-dir value after
// ExecuteC. The marker, hook, and flags are threaded through the same
// construction path that threads stdout/stderr — never process-global — so
// repeated in-process invocations stay independent.
func buildRootCmd(stdout, stderr io.Writer) (*cobra.Command, *invocationMarker, *rootFlags) {
	flags := &rootFlags{}
	marker := &invocationMarker{}

	root := &cobra.Command{
		Use:           "recall",
		Short:         "Semantic recall service",
		Long:          "recall is a local semantic-recall service backed by a single SQLite database.",
		SilenceErrors: true,
		// Execution-reached marker. Running proves cobra advanced past
		// parse and Args validation into the run phase. Kept on the ROOT only:
		// the guard test forbids any non-root PersistentPreRun (option (a) over
		// the process-global EnableTraverseRunHooks — see classifyOutcome).
		PersistentPreRun: func(_ *cobra.Command, _ []string) {
			marker.reached = true
		},
	}

	// Flag-error hook: stamp every pflag ParseFlags failure with
	// cli_parse as DATA. Mechanical — it never inspects error text. Cobra calls
	// FlagErrorFunc()(c, err) only from the ParseFlags failure branch of
	// Command.execute; setting it on the root covers every subcommand because
	// FlagErrorFunc() walks to the parent when a child has none. It also
	// records on the marker that the flag parse stopped short
	// (parsedStateDirOf).
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		marker.flagError = true
		return &rejectionError{class: core.RejectionCLIParse, err: err}
	})

	root.PersistentFlags().StringVar(&flags.stateDir, stateDirFlagName, "",
		"path to the recall state directory (overrides "+config.StateDirEnvVar+")")
	root.PersistentFlags().StringVar(&flags.principal, principalFlagName, "",
		"declare the caller's poster ID (<instance>:<native-id>); exclusive with --"+principalEnvFlagName)
	root.PersistentFlags().StringVar(&flags.principalEnv, principalEnvFlagName, "",
		"declare the caller by naming an environment variable that holds its poster ID or the admin secret; exclusive with --"+principalFlagName)

	root.AddCommand(newQueryCmd(flags, stdout, stderr))
	root.AddCommand(newAnnotateCmd(flags, stdout, stderr))
	root.AddCommand(newPosterCmd(flags, stdout, stderr))
	root.AddCommand(newConversationCmd(flags, stdout, stderr))
	root.AddCommand(newFetchCmd(flags, stdout, stderr))
	// The topic group takes the marker for its own flag-error hook, which
	// keeps the root hook's duties (topic.go).
	root.AddCommand(newTopicCmd(flags, marker, stdout, stderr))
	root.AddCommand(newServeCmd(flags, stdout, stderr))
	root.AddCommand(newStatusCmd(flags, stdout, stderr))
	root.AddCommand(newMCPStdioCmd(flags, stdout, stderr))
	root.AddCommand(newSuperviseCmd(stdout, stderr))
	root.AddCommand(newSecretsCmd(flags, stdout))
	root.AddCommand(newInstallCmd(flags, stdout, stderr))
	// The admin gate wraps first, so the caller-flag validation, which
	// resolves the declaration the gate reads, runs before it. The
	// --state-dir check wraps last, so it runs before both and before
	// anything resolves the state directory (statedirflag.go).
	installAdminGate(root, flags, stderr)
	installCallerFlagValidation(root, flags)
	installStateDirFlagValidation(root, flags)
	return root, marker, flags
}

// resolveStateDir is the single call site binding packages use to turn the
// global flag into a validated absolute state directory. Keeping it here
// (a) prevents scattered resolution and (b) keeps cmd/ out of the store.
//
// An empty flags.stateDir means the flag was absent, and resolution falls
// back to RECALL_STATE_DIR or the default: every command reaches this only
// after validateStateDirFlag (statedirflag.go) refused a --state-dir given
// empty or whitespace-only, and the rejection funnel only with a value
// rejectionStateDirFlag found usable.
func resolveStateDir(flags *rootFlags) (string, error) {
	return config.ResolveStateDir(flags.stateDir)
}

// resolveReadStateDir adds the strict existing-state fallback only for the
// one-shot CLI reads that support it. Write commands keep resolveStateDir.
func resolveReadStateDir(ctx context.Context, flags *rootFlags) (string, core.StateDirReadOnly, error) {
	dir, readOnly, err := config.ResolveReadStateDir(flags.stateDir)
	if err != nil {
		return "", false, err
	}
	if readOnly {
		if err := core.ValidateReadOnlyStateDir(ctx, dir); err != nil {
			return "", true, err
		}
	}
	return dir, core.StateDirReadOnly(readOnly), nil
}

func resolveReadDeployment(ctx context.Context, stateDir string, readOnly core.StateDirReadOnly) (core.Deployment, error) {
	if readOnly {
		return core.ResolveDeploymentStateDirReadOnly(ctx, stateDir)
	}
	return core.ResolveDeploymentStateDir(ctx, stateDir)
}
