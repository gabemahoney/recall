package main

// Caller declaration flags (SR-11.1, SR-11.4, SR-0.4).
//
// `--principal <id>` and `--principal-env <VAR>` are root persistent
// flags: the only way a CLI caller declares its poster ID. recall has no
// built-in variable name and never takes the caller implicitly from the
// environment; --principal-env reads only the variable the caller names.
// Like --state-dir the flags are environment, not query parameters: they
// are on no cursor-exclusivity offender list, because those lists name
// only the command's own flags.
//
// # One validation for every command
//
// installCallerFlagValidation wraps the RunE of every command in the tree
// with validateCallerFlags, so accepting the flags is the default for any
// command added later, and no non-root persistent pre-run is needed
// (persistentprerun_guard_test.go). The wrapper runs after the root
// PersistentPreRun set the execution-reached marker (and after the
// refusal of a --state-dir given empty, statedirflag.go), so its
// rejections are classified through the typed stamp as cli_validation:
//
//   - both flags supplied: errCallerFlagsExclusive;
//   - either flag on a command annotated rejectsCallerFlagsAnnotation
//     (`recall serve`, the `recall supervise` group and the `recall
//     secrets` group):
//     errCallerFlagsNotAccepted, before the command does anything.
//
// Otherwise the declaration is resolved once into rootFlags.declared: the
// --principal value, or the named variable's value; an empty value, an
// empty name, or an unset or empty variable is no declaration. The
// commands that resolve a caller (query, annotate, status, the membership
// reads, mcp-stdio's header and the admin gate on `ingest …`,
// admingate.go) read it; every other command accepts and ignores it. No
// rejection text (these two, or the bridge's errPrincipalNotSendable)
// echoes a value.
//
// # Redaction
//
// redactPrincipalArgs is applied to argv before the invocation-log
// funnel serializes it (recordCLIRejection in main.go).

import (
	"errors"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
)

// The caller declaration flag names, without the leading dashes.
const (
	principalFlagName    = "principal"
	principalEnvFlagName = "principal-env"
)

// rejectsCallerFlagsAnnotation marks a command (and its subtree) that
// refuses both caller declaration flags. Set by `recall serve`, the
// `recall supervise` group and the `recall secrets` group, which never
// act for a caller.
const rejectsCallerFlagsAnnotation = "recall/rejects-caller-flags"

// errCallerFlagsExclusive is the fixed cli_validation text for supplying
// both flags.
var errCallerFlagsExclusive = errors.New("--principal and --principal-env are mutually exclusive; declare the caller with one of them")

// errCallerFlagsNotAccepted is the fixed cli_validation text for either
// flag on `recall serve`, `recall supervise …` or `recall secrets …`.
var errCallerFlagsNotAccepted = errors.New("--principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them")

// errPrincipalNotSendable is `recall mcp-stdio`'s start-time refusal of a
// declaration that cannot be sent as the mcp.PrincipalHeader value,
// stamped cli_validation. Built here so the bridge file stays within its
// import charter.
var errPrincipalNotSendable error = &rejectionError{
	class: core.RejectionCLIValidation,
	err:   errors.New(mcp.UnrepresentablePrincipalText),
}

// installCallerFlagValidation wraps the RunE of every command under root
// so validateCallerFlags runs first. Commands without a RunE (cobra's
// lazily-added help and completion commands) are not wrapped and ignore
// the flags.
func installCallerFlagValidation(root *cobra.Command, flags *rootFlags) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		if run := cmd.RunE; run != nil {
			cmd.RunE = func(c *cobra.Command, args []string) error {
				if err := validateCallerFlags(c, flags); err != nil {
					return err
				}
				return run(c, args)
			}
		}
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root)
}

// validateCallerFlags applies the rules in the file comment for the
// command being run and resolves flags.declared.
func validateCallerFlags(cmd *cobra.Command, flags *rootFlags) error {
	f := cmd.Flags()
	principalSet := f.Changed(principalFlagName)
	envSet := f.Changed(principalEnvFlagName)
	if !principalSet && !envSet {
		flags.declared = ""
		return nil
	}
	if rejectsCallerFlags(cmd) {
		return &rejectionError{class: core.RejectionCLIValidation, err: errCallerFlagsNotAccepted}
	}
	if principalSet && envSet {
		return &rejectionError{class: core.RejectionCLIValidation, err: errCallerFlagsExclusive}
	}
	if principalSet {
		flags.declared = flags.principal
		return nil
	}
	flags.declared = ""
	if flags.principalEnv != "" {
		flags.declared = os.Getenv(flags.principalEnv)
	}
	return nil
}

// rejectsCallerFlags reports whether cmd or an ancestor carries
// rejectsCallerFlagsAnnotation.
func rejectsCallerFlags(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if _, ok := c.Annotations[rejectsCallerFlagsAnnotation]; ok {
			return true
		}
	}
	return false
}

// redactPrincipalArgs returns args with every --principal value replaced
// by core.CallerPlaceholder (SR-11.4): the token after a bare
// `--principal` (whatever it is, as the flag parser would take it), and
// the part after `--principal=`. A trailing `--principal` with no value is
// kept as is. --principal-env and its variable name, and every other
// token, are unchanged. Every position is redacted, including after `--`
// and on invocations rejected before parsing, so a value can never reach
// the row. args itself is never modified; when nothing needs redacting it
// is returned as is, so rows without the flag are byte-identical.
func redactPrincipalArgs(args []string) []string {
	const bare = "--" + principalFlagName
	const withValue = bare + "="
	var out []string
	set := func(i int, v string) {
		if out == nil {
			out = append([]string(nil), args...)
		}
		out[i] = v
	}
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == bare && i+1 < len(args):
			set(i+1, core.CallerPlaceholder)
			i++
		case strings.HasPrefix(args[i], withValue):
			set(i, withValue+core.CallerPlaceholder)
		}
	}
	if out == nil {
		return args
	}
	return out
}
