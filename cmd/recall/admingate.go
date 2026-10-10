package main

// The admin gate on operator commands (SR-12.6, SR-3.4, SR-13.1,
// SR-15.1).
//
// In every connector deployment, enforced or disabled, and whenever a
// recall config file is invalid, every command under a command carrying
// requiresAdminAnnotation requires admin. The rule is core's
// (core.Deployment.AuthorizeOperator); this file applies it to the
// command tree. No registered command carries the annotation;
// admingate_test.go exercises the gate over a synthetic tree.
//
// # One registration-time mechanism
//
// A command carrying requiresAdminAnnotation puts its whole subtree
// behind the gate. installAdminGate walks the
// wired tree once, at registration, and wraps the RunE (or Run) of every
// runnable command under an annotated ancestor with requireOperatorAdmin,
// so a leaf added to the subtree later is gated with no code at its
// definition. No non-root persistent pre-run is used
// (persistentprerun_guard_test.go).
//
// # Where the gate runs
//
// buildRootCmd calls installAdminGate before installCallerFlagValidation
// and installStateDirFlagValidation, so a gated leaf runs, in order:
//
//  1. cobra's parsing (flags and the positional-argument count) and the
//     root PersistentPreRun;
//  2. the refusal of a --state-dir given empty (statedirflag.go);
//  3. the caller-flag validation (principal.go), which resolves the
//     declaration;
//  4. this gate;
//  5. the leaf's own body: its argument validation, state access and any
//     store open.
//
// The gate resolves the state directory and evaluates the deployment
// read-only (core.ResolveDeploymentStateDirReadOnly): it never sets the
// latch and never opens the database read-write, so a refused call
// changes nothing. In a connector deployment or under a config error it
// loads the admin secret through loadAdminSecret (adminsecret.go), which
// writes the secret's fixed message when the file is rejected or the
// secret insecure; in open mode nothing reads the secrets file and the
// gate writes nothing, so open-mode output and exit codes are unchanged
// (SR-17). A failure to resolve the state directory or probe the
// database fails the call closed with that error.
//
// # The refusal
//
// core.OperatorRefusalError, rendered by the execute seam as
// `recall: admin caller required` on stderr, exit code 1, nothing on
// stdout (the gate silences cobra's usage block on any error it
// returns). It is unstamped, so it is no invocation-log rejection class
// (SR-11.3), and it never echoes the declared value.

import (
	"io"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
)

// requiresAdminAnnotation marks a command whose subtree is admin-only in
// connector deployments and under a config error (installAdminGate). No
// registered command sets it.
const requiresAdminAnnotation = "recall/requires-admin"

// installAdminGate wraps every runnable command under a command carrying
// requiresAdminAnnotation (the annotated command included) so
// requireOperatorAdmin runs before its body. A Run-only command is
// converted to a RunE so it is gated too. Commands that run nothing
// (grouping commands, cobra's lazily-added help and completion
// commands) are not wrapped.
func installAdminGate(root *cobra.Command, flags *rootFlags, stderr io.Writer) {
	var walk func(cmd *cobra.Command, gated bool)
	walk = func(cmd *cobra.Command, gated bool) {
		if _, ok := cmd.Annotations[requiresAdminAnnotation]; ok {
			gated = true
		}
		if gated {
			gateCommand(cmd, flags, stderr)
		}
		for _, child := range cmd.Commands() {
			walk(child, gated)
		}
	}
	walk(root, false)
}

// gateCommand puts cmd's body behind requireOperatorAdmin when cmd is
// runnable.
func gateCommand(cmd *cobra.Command, flags *rootFlags, stderr io.Writer) {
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
		if err := requireOperatorAdmin(c, flags, stderr); err != nil {
			// Nothing reaches stdout: cobra would print the usage
			// block there for a RunE error.
			c.SilenceUsage = true
			return err
		}
		return run(c, args)
	}
}

// requireOperatorAdmin is the gate for one invocation of an operator
// command: nil when it may proceed, the refusal or a resolution failure
// otherwise (see the file comment).
func requireOperatorAdmin(cmd *cobra.Command, flags *rootFlags, stderr io.Writer) error {
	stateDir, err := resolveStateDir(flags)
	if err != nil {
		return err
	}
	deployment, err := core.ResolveDeploymentStateDirReadOnly(cmd.Context(), stateDir)
	if err != nil {
		return err
	}
	deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")
	return deployment.AuthorizeOperator(flags.callerDeclaration())
}
