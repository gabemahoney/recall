package main

// Tests: SR-3.2 marker-hook guard (t3.d9w.4i.3s.8x).
//
// SR-3.2's run-phase marker mechanism depends on the ROOT command's
// PersistentPreRun always running so run-phase errors are classified
// correctly (not misfiled as cli_parse). With cobra's default
// EnableTraverseRunHooks=false, only the nearest PersistentPreRun in the
// command chain executes: a future subcommand that defines its own
// PersistentPreRun/PersistentPreRunE would silently shadow the root
// marker and break the classification.
//
// The SRD names two resolutions. Option (a) — THIS guard test — was
// chosen over option (b) EnableTraverseRunHooks. EnableTraverseRunHooks
// is a process-global cobra package variable: flipping it changes hook
// semantics for every cobra.Command in the process and hides the
// constraint in a distant global. The guard keeps the constraint local
// to the command tree and visible in the test suite: it fails loudly the
// moment any non-root command grows one of these hooks, without altering
// production behaviour.
//
// The guard walks the WIRED runtime tree returned by newRootCmd and
// fails if any command OTHER than the root defines PersistentPreRun or
// PersistentPreRunE. Cobra adds its default `help` and `completion`
// commands lazily (InitDefaultHelpCmd / InitDefaultCompletionCmd run
// inside ExecuteC), so the guard primes those before walking — otherwise
// the runtime tree would be under-covered. The walk carries no hardcoded
// command list, so subcommands added in future Epics are covered
// automatically.

import (
	"testing"

	"github.com/spf13/cobra"
)

// TestNoNonRootPersistentPreRun asserts the SR-3.2 invariant: only the
// root command may define a PersistentPreRun/PersistentPreRunE hook. See
// the file header for why option (a) (this guard) was chosen over option
// (b) (the process-global EnableTraverseRunHooks).
func TestNoNonRootPersistentPreRun(t *testing.T) {
	root := newRootCmd(nil, nil)

	// Prime the lazily-added default commands so the walk covers the full
	// runtime tree. Cobra installs `help` via InitDefaultHelpCmd and
	// `completion` via InitDefaultCompletionCmd only inside ExecuteC; a
	// walk of the freshly-built tree would miss them. Calling the init
	// functions here reproduces the runtime shape without executing.
	root.InitDefaultHelpCmd()
	root.InitDefaultCompletionCmd()

	var offenders []string
	walkCommandTree(root, func(cmd *cobra.Command) {
		if cmd == root {
			return
		}
		if cmd.PersistentPreRun != nil {
			offenders = append(offenders,
				cmd.CommandPath()+" defines PersistentPreRun")
		}
		if cmd.PersistentPreRunE != nil {
			offenders = append(offenders,
				cmd.CommandPath()+" defines PersistentPreRunE")
		}
	})

	if len(offenders) > 0 {
		t.Errorf("non-root command(s) define a PersistentPreRun hook, "+
			"which shadows the root SR-3.2 marker when "+
			"EnableTraverseRunHooks is false (cobra default):\n  %v\n"+
			"Move the logic into the root hook or reconsider the "+
			"marker design — do NOT flip EnableTraverseRunHooks (see "+
			"this file's header for the option (a) vs (b) rationale).",
			offenders)
	}
}

// walkCommandTree invokes fn on cmd and, recursively, every command in
// its subtree. No command list is hardcoded — Commands() enumerates the
// live children, so future subcommands are covered automatically.
func walkCommandTree(cmd *cobra.Command, fn func(*cobra.Command)) {
	fn(cmd)
	for _, child := range cmd.Commands() {
		walkCommandTree(child, fn)
	}
}
