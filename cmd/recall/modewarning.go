package main

// The disabled-mode warning on the CLI and at serve start (SR-13.1, PRD
// Q8).
//
// In disabled mode (a connector deployment whose valid visibility.yaml
// says enforce: false) every caller sees everything, so the operator is
// warned: one fixed line, core.DisabledModeWarning, on stderr at every
// serve start and on every CLI read (query in every mode and the poster
// reads; Epic 14's membership reads use the same helper). Status carries
// the same condition in-band (mode "disabled" and mode_warnings), so
// stdout, --json output and MCP tool results are unchanged and surface
// parity holds. In open and enforced mode, and under a config error,
// nothing is written.

import (
	"context"
	"fmt"
	"io"

	"github.com/gabemahoney/recall/internal/core"
)

// warnDisabledMode writes core.DisabledModeWarning to stderr as one line
// after prefix ("recall:" for the CLI commands, "recall serve:" for
// serve) when dep is in disabled mode, and nothing otherwise.
func warnDisabledMode(dep core.Deployment, stderr io.Writer, prefix string) {
	if dep.EnforcementDisabled() {
		fmt.Fprintln(stderr, prefix, core.DisabledModeWarning)
	}
}

// warnDisabledModeStateDir is warnDisabledMode for a CLI read that
// resolves no deployment of its own (the poster reads, whose records are
// open): it evaluates stateDir read-only
// (core.ResolveDeploymentStateDirReadOnly), which never sets the latch
// and never opens the database read-write, and warns in disabled mode.
// It never fails the read: a config error is not disabled mode, and a
// failure to probe the database writes nothing, so the command's exit
// code and stdout are the same as without it.
func warnDisabledModeStateDir(ctx context.Context, stateDir string, stderr io.Writer) {
	dep, err := core.ResolveDeploymentStateDirReadOnly(ctx, stateDir)
	if err != nil {
		// A probe failure is not this command's concern: the read
		// reports its own database errors, and without an evaluation
		// there is no mode to warn about.
		return
	}
	warnDisabledMode(dep, stderr, "recall:")
}
