package main

// The secrets file's readers on the CLI (SR-15.1, SR-11.2).
//
// The admin secret is read by `recall serve` once at start and by the
// CLI commands that resolve a caller (query, annotate, status, the
// membership reads `poster conversations` and `conversation members`, the
// Topic commands under `recall topic` (topic.go), and every command
// behind the admin gate, admingate.go) on every invocation, in a
// connector deployment or under a config error (serve never reaches the
// latter: it refuses to start on one). poster list, get and lookup,
// mcp-stdio and supervise never read it, and in open mode nothing does
// (core.Deployment.LoadAdminSecret returns an open deployment unchanged),
// so open-mode output stays byte-identical (SR-17); the Topic commands
// too read nothing in open mode. The one documented exception is the
// operator's `recall secrets check-exposure` (secrets.go), which reads
// the whole file in any deployment to count its values and never prints
// one.
//
// A Topic command loads the secret after its read-only deployment
// resolution and before its caller classification (tier 3), so a
// rejected or insecure secret's line is the call's first stderr line,
// ahead of any refusal. Topic commands never write the disabled-mode
// warning.
//
// Under a config error query, annotate and the membership reads still
// read the file before their access gate refuses, so stderr carries the
// secret's message line (when there is one) and then the refusal: the
// operator sees every problem with the deployment in one run. A command
// behind the admin gate, and an annotate by anyone but admin, likewise
// writes the message line before its "admin caller required" refusal.
//
// A rejected or insecure secret is never an error: the reader writes
// its fixed message (which names the file and the problem, never a
// value or its length) to stderr and carries on with admin disabled.

import (
	"fmt"
	"io"

	"github.com/gabemahoney/recall/internal/core"
)

// loadAdminSecret returns dep with its admin secret loaded
// (core.Deployment.LoadAdminSecret) and writes the secret's fixed
// message, when there is one, to stderr as one line after prefix
// ("recall:" for the CLI commands, "recall serve:" for serve).
func loadAdminSecret(dep core.Deployment, stateDir string, stderr io.Writer, prefix string) core.Deployment {
	dep = dep.LoadAdminSecret(stateDir)
	if msg := dep.AdminSecret.Message(); msg != "" {
		fmt.Fprintln(stderr, prefix, msg)
	}
	return dep
}
