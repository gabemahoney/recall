package main

// Scope: INVESTIGATION probe (subtask t3.d9w.4i.3s.az of Task t2.d9w.4i.3s,
// Epic t1.d9w.4i, SRD t1.pss.22 SR-3.2). Empirically pins, on the pinned
// cobra v1.10.2 (go.mod) and on the WIRED tree returned by newRootCmd, which
// half of the SR-3.2 cli_parse/cli_validation discriminator observes each
// real parse-rejection shape this CLI can produce:
//
//   - the flag-error hook (cobra SetFlagErrorFunc), which fires only for
//     pflag ParseFlags failures, and
//   - the unset root PersistentPreRun marker (marker unset AND error non-nil
//     => "cobra never reached execution" => cli_parse).
//
// It also confirms the no-error paths return nil error so the marker rule
// cannot misfire, and it demonstrates the SR-3.2 ordering claim that
// Args/ValidateArgs rejections run BEFORE any persistent-pre-run hook on
// v1.10.2. Two shapes the ticket framed as rejections turned out empirically
// to be NO-ERROR paths on v1.10.2: `help <badtopic>` (help's Run prints
// "Unknown help topic" but returns nil) and `completion <badshell>` (resolves
// to the non-runnable completion parent, which prints usage and returns nil).
// For the runnable no-error paths (help, __complete) cobra reaches the root
// PersistentPreRun loop, so the marker DOES run — but with a nil error the
// discriminator classifies no-row (nil error is checked before the marker),
// so the marker running there is harmless.
//
// This file attaches TEMPORARY probes (a flag-error func and a root
// PersistentPreRun) to the real newRootCmd tree per invocation and executes
// in-process via the same Execute-style ExecuteC path main.go uses. It does
// NOT change production behavior: probes live only on the throwaway tree each
// probe builds. It deliberately does not assert stderr bytes or exit codes —
// those are pinned by main_test.go; this file pins only WHICH mechanism half
// sees each shape.

import (
	"bytes"
	"io"
	"testing"

	"github.com/spf13/cobra"
)

// probeResult records what the two SR-3.2 mechanism halves observed for one
// invocation of the wired tree.
type probeResult struct {
	// flagHookSaw is true iff cobra routed the failure through the root
	// SetFlagErrorFunc (i.e. a pflag ParseFlags failure on the resolved
	// command). This is the flag-error-hook half of the discriminator.
	flagHookSaw bool
	// preRunRan is true iff the root PersistentPreRun executed before the
	// invocation returned. When an error is returned with preRunRan==false,
	// the unset-marker rule classifies it (cobra never reached execution).
	preRunRan bool
	// err is the error ExecuteC returned (nil on the no-error paths).
	err error
}

// runProbe builds a fresh wired tree via newRootCmd, attaches temporary
// SR-3.2 probes to its ROOT (the flag-error func propagates to children via
// cobra's FlagErrorFunc() parent walk, and a root PersistentPreRun is the
// exact marker site the mechanism will use), and executes args in-process.
// It returns which half observed the outcome. Output is discarded; this probe
// pins classification, not bytes.
func runProbe(t *testing.T, args ...string) probeResult {
	t.Helper()
	isolate(t)

	var res probeResult
	var sink bytes.Buffer

	root := newRootCmd(io.Discard, io.Discard)
	root.SetArgs(args)
	root.SetOut(&sink)
	root.SetErr(&sink)

	// Flag-error-hook half: cobra calls FlagErrorFunc()(c, err) only from the
	// ParseFlags failure branch of Command.execute. Setting it on the root
	// covers every subcommand because FlagErrorFunc() walks to the parent
	// when a child has none.
	root.SetFlagErrorFunc(func(c *cobra.Command, err error) error {
		res.flagHookSaw = true
		return err
	})

	// Unset-marker half: the mechanism keys off a root PersistentPreRun. If it
	// runs, cobra reached execution (post-parse, post-Args); if the invocation
	// still errored with this false, the unset-marker rule owns the class.
	root.PersistentPreRun = func(_ *cobra.Command, _ []string) {
		res.preRunRan = true
	}

	_, res.err = root.ExecuteC()
	return res
}

// classify names the SR-3.2 outcome class implied by a probeResult, using the
// exact discriminator Task 2 will implement:
//   - err==nil                         => no-row  (marker rule cannot misfire)
//   - flag hook saw it                 => cli_parse (flag-parse rejection)
//   - err!=nil && preRun did NOT run   => cli_parse (unset-marker rule)
//   - err!=nil && preRun DID run       => cli_validation (reached execution)
func classify(r probeResult) string {
	switch {
	case r.err == nil:
		return "no-row"
	case r.flagHookSaw:
		return "cli_parse"
	case !r.preRunRan:
		return "cli_parse"
	default:
		return "cli_validation"
	}
}

// TestParseShapeProbe_ClassificationTable pins, per real shape, which SR-3.2
// mechanism half observes it and the resulting class. The want* fields encode
// the empirically pinned determination; a cobra upgrade that shifts any shape
// fails here loudly.
func TestParseShapeProbe_ClassificationTable(t *testing.T) {
	cases := []struct {
		name         string
		args         []string
		wantFlagHook bool
		wantPreRun   bool
		wantErr      bool
		wantClass    string
	}{
		// --- parse-rejection shapes -------------------------------------

		// Unknown command: cobra's Find/legacyArgs returns the error BEFORE
		// Command.execute is ever entered, so neither ParseFlags (flag hook)
		// nor PersistentPreRun runs. Unset-marker rule owns it.
		{"unknown_command", []string{"nosuchcmd"}, false, false, true, "cli_parse"},

		// Unknown flag: pflag ParseFlags fails inside execute -> FlagErrorFunc.
		{"unknown_flag", []string{"query", "--no-such-flag"}, true, false, true, "cli_parse"},

		// Missing flag value (value-consuming flag as last token): pflag
		// ParseFlags fails -> FlagErrorFunc.
		{"missing_flag_value", []string{"query", "--k"}, true, false, true, "cli_parse"},

		// Invalid flag value, integer conversion (--k is IntVar): pflag
		// conversion failure inside ParseFlags -> FlagErrorFunc.
		{"invalid_int_flag", []string{"query", "--k", "notanint"}, true, false, true, "cli_parse"},

		// Invalid flag value, float conversion (--half-life-days is
		// Float64Var): pflag conversion failure -> FlagErrorFunc.
		{"invalid_float_flag", []string{"query", "--half-life-days", "notafloat"}, true, false, true, "cli_parse"},

		// Args-validator rejections. ValidateArgs runs in Command.execute
		// AFTER ParseFlags (so the flag hook never sees it) but BEFORE the
		// PersistentPreRun loop (so the marker stays unset). Unset-marker
		// rule owns every one -> cli_parse.
		{"noargs_status", []string{"status", "extra"}, false, false, true, "cli_parse"},      // cobra.NoArgs
		{"noargs_serve", []string{"serve", "extra"}, false, false, true, "cli_parse"},        // cobra.NoArgs
		{"noargs_mcpstdio", []string{"mcp-stdio", "extra"}, false, false, true, "cli_parse"}, // cobra.NoArgs
		// ExactArgs(1) lives on the LEAF `ingest slack forget <channel-id>`,
		// NOT on the `ingest` grouping command (a common misread of the
		// ticket): `ingest` is a non-runnable parent (see below). Probe the
		// real ExactArgs shape at the leaf, too-few and too-many.
		{"exactargs_forget_zero", []string{"ingest", "slack", "forget"}, false, false, true, "cli_parse"},          // ExactArgs(1), too few
		{"exactargs_forget_two", []string{"ingest", "slack", "forget", "a", "b"}, false, false, true, "cli_parse"}, // ExactArgs(1), too many
		{"maxnargs_query", []string{"query", "a", "b"}, false, false, true, "cli_parse"},                           // cobra.MaximumNArgs(1)
		{"maxnargs_annotate", []string{"annotate", "a", "b"}, false, false, true, "cli_parse"},                     // cobra.MaximumNArgs(1)

		// Non-runnable grouping command with excess args: `ingest` has no Run
		// and no Args validator, so cobra prints its help and returns NIL
		// error. This is a NO-ROW path, not a rejection — the marker rule
		// cannot misfire on it. (Extra positionals do not turn it into a
		// rejection because ArbitraryArgs is the default validator.)
		{"ingest_group_bare", []string{"ingest"}, false, false, false, "no-row"},

		// Auto-added-command shapes.
		//
		// `completion nosuchshell`: EMPIRICAL SURPRISE. The completion command
		// is a non-runnable parent carrying real subcommands (bash/zsh/...).
		// cobra resolves `nosuchshell` down to `completion`, finds it not
		// runnable, prints completion usage, and returns NIL error (flag.ErrHelp
		// swallowed). It does NOT produce an unknown-command rejection. So this
		// is a NO-ROW path — the marker rule does not misfire.
		{"completion_bad_shell", []string{"completion", "nosuchshell"}, false, false, false, "no-row"},

		// `help nosuchtopic`: the auto-added help command's Run prints
		// "Unknown help topic" but returns NIL error. The help command IS
		// runnable, so cobra reaches the PersistentPreRun loop (preRun runs)
		// — but err stays nil, so classify() returns no-row (err==nil is
		// checked first). No misfire.
		{"help_bad_topic", []string{"help", "nosuchtopic"}, false, true, false, "no-row"},

		// --- no-error paths (marker rule must not misfire) ---------------

		// Bare recall: root is not Runnable, cobra returns flag.ErrHelp which
		// ExecuteC swallows to nil. No error, preRun does not run.
		{"bare_recall", nil, false, false, false, "no-row"},

		// --help flag: cobra returns flag.ErrHelp from execute BEFORE the
		// PersistentPreRun loop, so preRun does NOT run; ExecuteC swallows it
		// to nil.
		{"help_flag", []string{"--help"}, false, false, false, "no-row"},
		// `help` command: the help command is runnable, so cobra reaches the
		// PersistentPreRun loop (preRun runs) then returns nil.
		{"help_command", []string{"help"}, false, true, false, "no-row"},

		// completion (no shell arg): non-runnable parent, cobra prints its
		// help and returns nil via the flag.ErrHelp path — preRun does NOT run.
		{"completion_bare", []string{"completion"}, false, false, false, "no-row"},

		// __complete: the hidden completion driver is runnable and always
		// returns nil so shells get output rather than an error exit; it
		// reaches the PersistentPreRun loop (preRun runs).
		{"__complete", []string{"__complete", "que", ""}, false, true, false, "no-row"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runProbe(t, tc.args...)

			if (got.err != nil) != tc.wantErr {
				t.Fatalf("err presence: got err=%v, want wantErr=%v", got.err, tc.wantErr)
			}
			if got.flagHookSaw != tc.wantFlagHook {
				t.Errorf("flag-error hook: got saw=%v, want %v (err=%v)", got.flagHookSaw, tc.wantFlagHook, got.err)
			}
			if got.preRunRan != tc.wantPreRun {
				t.Errorf("root PersistentPreRun ran: got %v, want %v (err=%v)", got.preRunRan, tc.wantPreRun, got.err)
			}
			if cls := classify(got); cls != tc.wantClass {
				t.Errorf("class: got %q, want %q (flagHook=%v preRun=%v err=%v)",
					cls, tc.wantClass, got.flagHookSaw, got.preRunRan, got.err)
			}
		})
	}
}

// TestParseShapeProbe_ArgsRejectionBeforePersistentPreRun demonstrates the
// SRD SR-3.2 ordering claim explicitly on v1.10.2: an Args-validator rejection
// (here cobra.NoArgs on `status`) fires BEFORE any root PersistentPreRun. If a
// future cobra reversed this ordering, the marker would be SET at rejection
// time and the shape would misclassify as cli_validation — this test is the
// canary for that regression.
func TestParseShapeProbe_ArgsRejectionBeforePersistentPreRun(t *testing.T) {
	isolate(t)

	var preRunRan bool
	var sink bytes.Buffer

	root := newRootCmd(io.Discard, io.Discard)
	root.SetArgs([]string{"status", "unexpected-positional"})
	root.SetOut(&sink)
	root.SetErr(&sink)
	root.PersistentPreRun = func(_ *cobra.Command, _ []string) {
		preRunRan = true
	}

	_, err := root.ExecuteC()
	if err == nil {
		t.Fatalf("expected NoArgs rejection on `status extra`, got nil error")
	}
	if preRunRan {
		t.Fatalf("root PersistentPreRun ran before an Args-validator rejection; " +
			"SR-3.2 unset-marker rule would misclassify this shape as cli_validation")
	}
}
