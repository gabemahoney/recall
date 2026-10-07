package main

// The registration-time mechanism of the admin gate (admingate.go;
// SR-12.6): installAdminGate over a synthetic command tree, so a command
// added under an annotated ancestor is gated with no code at its
// definition.
//
// Covered:
//
//   - under a config error (an invalid visibility.yaml, no secrets file,
//     so admin is disabled), the annotated command itself, a RunE leaf
//     below it and a Run-only leaf below a grouping command below it all
//     return the core refusal without running their bodies, with usage
//     silenced, nothing written and the state directory unchanged; a
//     grouping command stays non-runnable, and a runnable sibling
//     outside the annotated subtree runs ungated;
//   - in open mode (an empty state directory) every gated body runs and
//     the gate writes nothing.
//
// Not here: who the wired `ingest` subtree lets through in each
// deployment state, and the walk over its real leaves
// (ingest_admin_gate_test.go); the rule itself (internal/core
// operator_test.go); the no-PersistentPreRun rule
// (persistentprerun_guard_test.go).

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// gateTreeAG is a synthetic tree and a record of which bodies ran.
type gateTreeAG struct {
	root *cobra.Command
	ran  map[string]bool
}

// newGateTreeAG builds:
//
//	root
//	├── ops        (annotated, RunE)
//	│   ├── group  (no body)
//	│   │   └── plain (Run only)
//	│   └── act    (RunE)
//	└── other      (RunE, not annotated)
//
// and installs the gate with stateDir and nothing declared.
func newGateTreeAG(stateDir string, stderr *bytes.Buffer) *gateTreeAG {
	g := &gateTreeAG{ran: map[string]bool{}}
	runE := func(name string) func(*cobra.Command, []string) error {
		return func(*cobra.Command, []string) error { g.ran[name] = true; return nil }
	}
	g.root = &cobra.Command{Use: "root", SilenceErrors: true}
	ops := &cobra.Command{Use: "ops", RunE: runE("ops"), Annotations: map[string]string{requiresAdminAnnotation: ""}}
	group := &cobra.Command{Use: "group"}
	plain := &cobra.Command{Use: "plain", Run: func(*cobra.Command, []string) { g.ran["plain"] = true }}
	act := &cobra.Command{Use: "act", RunE: runE("act")}
	other := &cobra.Command{Use: "other", RunE: runE("other")}
	group.AddCommand(plain)
	ops.AddCommand(group, act)
	g.root.AddCommand(ops, other)
	g.root.SetOut(new(bytes.Buffer))
	g.root.SetErr(new(bytes.Buffer))
	installAdminGate(g.root, &rootFlags{stateDir: stateDir}, stderr)
	return g
}

// execAG runs args on a fresh tree over stateDir and returns the tree,
// the executed command, the gate's stderr and the error.
func execAG(t *testing.T, stateDir string, args ...string) (*gateTreeAG, *cobra.Command, string, error) {
	t.Helper()
	var stderr bytes.Buffer
	g := newGateTreeAG(stateDir, &stderr)
	g.root.SetArgs(args)
	cmd, err := g.root.ExecuteC()
	return g, cmd, stderr.String(), err
}

// TestInstallAdminGate_GatesEveryRunnableUnderTheAnnotation: under a
// config error every runnable command at or below the annotation is
// refused before its body; open mode runs them all.
func TestInstallAdminGate_GatesEveryRunnableUnderTheAnnotation(t *testing.T) {
	isolate(t)
	configError := t.TempDir()
	testkit.VisibilityInvalidUnknownKey().Write(t, configError)
	open := t.TempDir()

	gated := []struct {
		name string
		args []string
	}{
		{"ops", []string{"ops"}},
		{"act", []string{"ops", "act"}},
		{"plain", []string{"ops", "group", "plain"}},
	}

	t.Run("config error", func(t *testing.T) {
		for _, c := range gated {
			t.Run(c.name, func(t *testing.T) {
				g, cmd, stderr, err := execAG(t, configError, c.args...)
				var refusal *core.OperatorRefusalError
				if !errors.As(err, &refusal) || err.Error() != core.RefusalAdminCallerRequired {
					t.Fatalf("err = %v, want the %q refusal", err, core.RefusalAdminCallerRequired)
				}
				if g.ran[c.name] {
					t.Errorf("%s's body ran despite the refusal", c.name)
				}
				if !cmd.SilenceUsage {
					t.Errorf("%s: usage not silenced on the refusal", c.name)
				}
				if stderr != "" {
					t.Errorf("gate stderr %q, want empty (no secrets file)", stderr)
				}
			})
		}
		t.Run("grouping command stays non-runnable", func(t *testing.T) {
			g := newGateTreeAG(configError, new(bytes.Buffer))
			group, _, err := g.root.Find([]string{"ops", "group"})
			if err != nil || group.Name() != "group" {
				t.Fatalf("test-setup: find ops group: %v", err)
			}
			if group.Runnable() {
				t.Errorf("ops group became runnable after installAdminGate")
			}
		})
		t.Run("state directory unchanged", func(t *testing.T) {
			entries, err := os.ReadDir(configError)
			if err != nil {
				t.Fatalf("read state dir: %v", err)
			}
			if len(entries) != 1 {
				names := make([]string, 0, len(entries))
				for _, e := range entries {
					names = append(names, e.Name())
				}
				t.Errorf("state dir holds %v after refused calls, want only the visibility.yaml the test wrote", names)
			}
		})
		t.Run("other is not gated", func(t *testing.T) {
			g, _, stderr, err := execAG(t, configError, "other")
			if err != nil || !g.ran["other"] || stderr != "" {
				t.Fatalf("other: err %v, ran %v, stderr %q; want nil, true, empty", err, g.ran["other"], stderr)
			}
		})
	})

	t.Run("open", func(t *testing.T) {
		for _, c := range gated {
			t.Run(c.name, func(t *testing.T) {
				g, _, stderr, err := execAG(t, open, c.args...)
				if err != nil || !g.ran[c.name] || stderr != "" {
					t.Fatalf("%s: err %v, ran %v, stderr %q; want nil, true, empty", c.name, err, g.ran[c.name], stderr)
				}
			})
		}
	})
}
