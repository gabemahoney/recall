package acceptance

// Binding-purity regression test (t3.o7w.w7.5k.z7). Drives the SR-7.1
// import-graph analyzer (testkit/audit) against the real thin-binding
// packages and proves the analyzer's negative sensitivity via a
// synthetic fixture whose sole production import is a forbidden path.
//
// Two-binding positive coverage & recorded SRD-4.1 deviation:
//
//   SRD SR-4.1 literally says the positive gate must analyze exactly
//   internal/mcp and cmd/recall. That is unimplementable as one Analyze
//   call under DefaultBindingForbidden: cmd/recall is the composition
//   root and LEGITIMATELY imports internal/embed/{tei,fake} in
//   production code (cmd/recall/query.go) to wire the backends, which
//   DefaultBindingForbidden forbids. This deviation was decided at
//   hatching and PM-verified. The two-binding positive coverage is
//   therefore split across two tests: TestBindingPurity_RealBindings
//   analyzes internal/mcp under DefaultBindingForbidden (scenario (a));
//   TestBindingPurity_CmdRecallCharter covers cmd/recall with a bespoke
//   rule set (cmdRecallForbidden) that permits its legitimate embed
//   imports while still forbidding a direct internal/store or
//   internal/namematch import (scenario (c)).
//
// Scenarios:
//
//   (a) Positive gate — Analyze(internal/mcp, DefaultBindingForbidden)
//       returns zero violations. A regression here signals a real
//       SR-7.1 breach: a binding acquired a forbidden below-core import.
//
//   (b) Negative sensitivity — a fixture package written under
//       t.TempDir(), whose only production import is
//       internal/store, is analyzed with DefaultBindingForbidden. We
//       assert exactly one violation is reported and it names the
//       expected import + reason. build.ImportDir happily parses the
//       fixture even though it is not module-resolvable, because the
//       analyzer never asks the loader to type-check the imports —
//       pkg.Imports comes straight from the parser.
//
//   (c) cmd/recall purity — Analyze(cmd/recall, cmdRecallForbidden)
//       returns zero violations. The composition root may wire the
//       embed backends but must reach the store and the SR-8.6 name
//       matcher (internal/namematch) only through core.
//
//   (d) Name-matcher sensitivity (SR-17 / SR-18.5) — a fixture
//       importing internal/namematch is reported under BOTH rule sets
//       the positive gates use: DefaultBindingForbidden (internal/mcp)
//       and cmdRecallForbidden (cmd/recall). The cmd/recall row's
//       fixture also imports an embed backend, proving the extended
//       rule still permits it. Together with (a) and (c) this shows
//       both bindings are analyzed with the matcher forbidden and that
//       a binding import of it would fail the gate.

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/testkit/audit"
)

const nameMatcherPath = "github.com/gabemahoney/recall/internal/namematch"

// cmdRecallForbidden is the cmd/recall charter: the composition root
// LEGITIMATELY imports internal/embed/* backends to wire them (that's
// the whole point of a composition root, per the main.go charter), so
// it cannot use DefaultBindingForbidden. It must still never touch
// internal/store or internal/namematch directly; store access and name
// matching live inside core.
var cmdRecallForbidden = []audit.Rule{
	{
		Path:   "github.com/gabemahoney/recall/internal/store",
		Reason: "cmd/recall charter: store access lives inside core, not the composition root.",
	},
	{
		Path:   nameMatcherPath,
		Reason: "cmd/recall charter (SR-8.6): bindings reach the name matcher only through core.",
	},
}

func TestBindingPurity_RealBindings(t *testing.T) {
	t.Parallel()

	cfg := audit.Config{
		Targets: []audit.Target{
			{ImportPath: "github.com/gabemahoney/recall/internal/mcp"},
		},
		Forbidden: audit.DefaultBindingForbidden,
	}

	violations, err := audit.Analyze(cfg)
	if err != nil {
		t.Fatalf("audit.Analyze on real bindings: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("SR-7.1 binding purity breached — %d violation(s):\n%s",
			len(violations), audit.FormatViolations(violations))
	}
}

func TestBindingPurity_CmdRecallCharter(t *testing.T) {
	t.Parallel()

	cfg := audit.Config{
		Targets: []audit.Target{
			{ImportPath: "github.com/gabemahoney/recall/cmd/recall"},
		},
		Forbidden: cmdRecallForbidden,
	}

	violations, err := audit.Analyze(cfg)
	if err != nil {
		t.Fatalf("audit.Analyze on cmd/recall: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("cmd/recall charter breached — %d violation(s):\n%s",
			len(violations), audit.FormatViolations(violations))
	}
}

func TestBindingPurity_NameMatcherForbidden(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		forbidden []audit.Rule
		src       string
	}{
		{
			name:      "internal/mcp rule set (DefaultBindingForbidden)",
			forbidden: audit.DefaultBindingForbidden,
			src: `package badbinding

import _ "github.com/gabemahoney/recall/internal/namematch"
`,
		},
		{
			name:      "cmd/recall rule set (cmdRecallForbidden)",
			forbidden: cmdRecallForbidden,
			src: `package main

import (
	_ "github.com/gabemahoney/recall/internal/embed/tei"
	_ "github.com/gabemahoney/recall/internal/namematch"
)
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "fixture.go"), []byte(tc.src), 0o644); err != nil {
				t.Fatalf("write fixture: %v", err)
			}

			violations, err := audit.Analyze(audit.Config{
				Targets:   []audit.Target{{Dir: dir}},
				Forbidden: tc.forbidden,
			})
			if err != nil {
				t.Fatalf("audit.Analyze on fixture: %v", err)
			}
			if len(violations) != 1 {
				t.Fatalf("want exactly 1 violation (the name matcher), got %d:\n%s",
					len(violations), audit.FormatViolations(violations))
			}
			if got := violations[0].Import; got != nameMatcherPath {
				t.Errorf("violation.Import = %q, want %q", got, nameMatcherPath)
			}
			if violations[0].Reason == "" {
				t.Errorf("violation.Reason is empty; the name-matcher rule should carry its rationale")
			}
		})
	}
}

func TestBindingPurity_NegativeSensitivity(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// A minimal package whose sole production import is the forbidden
	// internal/store path. The blank import means the parser records
	// it in pkg.Imports without any downstream symbol reference — the
	// analyzer reads pkg.Imports, so this is the tightest positive
	// signal we can generate.
	src := `package badbinding

import _ "github.com/gabemahoney/recall/internal/store"
`
	if err := os.WriteFile(filepath.Join(dir, "badbinding.go"), []byte(src), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	cfg := audit.Config{
		Targets:   []audit.Target{{Dir: dir}},
		Forbidden: audit.DefaultBindingForbidden,
	}

	violations, err := audit.Analyze(cfg)
	if err != nil {
		t.Fatalf("audit.Analyze on fixture: %v", err)
	}
	if len(violations) != 1 {
		t.Fatalf("fixture: want exactly 1 violation, got %d:\n%s",
			len(violations), audit.FormatViolations(violations))
	}
	v := violations[0]
	if v.Import != "github.com/gabemahoney/recall/internal/store" {
		t.Errorf("violation.Import = %q, want internal/store", v.Import)
	}
	if v.Package != dir {
		t.Errorf("violation.Package = %q, want fixture dir %q", v.Package, dir)
	}
	if v.Reason == "" {
		t.Errorf("violation.Reason is empty; DefaultBindingForbidden should carry an SR-7.1 rationale")
	}
}

func TestBindingPurity_CustomRuleAgainstFixture(t *testing.T) {
	t.Parallel()

	// A second fixture proves Config.Forbidden is honored even when the
	// forbidden path is a synthetic, non-existent module path — the
	// analyzer is pure string equality on pkg.Imports, so this pins
	// that contract explicitly.
	dir := t.TempDir()
	src := `package fakebinding

import _ "example.com/forbidden/pkg"
`
	if err := os.WriteFile(filepath.Join(dir, "fakebinding.go"), []byte(src), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	cfg := audit.Config{
		Targets: []audit.Target{{Dir: dir}},
		Forbidden: []audit.Rule{{
			Path:   "example.com/forbidden/pkg",
			Reason: "synthetic rule under test",
		}},
	}

	violations, err := audit.Analyze(cfg)
	if err != nil {
		t.Fatalf("audit.Analyze on fake fixture: %v", err)
	}
	if len(violations) != 1 {
		t.Fatalf("fake fixture: want exactly 1 violation, got %d:\n%s",
			len(violations), audit.FormatViolations(violations))
	}
	if got, want := violations[0].Import, "example.com/forbidden/pkg"; got != want {
		t.Errorf("violation.Import = %q, want %q", got, want)
	}
	if got, want := violations[0].Reason, "synthetic rule under test"; got != want {
		t.Errorf("violation.Reason = %q, want %q", got, want)
	}
}
