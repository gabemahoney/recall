// Package audit is exported test infrastructure for SR-7.1 binding-
// purity checks: given a Go package's import path (or on-disk
// directory), it loads the PRODUCTION (non-test) import list via
// go/build and reports every import that falls into the caller-supplied
// forbidden set.
//
// # Precedent
//
// internal/core/imports_test.go already uses go/build.Default.Import to
// enforce a per-package forbidden set (SR-9 core-purity). This package
// generalizes that pattern:
//
//   - Analyze accepts either a Go import path OR a filesystem directory
//     (matching build.Import's srcDir semantics).
//   - The forbidden set is a parameter, not a package-scope literal, so
//     the same analyzer covers internal/mcp, cmd/recall, and any
//     future binding by supplying the appropriate set.
//   - Test files (TestGoFiles, XTestGoFiles) are EXCLUDED — the audit
//     is about the production surface, and tests legitimately import
//     packages they exercise.
//
// # Allowed vs Forbidden
//
// The Default* helpers below encode the SR-7.1 binding rule:
// binding packages may import internal/core, internal/coretype,
// internal/config, internal/serve, internal/ident (the stdlib-only
// SR-1 identifier rules), stdlib, and the MCP SDK — nothing else in
// the internal/ tree. Callers who want a stricter allow-list
// pass their own Config.Forbidden set (the analyzer treats a match on
// Forbidden as the failure signal; there is no "allowed" list check
// because that would inhibit legitimate stdlib / SDK dependencies).
//
// # No test cases inside this package
//
// This is production-quality library code (living under testkit/ for
// clarity). Downstream tests instantiate Config, call Analyze, and
// t.Errorf on the returned Violations. Keeping the analyzer test-free
// lets a synthetic-violation fixture live in the test that consumes it
// without dragging fixture management into the library.
package audit

import (
	"fmt"
	"go/build"
	"sort"
)

// DefaultBindingForbidden is the SR-7.1 forbidden-set applicable to
// every thin binding package (internal/mcp, cmd/recall and any
// future binding). Each entry documents which SR-7.1 promise
// it protects. Callers can extend or replace this list via Config.
//
// The list is exhaustive with respect to the CURRENT below-core tree:
// internal/store (persistence), internal/worker (async drain),
// internal/ingest (write-path), the JSONL connector
// internal/ingest/jsonl and the Slack connector
// internal/ingest/slack/slackconn, internal/embed and its backends
// (vector generation), internal/llm (LLM sidecar),
// internal/connector (the connector cycle runner) and
// internal/namematch (the SR-8.6 name matcher). A future new
// below-core package must be added here explicitly — an omission is
// caught during code review, not silently by the analyzer.
var DefaultBindingForbidden = []Rule{
	{
		Path:   "github.com/gabemahoney/recall/internal/store",
		Reason: "SR-7.1: bindings are thin translators; store access lives inside core, not the binding.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/worker",
		Reason: "SR-7.1: bindings must not depend on the async drain worker; queries are independent of worker health.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/ingest",
		Reason: "SR-7.1: ingest is the write-path; a binding that touched it would bypass the core.IngestSink contract.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/ingest/testingester",
		Reason: "SR-7.1: testingester is a test-only ingester and must not appear in production sources.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/ingest/jsonl",
		Reason: "SR-7.1 / SR-6: the JSONL connector is a write-path source driven by the connector cycle runner at the composition root, not by a binding.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/ingest/slack/slackconn",
		Reason: "SR-7.1 / SR-5: the Slack connector is a write-path source (and holds the instance's Slack token) driven by the connector cycle runner at the composition root, not by a binding.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/embed",
		Reason: "SR-7.1: embedder selection lives at the composition root; a binding importing embed pulls backend selection into the wrong layer.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/embed/tei",
		Reason: "SR-7.1: TEI embedder backend belongs behind the composition root, not in a binding.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/embed/fake",
		Reason: "SR-7.1: the deterministic fake embedder is test-only and must not appear in a binding's production sources.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/llm",
		Reason: "SR-7.1: LLM sidecar access belongs behind the async chunker/summariser, not in the query/annotate binding.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/connector",
		Reason: "SR-7.1 / SR-4.2: the connector cycle runner is background ingest wired at the composition root; a binding that imported it would drive connector cycles from a request path.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/namematch",
		Reason: "SR-17 / SR-8.6: the name matcher is a below-core package; bindings reach name lookup only through core, so CLI and MCP rank names through one path.",
	},
}

// Rule is one entry in the forbidden set. Path is a fully-qualified
// Go import path (matching build.Package.Imports strings verbatim);
// Reason is the human-readable justification a Violation surfaces.
type Rule struct {
	Path   string
	Reason string
}

// Target names one package to analyze. Either ImportPath or Dir must
// be set (both is allowed — Dir wins as the srcDir for build.Import
// resolution). This matches build.Default.Import's dual mode: a Go
// import path resolved through GOPATH/module, or a filesystem
// directory analyzed in place. Synthetic-fixture tests use Dir; the
// canonical binding audit uses ImportPath.
type Target struct {
	// ImportPath, when non-empty, is the package's Go import path.
	// Passed to build.Default.Import as the path argument.
	ImportPath string

	// Dir, when non-empty, is the on-disk directory. Passed to
	// build.Default.ImportDir when ImportPath is empty; otherwise
	// used as the srcDir hint for build.Import.
	Dir string
}

// Config controls one Analyze invocation.
type Config struct {
	// Targets is the packages to inspect. Each yields zero or more
	// Violations in the returned slice.
	Targets []Target

	// Forbidden is the deny-set. A Target's production import matches
	// a Rule when the import string equals Rule.Path exactly (no
	// prefix matching — internal/embed vs internal/embed/fake stay
	// distinct so a caller can allow one and forbid the other).
	// Empty Forbidden means "no violations possible" and returns
	// without inspecting any target — a caller bug the audit
	// deliberately does not paper over with a default.
	Forbidden []Rule
}

// Violation names one forbidden import found in one target. Package
// is the target the analyzer was inspecting; Import is the offending
// path; Reason is the Rule's justification.
type Violation struct {
	Package string
	Import  string
	Reason  string
}

// Analyze inspects each Target's production sources and returns the
// aggregate list of Violations, sorted (Package, Import) for stable
// diagnostics. A load error on any Target aborts with a wrapped error
// naming the target — a partial-analysis result would mislead a caller
// into thinking the passing targets are clean.
//
// Production sources are pkg.GoFiles PLUS pkg.CgoFiles (matching
// build.Package.Imports semantics). Test files (pkg.TestGoFiles and
// pkg.XTestGoFiles) are excluded because tests legitimately import
// packages they exercise; that surface is not the SR-7.1 binding
// contract.
func Analyze(cfg Config) ([]Violation, error) {
	if len(cfg.Forbidden) == 0 {
		return nil, fmt.Errorf("audit.Analyze: Config.Forbidden is empty; nothing to enforce")
	}
	forbidden := make(map[string]string, len(cfg.Forbidden))
	for _, r := range cfg.Forbidden {
		if r.Path == "" {
			return nil, fmt.Errorf("audit.Analyze: Rule with empty Path")
		}
		forbidden[r.Path] = r.Reason
	}

	var out []Violation
	for _, t := range cfg.Targets {
		if t.ImportPath == "" && t.Dir == "" {
			return nil, fmt.Errorf("audit.Analyze: Target with neither ImportPath nor Dir")
		}
		pkg, err := loadPackage(t)
		if err != nil {
			return nil, fmt.Errorf("audit.Analyze: load %s: %w", targetLabel(t), err)
		}
		for _, imp := range pkg.Imports {
			reason, bad := forbidden[imp]
			if !bad {
				continue
			}
			out = append(out, Violation{
				Package: targetLabel(t),
				Import:  imp,
				Reason:  reason,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Package != out[j].Package {
			return out[i].Package < out[j].Package
		}
		return out[i].Import < out[j].Import
	})
	return out, nil
}

// loadPackage dispatches to build.Default.ImportDir when the caller
// supplied only a Dir, and to build.Default.Import otherwise. The
// build.FindOnly mode is deliberately NOT used — we need pkg.Imports,
// which requires the parser to run.
func loadPackage(t Target) (*build.Package, error) {
	if t.ImportPath == "" {
		return build.Default.ImportDir(t.Dir, 0)
	}
	srcDir := t.Dir
	// build.Import requires a non-empty srcDir for relative paths;
	// for a fully-qualified import path any writable directory works.
	// Falling back to "." matches the internal/core precedent.
	if srcDir == "" {
		srcDir = "."
	}
	return build.Default.Import(t.ImportPath, srcDir, 0)
}

// targetLabel returns a human-readable identifier for diagnostics.
// ImportPath wins when both fields are set — an audit consumer reads
// Violation.Package looking for a familiar Go path.
func targetLabel(t Target) string {
	if t.ImportPath != "" {
		return t.ImportPath
	}
	return t.Dir
}

// FormatViolations returns a multi-line diagnostic suitable for
// t.Errorf. Empty input returns the empty string so a caller can
// unconditionally call it inside an if len(v) > 0 branch and see a
// clean "" when there are no violations.
func FormatViolations(v []Violation) string {
	if len(v) == 0 {
		return ""
	}
	var s string
	for i, x := range v {
		if i > 0 {
			s += "\n"
		}
		s += fmt.Sprintf("%s imports %q — %s", x.Package, x.Import, x.Reason)
	}
	return s
}
