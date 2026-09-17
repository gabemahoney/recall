package fake_test

// Tests: zero-HTTP structural isolation for the fake llm.Client
// (t3.o7w.fq.27.nf — ticket's "zero HTTP calls observed from the
// fakes" acceptance criterion, restated as an import-graph assertion
// per the Stale-check amendments).
//
// The fake takes no URL / no transport by construction — its
// constructor signature contains no HTTP-shaped fields, so there is
// no seam through which a stray request could leave the process. We
// pin that structural invariant here rather than rely on the caller
// never wiring one: a future edit that pulls in net/http (say, to
// stand up a local mock server) would silently invalidate the
// tier-2 promise. Following the pattern in
// internal/core/imports_test.go so the two isolation assertions read
// the same way to a maintainer.

import (
	"go/build"
	"testing"
)

// forbiddenImportsFake lists the packages the fake llm.Client must
// never carry in its production sources. `net/http` is the primary
// entry — every rationale comment in the fake insists it never
// touches the network, and this test enforces that at build time.
var forbiddenImportsFake = []struct {
	Path   string
	Reason string
}{
	{
		Path:   "net/http",
		Reason: "zero-HTTP by construction: the fake takes no URL/transport; a net/http import would silently open a seam for a stray outbound request.",
	},
	{
		Path:   "net",
		Reason: "the fake is a pure-Go schema-dispatching responder; net-level primitives have no place in the hot path.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/llm/http",
		Reason: "guardrails: the real HTTP-backed client MUST NOT be transitively pulled in by the fake package.",
	},
}

// TestFake_ImportGraphExcludesNetworkPackages inspects the fake
// package's production import list and fails on any forbidden entry.
// Test-only files (this one included) are excluded — the fake's tests
// are free to import net/http if a future case ever needs it.
func TestFake_ImportGraphExcludesNetworkPackages(t *testing.T) {
	pkg, err := build.Default.Import(
		"github.com/gabemahoney/recall/internal/llm/fake",
		"", 0,
	)
	if err != nil {
		t.Fatalf("build.Import(internal/llm/fake): %v", err)
	}
	seen := make(map[string]struct{}, len(pkg.Imports))
	for _, imp := range pkg.Imports {
		seen[imp] = struct{}{}
	}
	for _, f := range forbiddenImportsFake {
		if _, ok := seen[f.Path]; ok {
			t.Errorf("internal/llm/fake imports %q — %s", f.Path, f.Reason)
		}
	}
}
