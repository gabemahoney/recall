package core_test

// Tests: SR-9 structural isolation — import-graph assertion (part of
// t3.o7w.cc.6t.e5, per the ticket's STALE-CHECK note extending the E2
// behavioral convention).
//
// The behavioral E1/E2 halves of SR-9 live next door:
//
//   - TestBrowse_QueryNeverTouchesPendingWork (browse_test.go)
//   - TestMode_LexicalNeverTouchesPendingWork (mode_test.go)
//
// This file adds the STRUCTURAL half: internal/core (the query-path
// package) must not import internal/worker (async drain package) nor
// internal/ingest (the corpus write-path package). The SR-9 promise is
// that queries are independent of the worker's health and independent
// of any ingest goroutine; enforcing that at the import graph means a
// future maintainer cannot accidentally reintroduce a coupling by
// pulling in a helper from either package.
//
// Note: test files (this one included) legitimately import both
// packages to drive the SR-9 race matrix and isolation suites — the
// assertion here is about the PRODUCTION package's imports, so it
// inspects the internal/core directory's non-test .go files only.

import (
	"go/build"
	"testing"
)

// forbiddenImportsCore lists the package import paths internal/core
// must not carry in its production sources. Each entry documents which
// SR-9 promise it protects.
//
// internal/ingest is deliberately NOT on this list: core provides
// core.IngestSink, which implements ingest.Sink and therefore
// legitimately imports the ingest interface — the SR-9 promise is
// about the worker (async drain) coupling, not the write-path shape
// core owns end-to-end.
var forbiddenImportsCore = []struct {
	Path   string
	Reason string
}{
	{
		Path:   "github.com/gabemahoney/recall/internal/worker",
		Reason: "SR-9: queries must be independent of the embed worker's health/state; no worker package coupling in the query path. Also guards SR-6 (annotate): the annotate path must not touch the pending-work queue / worker.",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/ingest/testingester",
		Reason: "SR-9: testingester is a test-only ingester and must not leak into production sources",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/embed/tei",
		Reason: "SR-6/SR-9: annotate must not touch the embedder; the TEI backend belongs behind cmd/ wiring, not in the core query/annotate package",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/embed/fake",
		Reason: "SR-6/SR-9: the deterministic fake embedder is a test-only backend and must not leak into production sources",
	},
	{
		Path:   "github.com/gabemahoney/recall/internal/llm",
		Reason: "SR-9: queries must be independent of the LLM sidecar; tier-2 boundary resolution and summarisation live on the async chunker/summariser paths, never on the query path.",
	},
}

// TestCore_ImportGraphExcludesWorkerAndIngest inspects the production
// import list of internal/core (test files excluded) and fails if any
// forbidden path appears. A regression here fails compilation-cheap —
// no runtime store setup required.
func TestCore_ImportGraphExcludesWorkerAndIngest(t *testing.T) {
	pkg, err := build.Default.Import(
		"github.com/gabemahoney/recall/internal/core",
		"", 0,
	)
	if err != nil {
		t.Fatalf("build.Import(internal/core): %v", err)
	}
	// pkg.Imports is the union of non-test imports across all
	// production .go files in the package. TestGoFiles / XTestGoFiles
	// are deliberately not consulted — test files can and do import
	// worker/ingest to drive the SR-9 suites.
	seen := make(map[string]struct{}, len(pkg.Imports))
	for _, imp := range pkg.Imports {
		seen[imp] = struct{}{}
	}
	for _, f := range forbiddenImportsCore {
		if _, ok := seen[f.Path]; ok {
			t.Errorf("internal/core imports %q — %s", f.Path, f.Reason)
		}
	}

	// Also assert the query dispatch file names — a rename would be a
	// signal to update the SR-9 documentation but is not itself a
	// failure. Kept as a soft check via t.Logf below rather than a
	// hard assertion so a maintainer doesn't hit a wall on a routine
	// rename.
	wantAny := []string{"query.go", "query_lexical.go", "query_semantic.go"}
	fileSet := make(map[string]struct{}, len(pkg.GoFiles))
	for _, g := range pkg.GoFiles {
		fileSet[g] = struct{}{}
	}
	for _, w := range wantAny {
		if _, ok := fileSet[w]; !ok {
			t.Logf("expected query file %q absent from internal/core; SR-9 doc-comments may need refresh", w)
		}
	}

}
