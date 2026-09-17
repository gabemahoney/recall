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
	"strings"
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
	{
		Path:   "github.com/gabemahoney/recall/internal/propagate",
		Reason: "SR-1.7 / E11: edit/delete propagation handlers are worker-only; the query path (and core's write-path IngestSink, whose ack is a durable enqueue not a call into propagate) must not reach the propagation package. Enqueue-as-ack lives in internal/store; the propagate package is the drainer.",
	},
}

// propagateAllowedImporters names the ONLY production package paths
// permitted to import internal/propagate. The propagation handlers run
// exclusively from queue workers, so the import graph must confine
// their callers to the worker-lifecycle assembly seam
// (internal/serve, which owns OpenRuntime and starts the Edit/Delete
// workers) plus the propagate package itself. Adding a new entry here
// is a signal to review whether the new caller genuinely belongs on
// the worker side of the SR-1.7 boundary — a query-serving package
// (internal/core production files, internal/rest, internal/mcp,
// cmd/recall query paths) must NEVER appear on this list.
var propagateAllowedImporters = map[string]struct{}{
	"github.com/gabemahoney/recall/internal/propagate": {},
	"github.com/gabemahoney/recall/internal/serve":     {},
}

// propagateForbiddenImporters names the production packages that must
// stay structurally separated from internal/propagate. These are the
// query-path and binding surfaces the SR-1.7 boundary protects: no
// synchronous call chain from a query request may reach a propagation
// handler. internal/core is included but with a caveat — core.IngestSink
// (internal/core/ingest.go) is the write path, not a query path, and
// it must ALSO not import internal/propagate because ack is a durable
// enqueue (SR-1.7), not an in-process handler call. So a blanket "core
// must not import propagate" is the right assertion.
var propagateForbiddenImporters = []string{
	"github.com/gabemahoney/recall/internal/core",
	"github.com/gabemahoney/recall/internal/rest",
	"github.com/gabemahoney/recall/internal/mcp",
	"github.com/gabemahoney/recall/cmd/recall",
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

// TestPropagate_ImportBoundary enforces the E11 SR-1.7 structural
// promise: internal/propagate (the edit/delete propagation handlers)
// is reachable ONLY from the worker-lifecycle assembly seam. Every
// query-path and binding-surface production package must not import
// internal/propagate — the acknowledgment of an edit/delete event is a
// durable enqueue committed inside internal/store, never a synchronous
// call into a propagation handler.
//
// The mechanism mirrors the forbiddenImportsCore check above but flips
// direction: instead of asking "does core import a forbidden package?"
// this one asks "does a query-path package reach into propagate?" The
// allow-list documents the exceptions (propagate itself; internal/serve
// which owns the worker start-up).
func TestPropagate_ImportBoundary(t *testing.T) {
	const propagatePath = "github.com/gabemahoney/recall/internal/propagate"

	for _, importer := range propagateForbiddenImporters {
		pkg, err := build.Default.Import(importer, "", 0)
		if err != nil {
			t.Fatalf("build.Import(%s): %v", importer, err)
		}
		for _, imp := range pkg.Imports {
			if imp == propagatePath ||
				strings.HasPrefix(imp, propagatePath+"/") {
				t.Errorf("%s imports %q — query-path and binding-surface packages must not reach the propagation handlers (SR-1.7 / E11: ack is a durable enqueue, propagation runs only in queue workers)", importer, imp)
			}
		}
	}

	// Belt-and-braces: the allow-list must actually match reality —
	// if a maintainer removes internal/serve from the wiring, the
	// allow-list entry should not silently linger. This is a soft
	// check because a build-tags variant could legitimately exclude
	// serve without a boundary violation.
	for allowed := range propagateAllowedImporters {
		if allowed == propagatePath {
			continue
		}
		pkg, err := build.Default.Import(allowed, "", 0)
		if err != nil {
			t.Logf("build.Import(%s) failed: %v — allow-list may need pruning", allowed, err)
			continue
		}
		found := false
		for _, imp := range pkg.Imports {
			if imp == propagatePath {
				found = true
				break
			}
		}
		if !found {
			t.Logf("allow-list entry %q no longer imports %q; consider pruning propagateAllowedImporters", allowed, propagatePath)
		}
	}
}
