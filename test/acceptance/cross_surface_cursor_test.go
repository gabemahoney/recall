package acceptance

// Cross-surface cursor handoff acceptance (E10 Task 4 subtask x5 —
// t3.o7w.w7.5k.x5). Proves the pagination cursor is BINDING-NEUTRAL:
// a resume token issued by one surface must be accepted by any other
// surface, and the resumed page must equal the surface-native next
// page byte-for-byte (IDs / order / scores / cursor-presence).
//
// Two directions are covered:
//
//   1. REST page 1 → CLI resume: the cursor emitted by RunREST is fed
//      to RunCLI, which must return the same envelopes the native
//      RunREST page 2 would have delivered.
//   2. CLI page 1 → REST resume: symmetric — the cursor emitted by
//      RunCLI is fed to RunREST, which must match native RunCLI page 2.
//
// Browse mode over ChannelSecTriageRing at k=4 is used for both. The
// scope carries 7 items, so k=4 yields exactly two pages and the final
// page's NextCursor is nil (SR-5.4 "cursor field ABSENT on the final
// page"). Browse is deterministic across surfaces with no embedder
// involvement — the cleanest mode in which to exercise cursor
// portability across bindings.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// startCursorHarness prepares an unembedded state dir (the browse path
// does not need vectors) and launches ONE serve subprocess. Kept
// separate from startEquivalenceHarness in the sibling file so a suite
// runner sees "cursor test needs no embedder"; the sanitisedServeEnv
// path in testkit.StartServe still handles env correctly.
func startCursorHarness(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness
}

// cursorKPageSize pins the browse page size at 4 so the seven-item
// ChannelSecTriageRing scope splits into exactly two pages. Pinned as
// a named constant so a future scope-population change is a one-line
// edit here.
const cursorKPageSize = 4

// TestCrossSurfaceCursor_RESTtoCLI issues REST page 1, then resumes via
// CLI using page 1's cursor, and asserts the CLI's resumed page equals
// REST-native page 2 (IDs / order / scores / cursor-presence). The
// baseline REST page 2 is fetched directly through RunREST so the
// comparison is against a known-good same-surface baseline, ruling out
// a shared codec bug affecting both surfaces symmetrically.
func TestCrossSurfaceCursor_RESTtoCLI(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := cursorKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// REST page 1 — must carry a resume cursor.
	restP1, err := testkit.RunREST(ctx, h, freshReq)
	if err != nil {
		t.Fatalf("REST page 1: %v", err)
	}
	if !restP1.HasMore {
		t.Fatalf("REST page 1 has_more=false; scope must span >1 page at k=%d "+
			"(page delivered %d envelope(s))", k, len(restP1.Results))
	}
	if restP1.NextCursor == nil || *restP1.NextCursor == "" {
		t.Fatalf("REST page 1 NextCursor missing; want a non-empty resume token")
	}

	// REST-native page 2 (baseline).
	restP2Native, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Cursor: *restP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("REST page 2 (native): %v", err)
	}

	// CLI resume with REST's cursor.
	cliP2, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{
		Cursor: *restP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("CLI resume from REST cursor: %v", err)
	}

	// CheckEquivalence enforces the substantive invariants across the
	// two pages (IDs, order, scores within epsilon, has_more, cursor
	// presence). A divergence here is a real cross-surface bug: the
	// cursor was accepted by one binding but decoded differently by the
	// other.
	pages := map[string]*core.Page{
		"aaa_rest_native": restP2Native,
		"bbb_cli_resumed": cliP2,
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Errorf("REST cursor -> CLI resume diverges from REST-native page 2:\n%v", err)
	}
	// Belt-and-braces on the final-page cursor invariant: both sides
	// must have has_more=false and a nil NextCursor. CheckEquivalence
	// enforces the equality; we pin the absolute value here so a
	// same-surface baseline regression (REST-native page 2 growing an
	// unexpected cursor) does not slip past a passing equivalence.
	if restP2Native.HasMore {
		t.Errorf("REST-native page 2 has_more=true; want false on the terminal page")
	}
	if restP2Native.NextCursor != nil {
		t.Errorf("REST-native page 2 NextCursor=%q; final page must omit cursor entirely",
			*restP2Native.NextCursor)
	}
}

// TestCrossSurfaceCursor_CLItoREST is the symmetric case: CLI issues
// page 1, REST resumes via the CLI's cursor, and the resumed REST page
// must equal CLI-native page 2. Together with the REST→CLI test above,
// this pins bidirectional cursor portability — a codec that silently
// carries binding-specific state (e.g., an on-disk pointer that only
// one surface can decode) would fail one direction while passing the
// other.
func TestCrossSurfaceCursor_CLItoREST(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := cursorKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// CLI page 1 — must carry a resume cursor.
	cliP1, err := testkit.RunCLI(ctx, h, freshReq)
	if err != nil {
		t.Fatalf("CLI page 1: %v", err)
	}
	if !cliP1.HasMore {
		t.Fatalf("CLI page 1 has_more=false; scope must span >1 page at k=%d "+
			"(page delivered %d envelope(s))", k, len(cliP1.Results))
	}
	if cliP1.NextCursor == nil || *cliP1.NextCursor == "" {
		t.Fatalf("CLI page 1 NextCursor missing; want a non-empty resume token")
	}

	// CLI-native page 2 (baseline).
	cliP2Native, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{
		Cursor: *cliP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("CLI page 2 (native): %v", err)
	}

	// REST resume with the CLI's cursor.
	restP2, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Cursor: *cliP1.NextCursor,
	})
	if err != nil {
		t.Fatalf("REST resume from CLI cursor: %v", err)
	}

	pages := map[string]*core.Page{
		"aaa_cli_native":   cliP2Native,
		"bbb_rest_resumed": restP2,
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Errorf("CLI cursor -> REST resume diverges from CLI-native page 2:\n%v", err)
	}
	if cliP2Native.HasMore {
		t.Errorf("CLI-native page 2 has_more=true; want false on the terminal page")
	}
	if cliP2Native.NextCursor != nil {
		t.Errorf("CLI-native page 2 NextCursor=%q; final page must omit cursor entirely",
			*cliP2Native.NextCursor)
	}
}
