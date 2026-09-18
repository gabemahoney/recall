//go:build release

package acceptance

// Release-tier harness smoke test (Epic E16 / t3.o7w.yr.qt.5m).
//
// Starts the release harness against the real TEI + llama-server sidecars
// declared by `make release-validate`, fans out `recall status` across
// CLI / REST / MCP surfaces, asserts field-identical equivalence, and
// tears the subprocess down. On teardown the temp state dir is removed
// (registered by testkit.StartReleaseServe) so a passing smoke leaves no
// residue.
//
// This is the smallest end-to-end proof that the release harness's four
// contracts hold:
//   - both endpoint env vars validated and passed through
//   - TEI /info probed and model_config.yaml seeded so startup succeeds
//   - three surfaces reachable within the readiness budget
//   - subprocess cleanup wired
//
// Deeper release-tier coverage lands in the corpus-drain smoke and the
// per-category acceptance sweep (t3.o7w.yr.qt.kf + downstream fill tasks).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"
)

// TestReleaseHarness_Smoke_ThreeSurfaceStatus is the release-tier gate's
// smoke: bring up the harness, ask for status on all three surfaces, and
// prove they agree. A field mismatch or a transport failure fails the
// gate; a passing run signals that both sidecars are wired and the
// resident process's startup succeeded against the real config.
func TestReleaseHarness_Smoke_ThreeSurfaceStatus(t *testing.T) {
	h, err := testkit.StartReleaseServe(t, testkit.ReleaseHarnessOptions{})
	if err != nil {
		t.Fatalf("StartReleaseServe: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	statuses, err := testkit.Status(ctx, h.ServeHarness)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if len(statuses) != 3 {
		t.Fatalf("expected 3 surfaces, got %d", len(statuses))
	}

	// The query path SHOULD be operational — TEI and llama-server are
	// reachable per the `make release-validate` probe that gated our
	// start. If a surface reports non-operational the smoke still fails
	// (the epic's release-validate contract needs a working query path).
	for surface, s := range statuses {
		if s.Query.State != availability.StateOperational {
			t.Fatalf("surface %q: query state=%q reason=%q (want operational)\n--- serve output ---\n%s",
				surface, s.Query.State, s.Query.Reason, h.Output.String())
		}
	}

	// Prove the harness recorded a non-empty TEI model ID (probe path
	// really executed) and that the endpoints propagated to the handle.
	if h.TEIModelID == "" {
		t.Fatalf("release harness: empty TEIModelID after StartReleaseServe")
	}
	if h.TEIEndpoint == "" || h.LLMEndpoint == "" {
		t.Fatalf("release harness: endpoints missing on handle (tei=%q llm=%q)", h.TEIEndpoint, h.LLMEndpoint)
	}
}
