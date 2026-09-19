package acceptance

// Cross-surface total_matching parity (b.b81). The browse-only
// total_matching magnitude hint must land IDENTICALLY on all three
// co-equal surfaces (CLI, REST, MCP) — per engineering-best-practices,
// an envelope change is not done until every surface carries it. The
// generic CheckEquivalence does not compare total_matching (it predates
// the field), so this file pins the field's cross-surface behaviour
// directly:
//
//   - Browse: every surface reports the SAME non-nil total, equal to the
//     full in-scope population (which exceeds the delivered --k page).
//   - Ranked (lexical): every surface OMITS the field (nil) — there is no
//     recency-truncation magnitude to signal.
//
// It reuses the resident-serve harness and surface runners from
// cross_surface_equivalence_test.go (same package).

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestCrossSurfaceTotalMatching_BrowseAndRankedParity pins that browse
// total_matching is present-and-equal across CLI/REST/MCP, and absent
// across all three in a ranked mode.
func TestCrossSurfaceTotalMatching_BrowseAndRankedParity(t *testing.T) {
	h := startEquivalenceHarness(t)
	ctx := context.Background()
	all := []string{"cli", "rest", "mcp"}

	t.Run("browse_present_and_equal", func(t *testing.T) {
		k := 3
		req := testkit.SurfaceRequest{
			Mode:   "browse",
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelSecTriageRing,
			K:      &k,
		}

		var want *int64
		for _, s := range all {
			page := runSurface(ctx, t, s, h, req)
			if page.TotalMatching == nil {
				t.Fatalf("surface %q: browse response missing total_matching", s)
			}
			if want == nil {
				v := *page.TotalMatching
				want = &v
				// The truncation the hint exists to expose: total must
				// exceed the delivered page.
				if v <= int64(len(page.Results)) {
					t.Fatalf("surface %q: total_matching (%d) must exceed the delivered page (%d)",
						s, v, len(page.Results))
				}
			} else if *page.TotalMatching != *want {
				t.Fatalf("total_matching drift: surface %q=%d, baseline=%d",
					s, *page.TotalMatching, *want)
			}
		}
	})

	t.Run("ranked_absent_on_all_surfaces", func(t *testing.T) {
		k := 10
		req := testkit.SurfaceRequest{
			Mode: "lexical",
			Text: testkit.TokenBeacon,
			K:    &k,
		}
		for _, s := range all {
			page := runSurface(ctx, t, s, h, req)
			if len(page.Results) == 0 {
				t.Fatalf("surface %q: ranked query returned 0 results (setup)", s)
			}
			if page.TotalMatching != nil {
				t.Fatalf("surface %q: ranked response must omit total_matching, got %d",
					s, *page.TotalMatching)
			}
		}
	})
}
