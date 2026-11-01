package acceptance

// Cross-surface max_total math.MaxInt. That max_total must deliver
// every matching item on the CLI and MCP surfaces, including when a chain's
// cursor, minted with that max_total, is resumed on the same or the other
// surface. Before the fix, QueryPage's max_total+1 retrieval depth wrapped
// negative at math.MaxInt, every leg fell back to the single-shot DefaultK
// (25), and the chain stopped after 25 items with has_more=false and
// more_beyond_budget=false: a silent truncation.
//
// The chains browse the opt-in 110-item bulk channel. Browse is the only
// mode here: `recall serve` runs the chunk worker, which folds bulk items
// into chunk envelopes while the test runs, so a ranked page's shape
// depends on timing, while browse always returns one envelope per item.
// The ranked modes (lexical, semantic, hybrid) and the largest max_total
// values whose +1 does not wrap are covered in core by
// TestQueryPage_HugeMaxTotal_DeliversWholePopulation in
// internal/core/more_beyond_budget_test.go. The MCP rejection of a
// max_total past math.MaxInt is pinned in
// internal/mcp/handler_rejection_recording_test.go, and the CLI's in
// cmd/recall/query_pagination_test.go. Each surface explicitly opts into
// probe-timeout recovery, retaining the first successful page.

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// maxTotalPageK is below core.DefaultK, so even the truncated pre-fix chain
// mints a cursor on page 1 and every row resumes one.
const maxTotalPageK = 20

// startBulkMaxTotalHarness loads the corpus plus the bulk channel, starts
// one `recall serve` on it, and returns the harness and the bulk channel's
// sorted item IDs.
func startBulkMaxTotalHarness(t *testing.T) (*testkit.ServeHarness, []int64) {
	t.Helper()
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	want := h.BulkNoiseItemIDs(t)
	// Close the store before the subprocess opens the SQLite file.
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: h.StateDir})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness, want
}

// TestCrossSurfaceMaxTotal_HugeValueDeliversWholePopulation walks a browse
// chain at max_total math.MaxInt per surface sequence and asserts it
// delivers the whole bulk population, each item once, ending with
// more_beyond_budget=false. Page i of a chain runs on
// surfaces[i % len(surfaces)]. The MCP-only chain covers a fresh MCP query
// and MCP resuming its own cursors. The alternating chain covers a fresh
// CLI query and each surface resuming the other's cursor.
func TestCrossSurfaceMaxTotal_HugeValueDeliversWholePopulation(t *testing.T) {
	t.Parallel()
	h, want := startBulkMaxTotalHarness(t)
	ctx := context.Background()

	for _, surfaces := range [][]string{{"mcp"}, {"cli", "mcp"}} {
		t.Run(strings.Join(surfaces, "-then-"), func(t *testing.T) {
			k := maxTotalPageK
			req := testkit.SurfaceRequest{
				Mode:     "browse",
				Scope:    testkit.ChannelBulkNoiseFanout,
				K:        &k,
				MaxTotal: math.MaxInt,
			}
			var got []int64
			for pages := 0; ; pages++ {
				if pages > testkit.BulkNoiseItemCount {
					t.Fatalf("chain did not terminate after %d pages", pages)
				}
				page := servedSurfacePage(t, ctx, h, surfaces[pages%len(surfaces)], req)
				for _, e := range page.Results {
					for _, c := range e.Constituents {
						got = append(got, c.ItemID)
					}
				}
				if !page.HasMore {
					slices.Sort(got)
					if !slices.Equal(got, want) || page.MoreBeyondBudget {
						t.Errorf("chain delivered %d item(s) over %d page(s), ending with has_more=false more_beyond_budget=%v; want all %d matching items, each once, and more_beyond_budget=false",
							len(got), pages+1, page.MoreBeyondBudget, len(want))
					}
					return
				}
				if page.NextCursor == nil {
					t.Fatalf("page %d: has_more=true but no cursor", pages+1)
				}
				req = testkit.SurfaceRequest{Cursor: *page.NextCursor}
			}
		})
	}
}
