package acceptance

// SR-10.4 contract coverage (t3.o7w.yr.sc.bw). Drives every entry
// under testkit/testdata/queries/contract/ through the shared testkit
// runner. The category carries:
//
//   - max_total_default_cap.jsonl / max_total_override.jsonl —
//     require the opt-in bulk-noise-fanout channel so the walk has
//     >100 candidates (default cap) or a smaller-than-default target
//     (override).
//   - cursor_rejection.jsonl — malformed / version-mismatched / empty
//     cursor tokens; runner asserts a typed *core.CursorError with
//     matching Kind.
//   - half_life_validation.jsonl — surface-tier runtime rejection of
//     zero / negative half_life_days via the in-process MCP recall_query
//     binding (mcp.NewInProcess feeding the real handleQuery validation).
//
// Every entry passes through the runner's ordering-specific branch;
// no bespoke per-entry logic here.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestAcceptance_AllContractQueriesPass loads with the opt-in
// bulk-noise-fanout channel (the default max_total cap and
// override entries need >100 candidates) and runs every contract
// entry.
func TestAcceptance_AllContractQueriesPass(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	entries := testkit.LoadQueriesInCategory(t, h, "contract")
	if len(entries) == 0 {
		t.Fatalf("no contract entries loaded — either the embed layer regressed or category-name drift")
	}
	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			res := testkit.RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}
