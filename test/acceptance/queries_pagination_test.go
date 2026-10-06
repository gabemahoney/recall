package acceptance

// SR-10.4 pagination coverage. Runs every shipped pagination entry
// through the shared testkit runner against a freshly-loaded corpus
// and asserts all pass. Per-entry t.Run gives a failure the exact
// entry name and its file:line origin. Also asserts (defensively)
// that at least one paginated entry is shipped — a dropped fixture
// file would silently deflate this gate otherwise.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestAcceptance_AllPaginationQueriesPass drives every entry under
// testkit/testdata/queries/pagination/ through core.QueryPage via the
// runner's two-page-walk path. Assertions in the runner:
//
//   - page 1 HasMore=true + cursor present,
//   - page 2 HasMore=false + cursor absent,
//   - no overlap between pages,
//   - union of both pages == expected item-ID set (no omission, no
//     extra).
func TestAcceptance_AllPaginationQueriesPass(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "pagination")
	if len(entries) == 0 {
		t.Fatalf("no pagination entries loaded — either the embed layer regressed or category-name drift")
	}

	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			if !e.Paginate {
				// Guard against a category-file that forgot the
				// paginate flag: the runner would then walk the entry
				// as a single-shot Query with no page-boundary
				// assertions, silently reducing coverage.
				t.Fatalf("pagination category entry %q has paginate=false", e.Name)
			}
			res := testkit.RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}
