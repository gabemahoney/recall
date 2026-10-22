package acceptance

// browse-category coverage. Drives every
// entry under testkit/testdata/queries/browse/ through the shared
// testkit runner. Includes the pre-existing sec-newest-first entry
// plus the filter-dimension positive/negative entries (source / time-range / author / metadata).

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestAcceptance_AllBrowseQueriesPass loads the default corpus and
// runs every browse-category entry.
func TestAcceptance_AllBrowseQueriesPass(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "browse")
	if len(entries) == 0 {
		t.Fatalf("no browse entries loaded — either the embed layer regressed or category-name drift")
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
