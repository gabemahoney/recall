package core_test

// Fresh query page boundaries and cursor lengths must not depend on the
// fractional width of the clock's reference time when ranking is unchanged.

import (
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

func TestQueryPage_ReferenceTimeWidth(t *testing.T) {
	const population, k = 15, 12
	conversations := make([][]string, population)
	for i := range conversations {
		conversations[i] = []string{strings.Repeat("界", 1_800)}
	}
	h := testkit.LoadQuerySizeCorpus(t, conversations)
	req := core.PageRequest{Filter: emptyFilter(t), Mode: coretype.RetrievalModeBrowse,
		K: k, KHasValue: true, MaxTotal: population}

	// synctest controls time.Now without a production clock override or a
	// wall-clock wait. The store is settled before either fresh query.
	synctest.Test(t, func(t *testing.T) {
		var first *core.Page
		for _, elapsed := range []time.Duration{0, 123_456_789 * time.Nanosecond} {
			time.Sleep(elapsed)
			ref := time.Now().UTC()
			page, err := core.QueryPage(t.Context(), h.Store, req, testkit.OpenVisibility, core.WithQueryLogging(false))
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Results) == 0 || len(page.Results) >= k || !page.HasMore || page.NextCursor == nil {
				t.Fatal("fixture must stop on rendered size before k with a continuation")
			}
			payload, err := core.DecodeCursor(*page.NextCursor)
			if err != nil {
				t.Fatal(err)
			}
			if !payload.ReferenceTime.Equal(ref) {
				t.Fatalf("reference time = %v, want %v", payload.ReferenceTime, ref)
			}
			if first == nil {
				first = page
				continue
			}
			if !reflect.DeepEqual(page.Results, first.Results) {
				t.Errorf("clock changed the page split: got %d results, want the same %d results", len(page.Results), len(first.Results))
			}
			if got, want := len(*page.NextCursor), len(*first.NextCursor); got != want {
				t.Errorf("clock changed cursor length: got %d, want %d", got, want)
			}
		}
	})
}
