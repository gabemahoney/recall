package core_test

// Allocation regression for ordinary open browse. Rendered-size boundaries
// and continuation correctness remain in pagination_cap_test.go.

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// TestQueryPage_DefaultBrowseAllocationBudget guards against repeated encoding
// of every page prefix (~730 KB/page before the fix on this fixture). The
// 450 KB budget leaves room for retrieval and linear fitting while rejecting
// that quadratic path; bytes avoid host-load timing noise. Store setup,
// warm-up and canonical encoding are not measured.
func TestQueryPage_DefaultBrowseAllocationBudget(t *testing.T) {
	const population = 128 // More than the default max_total + 1 retrieval depth.
	conversations := make([][]string, population)
	for i := range conversations {
		conversations[i] = []string{strings.Repeat("calm ", 12)}
	}
	h := testkit.LoadQuerySizeCorpus(t, conversations)
	ctx := t.Context()
	req := core.PageRequest{Mode: coretype.RetrievalModeBrowse}
	opts := []core.QueryOption{core.WithQueryLogging(false)}
	// Warm SQLite, the query pipeline and encoder pools before measurement.
	for range 5 {
		page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Results) != 25 || page.TotalMatching == nil || *page.TotalMatching != population || !page.HasMore || page.NextCursor == nil || page.MoreBeyondBudget {
			t.Fatalf("want default 25-result nonterminal page over %d messages, got %+v", population, page)
		}
		cursor, err := core.DecodeCursor(*page.NextCursor)
		if err != nil {
			t.Fatal(err)
		}
		if cursor.Delivered != 25 {
			t.Fatalf("cursor delivered = %d, want 25", cursor.Delivered)
		}
		raw, err := core.EncodeQueryPage(page)
		if err != nil {
			t.Fatal(err)
		}
		if n := utf8.RuneCount(raw); n > 20_000 {
			t.Fatalf("short-body page has %d rendered code points, want <= 20000", n)
		}
	}
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, opts...)
			if err != nil {
				t.Errorf("QueryPage during allocation measurement: %v", err)
				b.FailNow()
			}
			if len(page.Results) != 25 {
				t.Errorf("default page has %d results, want 25", len(page.Results))
				b.FailNow()
			}
		}
	})
	t.Logf("default browse: %d B/page, %d allocs/page (%d samples)", result.AllocedBytesPerOp(), result.AllocsPerOp(), result.N)
	if got := result.AllocedBytesPerOp(); got > 450_000 {
		t.Errorf("default browse allocates %d B/page, want <= 450000 (avoid re-encoding every page prefix)", got)
	}
}
