package core_test

// Pagination engine tests (t3.o7w.4z.ez.yg ACs). Cover:
//   - Full corpus walk in pages of k: union equals N, no dups, no gaps,
//     final page HasMore=false / NextCursor==nil. Browse AND lexical
//     pinned so both sort keys (timestamp DESC + ID DESC, score DESC +
//     ID ASC) are exercised;
//   - Clean-boundary: delivered reaches max_total exactly at a page
//     end → resume returns empty Results, HasMore=false, no cursor;
//   - Mid-page cap: max_total cuts a page short, HasMore=false;
//   - validatePageRequest surface: K=0 (KHasValue=true), K=-1, K=MaxK+1,
//     MaxTotal<0 all rejected; K absent → DefaultK; MaxTotal=0 →
//     DefaultMaxTotal.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// walkPageYg collects every envelope produced by paging over a fresh
// browse request with the given filter, k, and maxTotal. Returns the
// concatenated envelope list and the total number of pages seen. A
// panic-guard would obscure the test failure, so we let go's runtime
// surface any nil-deref or codec panic verbatim.
func walkPageYg(t *testing.T, h *testkit.Handle, filter core.Filter, k, maxTotal int, mode coretype.RetrievalMode, text string) ([]coretype.Envelope, int) {
	t.Helper()
	ctx := context.Background()
	req := core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: k > 0,
		Text:      text,
		Mode:      mode,
		MaxTotal:  maxTotal,
	}
	var all []coretype.Envelope
	pages := 0
	for {
		page, err := core.QueryPage(ctx, h.Store, req)
		if err != nil {
			t.Fatalf("QueryPage page %d: %v", pages+1, err)
		}
		if page.Results == nil {
			t.Fatalf("QueryPage page %d: nil Results (contract is non-nil)", pages+1)
		}
		pages++
		all = append(all, page.Results...)
		t.Logf("page %d: len=%d has_more=%v cursor_nil=%v", pages, len(page.Results), page.HasMore, page.NextCursor == nil)
		if !page.HasMore {
			if page.NextCursor != nil {
				t.Fatalf("final page (page %d): HasMore=false but NextCursor=%v (want nil)",
					pages, *page.NextCursor)
			}
			return all, pages
		}
		if page.NextCursor == nil {
			t.Fatalf("page %d: HasMore=true but NextCursor==nil", pages)
		}
		// Resume: only Cursor is carried; every other field cleared
		// so we don't accidentally re-supply fresh-query parameters
		// alongside the token (matches the CLI's --cursor exclusivity
		// contract).
		req = core.PageRequest{Cursor: *page.NextCursor}
		if pages > maxTotal+10 {
			t.Fatalf("walk did not terminate; pages=%d", pages)
		}
	}
}

// TestQueryPage_BrowseFullCorpusWalk pins the AC: walking a quiescent
// N-item corpus in pages of k yields exactly N results with no dups,
// no gaps, and the final page carries HasMore=false + no cursor.
func TestQueryPage_BrowseFullCorpusWalk(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	n := len(h.Items)
	// pageSize deliberately small so we walk multiple pages; maxTotal
	// generous so it doesn't cap the walk (max_total-vs-N interaction
	// is exercised by the clean-boundary / mid-page tests below).
	const pageSize = 3
	envs, pages := walkPageYg(t, h, filter, pageSize, n+50, coretype.RetrievalModeBrowse, "")

	if len(envs) != n {
		t.Fatalf("browse walk: got %d envelopes across %d pages, want %d (corpus size)",
			len(envs), pages, n)
	}
	// No duplicates.
	seen := make(map[int64]int, n)
	for i, e := range envs {
		id := e.Constituents[0].ItemID
		if prev, ok := seen[id]; ok {
			t.Fatalf("duplicate item id %d at page-walk positions %d and %d", id, prev, i)
		}
		seen[id] = i
	}
	// No gaps: every corpus item must appear.
	for _, it := range h.Items {
		if _, ok := seen[it.ID]; !ok {
			t.Errorf("corpus item id %d missing from walk", it.ID)
		}
	}
}

// TestQueryPage_LexicalFullPopulationWalk pins the ranked-mode analogue
// of the full walk. Uses a lexical token that returns a small but
// deterministic multi-item population; walking in pageSize=2 exercises
// the ranked keyset (score DESC + ItemID ASC) resume.
func TestQueryPage_LexicalFullPopulationWalk(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	// Single-shot lexical baseline: what would --k=50 return? That is
	// our "quiescent N-item corpus" for this walk.
	baseline, err := core.Query(context.Background(), h.Store, core.QueryRequest{
		Filter: filter,
		K:      core.MaxK,
		Text:   testkit.TokenBeacon,
		Mode:   coretype.RetrievalModeLexical,
	})
	if err != nil {
		t.Fatalf("baseline lexical Query: %v", err)
	}
	if len(baseline) == 0 {
		t.Fatalf("baseline: 0 hits for TokenBeacon; test needs a multi-hit token")
	}
	const pageSize = 2
	envs, _ := walkPageYg(t, h, filter, pageSize, len(baseline)+50,
		coretype.RetrievalModeLexical, testkit.TokenBeacon)

	if len(envs) != len(baseline) {
		t.Fatalf("lexical walk: got %d envelopes, want %d (single-shot baseline)",
			len(envs), len(baseline))
	}
	// Order + identity: the walk must reproduce the single-shot order
	// exactly (both use the same deterministic sort).
	for i := range baseline {
		if envs[i].Constituents[0].ItemID != baseline[i].Constituents[0].ItemID {
			t.Errorf("position %d: walked id=%d, baseline id=%d",
				i, envs[i].Constituents[0].ItemID, baseline[i].Constituents[0].ItemID)
		}
	}
}

// TestQueryPage_CleanBoundary_MaxTotalAtPageEnd pins the clean-boundary
// AC: when delivered reaches max_total exactly at the end of a page,
// the NEXT call (with that page's cursor) returns empty Results,
// HasMore=false, and no cursor.
//
// Construction: k=4, max_total=8, N>=9. Page 1 delivers 4 (delivered=4,
// HasMore=true). Page 2 delivers 4 (delivered=8 == max_total exactly).
// Page 2's HasMore must be false; NextCursor must be nil. We can't
// re-resume — because the pagination engine already told us the chain
// is done — but the clean-boundary contract is exactly that the second
// page terminates with HasMore=false, no cursor.
func TestQueryPage_CleanBoundary_MaxTotalAtPageEnd(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 9 {
		t.Skipf("corpus too small (%d items) to exercise clean-boundary at k=4,max_total=8",
			len(h.Items))
	}
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	ctx := context.Background()

	// Page 1.
	page1, err := core.QueryPage(ctx, h.Store, core.PageRequest{
		Filter:    filter,
		K:         4,
		KHasValue: true,
		MaxTotal:  8,
		Mode:      coretype.RetrievalModeBrowse,
	})
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if len(page1.Results) != 4 || !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: got len=%d has_more=%v cursor=%v, want 4/true/non-nil",
			len(page1.Results), page1.HasMore, page1.NextCursor)
	}
	// Page 2 — MUST land exactly on the boundary.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor})
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if len(page2.Results) != 4 {
		t.Fatalf("page 2: got %d envelopes, want 4 (clean-boundary requires filling)",
			len(page2.Results))
	}
	if page2.HasMore {
		t.Errorf("page 2: HasMore=true; clean-boundary requires false when delivered==max_total")
	}
	if page2.NextCursor != nil {
		t.Errorf("page 2: NextCursor=%v; clean-boundary requires nil (design pin: absent)",
			*page2.NextCursor)
	}
}

// TestQueryPage_MidPageCap_TruncatesPage pins the mid-page truncation
// AC: when the max_total cap falls mid-page, the page delivers only up
// to the quota, HasMore=false, no cursor.
//
// Construction: k=5, max_total=3 — page 1's quota is 3 (< k), so
// pageSize collapses to 3 and the page ends with HasMore=false.
func TestQueryPage_MidPageCap_TruncatesPage(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 5 {
		t.Skipf("corpus too small (%d items) for mid-page cap test", len(h.Items))
	}
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    filter,
		K:         5,
		KHasValue: true,
		MaxTotal:  3,
		Mode:      coretype.RetrievalModeBrowse,
	})
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	if len(page.Results) != 3 {
		t.Fatalf("mid-page cap: got %d envelopes, want 3 (quota truncates below k)",
			len(page.Results))
	}
	if page.HasMore {
		t.Errorf("mid-page cap: HasMore=true; want false when quota exhausted")
	}
	if page.NextCursor != nil {
		t.Errorf("mid-page cap: NextCursor=%v; want nil", *page.NextCursor)
	}
}

// TestQueryPage_ValidatePageRequest tabularizes the validation contract.
// Reject cases exercise the surface's "no silent clamp / no silent
// default of an explicit value" pin; accept cases exercise the defaults.
func TestQueryPage_ValidatePageRequest(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	ctx := context.Background()

	cases := []struct {
		name    string
		req     core.PageRequest
		wantErr bool
		errFrag string // substring the error message must contain
	}{
		{
			name:    "K explicit 0 rejected",
			req:     core.PageRequest{Filter: filter, K: 0, KHasValue: true},
			wantErr: true, errFrag: "--k",
		},
		{
			name:    "K negative rejected",
			req:     core.PageRequest{Filter: filter, K: -1, KHasValue: true},
			wantErr: true, errFrag: "--k",
		},
		{
			name:    "K above MaxK rejected",
			req:     core.PageRequest{Filter: filter, K: core.MaxK + 1, KHasValue: true},
			wantErr: true, errFrag: "--k",
		},
		{
			name:    "MaxTotal negative rejected",
			req:     core.PageRequest{Filter: filter, MaxTotal: -1},
			wantErr: true, errFrag: "--max-total",
		},
		{
			name:    "K absent defaults to DefaultK",
			req:     core.PageRequest{Filter: filter, KHasValue: false},
			wantErr: false,
		},
		{
			name:    "MaxTotal zero defaults to DefaultMaxTotal",
			req:     core.PageRequest{Filter: filter, MaxTotal: 0},
			wantErr: false,
		},
		{
			name:    "K=MaxK accepted (upper bound inclusive)",
			req:     core.PageRequest{Filter: filter, K: core.MaxK, KHasValue: true},
			wantErr: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := core.QueryPage(ctx, h.Store, tc.req)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error, got nil")
				}
				if tc.errFrag != "" && !contains(err.Error(), tc.errFrag) {
					t.Errorf("error message %q missing fragment %q", err.Error(), tc.errFrag)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// contains is a tiny local shim so we don't drag in strings for one
// call site (the test file already imports enough).
func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
