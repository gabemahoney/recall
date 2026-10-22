package core_test

// Browse total_matching magnitude tests. QueryPage attaches, on
// BROWSE responses only, the full count of items the filter matches
// (Page.TotalMatching) so a caller reading "showing newest N of TOTAL"
// SEES that older on-topic evidence exists beyond the newest-k window and
// that a text-bearing ranked query would rank over the ENTIRE filtered
// history. This file pins:
//
//   - Regression (the bug): a browse population larger than the delivered
//     page exposes the accurate total — pre-fix there is no such field, so
//     the total the caller needs to iterate is invisible.
//   - No-pairs path total (SQL COUNT via store.CountItems).
//   - Pairs path total (Go-side matchesItem count; pair predicate rejects
//     rows so total < the first-class-match population).
//   - Ranked modes leave TotalMatching nil (no recency-truncation to
//     signal).
//   - Empty browse population carries a non-nil *0 (a browse response
//     always carries the field; "no matches" is data, not absence).
//   - TrivialEmpty (After>Before) short-circuits to 0.
//   - Total is stable across a paginated browse chain (page 2 via cursor
//     carries the same total as page 1).
//   - Total is INDEPENDENT of MaxTotal: a MaxTotal far below the matching
//     population still reports the full population (the field docstring's
//     "independent of k/max_total" claim, pinned).
//   - The quota-exhausted early-return empty page (Delivered==MaxTotal)
//     still carries a non-nil total — every browse page of a chain,
//     including the final empty overflow page, carries the field.
//   - A pairs-bearing browse total is the full filtered population across
//     a MULTI-PAGE chain (exercises the inline sink count on each page).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// browsePageBT runs a single fresh browse QueryPage with the given filter
// and k over the supplied handle. maxTotal is generous so it never caps
// the total-vs-page relationship the tests care about.
func browsePageBT(t *testing.T, h *testkit.Handle, filter core.Filter, k int) *core.Page {
	t.Helper()
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: k > 0,
		MaxTotal:  core.MaxK * 100,
		Mode:      coretype.RetrievalModeBrowse,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage browse: %v", err)
	}
	return page
}

// TestQueryPage_BrowseTotalMatching_ExceedsPage is the DESIGNATED
// Regression test for whole-population counts. It loads the opt-in bulk channel — a
// single-author, single-scope population of BulkNoiseItemCount (110) items
// — and browses it with a small k. The delivered page
// is only k rows, but the response must report the FULL matching count so a
// caller learns how much the newest-k window omitted.
//
// Why it fails pre-fix: before the fix, *core.Page had no TotalMatching
// field and QueryPage never computed a browse total — the magnitude a
// caller needs to iterate simply did not exist on the envelope. The
// assertion that TotalMatching is non-nil and equals the full population
// therefore cannot hold on the old code.
func TestQueryPage_BrowseTotalMatching_ExceedsPage(t *testing.T) {
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelBulkNoiseFanout})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	const k = 5
	page := browsePageBT(t, h, filter, k)

	if len(page.Results) != k {
		t.Fatalf("delivered page = %d, want k=%d (population far exceeds k)", len(page.Results), k)
	}
	if !page.HasMore {
		t.Fatalf("has_more must be true when the population exceeds the page")
	}
	if page.TotalMatching == nil {
		t.Fatalf("browse response must carry total_matching (the magnitude hint); got nil")
	}
	if *page.TotalMatching != testkit.BulkNoiseItemCount {
		t.Fatalf("total_matching = %d, want %d (full bulk-channel population, not the page)",
			*page.TotalMatching, testkit.BulkNoiseItemCount)
	}
	// The bug is precisely that the page hides the magnitude: the total
	// must exceed what the newest-k window delivered.
	if *page.TotalMatching <= int64(len(page.Results)) {
		t.Fatalf("total_matching (%d) must exceed the delivered page (%d) for a truncated browse",
			*page.TotalMatching, len(page.Results))
	}
}

// TestQueryPage_BrowseTotalMatching_NoPairsPath pins the no-pairs path:
// with only first-class predicates the total is a SELECT COUNT(*)
// (store.CountItems). It must equal the number of corpus items in the
// scope, independent of the small k the page delivered.
func TestQueryPage_BrowseTotalMatching_NoPairsPath(t *testing.T) {
	h := testkit.Load(t)

	var want int64
	for _, it := range h.Items {
		if it.Scope == testkit.ChannelEngInfraEmberwatch {
			want++
		}
	}
	if want == 0 {
		t.Fatalf("test setup: expected >0 items in scope %q", testkit.ChannelEngInfraEmberwatch)
	}

	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelEngInfraEmberwatch})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page := browsePageBT(t, h, filter, 1)

	if page.TotalMatching == nil {
		t.Fatalf("no-pairs browse must carry total_matching; got nil")
	}
	if *page.TotalMatching != want {
		t.Fatalf("total_matching = %d, want %d (count of in-scope corpus items)",
			*page.TotalMatching, want)
	}
}

// TestQueryPage_BrowseTotalMatching_PairsPath pins the pairs path: when a
// pair predicate is present the total is computed Go-side via matchesItem
// over the fetched rows, so a predicate that admits only SOME rows yields a
// total STRICTLY BELOW the first-class-match population. We attach a tag to
// a known subset via the real write path and filter on it; the total must
// equal the tagged subset, not the whole corpus.
func TestQueryPage_BrowseTotalMatching_PairsPath(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	// Tag exactly two distinct corpus items via the real Annotate path.
	const tag = "browse-total-pairs-path-tag"
	var tagged int64
	var pickedIDs []int64
	for _, it := range h.Items {
		if len(pickedIDs) == 2 {
			break
		}
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByID(it.ID),
			Tags: []string{tag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("Annotate item %d: %v", it.ID, err)
		}
		pickedIDs = append(pickedIDs, it.ID)
		tagged++
	}
	if tagged != 2 {
		t.Fatalf("test setup: tagged %d items, want 2", tagged)
	}

	// A bare key-exists pair predicate → HasPairs() true → pairs path.
	filter, err := core.NewFilter(core.FilterSpec{Pairs: []core.KV{{Key: tag}}})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page := browsePageBT(t, h, filter, 1)

	if page.TotalMatching == nil {
		t.Fatalf("pairs-path browse must carry total_matching; got nil")
	}
	if *page.TotalMatching != tagged {
		t.Fatalf("total_matching = %d, want %d (only the tagged rows matchesItem admits)",
			*page.TotalMatching, tagged)
	}
	// The predicate must have rejected rows — total strictly below the
	// full corpus — else this wouldn't exercise the Go-side count.
	if *page.TotalMatching >= int64(len(h.Items)) {
		t.Fatalf("pairs-path total (%d) should be far below the full corpus (%d); predicate rejected nothing",
			*page.TotalMatching, len(h.Items))
	}
}

// TestQueryPage_RankedModesOmitTotalMatching pins that ranked modes leave
// TotalMatching nil — ranking already spans the full filtered population,
// so there is no recency-truncation magnitude to signal. Lexical is used
// (no embedder needed); a deterministic multi-hit token supplies results.
func TestQueryPage_RankedModesOmitTotalMatching(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    filter,
		K:         2,
		KHasValue: true,
		MaxTotal:  core.MaxK * 100,
		Text:      testkit.TokenBeacon,
		Mode:      coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage lexical: %v", err)
	}
	if len(page.Results) == 0 {
		t.Fatalf("test setup: lexical query returned 0 hits for TokenBeacon")
	}
	if page.TotalMatching != nil {
		t.Fatalf("ranked (lexical) response must leave total_matching nil, got %d",
			*page.TotalMatching)
	}
}

// TestQueryPage_BrowseTotalMatching_EmptyPopulationNonNilZero pins that a
// browse over an empty (but non-trivial) population carries a NON-NIL *0 —
// "no matches" is data the caller should see ("showing newest 0 of 0"),
// not an absent field. Filter on an author no corpus item carries.
func TestQueryPage_BrowseTotalMatching_EmptyPopulationNonNilZero(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{Author: testkit.AuthorUnknown})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page := browsePageBT(t, h, filter, 5)

	if len(page.Results) != 0 {
		t.Fatalf("test setup: expected empty population for unknown author, got %d", len(page.Results))
	}
	if page.TotalMatching == nil {
		t.Fatalf("empty browse population must carry non-nil *0, got nil")
	}
	if *page.TotalMatching != 0 {
		t.Fatalf("empty browse total_matching = %d, want 0", *page.TotalMatching)
	}
}

// TestQueryPage_BrowseTotalMatching_TrivialEmptyIsZero pins that a
// TrivialEmpty filter (After > Before) short-circuits the total to 0
// without touching the store, and still carries the field (non-nil *0).
func TestQueryPage_BrowseTotalMatching_TrivialEmptyIsZero(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{
		After:  time.Date(2099, 1, 2, 0, 0, 0, 0, time.UTC),
		Before: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if !filter.TrivialEmpty() {
		t.Fatalf("test setup: After>Before filter must be TrivialEmpty")
	}
	page := browsePageBT(t, h, filter, 5)

	if len(page.Results) != 0 {
		t.Fatalf("TrivialEmpty must yield 0 results, got %d", len(page.Results))
	}
	if page.TotalMatching == nil {
		t.Fatalf("TrivialEmpty browse must carry non-nil *0, got nil")
	}
	if *page.TotalMatching != 0 {
		t.Fatalf("TrivialEmpty total_matching = %d, want 0", *page.TotalMatching)
	}
}

// TestQueryPage_BrowseTotalMatching_StableAcrossPages pins that resuming a
// browse chain via cursor carries the SAME total on the later page as the
// first — the total is a property of the population, not of the page, so it
// must not drift as the caller walks pages. Uses the bulk channel so there
// is a genuine second page.
func TestQueryPage_BrowseTotalMatching_StableAcrossPages(t *testing.T) {
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelBulkNoiseFanout})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	ctx := context.Background()

	page1, err := core.QueryPage(ctx, h.Store, core.PageRequest{
		Filter:    filter,
		K:         4,
		KHasValue: true,
		MaxTotal:  core.MaxK * 100,
		Mode:      coretype.RetrievalModeBrowse,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if page1.TotalMatching == nil || !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1 setup: total=%v has_more=%v cursor=%v (want non-nil/true/non-nil)",
			page1.TotalMatching, page1.HasMore, page1.NextCursor)
	}

	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if page2.TotalMatching == nil {
		t.Fatalf("resumed browse page must still carry total_matching, got nil")
	}
	if *page1.TotalMatching != *page2.TotalMatching {
		t.Fatalf("total drifted across pages: page1=%d page2=%d",
			*page1.TotalMatching, *page2.TotalMatching)
	}
	if *page2.TotalMatching != testkit.BulkNoiseItemCount {
		t.Fatalf("page 2 total_matching = %d, want %d", *page2.TotalMatching, testkit.BulkNoiseItemCount)
	}
}

// TestQueryPage_BrowseTotalMatching_IndependentOfMaxTotal pins the field
// docstring's claim that total_matching is "independent of k/max_total":
// a MaxTotal far BELOW the matching population must NOT clamp the reported
// total. We browse the 110-item bulk channel with MaxTotal=10 (well under
// the population and under the corpus). The delivered chain is capped at
// 10, but total_matching must still report the full 110 — otherwise a
// caller reading "showing newest 10 of 10" would wrongly conclude it had
// covered the whole population, the count-truncation regression this covers.
func TestQueryPage_BrowseTotalMatching_IndependentOfMaxTotal(t *testing.T) {
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelBulkNoiseFanout})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	const (
		k        = 5
		maxTotal = 10 // deliberately << BulkNoiseItemCount (110)
	)
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: true,
		MaxTotal:  maxTotal,
		Mode:      coretype.RetrievalModeBrowse,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage browse: %v", err)
	}
	if page.TotalMatching == nil {
		t.Fatalf("browse response must carry total_matching; got nil")
	}
	if *page.TotalMatching != testkit.BulkNoiseItemCount {
		t.Fatalf("total_matching = %d, want %d (full population, NOT clamped to MaxTotal=%d)",
			*page.TotalMatching, testkit.BulkNoiseItemCount, maxTotal)
	}
	// Guard the test's own premise: the total must exceed MaxTotal, else
	// MaxTotal wouldn't be exercising the independence claim at all.
	if *page.TotalMatching <= int64(maxTotal) {
		t.Fatalf("test setup: total_matching (%d) must exceed MaxTotal (%d) to pin independence",
			*page.TotalMatching, maxTotal)
	}
}

// TestQueryPage_BrowseTotalMatching_QuotaExhaustedEmptyPageCarriesTotal
// pins the quota-exhausted contract: the early-return empty page
// (reached when a resumed cursor's Delivered has already met MaxTotal)
// must STILL carry a non-nil total. We hand-craft a browse cursor sitting
// exactly at the boundary (Delivered == MaxTotal) — the same construction
// as TestQueryPage_QuotaExhaustedResume_ReturnsEmpty, which pins the empty
// shape but does NOT assert the total — and re-enter QueryPage. Because
// this path never runs the page fetch, the total is always served by the
// indexed COUNT(*), so it must equal the full bulk-channel population even
// though zero rows are delivered. Field presence on every page (including
// this terminal overflow page) is what lets "is this browse?" be answered
// by "is total_matching non-nil?".
func TestQueryPage_BrowseTotalMatching_QuotaExhaustedEmptyPageCarriesTotal(t *testing.T) {
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelBulkNoiseFanout})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	const maxTotal = 8
	payload := &core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     coretype.RetrievalModeBrowse,
			K:        4,
			MaxTotal: maxTotal,
			Filter:   filter.Spec(),
		},
		Delivered: maxTotal, // exactly at the boundary → quota <= 0
	}
	token, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}

	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{Cursor: token}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage(over-cap browse cursor): %v", err)
	}
	// Precondition: this really is the empty early-return page.
	if len(page.Results) != 0 || page.HasMore {
		t.Fatalf("setup: expected quota-exhausted empty page, got len=%d has_more=%v",
			len(page.Results), page.HasMore)
	}
	if page.TotalMatching == nil {
		t.Fatalf("quota-exhausted browse page must STILL carry total_matching; got nil")
	}
	if *page.TotalMatching != testkit.BulkNoiseItemCount {
		t.Fatalf("quota-exhausted total_matching = %d, want %d (full population via COUNT(*))",
			*page.TotalMatching, testkit.BulkNoiseItemCount)
	}
}

// TestQueryPage_BrowseTotalMatching_PairsPathStableAcrossPages pins the
// inline-sink path (single-fetch) on a MULTI-PAGE browse chain: a
// pairs-bearing browse whose filtered population spans more than one page
// reports the full filtered population on EVERY page. The existing
// pairs-path test is single-page (k=1); this walks a real second page so
// the per-page inline matchesItem count (withBrowseTotalSink) is exercised
// on both page 1 and the resumed page 2, and must not drift. We tag a
// known subset of the bulk channel so the pair-filtered population (the
// tagged rows) exceeds the page size.
func TestQueryPage_BrowseTotalMatching_PairsPathStableAcrossPages(t *testing.T) {
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
	ctx := context.Background()

	// Tag several bulk-channel items via the real Annotate path so the
	// pair-filtered population is > 1 page.
	const tag = "browse-total-pairs-multipage-tag"
	var tagged int64
	for _, it := range h.Items {
		if it.Scope != testkit.ChannelBulkNoiseFanout {
			continue
		}
		if tagged == 6 {
			break
		}
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByID(it.ID),
			Tags: []string{tag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("Annotate item %d: %v", it.ID, err)
		}
		tagged++
	}
	if tagged != 6 {
		t.Fatalf("test setup: tagged %d bulk-channel items, want 6", tagged)
	}

	// A bare key-exists pair predicate → HasPairs() true → pairs path.
	filter, err := core.NewFilter(core.FilterSpec{
		Scope: testkit.ChannelBulkNoiseFanout,
		Pairs: []core.KV{{Key: tag}},
	})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	page1, err := core.QueryPage(ctx, h.Store, core.PageRequest{
		Filter:    filter,
		K:         4,
		KHasValue: true,
		MaxTotal:  core.MaxK * 100,
		Mode:      coretype.RetrievalModeBrowse,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if page1.TotalMatching == nil || !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1 setup: total=%v has_more=%v cursor=%v (want non-nil/true/non-nil — need a real 2nd page)",
			page1.TotalMatching, page1.HasMore, page1.NextCursor)
	}
	if *page1.TotalMatching != tagged {
		t.Fatalf("page 1 pairs-path total_matching = %d, want %d (tagged rows)",
			*page1.TotalMatching, tagged)
	}

	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if page2.TotalMatching == nil {
		t.Fatalf("resumed pairs-path browse page must still carry total_matching; got nil")
	}
	if *page2.TotalMatching != tagged {
		t.Fatalf("page 2 pairs-path total_matching = %d, want %d (must not drift across pages)",
			*page2.TotalMatching, tagged)
	}
}
