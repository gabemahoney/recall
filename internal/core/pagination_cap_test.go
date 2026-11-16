package core_test

// Pagination cap-enforcement behavioral tests, end to end
// through the real QueryPage entry point over a real store:
//
//   - Rendered size: pages fit 20,000 Unicode code points, and cursor
//     continuation preserves the uncapped ranking and result quota.
//     Query logs count only accepted results; oversized required metadata
//     is retained under the documented exception.
//   - Empty result set: one page, zero envelopes, HasMore=false, and the
//     NextCursor field ABSENT on the wire (design pin: absent, not
//     present-but-empty). Verified BOTH via the *string == nil pointer
//     check AND via a json.Marshal of the Page, so a future refactor
//     that stashes an empty-string cursor in the pointer would fail
//     even if the pointer stayed non-nil.
//   - Exactly-one-page result set: same absent-cursor + more=false pin
//     when the population fits inside one k-page.
//   - Delivered-count accumulation: a page never pushes the running
//     total past max_total; running sum matches Σ page sizes.
//   - Quota-exhausted resume: a hand-crafted cursor with Delivered ==
//     MaxTotal drives QueryPage to the "quota <= 0" branch, returning
//     an empty page with no cursor. This models both flavors of the
//     cap-boundary contract from a single seam: (a) a clean boundary
//     where the previous page filled max_total exactly, (b) a mid-page
//     cap that would push past max_total. In production the engine
//     already omits the cursor on those pages; this test proves the
//     defensive branch handles a manually-forged over-cap cursor
//     without erroring or returning stray results.
//
// Companion file pagination_math_test.go (package core) covers the
// arithmetic pieces (validatePageRequest, dropAtOrBefore, etc.) with no
// store involvement.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// A size-limited page must advance only past its accepted prefix. Compare
// its walk with the single-shot ranking, which has no rendered-page cap.
func TestQueryPage_RenderedSizeCapContinuation(t *testing.T) {
	const population, k = 15, 12
	conversations := make([][]string, population)
	for i := range conversations {
		// Whole bodies already fit the text limit, isolating page fitting.
		// Unicode and JSON escapes make byte count and raw body size invalid
		// substitutes for counting the complete rendered page's code points.
		conversations[i] = []string{fmt.Sprintf("boundedneedle %02d <>&\" %s", i, strings.Repeat("界 calm ", 260))}
	}
	h := testkit.LoadQuerySizeCorpus(t, conversations)
	filter := emptyFilter(t)
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			text := "boundedneedle"
			if mode == coretype.RetrievalModeBrowse {
				text = ""
			}
			for _, maxTotal := range []int{population, 11} {
				t.Run(fmt.Sprintf("max_total_%d", maxTotal), func(t *testing.T) {
					// Freeze the same retrieval depth as the page chain: hybrid
					// fusion depends on max_total, even without a size stop.
					ranked, err := core.Query(t.Context(), h.Store, core.QueryRequest{
						Filter: filter, K: maxTotal + 1, Text: text, Mode: mode,
					}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
					if err != nil {
						t.Fatal(err)
					}
					if len(ranked) < maxTotal {
						t.Fatalf("uncapped ranking has %d results, want %d", len(ranked), maxTotal)
					}
					want := make([]int64, len(ranked))
					for i, result := range ranked {
						want[i] = result.Constituents[0].ItemID
					}
					req := core.PageRequest{Filter: filter, K: k, KHasValue: true, MaxTotal: maxTotal,
						Text: text, Mode: mode}
					var got []int64
					var accepted []coretype.Envelope
					for pageNum := 1; ; pageNum++ {
						page, err := core.QueryPage(t.Context(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder), core.WithQueryLogging(true))
						if err != nil {
							t.Fatal(err)
						}
						raw, err := core.EncodeQueryPage(page)
						if err != nil {
							t.Fatal(err)
						}
						if n := utf8.RuneCount(raw); n > 20_000 {
							t.Errorf("page %d rendered size = %d code points, want <= 20000 (including cursor and newline)", pageNum, n)
						}
						if len(page.Results) == 0 {
							t.Fatal("nonterminal population produced an empty page")
						}
						if pageNum == 1 {
							if len(page.Results) >= minInt(k, maxTotal) {
								t.Errorf("first page returned %d results; rendered size must stop before the %d-result count limit", len(page.Results), minInt(k, maxTotal))
							}
							if !page.HasMore || page.MoreBeyondBudget {
								t.Errorf("size stop: has_more=%v more_beyond_budget=%v, want true/false", page.HasMore, page.MoreBeyondBudget)
							}
						}
						for _, result := range page.Results {
							got = append(got, result.Constituents[0].ItemID)
						}
						accepted = append(accepted, page.Results...)
						logs := readQueryLog(t, h.Store)
						var matching []testkit.QueryLogEntry
						for _, row := range logs {
							if page.RequestID != nil && row.RequestID == *page.RequestID {
								matching = append(matching, row)
							}
						}
						if len(matching) != 1 {
							t.Fatalf("query chain has %d log rows, want 1", len(matching))
						}
						row := matching[0]
						if !row.ResultCount.Valid || row.ResultCount.Int64 != int64(len(accepted)) || !row.HasMore.Valid || row.HasMore.Bool != page.HasMore {
							t.Errorf("query log count/more = %v/%v, want %d/%v", row.ResultCount, row.HasMore, len(accepted), page.HasMore)
						}
						rows := readQueryResults(t, h.Store, row.ID)
						if len(rows) != len(accepted) {
							t.Fatalf("logged %d results, want accepted prefix of %d", len(rows), len(accepted))
						}
						for i, r := range rows {
							if r.Rank != int64(i+1) || r.ItemID != testkit.SmallestConstituentID(accepted[i]) || r.Score != accepted[i].Score {
								t.Errorf("query_results[%d] differs from delivered result", i)
							}
						}
						if !page.HasMore {
							assertCursorFieldAbsent(t, page)
							if page.MoreBeyondBudget != (maxTotal < population) {
								t.Errorf("terminal more_beyond_budget=%v, want %v", page.MoreBeyondBudget, maxTotal < population)
							}
							break
						}
						if page.NextCursor == nil {
							t.Fatal("has_more without cursor")
						}
						cursor, err := core.DecodeCursor(*page.NextCursor)
						if err != nil {
							t.Fatal(err)
						}
						if cursor.Delivered != len(got) {
							t.Errorf("cursor delivered=%d, want accepted result count %d", cursor.Delivered, len(got))
						}
						if page.MoreBeyondBudget || len(got) >= maxTotal || pageNum >= population {
							t.Fatal("continuation exceeded its result budget or failed to advance")
						}
						req = core.PageRequest{Cursor: *page.NextCursor}
					}
					if !reflect.DeepEqual(got, want[:maxTotal]) {
						t.Errorf("paged IDs = %v, want uncapped ranking prefix %v (no skips or duplicates)", got, want[:maxTotal])
					}
				})
			}
		})
	}
}

func TestQueryPage_OversizedRequiredMetadata(t *testing.T) {
	h, poster, wantPosters := testkit.LoadPosterFilterQuerySize(t, 21_000, "")
	filter, err := core.NewFilter(core.FilterSpec{Poster: &poster})
	if err != nil {
		t.Fatal(err)
	}
	original, err := core.Query(t.Context(), h.Store, core.QueryRequest{Filter: filter, Mode: coretype.RetrievalModeBrowse, K: 1}, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if len(original) != 1 {
		t.Fatalf("fixture returned %d results, want one", len(original))
	}
	wantResult := original[0]
	wantResult.TextFullLength, wantResult.TextTruncated, wantResult.Text = utf8.RuneCountInString(wantResult.Text), true, ""
	// The ID filter selects existing messages; TokenAbsent selects none.
	for _, tc := range []struct {
		name, text     string
		quotaExhausted bool
		wantResults    int
	}{
		{name: "zero results", text: testkit.TokenAbsent},
		{name: "one result", wantResults: 1},
		{name: "quota exhausted", quotaExhausted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := core.PageRequest{Filter: filter, Text: tc.text, K: 1, KHasValue: true, MaxTotal: 20}
			if tc.text != "" {
				req.Mode = coretype.RetrievalModeLexical
			}
			if tc.quotaExhausted {
				cursor, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{Mode: coretype.RetrievalModeBrowse, K: 1, MaxTotal: 1, Filter: filter.Spec(), MatchedPosters: wantPosters}, Delivered: 1})
				if err != nil {
					t.Fatal(err)
				}
				req = core.PageRequest{Cursor: cursor}
			}
			page, err := core.QueryPage(t.Context(), h.Store, req, testkit.OpenVisibility)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Results) != tc.wantResults {
				t.Fatalf("results = %d, want %d", len(page.Results), tc.wantResults)
			}
			if !reflect.DeepEqual(page.MatchedPosters, wantPosters) {
				t.Error("matched_posters lost or clipped required metadata")
			}
			for _, e := range page.Results {
				if !reflect.DeepEqual(e, wantResult) {
					t.Error("oversized metadata result must retain every field and reference, emptying only text with original-length metadata")
				}
			}
			if tc.wantResults == 0 {
				if page.HasMore {
					t.Error("empty page has_more = true")
				}
				assertCursorFieldAbsent(t, page)
			} else {
				if !page.HasMore || page.NextCursor == nil {
					t.Fatal("metadata exception lost continuation")
				}
				cursor, err := core.DecodeCursor(*page.NextCursor)
				if err != nil {
					t.Fatal(err)
				}
				if cursor.Delivered != 1 || !reflect.DeepEqual(cursor.Query.MatchedPosters, wantPosters) {
					t.Error("cursor lost complete metadata or accepted-result count")
				}
			}
			raw, err := core.EncodeQueryPage(page)
			if err != nil {
				t.Fatal(err)
			}
			if utf8.RuneCount(raw) <= 20_000 {
				t.Error("fixture did not exercise required-metadata exception")
			}
			var decoded core.Page
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decoded.MatchedPosters, wantPosters) {
				t.Error("rendered matched_posters differ from complete list")
			}
		})
	}
}

func TestQueryPage_FirstResultFitting(t *testing.T) {
	body := strings.Repeat("界", 3_100)
	// The name appears in page/result metadata and the continuation cursor,
	// leaving room for some text, but less than the initial 2,000-rune excerpt.
	h, poster, wantPosters := testkit.LoadPosterFilterQuerySize(t, 2_800, body)
	filter, err := core.NewFilter(core.FilterSpec{Poster: &poster})
	if err != nil {
		t.Fatal(err)
	}
	ranked, err := core.Query(t.Context(), h.Store, core.QueryRequest{Filter: filter, Mode: coretype.RetrievalModeBrowse, K: 2}, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if len(ranked) != 2 || utf8.RuneCountInString(ranked[0].Text) != 2_000 {
		t.Fatal("fixture must produce two results with an already excerpted first body")
	}
	page, err := core.QueryPage(t.Context(), h.Store, core.PageRequest{Filter: filter, Mode: coretype.RetrievalModeBrowse, K: 2, KHasValue: true, MaxTotal: 20}, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Results) != 1 || !page.HasMore || page.NextCursor == nil {
		t.Fatal("fitted first page must deliver exactly one result and a continuation")
	}
	e := page.Results[0]
	if n := utf8.RuneCountInString(e.Text); n == 0 || n >= 2_000 {
		t.Errorf("fitted text = %d runes, want nonempty and shorter than initial excerpt", n)
	}
	if !e.TextTruncated || e.TextFullLength != utf8.RuneCountInString(body) {
		t.Errorf("truncation = %v/%d, want true/%d", e.TextTruncated, e.TextFullLength, utf8.RuneCountInString(body))
	}
	e.Text = ranked[0].Text
	if !reflect.DeepEqual(e, ranked[0]) || !reflect.DeepEqual(page.MatchedPosters, wantPosters) {
		t.Error("fitting changed result references or metadata")
	}
	raw, err := core.EncodeQueryPage(page)
	if err != nil {
		t.Fatal(err)
	}
	if utf8.RuneCount(raw) > 20_000 || raw[len(raw)-1] != '\n' {
		t.Errorf("encoded fitted page = %d code points, want <= 20000 including cursor and newline", utf8.RuneCount(raw))
	}
	// Check the fixture reaches the ordinary fitter, not the metadata
	// exception: the same page fits only after shortening its first excerpt.
	unfitted := *page
	unfitted.Results = []coretype.Envelope{ranked[0]}
	raw, err = core.EncodeQueryPage(&unfitted)
	if err != nil {
		t.Fatal(err)
	}
	if utf8.RuneCount(raw) <= 20_000 {
		t.Fatal("unfitted excerpt already fits; fixture missed first-result fitting")
	}
	unfitted.Results[0].Text = ""
	raw, err = core.EncodeQueryPage(&unfitted)
	if err != nil {
		t.Fatal(err)
	}
	if utf8.RuneCount(raw) >= 20_000 {
		t.Fatal("required metadata must fit without invoking the cap exception")
	}
	next, err := core.QueryPage(t.Context(), h.Store, core.PageRequest{Cursor: *page.NextCursor}, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.Results) == 0 || !reflect.DeepEqual(next.Results[0], ranked[1]) {
		t.Fatal("continuation skipped or altered the next result")
	}
}

// emptyFilter is the "match everything" filter used across the cap
// tests. Kept as a helper so a NewFilter error path stops the test
// immediately rather than being repeated at every callsite.
func emptyFilter(t *testing.T) core.Filter {
	t.Helper()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	return f
}

// assertCursorFieldAbsent proves the design pin that a terminal page's
// cursor field is ABSENT on the JSON wire, not present-but-empty. Two
// independent checks:
//  1. The struct pointer is nil (what the encoder consumes).
//  2. json.Marshal(page) omits the "cursor" key entirely (what any
//     downstream JSON reader sees). If a future change set NextCursor
//     to a pointer-to-empty-string, check (1) alone would still pass
//     but check (2) would fail — that's the specific regression the
//     cap contract guards against.
func assertCursorFieldAbsent(t *testing.T, page *core.Page) {
	t.Helper()
	if page.NextCursor != nil {
		t.Errorf("terminal page: NextCursor=%q, want nil pointer (cursor field ABSENT)",
			*page.NextCursor)
	}
	blob, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("json.Marshal(page): %v", err)
	}
	if strings.Contains(string(blob), `"cursor"`) {
		t.Errorf("terminal page JSON %s contains \"cursor\" key; design pin requires the field to be OMITTED (omitempty pointer)", blob)
	}
}

// TestQueryPage_EmptyResultSet pins: a query whose candidate population
// is EMPTY (no matches) produces one page with zero envelopes,
// HasMore=false, and the cursor field absent. Uses TokenAbsent — pinned
// by testkit constant to appear in NO corpus item — so the lexical
// pipeline returns []. Any other stopping condition would be a bug in
// the empty-branch of the pagination code.
func TestQueryPage_EmptyResultSet(t *testing.T) {
	h := testkit.Load(t)
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    emptyFilter(t),
		K:         5,
		KHasValue: true,
		MaxTotal:  20,
		Text:      testkit.TokenAbsent,
		Mode:      coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	if page.Results == nil {
		t.Fatalf("empty result set: Results=nil, contract requires non-nil empty slice")
	}
	if len(page.Results) != 0 {
		t.Fatalf("empty result set: got %d envelopes, want 0", len(page.Results))
	}
	if page.HasMore {
		t.Errorf("empty result set: HasMore=true, want false")
	}
	assertCursorFieldAbsent(t, page)
}

// TestQueryPage_ExactlyOnePage pins: when the entire result set fits in
// one k-page (no more candidates after slicing), the single page carries
// HasMore=false and the cursor field is absent. Uses TokenSolo — pinned
// to appear in exactly one item — so pageSize=3 easily accommodates the
// full population in one call.
func TestQueryPage_ExactlyOnePage(t *testing.T) {
	h := testkit.Load(t)
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    emptyFilter(t),
		K:         3,
		KHasValue: true,
		MaxTotal:  50,
		Text:      testkit.TokenSolo,
		Mode:      coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	if len(page.Results) == 0 {
		t.Fatalf("exactly-one-page: got 0 envelopes; TokenSolo must appear once (fixture invariant)")
	}
	if page.HasMore {
		t.Errorf("exactly-one-page: HasMore=true, want false (single-page population)")
	}
	assertCursorFieldAbsent(t, page)
}

// TestQueryPage_DeliveredCountAccumulation walks a browse query in
// small pages and verifies the running delivered-count invariants:
//   - Every page carries len(Results) <= pageSize.
//   - The running total never exceeds max_total.
//   - The final page carries HasMore=false and no cursor.
//   - The sum of per-page sizes equals the total envelopes seen.
//
// pageSize and maxTotal chosen so that (a) at least two pages are
// walked, (b) maxTotal is NOT the terminator (the walk ends because the
// corpus is exhausted, not because the cap fires — the cap cases are
// pinned separately). Corpus size is fixture-inspected so the numbers
// scale if the corpus grows.
func TestQueryPage_DeliveredCountAccumulation(t *testing.T) {
	h := testkit.Load(t)
	n := len(h.Items)
	if n < 4 {
		t.Skipf("corpus too small (%d items) to exercise multi-page accumulation", n)
	}
	const pageSize = 3
	maxTotal := n + 20 // generous — do NOT cap
	filter := emptyFilter(t)
	req := core.PageRequest{
		Filter:    filter,
		K:         pageSize,
		KHasValue: true,
		MaxTotal:  maxTotal,
		Mode:      coretype.RetrievalModeBrowse,
	}
	running := 0
	pages := 0
	ctx := context.Background()
	for {
		page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
		if err != nil {
			t.Fatalf("QueryPage page %d: %v", pages+1, err)
		}
		pages++
		if len(page.Results) > pageSize {
			t.Fatalf("page %d: len=%d exceeds pageSize=%d", pages, len(page.Results), pageSize)
		}
		running += len(page.Results)
		if running > maxTotal {
			t.Fatalf("page %d: running total %d exceeds max_total %d (cap invariant violated)",
				pages, running, maxTotal)
		}
		if !page.HasMore {
			assertCursorFieldAbsent(t, page)
			break
		}
		if page.NextCursor == nil {
			t.Fatalf("page %d: HasMore=true but NextCursor==nil", pages)
		}
		req = core.PageRequest{Cursor: *page.NextCursor}
		if pages > n+10 {
			t.Fatalf("walk did not terminate; pages=%d", pages)
		}
	}
	if running != n {
		t.Errorf("accumulated %d envelopes across %d pages, want %d (corpus size)",
			running, pages, n)
	}
}

// TestQueryPage_QuotaExhaustedResume_ReturnsEmpty pins the quota-<=-0
// branch of QueryPage. We hand-craft a CursorPayload whose Delivered
// equals MaxTotal — the same state the engine reaches at a clean
// boundary or would REACH if a mid-page cap had somehow been circumvented
// — encode it, and re-enter QueryPage. Expected: an empty page with
// HasMore=false and the cursor field absent, with NO call falling
// through to the underlying Query pipeline (proved indirectly by the
// zero-latency, filter-agnostic behavior — the Filter in the payload
// intentionally matches all items, so a non-empty Results would prove
// the quota-guard fell through).
func TestQueryPage_QuotaExhaustedResume_ReturnsEmpty(t *testing.T) {
	h := testkit.Load(t)
	const maxTotal = 5
	// Build a payload sitting exactly at the boundary (Delivered ==
	// MaxTotal). The Query blob is minimal but must decode-round-trip
	// so QueryPage can rebuild a Filter from it.
	payload := &core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     coretype.RetrievalModeBrowse,
			K:        3,
			MaxTotal: maxTotal,
			Filter:   emptyFilter(t).Spec(),
		},
		Delivered: maxTotal,
	}
	token, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{Cursor: token}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage(over-cap cursor): %v", err)
	}
	if page.Results == nil {
		t.Fatalf("quota-exhausted resume: Results=nil, contract requires non-nil empty slice")
	}
	if len(page.Results) != 0 {
		t.Fatalf("quota-exhausted resume: got %d envelopes, want 0 (quota-guard fell through)",
			len(page.Results))
	}
	if page.HasMore {
		t.Errorf("quota-exhausted resume: HasMore=true, want false")
	}
	// the quota<=0 early-return path runs no fetch, so it cannot
	// compute the truncation boolean itself and is consciously left
	// signal-free (MoreBeyondBudget=false, pagination_engine.go:~234). Not
	// a lie — the page that actually exhausted the budget already flipped
	// the boolean true at the boundary. If a future change starts asserting
	// truncation on this dead path, this assertion catches it.
	if page.MoreBeyondBudget {
		t.Errorf("quota<=0 early-return page is consciously signal-free; MoreBeyondBudget must be false, got true")
	}
	assertCursorFieldAbsent(t, page)
}

// minInt returns the smaller of two ints. Used to cap corpus-sized
// test parameters against core.MaxK so corpus growth doesn't
// silently push a per-case k above the surface limit.
func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// TestQueryPage_HasMoreLogic tabularizes the has_more contract:
// HasMore=true iff there are BOTH more candidates AND remaining quota
// after this page. We drive the two independent factors through real
// pipeline calls at controlled max_total and pageSize:
//
//   - candidates exhaust first     → HasMore=false, cursor absent.
//   - quota exhausts first (mid)   → HasMore=false, cursor absent.
//   - quota exhausts first (clean) → HasMore=false, cursor absent.
//   - both remain                  → HasMore=true, cursor present.
//
// Uses the small standup population so the rendered-size cap does not
// obscure these count/quota cases. Size stops are covered above.
func TestQueryPage_HasMoreLogic(t *testing.T) {
	h := testkit.Load(t)
	filter, err := core.NewFilter(core.FilterSpec{Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, it := range h.Items {
		if it.Source == testkit.SourceSlackfake && it.Scope == testkit.ChannelRecallStandup {
			n++
		}
	}
	if n < 6 {
		t.Skipf("corpus too small (%d items) to exercise has_more cases", n)
	}
	cases := []struct {
		name        string
		k           int
		maxTotal    int
		wantHasMore bool
	}{
		{
			name:        "candidates and quota both remain — has_more true",
			k:           2,
			maxTotal:    n + 5, // won't cap
			wantHasMore: true,
		},
		{
			name:        "quota exhausts mid-page — has_more false",
			k:           5,
			maxTotal:    3, // truncates page 1 to 3
			wantHasMore: false,
		},
		{
			name:        "quota exhausts at clean page boundary — has_more false",
			k:           3,
			maxTotal:    3, // fills page 1 exactly
			wantHasMore: false,
		},
		{
			name:        "candidates fewer than pageSize — has_more false",
			k:           minInt(n+5, core.MaxK), // page 1 delivers whole corpus; cap at MaxK
			maxTotal:    n + 50,
			wantHasMore: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
				Filter:    filter,
				K:         tc.k,
				KHasValue: true,
				MaxTotal:  tc.maxTotal,
				Mode:      coretype.RetrievalModeBrowse,
			}, testkit.OpenVisibility)
			if err != nil {
				t.Fatalf("QueryPage: %v", err)
			}
			if page.HasMore != tc.wantHasMore {
				t.Fatalf("HasMore=%v, want %v (len(Results)=%d)",
					page.HasMore, tc.wantHasMore, len(page.Results))
			}
			if !tc.wantHasMore {
				assertCursorFieldAbsent(t, page)
			} else if page.NextCursor == nil {
				t.Errorf("HasMore=true but NextCursor==nil")
			}
		})
	}
}
