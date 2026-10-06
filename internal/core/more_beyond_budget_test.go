package core_test

// b.rgh MoreBeyondBudget truthful-truncation tests. QueryPage must be
// able to tell a caller that paginated a chain to its end whether it has
// EVERYTHING (genuine completion) or whether it merely hit the delivery
// budget (max_total) while matching candidates remained. The near-term
// scope (owner amendment 2026-09-20) is a truthful BOOLEAN only —
// Page.MoreBeyondBudget — carried on every mode and both surfaces; the
// exact remaining/total count on ranked modes is deferred to b.wxp, so
// these tests deliberately assert the boolean ONLY and never a count on
// ranked modes.
//
// This file pins:
//
//   - Budget exhaustion mid-corpus (browse AND a ranked mode, lexical):
//     the terminal page carries MoreBeyondBudget=true, HasMore=false, no
//     cursor. This is the DESIGNATED REGRESSION test — pre-fix the field
//     did not exist / the "there are more" signal was discarded at
//     pagination_engine.go line 358, so a genuine-completion page and a
//     budget-exhausted page were byte-identical.
//   - Genuine completion: MoreBeyondBudget=false on every page of a chain
//     that ends because the matching set was truly exhausted.
//   - Mutual exclusivity with HasMore: no page ever carries both.
//   - Clean boundary (population == max_total exactly): MoreBeyondBudget
//     is FALSE — the maxTotal+1 probe finds no surviving candidate, so
//     the chain genuinely completed. (Verifies the item-3 edge behavior.)
//   - JSON serialization: more_beyond_budget is present (as false) on
//     EVERY page including non-terminal ones — the field is NOT omitempty,
//     so a caller never has to infer completion from an absent key.
//   - b.im2, a huge max_total (up to math.MaxInt), fresh and on cursor
//     resume, in all four modes: the chain delivers every matching item.
//     A chain that stops short with more_beyond_budget=false is the silent
//     truncation this file exists to forbid. The CLI and MCP halves are
//     in test/acceptance/cross_surface_max_total_test.go.
//
// The quota<=0 early-return path's signal-free (false) contract — pinned
// so a future change that starts lying on that dead path breaks a test —
// lives with the rest of that path's coverage in
// TestQueryPage_QuotaExhaustedResume_ReturnsEmpty (pagination_cap_test.go).
//
// Fixtures: reuses the opt-in ChannelBulkNoiseFanout (110 items, single
// author + scope, shared TokenBulkNoiseSentinel55 in every item) so a
// small max_total forces budget exhaustion with candidates remaining,
// on both browse (scope filter) and lexical (sentinel token) modes with
// no embedder needed. The b.im2 test also loads the fake embedder, drained,
// so the semantic and hybrid legs rank the same population. emptyFilter
// and assertCursorFieldAbsent are shared from pagination_cap_test.go
// (same package).

import (
	"context"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// loadBulkMBB loads the corpus with the opt-in 110-item bulk channel, the
// population every budget-exhaustion case in this file paginates over.
func loadBulkMBB(t *testing.T) *testkit.Handle {
	t.Helper()
	return testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
}

// bulkBudgetReq builds a PageRequest that selects the FULL bulk-channel
// population in the given mode. Browse uses a scope filter; the ranked
// modes use the shared sentinel token (which appears in every bulk item).
// maxTotal is deliberately BELOW BulkNoiseItemCount so the chain exhausts
// its budget with candidates remaining.
func bulkBudgetReq(t *testing.T, mode coretype.RetrievalMode, k, maxTotal int) core.PageRequest {
	t.Helper()
	filter, err := core.NewFilter(core.FilterSpec{Scope: testkit.ChannelBulkNoiseFanout})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	req := core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: true,
		MaxTotal:  maxTotal,
		Mode:      mode,
	}
	if mode != coretype.RetrievalModeBrowse {
		req.Text = testkit.TokenBulkNoiseSentinel55
	}
	return req
}

// walkToEnd paginates a fresh chain to its terminal page and returns that
// page plus the running delivered count. See walkChainMBB.
func walkToEnd(t *testing.T, h *testkit.Handle, req core.PageRequest) (*core.Page, int) {
	t.Helper()
	terminal, delivered := walkChainMBB(t, h, req)
	return terminal, len(delivered)
}

// walkChainMBB paginates a chain from req (fresh, or a cursor) to its
// terminal page and returns that page plus every envelope the chain
// delivered, in order. opts go to every QueryPage call. It asserts the
// mutual-exclusivity invariant (never HasMore && MoreBeyondBudget) on
// every page along the way, so no case has to re-check it. Guards against
// a non-terminating walk relative to the bulk population.
func walkChainMBB(t *testing.T, h *testkit.Handle, req core.PageRequest, opts ...core.QueryOption) (*core.Page, []coretype.Envelope) {
	t.Helper()
	ctx := context.Background()
	var delivered []coretype.Envelope
	pages := 0
	for {
		page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, opts...)
		if err != nil {
			t.Fatalf("QueryPage page %d: %v", pages+1, err)
		}
		pages++
		if page.HasMore && page.MoreBeyondBudget {
			t.Fatalf("page %d carries BOTH HasMore and MoreBeyondBudget; they must be mutually exclusive", pages)
		}
		delivered = append(delivered, page.Results...)
		if !page.HasMore {
			return page, delivered
		}
		if page.NextCursor == nil {
			t.Fatalf("page %d: HasMore=true but NextCursor==nil", pages)
		}
		req = core.PageRequest{Cursor: *page.NextCursor}
		if pages > testkit.BulkNoiseItemCount+10 {
			t.Fatalf("walk did not terminate after %d pages", pages)
		}
	}
}

// TestQueryPage_MoreBeyondBudget_BrowseExhaustion is a DESIGNATED
// REGRESSION test for b.rgh. It paginates the 110-item bulk channel in
// browse mode to a max_total FAR below the population, so the chain stops
// because the delivery budget is exhausted while matching candidates
// remain. The terminal page must announce that truthfully:
// MoreBeyondBudget=true, HasMore=false, no cursor.
//
// Why it fails pre-fix: before the fix, Page had no MoreBeyondBudget field
// and the "there are more" signal computed from the maxTotal+1 probe was
// discarded at pagination_engine.go line 358 (hasMore := moreCandidates &&
// newDelivered < maxTotal). A budget-exhausted terminal page was therefore
// byte-identical to a genuine-completion page; the assertion
// MoreBeyondBudget==true on budget exhaustion cannot hold on the old code
// (the zero-value field is false). This test is the regression guard for
// that discarded signal.
func TestQueryPage_MoreBeyondBudget_BrowseExhaustion(t *testing.T) {
	h := loadBulkMBB(t)
	const maxTotal = 30 // << BulkNoiseItemCount (110): budget exhausts first
	req := bulkBudgetReq(t, coretype.RetrievalModeBrowse, 10, maxTotal)

	terminal, delivered := walkToEnd(t, h, req)

	if delivered != maxTotal {
		t.Fatalf("delivered %d across the chain, want exactly maxTotal=%d (budget-bounded)", delivered, maxTotal)
	}
	if !terminal.MoreBeyondBudget {
		t.Fatalf("budget-exhausted terminal page must carry MoreBeyondBudget=true (b.rgh truthful-truncation signal); got false")
	}
	if terminal.HasMore {
		t.Fatalf("budget-exhausted terminal page: HasMore=true, want false (mutually exclusive with MoreBeyondBudget)")
	}
	assertCursorFieldAbsent(t, terminal)
}

// TestQueryPage_MoreBeyondBudget_LexicalExhaustion pins the same
// truthful-truncation contract on a RANKED mode (lexical). The shared
// sentinel token selects the full 110-item population; a small max_total
// exhausts the budget with candidates remaining. Per the b.wxp deferral
// this asserts the BOOLEAN only — no count is asserted on the ranked page.
// Lexical needs no embedder, so it runs in the untagged tier.
func TestQueryPage_MoreBeyondBudget_LexicalExhaustion(t *testing.T) {
	h := loadBulkMBB(t)
	const maxTotal = 25 // << population selected by the sentinel token
	req := bulkBudgetReq(t, coretype.RetrievalModeLexical, 10, maxTotal)

	terminal, delivered := walkToEnd(t, h, req)

	if delivered != maxTotal {
		t.Fatalf("lexical chain delivered %d, want exactly maxTotal=%d (budget-bounded)", delivered, maxTotal)
	}
	if !terminal.MoreBeyondBudget {
		t.Fatalf("budget-exhausted lexical terminal page must carry MoreBeyondBudget=true; got false")
	}
	if terminal.HasMore {
		t.Fatalf("budget-exhausted lexical terminal page: HasMore=true, want false")
	}
	assertCursorFieldAbsent(t, terminal)
	// b.wxp deferral guard: the ranked page must NOT carry a total count.
	if terminal.TotalMatching != nil {
		t.Fatalf("ranked (lexical) budget-exhausted page must leave TotalMatching nil (count deferred to b.wxp), got %d", *terminal.TotalMatching)
	}
}

// TestQueryPage_MoreBeyondBudget_GenuineCompletion pins the OTHER side of
// the contract: when the chain ends because the matching set was truly
// exhausted (max_total generous enough to deliver everything),
// MoreBeyondBudget must be FALSE on EVERY page, and the delivered total
// equals the full population. This is what makes the boolean meaningful —
// true on budget exhaustion, false on genuine completion.
func TestQueryPage_MoreBeyondBudget_GenuineCompletion(t *testing.T) {
	h := loadBulkMBB(t)
	// maxTotal well above the 110-item population: the walk ends because
	// the corpus is exhausted, not because the budget fired. walkToEnd
	// already asserts HasMore/MoreBeyondBudget mutual exclusivity on every
	// non-terminal page along the way, so this case only re-checks the
	// terminal page and the delivered total.
	req := bulkBudgetReq(t, coretype.RetrievalModeBrowse, 10, testkit.BulkNoiseItemCount+50)

	terminal, delivered := walkToEnd(t, h, req)

	if terminal.MoreBeyondBudget {
		t.Fatalf("genuine-completion chain: terminal page carries MoreBeyondBudget=true, want false (nothing was truncated by budget)")
	}
	assertCursorFieldAbsent(t, terminal)
	if delivered != testkit.BulkNoiseItemCount {
		t.Fatalf("genuine completion delivered %d, want the full population %d", delivered, testkit.BulkNoiseItemCount)
	}
}

// TestQueryPage_MoreBeyondBudget_CleanBoundary pins the item-3 edge case:
// when the matching population is EXACTLY max_total, the chain genuinely
// completes — MoreBeyondBudget must be FALSE. The retrievalLimit =
// maxTotal+1 probe fetches one item beyond the budget; with population ==
// maxTotal that probe finds NO surviving candidate, so moreCandidates is
// false and the page reports honest completion rather than a phantom
// "there are more". Uses the full bulk population as the exact boundary.
func TestQueryPage_MoreBeyondBudget_CleanBoundary(t *testing.T) {
	h := loadBulkMBB(t)
	// max_total == population exactly.
	req := bulkBudgetReq(t, coretype.RetrievalModeBrowse, 25, testkit.BulkNoiseItemCount)

	terminal, delivered := walkToEnd(t, h, req)

	if delivered != testkit.BulkNoiseItemCount {
		t.Fatalf("clean-boundary chain delivered %d, want the full population %d", delivered, testkit.BulkNoiseItemCount)
	}
	if terminal.MoreBeyondBudget {
		t.Fatalf("population == max_total is genuine completion; terminal page must carry MoreBeyondBudget=false, got true")
	}
	if terminal.HasMore {
		t.Fatalf("clean-boundary terminal page: HasMore=true, want false")
	}
	assertCursorFieldAbsent(t, terminal)
}

// TestQueryPage_MoreBeyondBudget_JSONPresentOnNonTerminalPage pins that
// more_beyond_budget is NOT omitempty: it must appear (as false) on EVERY
// page including non-terminal ones, so a JSON caller never has to infer
// completion from an absent key. We take page 1 of a multi-page chain
// (HasMore=true, so definitely non-terminal, MoreBeyondBudget=false) and
// assert the key is present in the marshalled bytes with value false.
func TestQueryPage_MoreBeyondBudget_JSONPresentOnNonTerminalPage(t *testing.T) {
	h := loadBulkMBB(t)
	req := bulkBudgetReq(t, coretype.RetrievalModeBrowse, 10, 40)

	page, err := core.QueryPage(context.Background(), h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	// Precondition: this really is a non-terminal page.
	if !page.HasMore || page.NextCursor == nil {
		t.Fatalf("setup: page 1 must be non-terminal (HasMore + cursor); got HasMore=%v cursor=%v", page.HasMore, page.NextCursor)
	}
	if page.MoreBeyondBudget {
		t.Fatalf("non-terminal page must carry MoreBeyondBudget=false, got true")
	}

	blob, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("json.Marshal(page): %v", err)
	}
	if !strings.Contains(string(blob), `"more_beyond_budget"`) {
		t.Fatalf("more_beyond_budget key MUST be present on every page (NOT omitempty); absent from %s", blob)
	}
	if !strings.Contains(string(blob), `"more_beyond_budget":false`) {
		t.Fatalf("non-terminal page JSON must carry more_beyond_budget:false; got %s", blob)
	}
}

// loadBulkEmbeddedMBB is loadBulkMBB plus the fake embedder, drained to
// completion, so the semantic and hybrid legs have a vector for every bulk
// item.
func loadBulkEmbeddedMBB(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
		Embedder:                &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:                   &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// TestQueryPage_HugeMaxTotal_DeliversWholePopulation is b.im2. max_total
// has no upper bound, and QueryPage asks every leg for max_total+1
// candidates so it can tell whether more remain. At max_total math.MaxInt
// that +1 wrapped negative. Every leg read the negative depth as "not
// paginated" and fell back to the single-shot DefaultK (25), so the chain
// stopped after 25 of the 110 matching items with has_more=false and
// more_beyond_budget=false. That is a silent truncation, which b.rgh
// forbids. Every row must deliver the whole bulk population, each item
// once.
//
// The k=10 row resumes cursors minted with max_total math.MaxInt. The
// cursor row starts a chain at a safe max_total and rewrites page 1's
// cursor to carry math.MaxInt: a resumed page replays the cursor's
// max_total without validating it again, so that row still fails if only
// the fresh-request path is fixed. The premise rows are max_total values
// whose +1 does not wrap.
func TestQueryPage_HugeMaxTotal_DeliversWholePopulation(t *testing.T) {
	h := loadBulkEmbeddedMBB(t)
	want := h.BulkNoiseItemIDs(t)
	withEmb := core.WithEmbedder(h.Embedder)
	cases := []struct {
		name     string
		k        int
		maxTotal int
		// cursorMaxTotal, when non-zero, is written into page 1's cursor
		// before the rest of the chain resumes from it.
		cursorMaxTotal int
	}{
		{"max_total MaxInt at k=MaxK", core.MaxK, math.MaxInt, 0},
		{"max_total MaxInt at k=10 resumes MaxInt cursors", 10, math.MaxInt, 0},
		{"resuming a cursor that carries max_total MaxInt", 10, 1 << 50, math.MaxInt},
		{"premise: max_total MaxInt-1, whose +1 is MaxInt", core.MaxK, math.MaxInt - 1, 0},
		{"premise: max_total 1<<50", core.MaxK, 1 << 50, 0},
	}
	modes := []coretype.RetrievalMode{
		coretype.RetrievalModeBrowse, coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid,
	}
	for _, mode := range modes {
		for _, tc := range cases {
			t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
				req := bulkBudgetReq(t, mode, tc.k, tc.maxTotal)
				var delivered []coretype.Envelope
				if tc.cursorMaxTotal != 0 {
					page1, err := core.QueryPage(context.Background(), h.Store, req, testkit.OpenVisibility, withEmb)
					if err != nil {
						t.Fatalf("QueryPage page 1: %v", err)
					}
					if page1.NextCursor == nil {
						t.Fatalf("setup: page 1 at k=%d must carry a cursor", tc.k)
					}
					payload, err := core.DecodeCursor(*page1.NextCursor)
					if err != nil {
						t.Fatalf("DecodeCursor: %v", err)
					}
					payload.Query.MaxTotal = tc.cursorMaxTotal
					tok, err := core.EncodeCursor(payload)
					if err != nil {
						t.Fatalf("EncodeCursor: %v", err)
					}
					delivered = append(delivered, page1.Results...)
					req = core.PageRequest{Cursor: tok}
				}
				terminal, rest := walkChainMBB(t, h, req, withEmb)
				delivered = append(delivered, rest...)

				var got []int64
				for _, e := range delivered {
					for _, c := range e.Constituents {
						got = append(got, c.ItemID)
					}
				}
				slices.Sort(got)
				if !slices.Equal(got, want) || terminal.MoreBeyondBudget {
					t.Errorf("chain delivered %d item(s) (%d distinct) ending with has_more=%v more_beyond_budget=%v; want all %d matching items, each once, and more_beyond_budget=false",
						len(got), len(slices.Compact(slices.Clone(got))), terminal.HasMore, terminal.MoreBeyondBudget, len(want))
				}
			})
		}
	}
}
