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
//   - b.vwm, the budget boundary on a chunked store: with n envelopes
//     matching, max_total n-1 delivers n-1 with more_beyond_budget true,
//     and max_total n and n+1 deliver all n with it false, as one page and
//     as a k=1 chain that delivers the same envelopes. The ranked modes
//     fold item hits into chunk envelopes, so max_total+1 ranked items can
//     make fewer than max_total+1 envelopes; the rows where chunk
//     constituents outrank a singleton are the regression. A bare store
//     with designed text and vectors makes them outrank it by
//     construction in lexical, semantic and hybrid; the standup chunk
//     fixture (testkit.ChannelRecallStandup) adds semantic and hybrid rows
//     whose adverse ranking is asserted as a premise. Browse and the
//     friendlier standup rankings are controls.
//     The semantic and hybrid rows also pin one EmbedOne per page however
//     deep the item legs go (SR-9).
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
// so the semantic and hybrid legs rank the same population. The b.vwm
// tests use the standup chunk fixture (testkit.ChannelRecallStandup:
// C1..C4 in one chunk, two singletons) and a bare store seeded here with
// synthetic, non-corpus text and hand-written vectors. emptyFilter and
// assertCursorFieldAbsent are shared from pagination_cap_test.go,
// openFallbackStore from chunk_lexical_fallback_test.go, countingEmbedderM
// from mode_test.go and unitEmbedderCA (every text embeds to one unit
// vector) from chunk_filter_admission_test.go (same package).

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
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
	terminal, delivered := walkChainMBB(t, h.Store, req)
	return terminal, len(delivered)
}

// walkChainMBB paginates a chain from req (fresh, or a cursor) over s to
// its terminal page and returns that page plus every envelope the chain
// delivered, in order. opts go to every QueryPage call. It asserts the
// mutual-exclusivity invariant (never HasMore && MoreBeyondBudget) on
// every page along the way, so no case has to re-check it. Guards against
// a non-terminating walk relative to the bulk population.
func walkChainMBB(t *testing.T, s *store.Store, req core.PageRequest, opts ...core.QueryOption) (*core.Page, []coretype.Envelope) {
	t.Helper()
	ctx := context.Background()
	var delivered []coretype.Envelope
	pages := 0
	for {
		page, err := core.QueryPage(ctx, s, req, testkit.OpenVisibility, opts...)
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
// The same boundary on a chunked store, where the probe counts envelopes,
// is the max_total=n rows of TestQueryPage_MoreBeyondBudget_ChunkedBoundary
// and TestQueryPage_MoreBeyondBudget_DesignedChunkedBoundary (b.vwm).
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
				terminal, rest := walkChainMBB(t, h.Store, req, withEmb)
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

// loadStandupChunkedMBB loads the standup chunk fixture
// (testkit.ChannelRecallStandup): the fake embedder over the drained
// channel, then the fake chunker and summariser, so C1..C4
// (testkit.StandupChunkConstituentsInOrder) fold into one chunk envelope
// beside the two singletons (testkit.StandupSingletons).
func loadStandupChunkedMBB(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker:  &testkit.ChunkerOptions{Kind: testkit.LLMFake, FakeOptions: testkit.StandupSummaryFakeOptions()},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
	return h
}

// envIdentitiesMBB names each envelope by its kind and constituent item
// IDs, which reads at different depths agree on (a chunk's matched
// constituents and a hybrid score need not).
func envIdentitiesMBB(envs []coretype.Envelope) []string {
	out := make([]string, 0, len(envs))
	for _, e := range envs {
		kind := "item"
		if testkit.IsChunkEnvelope(e) {
			kind = "chunk"
		}
		ids := make([]int64, 0, len(e.Constituents))
		for _, c := range e.Constituents {
			ids = append(ids, c.ItemID)
		}
		out = append(out, fmt.Sprintf("%s%v", kind, ids))
	}
	return out
}

// envJSONMBB is each envelope's JSON, for comparing two reads made at the
// same depth.
func envJSONMBB(t *testing.T, envs []coretype.Envelope) []string {
	t.Helper()
	out := make([]string, 0, len(envs))
	for _, e := range envs {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatalf("json.Marshal(envelope): %v", err)
		}
		out = append(out, string(b))
	}
	return out
}

// boundaryKindMBB is what a b.vwm budget-boundary row premises about its
// whole read.
type boundaryKindMBB int

const (
	// noFoldControlMBB: a complete read, nothing more (browse, which never
	// folds).
	noFoldControlMBB boundaryKindMBB = iota
	// foldControlMBB: the read also holds a chunk envelope.
	foldControlMBB
	// adverseMBB: the read also holds a chunk envelope whose constituents
	// crowd a singleton out of the head of the item ranking, so the row
	// fails without the b.vwm fix. Single-shot Query at k=n ranks n items
	// once, as the paginated read at max_total n-1 did before the fix, and
	// must fold them into fewer than n envelopes. For lexical and semantic
	// that is exactly the pre-fix failure; for hybrid it is a necessary
	// condition only, since paginated hybrid fuses the legs' whole union
	// where single-shot keeps its first k.
	adverseMBB
)

// checkBudgetBoundaryMBB is the b.vwm budget-boundary check of base's
// read over s (base.K and base.MaxTotal are set here). It reads the whole
// population as one page at max_total 1<<20 (n envelopes), then at
// max_total n-1, n and n+1:
//
//   - one page at k=MaxK delivers min(max_total, n) envelopes, with
//     more_beyond_budget true exactly when max_total < n and has_more
//     false;
//   - those are the whole read's first envelopes, except in hybrid,
//     whose fused order depends on the legs' depth: there they are
//     distinct envelopes of the whole read, and at max_total n and n+1
//     all of them;
//   - a k=1 chain under the same max_total delivers the same envelopes,
//     byte for byte, and ends with the same more_beyond_budget (SR-5.4);
//   - with emb set (semantic, hybrid), the page embeds the query exactly
//     once however deep the item legs rank (SR-9).
//
// kind is the row's premise about the whole read (boundaryKindMBB).
func checkBudgetBoundaryMBB(t *testing.T, s *store.Store, base core.PageRequest, emb core.Embedder, kind boundaryKindMBB) {
	t.Helper()
	ctx := context.Background()
	var opts []core.QueryOption
	if emb != nil {
		opts = append(opts, core.WithEmbedder(emb))
	}
	// page reads one page at k=MaxK and returns it with the number of
	// embedder calls it made.
	page := func(maxTotal int) (*core.Page, int64) {
		t.Helper()
		req := base
		req.K, req.KHasValue, req.MaxTotal = core.MaxK, true, maxTotal
		counter := &countingEmbedderM{inner: emb}
		var pageOpts []core.QueryOption
		if emb != nil {
			pageOpts = append(pageOpts, core.WithEmbedder(counter))
		}
		p, err := core.QueryPage(ctx, s, req, testkit.OpenVisibility, pageOpts...)
		if err != nil {
			t.Fatalf("QueryPage(max_total=%d): %v", maxTotal, err)
		}
		return p, counter.Calls.Load()
	}

	whole, _ := page(1 << 20)
	n := len(whole.Results)
	if n < 2 || whole.HasMore || whole.MoreBeyondBudget {
		t.Fatalf("premise: the whole read is one complete page of at least 2 envelopes; got %d, has_more=%v, more_beyond_budget=%v",
			n, whole.HasMore, whole.MoreBeyondBudget)
	}
	if kind != noFoldControlMBB && !slices.ContainsFunc(whole.Results, testkit.IsChunkEnvelope) {
		t.Fatalf("premise: the whole read holds no chunk envelope: %v", envIdentitiesMBB(whole.Results))
	}
	wholeIDs := envIdentitiesMBB(whole.Results)
	if kind == adverseMBB {
		single, err := core.Query(ctx, s, core.QueryRequest{Filter: base.Filter, K: n, Text: base.Text, Mode: base.Mode}, testkit.OpenVisibility, opts...)
		if err != nil {
			t.Fatalf("single-shot Query(k=%d): %v", n, err)
		}
		if len(single) >= n {
			t.Fatalf("premise: single-shot Query at k=%d folds its item hits into %d envelopes %v, not fewer than %d: no chunk constituents crowd a singleton out of the item ranking's head, so this row passes without the b.vwm fix",
				n, len(single), envIdentitiesMBB(single), n)
		}
	}

	for _, maxTotal := range []int{n - 1, n, n + 1} {
		t.Run(fmt.Sprintf("max_total=%d of %d", maxTotal, n), func(t *testing.T) {
			wantN, wantMBB := min(maxTotal, n), maxTotal < n
			p, embeds := page(maxTotal)
			got := envIdentitiesMBB(p.Results)
			if len(p.Results) != wantN || p.MoreBeyondBudget != wantMBB || p.HasMore {
				t.Errorf("delivered %d %v, has_more=%v, more_beyond_budget=%v; want %d, false, %v (whole read: %v)",
					len(p.Results), got, p.HasMore, p.MoreBeyondBudget, wantN, wantMBB, wholeIDs)
			}
			switch {
			case base.Mode != coretype.RetrievalModeHybrid:
				if want := wholeIDs[:min(len(got), n)]; !slices.Equal(got, want) {
					t.Errorf("delivered %v; want the whole read's first %d, %v", got, len(got), want)
				}
			case maxTotal >= n:
				if !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(wholeIDs))) {
					t.Errorf("delivered %v; want every envelope of the whole read %v, in any order", got, wholeIDs)
				}
			default:
				outside := slices.ContainsFunc(got, func(id string) bool { return !slices.Contains(wholeIDs, id) })
				if outside || len(slices.Compact(slices.Sorted(slices.Values(got)))) != len(got) {
					t.Errorf("delivered %v; want distinct envelopes of the whole read %v", got, wholeIDs)
				}
			}
			if emb != nil && embeds != 1 {
				t.Errorf("the page embedded the query %d times; want once (SR-9), however deep the item legs rank", embeds)
			}

			req := base
			req.K, req.KHasValue, req.MaxTotal = 1, true, maxTotal
			terminal, chain := walkChainMBB(t, s, req, opts...)
			if g, w := envJSONMBB(t, chain), envJSONMBB(t, p.Results); !slices.Equal(g, w) || terminal.MoreBeyondBudget != p.MoreBeyondBudget {
				t.Errorf("k=1 chain delivered %v ending with more_beyond_budget=%v; the one page delivered %v with %v",
					envIdentitiesMBB(chain), terminal.MoreBeyondBudget, got, p.MoreBeyondBudget)
			}
		})
	}
}

// TestQueryPage_MoreBeyondBudget_ChunkedBoundary is b.vwm on the standup
// chunk fixture (testkit.ChannelRecallStandup), where it was found. The
// ranked modes rank items and fold the hits of one chunk into one
// envelope, while max_total and the has-more probe count envelopes. Before
// the fix the item legs ranked max_total+1 items, so where chunk
// constituents outrank a singleton the fold made fewer than max_total+1
// envelopes: the probe slot, then delivery slots, went to constituents of
// a chunk already delivered, and the singletons below the cut were never
// seen. Semantic on testkit.TokenChunkPeak, and semantic and hybrid on
// testkit.StandupConstituentPhrase, delivered 2 of 3 envelopes at
// max_total 3 (the phrase at max_total 4 as well) and reported
// more_beyond_budget false at max_total 2 with one left.
//
// The fake embedder ranks these texts by its hash component, not by
// design (neither carries a concept keyword), so a small fixture edit can
// reorder the semantic leg. The adverse rows therefore assert their
// adverse ranking as a premise (adverseMBB) and fail loudly, rather than
// pass as no regression, when it goes;
// TestQueryPage_MoreBeyondBudget_DesignedChunkedBoundary is the regression
// that holds by construction. Browse (no fold), lexical, whose BM25 order
// puts the singletons above most constituents here, and hybrid on the
// peak token are controls.
func TestQueryPage_MoreBeyondBudget_ChunkedBoundary(t *testing.T) {
	h := loadStandupChunkedMBB(t)
	filter, err := core.NewFilter(core.FilterSpec{Source: testkit.SourceSlackfake, Scope: testkit.ChannelRecallStandup})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	cases := []struct {
		name string
		mode coretype.RetrievalMode
		text string
		kind boundaryKindMBB
	}{
		{"browse control, no fold", coretype.RetrievalModeBrowse, "", noFoldControlMBB},
		{"lexical control, chunk token", coretype.RetrievalModeLexical, testkit.TokenChunkable, foldControlMBB},
		{"lexical control, peak token", coretype.RetrievalModeLexical, testkit.TokenChunkPeak, foldControlMBB},
		{"semantic, peak token", coretype.RetrievalModeSemantic, testkit.TokenChunkPeak, adverseMBB},
		{"semantic, constituent phrase", coretype.RetrievalModeSemantic, testkit.StandupConstituentPhrase, adverseMBB},
		{"hybrid control, peak token", coretype.RetrievalModeHybrid, testkit.TokenChunkPeak, foldControlMBB},
		{"hybrid, constituent phrase", coretype.RetrievalModeHybrid, testkit.StandupConstituentPhrase, adverseMBB},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var emb core.Embedder
			if tc.mode == coretype.RetrievalModeSemantic || tc.mode == coretype.RetrievalModeHybrid {
				emb = h.Embedder
			}
			base := core.PageRequest{Filter: filter, Text: tc.text, Mode: tc.mode}
			checkBudgetBoundaryMBB(t, h.Store, base, emb, tc.kind)
		})
	}
}

// TestQueryPage_MoreBeyondBudget_DesignedChunkedBoundary is b.vwm's
// regression in every ranked mode, on a bare store designed so that chunk
// constituents outrank a singleton by construction: three items share one
// chunk and a fourth is a singleton, so the population is two envelopes,
// the chunk then the singleton.
//
//   - Lexical: each constituent repeats the query token three times; the
//     long singleton carries it once, so BM25 ranks it last.
//   - Semantic: the query embeds to the unit vector e0 (unitEmbedderCA);
//     the constituents' vectors lie 0.1, 0.2 and 0.3 from it and the
//     singleton's, orthogonal to it, sqrt(2) away, so the KNN ranks it
//     last.
//   - Hybrid fuses the two legs, which agree.
//
// Before the fix max_total 1 ranked two items, both constituents, and
// reported more_beyond_budget false with the singleton left; max_total 2
// ranked three, all constituents, and delivered the chunk alone with
// more_beyond_budget false.
func TestQueryPage_MoreBeyondBudget_DesignedChunkedBoundary(t *testing.T) {
	ctx := context.Background()
	s := openFallbackStore(t)
	const (
		source  = "mbb-fold-source"
		scope   = "mbb-fold-scope"
		modelID = "mbb-fold-model"
		token   = "zeta"
	)
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	// vector is along times e0 plus off at dimension dim.
	vector := func(along float32, dim int, off float32) []float32 {
		v := make([]float32, store.EmbeddingDim)
		v[0], v[dim] = along, off
		return v
	}
	start := time.Date(2027, 6, 1, 9, 0, 0, 0, time.UTC)
	insert := func(i int, text string, vec []float32) coretype.Item {
		t.Helper()
		it, err := s.InsertItem(ctx, coretype.Item{
			Source:     source,
			ExternalID: fmt.Sprintf("mbb-fold-%d", i),
			Scope:      scope,
			Timestamp:  start.Add(time.Duration(i) * time.Minute),
			Author:     "mbb-fold-author",
			SourceRef:  fmt.Sprintf("https://example.test/mbb-fold-%d", i),
			Text:       text,
		})
		if err != nil {
			t.Fatalf("InsertItem %d: %v", i, err)
		}
		if skipped, err := s.WriteEmbedding(ctx, store.Embedding{
			ID: it.ID, Kind: store.EmbeddingKindItem, Source: source, Scope: scope, ModelID: modelID, Text: it.Text, Vector: vec,
		}); err != nil || skipped {
			t.Fatalf("WriteEmbedding %d: skipped=%v err=%v", i, skipped, err)
		}
		return it
	}
	var constituents []coretype.Item
	for i, word := range []string{"alpha", "beta", "gamma"} {
		constituents = append(constituents, insert(i, strings.Repeat(token+" ", 3)+word, vector(1, 1+i, 0.1*float32(i+1))))
	}
	insert(10, token+" and a long tail of other words that lowers this singleton's score", vector(0, 10, 1))
	ids := make([]int64, 0, len(constituents))
	texts := make([]string, 0, len(constituents))
	metadata := make([]string, 0, len(constituents))
	for _, it := range constituents {
		ids = append(ids, it.ID)
		texts = append(texts, it.Text)
		metadata = append(metadata, it.MetadataJSON)
	}
	// The chunk's own vector does not matter: every read folds the chunk
	// in from a constituent hit before the chunk legs run.
	if _, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
		Source:              source,
		Scope:               scope,
		ConstituentItemIDs:  ids,
		ConstituentTexts:    texts,
		ConstituentMetadata: metadata,
		ChunkText:           strings.Join(texts, "\n"),
		TSStart:             constituents[0].Timestamp,
		TSEnd:               constituents[len(constituents)-1].Timestamp,
		ModelID:             modelID,
		Vector:              make([]float32, store.EmbeddingDim),
	}); err != nil || skipped {
		t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
	}
	filter, err := core.NewFilter(core.FilterSpec{Source: source, Scope: scope})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			var emb core.Embedder
			if mode != coretype.RetrievalModeLexical {
				emb = unitEmbedderCA{}
			}
			checkBudgetBoundaryMBB(t, s, core.PageRequest{Filter: filter, Text: token, Mode: mode}, emb, adverseMBB)
		})
	}
}
