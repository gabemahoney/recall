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
//
// Request-id plumbing (SR-2.1/2.2, t3.vfd.1g.27.g5). Cover:
//   - Fresh QueryPage mints a canonical LOWERCASE v4 UUID (8-4-4-4-12,
//     version nibble 4, variant [89ab]) and mints a fresh unique id per
//     repeated identical fresh query;
//   - Continuation-chain consistency: every Page of a multi-page chain
//     echoes page 1's id, and DecodeCursor on each emitted cursor shows
//     the identical id (continuations never mint);
//   - Quota-exhausted early-return page still echoes the chain id on its
//     cursorless empty page;
//   - Pre-feature (request-id-free) v1 cursor: serves normally with nil
//     Page.RequestID, the request_id key ABSENT from the marshaled Page
//     JSON, and id-free downstream cursors.
//
// This file does NOT cover the cursor codec's own round-trip/failure
// modes (cursor_test.go) nor the refusal-error request-id stamping
// (query_refusal_test.go).

import (
	"context"
	"encoding/json"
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
		page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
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
	}, testkit.OpenVisibility)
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
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if len(page1.Results) != 4 || !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: got len=%d has_more=%v cursor=%v, want 4/true/non-nil",
			len(page1.Results), page1.HasMore, page1.NextCursor)
	}
	// Page 2 — MUST land exactly on the boundary.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility)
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
	// b.rgh: this is a budget-exhausted terminal page — delivered==max_total
	// (8) while the corpus still has candidates (N>=9). The chain stopped on
	// the delivery budget, not genuine exhaustion, so the truthful-truncation
	// boolean must be true.
	if !page2.MoreBeyondBudget {
		t.Errorf("page 2: MoreBeyondBudget=false; budget exhausted at page end with candidates remaining must carry true (b.rgh)")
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
	}, testkit.OpenVisibility)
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
			_, err := core.QueryPage(ctx, h.Store, tc.req, testkit.OpenVisibility)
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

// freshBrowsePageG5 serves page 1 of a fresh browse chain with the
// given k/maxTotal and returns the Page. Small helper so the request-id
// tests below don't each re-spell the PageRequest.
func freshBrowsePageG5(t *testing.T, h *testkit.Handle, k, maxTotal int) *core.Page {
	t.Helper()
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	page, err := core.QueryPage(context.Background(), h.Store, core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: k > 0,
		MaxTotal:  maxTotal,
		Mode:      coretype.RetrievalModeBrowse,
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage fresh page: %v", err)
	}
	return page
}

// TestQueryPage_FreshRequestID_CanonicalLowercaseV4 pins that a fresh
// QueryPage mints a request-id in canonical lowercase v4 UUID shape and
// echoes it on the Page (non-nil pointer).
func TestQueryPage_FreshRequestID_CanonicalLowercaseV4(t *testing.T) {
	h := testkit.Load(t)
	page := freshBrowsePageG5(t, h, 3, 100)
	if page.RequestID == nil {
		t.Fatalf("fresh page: RequestID is nil; a fresh query must mint and echo an id")
	}
	if !testkit.WellFormedRequestID(*page.RequestID) {
		t.Fatalf("fresh request-id %q is not canonical lowercase v4 (8-4-4-4-12, version 4, variant [89ab])",
			*page.RequestID)
	}
}

// TestQueryPage_FreshRequestID_UniquePerQuery pins that repeated
// IDENTICAL fresh queries each mint a DISTINCT id — the id keys the
// individual request, not the query shape.
func TestQueryPage_FreshRequestID_UniquePerQuery(t *testing.T) {
	h := testkit.Load(t)
	const repeats = 8
	seen := make(map[string]int, repeats)
	for i := 0; i < repeats; i++ {
		page := freshBrowsePageG5(t, h, 3, 100)
		if page.RequestID == nil {
			t.Fatalf("repeat %d: RequestID is nil", i)
		}
		id := *page.RequestID
		if !testkit.WellFormedRequestID(id) {
			t.Fatalf("repeat %d: id %q not canonical lowercase v4", i, id)
		}
		if prev, dup := seen[id]; dup {
			t.Fatalf("repeat %d minted id %q already seen at repeat %d; fresh queries must mint unique ids",
				i, id, prev)
		}
		seen[id] = i
	}
}

// TestQueryPage_ChainRequestID_ConsistentAcrossPages walks a multi-page
// browse chain and pins that (1) every Page echoes page 1's id and
// (2) every emitted cursor carries that SAME id (DecodeCursor). This is
// the "continuations never mint / carry verbatim" contract.
func TestQueryPage_ChainRequestID_ConsistentAcrossPages(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 9 {
		t.Skipf("corpus too small (%d items) for a multi-page chain", len(h.Items))
	}
	ctx := context.Background()

	page1 := freshBrowsePageG5(t, h, 3, len(h.Items)+50)
	if page1.RequestID == nil {
		t.Fatalf("page 1: RequestID is nil")
	}
	chainID := *page1.RequestID
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: want a continuable chain (HasMore + cursor); got has_more=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}

	// Assert the id inside page 1's emitted cursor matches the Page id.
	assertCursorRequestIDG5(t, *page1.NextCursor, chainID, 1)

	page := page1
	seenPages := 1
	for page.HasMore {
		next, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page.NextCursor}, testkit.OpenVisibility)
		if err != nil {
			t.Fatalf("continuation after page %d: %v", seenPages, err)
		}
		seenPages++
		if next.RequestID == nil {
			t.Fatalf("page %d: RequestID is nil; a continuation must echo the chain id", seenPages)
		}
		if *next.RequestID != chainID {
			t.Fatalf("page %d: RequestID=%q, want chain id %q (continuations never re-mint)",
				seenPages, *next.RequestID, chainID)
		}
		if next.NextCursor != nil {
			assertCursorRequestIDG5(t, *next.NextCursor, chainID, seenPages)
		}
		page = next
		if seenPages > len(h.Items)+10 {
			t.Fatalf("chain did not terminate; pages=%d", seenPages)
		}
	}
	if seenPages < 2 {
		t.Fatalf("chain walked only %d page(s); need >=2 to exercise continuation", seenPages)
	}
}

// assertCursorRequestIDG5 decodes tok and asserts its payload carries
// wantID. page is only used for failure messages.
func assertCursorRequestIDG5(t *testing.T, tok, wantID string, page int) {
	t.Helper()
	payload, err := core.DecodeCursor(tok)
	if err != nil {
		t.Fatalf("page %d: DecodeCursor(emitted cursor): %v", page, err)
	}
	if payload.RequestID != wantID {
		t.Fatalf("page %d: cursor payload RequestID=%q, want %q",
			page, payload.RequestID, wantID)
	}
}

// TestQueryPage_QuotaExhaustedEarlyReturn_EchoesChainID pins the
// PM-required quota-exhausted early-return page: continue a chain until
// max_total is hit exactly at a page end, then resume once more. The
// resume lands on the cursorless empty early-return page — which MUST
// still echo the chain's id.
func TestQueryPage_QuotaExhaustedEarlyReturn_EchoesChainID(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 9 {
		t.Skipf("corpus too small (%d items) for clean-boundary quota exhaustion", len(h.Items))
	}
	ctx := context.Background()

	// The engine nil-s the cursor on the clean-boundary page (delivered
	// lands exactly on max_total), so a naturally-walked chain never hands
	// back a cursor whose remaining quota is zero. To exercise the empty
	// early-return path (quota<=0) we forge its input directly: take page
	// 1's emitted cursor — a genuine keyset anchor carrying the chain id
	// verbatim — decode it, bump Delivered to max_total, and re-encode.
	// The resume then has zero remaining quota, which is exactly the
	// clean-boundary continuation the early return serves. The pin: the
	// chain id must still ride that cursorless empty page.
	page1 := freshBrowsePageG5(t, h, 3, 6)
	if page1.RequestID == nil || page1.NextCursor == nil {
		t.Fatalf("page 1: want id + cursor; got id_nil=%v cursor_nil=%v",
			page1.RequestID == nil, page1.NextCursor == nil)
	}
	chainID := *page1.RequestID

	payload, err := core.DecodeCursor(*page1.NextCursor)
	if err != nil {
		t.Fatalf("decode page 1 cursor: %v", err)
	}
	if payload.RequestID != chainID {
		t.Fatalf("page 1 cursor RequestID=%q, want %q", payload.RequestID, chainID)
	}
	// Exhaust the quota: set Delivered to max_total so the resume takes
	// the quota<=0 early return. Position/Query/ReferenceTime/RequestID
	// all carried verbatim (a real continuation position).
	payload.Delivered = payload.Query.MaxTotal
	exhausted, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("re-encode exhausted cursor: %v", err)
	}

	early, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: exhausted}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("quota-exhausted resume: %v", err)
	}
	// Cursorless empty early-return page.
	if len(early.Results) != 0 {
		t.Fatalf("quota-exhausted page: got %d results, want 0 (empty early return)", len(early.Results))
	}
	if early.HasMore {
		t.Errorf("quota-exhausted page: HasMore=true, want false")
	}
	if early.NextCursor != nil {
		t.Errorf("quota-exhausted page: NextCursor=%v, want nil (cursorless)", *early.NextCursor)
	}
	// The pin: the id still rides the cursorless empty page.
	if early.RequestID == nil {
		t.Fatalf("quota-exhausted page: RequestID is nil; the early return must still echo the chain id")
	}
	if *early.RequestID != chainID {
		t.Fatalf("quota-exhausted page: RequestID=%q, want chain id %q", *early.RequestID, chainID)
	}
}

// TestQueryPage_PreFeatureCursor_ServesWithoutRequestID pins the
// backward-compat contract: a request-id-free cursor (a chain minted
// before the SR-2.1 feature) serves normally, but its Page carries a
// nil RequestID, the marshaled Page JSON OMITS the request_id key
// entirely, and every downstream cursor stays id-free (continuations
// never mint).
func TestQueryPage_PreFeatureCursor_ServesWithoutRequestID(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a pre-feature continuation", len(h.Items))
	}
	ctx := context.Background()

	// Build a request-id-free v1 cursor for a REAL continuation position:
	// serve page 1 of a fresh chain, decode its cursor (a genuine keyset
	// anchor), blank the RequestID, and re-encode. Because RequestID is
	// `json:",omitempty"`, the re-encoded token is byte-shaped exactly
	// like a token a pre-feature encoder would have produced — the
	// request_id key is absent from the payload JSON.
	page1 := freshBrowsePageG5(t, h, 3, len(h.Items)+50)
	if page1.NextCursor == nil {
		t.Fatalf("page 1: want a continuable cursor; got nil")
	}
	payload, err := core.DecodeCursor(*page1.NextCursor)
	if err != nil {
		t.Fatalf("decode page 1 cursor: %v", err)
	}
	if payload.RequestID == "" {
		t.Fatalf("precondition: fresh page-1 cursor unexpectedly has no RequestID")
	}
	payload.RequestID = "" // strip → pre-feature shape
	preFeature, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("re-encode pre-feature cursor: %v", err)
	}

	// Continuation serves normally.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: preFeature}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("pre-feature continuation: %v", err)
	}
	if page2.Results == nil {
		t.Fatalf("pre-feature continuation: nil Results (contract is non-nil)")
	}
	if len(page2.Results) == 0 {
		t.Fatalf("pre-feature continuation: 0 results; the anchored position should still have a page of data")
	}

	// nil RequestID, and the request_id key ABSENT in marshaled JSON.
	if page2.RequestID != nil {
		t.Fatalf("pre-feature page: RequestID=%q, want nil (pre-feature chains stay id-free)", *page2.RequestID)
	}
	blob, err := json.Marshal(page2)
	if err != nil {
		t.Fatalf("marshal pre-feature page: %v", err)
	}
	if contains(string(blob), "request_id") {
		t.Fatalf("pre-feature page JSON must OMIT the request_id key entirely; got %s", blob)
	}

	// Downstream cursors stay id-free: walk the rest of the chain and
	// assert every Page's id stays nil and every emitted cursor decodes
	// with an empty RequestID.
	page := page2
	guard := 0
	for page.HasMore {
		if page.NextCursor == nil {
			t.Fatalf("pre-feature chain: HasMore=true but NextCursor==nil")
		}
		payloadN, derr := core.DecodeCursor(*page.NextCursor)
		if derr != nil {
			t.Fatalf("decode downstream pre-feature cursor: %v", derr)
		}
		if payloadN.RequestID != "" {
			t.Fatalf("downstream pre-feature cursor minted an id %q; continuations must never mint",
				payloadN.RequestID)
		}
		next, nerr := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page.NextCursor}, testkit.OpenVisibility)
		if nerr != nil {
			t.Fatalf("downstream pre-feature continuation: %v", nerr)
		}
		if next.RequestID != nil {
			t.Fatalf("downstream pre-feature page: RequestID=%q, want nil", *next.RequestID)
		}
		page = next
		guard++
		if guard > len(h.Items)+10 {
			t.Fatalf("pre-feature chain did not terminate; pages=%d", guard)
		}
	}
}
