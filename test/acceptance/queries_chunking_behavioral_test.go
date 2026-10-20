package acceptance

// E7 chunk-envelope behavioral pins (SR-5.5 envelope completeness,
// SR-5.2 chunk admission + matched-constituent exactness, SR-5.4
// cross-page dedup, SR-1.3 browse-singleton contract).
//
// Every scenario runs the REAL core.QueryPage against the shared
// chunker-drained handle so any regression that surfaces here points
// straight at the shipped query pipeline (the chunkify fold,
// dedupChunkVsConstituent, browseQuery). Nothing here reaches into
// unexported helpers — the SR-5.5 contract is a wire contract, so the
// assertion surface is the envelope struct itself.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// standupPageReq is the common PageRequest shape every standup
// scenario builds on. Filter is scope=standup so the assertion
// doesn't have to reason about cross-scope neighbours.
func standupPageReq(tb testing.TB, extra core.FilterSpec, text string, mode coretype.RetrievalMode, k int) core.PageRequest {
	tb.Helper()
	extra.Source = testkit.SourceSlackfake
	extra.Scope = testkit.ChannelRecallStandup
	f, err := core.NewFilter(extra)
	if err != nil {
		tb.Fatalf("core.NewFilter: %v", err)
	}
	return core.PageRequest{
		Filter:    f,
		K:         k,
		KHasValue: true,
		Text:      text,
		Mode:      mode,
	}
}

// findChunkEnvelope locates the (single) chunk envelope in a slice or
// t.Fatalf's with the current shape so a failure diagnoses which
// non-chunk envelopes surfaced instead.
func findChunkEnvelope(tb testing.TB, envs []coretype.Envelope) coretype.Envelope {
	tb.Helper()
	found := -1
	for i, e := range envs {
		if testkit.IsChunkEnvelope(e) {
			if found >= 0 {
				tb.Fatalf("multiple chunk envelopes found (indices %d and %d) — scenario expected exactly one", found, i)
			}
			found = i
		}
	}
	if found < 0 {
		tb.Fatalf("no chunk envelope in result set of %d envelope(s)", len(envs))
	}
	return envs[found]
}

// TestAcceptance_ChunkEnvelope_Completeness pins every SR-5.5 field on
// a chunk envelope and every SR-5.5 field on a singleton envelope from
// the same query. Contract:
//
//   - Chunk: TimestampRange non-nil, Timestamp == TimestampRange.End,
//     Constituents in constituent order, MatchedConstituents in
//     constituent order and non-empty, Text non-empty, Score > 0,
//     Mode == query mode, Scope == filter scope,
//     TopicSummary == testkit.TopicSummaryStandupChunk (E8 Task 3
//     flipped this from "reserved-but-empty" to the persisted canned
//     summary — the chunking harness now drains PendingSummary via a
//     canned fake LLM before returning).
//   - Singleton: TimestampRange nil, Timestamp == item.Timestamp,
//     Constituents length 1, MatchedConstituents == Constituents,
//     TopicSummary == "" (SR-3.3 refusal — singletons NEVER carry a
//     summary; the summary generator errors ErrSingletonSummary and
//     the pending row completes without an UpdateChunkTopicSummary
//     write, so the field stays empty from the chunk row's default).
func TestAcceptance_ChunkEnvelope_Completeness(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	req := standupPageReq(t, core.FilterSpec{},
		testkit.TokenChunkable, coretype.RetrievalModeLexical, 10)
	page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}

	chunk := findChunkEnvelope(t, page.Results)

	// Chunk envelope contract.
	if chunk.TimestampRange == nil {
		t.Fatalf("chunk envelope: TimestampRange is nil (SR-5.5 requires wire signal)")
	}
	c1TS := h.Item(testkit.ItemStandupChunkOne).Timestamp
	c4TS := h.Item(testkit.ItemStandupChunkFour).Timestamp
	if !chunk.TimestampRange.Start.Equal(c1TS) {
		t.Errorf("chunk TimestampRange.Start = %s; want %s", chunk.TimestampRange.Start, c1TS)
	}
	if !chunk.TimestampRange.End.Equal(c4TS) {
		t.Errorf("chunk TimestampRange.End = %s; want %s", chunk.TimestampRange.End, c4TS)
	}
	if !chunk.Timestamp.Equal(chunk.TimestampRange.End) {
		t.Errorf("chunk Timestamp (%s) must equal TimestampRange.End (%s)",
			chunk.Timestamp, chunk.TimestampRange.End)
	}
	gotCons := testkit.EnvelopeExternalIDs(chunk, extByID)
	wantCons := testkit.StandupChunkConstituentsInOrder
	if !stringsEqual(gotCons, wantCons) {
		t.Errorf("chunk Constituents order: got %v, want %v", gotCons, wantCons)
	}
	gotMatched := constituentExternalIDs(chunk.MatchedConstituents, extByID)
	if !stringsEqual(gotMatched, wantCons) {
		t.Errorf("chunk MatchedConstituents: got %v, want %v (every constituent carries TokenChunkable)", gotMatched, wantCons)
	}
	if chunk.TopicSummary != testkit.TopicSummaryStandupChunk {
		t.Errorf("chunk TopicSummary = %q; want %q (E8 Task 3: chunking harness now drains PendingSummary via a canned fake LLM)",
			chunk.TopicSummary, testkit.TopicSummaryStandupChunk)
	}
	if chunk.Text == "" {
		t.Errorf("chunk Text empty; want joined constituent bodies")
	}
	if chunk.Score <= 0 {
		t.Errorf("chunk Score = %g; want > 0 (lexical BM25)", chunk.Score)
	}
	if chunk.Mode != coretype.RetrievalModeLexical {
		t.Errorf("chunk Mode = %q; want lexical", chunk.Mode)
	}
	if chunk.Scope != testkit.ChannelRecallStandup {
		t.Errorf("chunk Scope = %q; want %q", chunk.Scope, testkit.ChannelRecallStandup)
	}
	if chunk.Source != testkit.SourceSlackfake {
		t.Errorf("chunk Source = %q; want %q", chunk.Source, testkit.SourceSlackfake)
	}

	// Singleton envelope contract — pick SingleAlpha (guaranteed
	// singleton by fixture layout).
	singleAlphaID := h.Item(testkit.ItemStandupSingleAlpha).ID
	var single coretype.Envelope
	foundSingle := false
	for _, e := range page.Results {
		if !testkit.IsChunkEnvelope(e) && len(e.Constituents) == 1 && e.Constituents[0].ItemID == singleAlphaID {
			single = e
			foundSingle = true
			break
		}
	}
	if !foundSingle {
		t.Fatalf("SingleAlpha envelope not found in result set")
	}
	if single.TimestampRange != nil {
		t.Errorf("singleton TimestampRange = %+v; want nil (SR-5.5 wire signal)", single.TimestampRange)
	}
	itSA := h.Item(testkit.ItemStandupSingleAlpha)
	if !single.Timestamp.Equal(itSA.Timestamp) {
		t.Errorf("singleton Timestamp = %s; want %s", single.Timestamp, itSA.Timestamp)
	}
	if len(single.Constituents) != 1 || single.Constituents[0].ItemID != singleAlphaID {
		t.Errorf("singleton Constituents = %+v; want [SingleAlpha]", single.Constituents)
	}
	if len(single.MatchedConstituents) != 1 || single.MatchedConstituents[0].ItemID != singleAlphaID {
		t.Errorf("singleton MatchedConstituents = %+v; want [SingleAlpha]", single.MatchedConstituents)
	}
	if single.TopicSummary != "" {
		t.Errorf("singleton TopicSummary = %q; want empty", single.TopicSummary)
	}
}

// TestAcceptance_ChunkEnvelope_TimeRangeAdmission pins SR-5.2's
// "one constituent in-range admits the chunk, out-of-range text stays
// visible in chunk text, full range is reported" behaviour. Filter
// `after` past C1/C2 timestamps so only C3+C4 (and downstream
// singletons) pass the filter.
func TestAcceptance_ChunkEnvelope_TimeRangeAdmission(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	c2TS := h.Item(testkit.ItemStandupChunkTwo).Timestamp
	// After C2 by 1s excludes C1 and C2; admits C3, C4, and both singletons.
	afterCut := c2TS.Add(1 * time.Second)
	req := standupPageReq(t, core.FilterSpec{After: afterCut},
		testkit.TokenChunkable, coretype.RetrievalModeLexical, 10)
	page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	chunk := findChunkEnvelope(t, page.Results)

	gotCons := testkit.EnvelopeExternalIDs(chunk, extByID)
	wantCons := testkit.StandupChunkConstituentsInOrder
	if !stringsEqual(gotCons, wantCons) {
		t.Errorf("chunk Constituents still ALL C1..C4 regardless of filter: got %v, want %v", gotCons, wantCons)
	}
	gotMatched := constituentExternalIDs(chunk.MatchedConstituents, extByID)
	wantMatched := []string{testkit.ItemStandupChunkThree, testkit.ItemStandupChunkFour}
	if !stringsEqual(gotMatched, wantMatched) {
		t.Errorf("chunk MatchedConstituents: got %v, want %v (SR-5.2 constituent order)", gotMatched, wantMatched)
	}
	c1TS := h.Item(testkit.ItemStandupChunkOne).Timestamp
	c4TS := h.Item(testkit.ItemStandupChunkFour).Timestamp
	if !chunk.TimestampRange.Start.Equal(c1TS) || !chunk.TimestampRange.End.Equal(c4TS) {
		t.Errorf("chunk TimestampRange must span ALL constituents (C1..C4) regardless of filter: got [%s, %s]",
			chunk.TimestampRange.Start, chunk.TimestampRange.End)
	}
	// C1's body is present in chunk.Text even though C1 is out-of-range.
	c1Body := h.Item(testkit.ItemStandupChunkOne).Text
	if !strings.Contains(chunk.Text, c1Body) {
		t.Errorf("chunk Text missing out-of-range C1 body: chunk.Text=%q, want to contain %q", chunk.Text, c1Body)
	}
}

// TestAcceptance_ChunkEnvelope_MatchedExactness_AllPass complements
// the time-range test: with no time filter, every constituent passes,
// so MatchedConstituents == Constituents in constituent order.
func TestAcceptance_ChunkEnvelope_MatchedExactness_AllPass(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	req := standupPageReq(t, core.FilterSpec{},
		testkit.TokenChunkable, coretype.RetrievalModeLexical, 10)
	page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("QueryPage: %v", err)
	}
	chunk := findChunkEnvelope(t, page.Results)
	gotMatched := constituentExternalIDs(chunk.MatchedConstituents, extByID)
	want := testkit.StandupChunkConstituentsInOrder
	if !stringsEqual(gotMatched, want) {
		t.Errorf("all-pass: MatchedConstituents = %v, want %v (constituent order)", gotMatched, want)
	}
}

// TestAcceptance_ChunkEnvelope_DedupAcrossPages_ChunkFirst walks the
// dedup_cross_page scenario end-to-end via WalkAllPages. Chunk is on
// page 1 (TokenChunkPeak's 3x-TF surfaces the chunk score above every
// singleton). Assertion: the UNION of pages carries no constituent of
// the chunk as a co-present singleton.
func TestAcceptance_ChunkEnvelope_DedupAcrossPages_ChunkFirst(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	req := standupPageReq(t, core.FilterSpec{},
		testkit.TokenChunkPeak, coretype.RetrievalModeLexical, 1)
	pages := testkit.WalkAllPages(ctx, t, h, req, testkit.OpenVisibility, 8)
	if len(pages) < 2 {
		t.Fatalf("chunk-first: expected multi-page walk, got %d page(s)", len(pages))
	}
	// Chunk must be on page 1 for this scenario.
	if !testkit.IsChunkEnvelope(pages[0].Results[0]) {
		t.Fatalf("chunk-first: page 1[0] is not a chunk envelope (fixture invariant broke)")
	}
	union := testkit.UnionEnvelopes(pages)
	if msg := testkit.AssertNoChunkConstituentCoOccurrence(union, extByID); msg != "" {
		t.Errorf("chunk-first union violated: %s", msg)
	}
}

// TestAcceptance_ChunkEnvelope_DedupAcrossPages_ConstituentFirst pins
// the mirror scenario: the singleton's complete body gives it a strong
// lexical match, while the direct chunk leg's OR-token match still
// admits the chunk at a lower score. Unlike TokenChunkable's former
// item-score tie, this ordering holds with b.qu7's MAX merge of direct
// and folded chunk scores. SR-5.4 requires dedup in either direction;
// it does not prescribe singleton-first ordering for TokenChunkable.
func TestAcceptance_ChunkEnvelope_DedupAcrossPages_ConstituentFirst(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	singleton := h.Item(testkit.ItemStandupSingleAlpha)
	// K=1 puts the stronger singleton on page 1 and the chunk on page 2.
	req := standupPageReq(t, core.FilterSpec{},
		singleton.Text, coretype.RetrievalModeLexical, 1)
	pages := testkit.WalkAllPages(ctx, t, h, req, testkit.OpenVisibility, 8)
	if len(pages) != 2 || len(pages[0].Results) != 1 || len(pages[1].Results) != 1 {
		t.Fatalf("constituent-first: want two one-result pages; got %+v", pages)
	}
	first, second := pages[0].Results[0], pages[1].Results[0]
	if testkit.IsChunkEnvelope(first) || len(first.Constituents) != 1 || first.Constituents[0].ItemID != singleton.ID || !testkit.IsChunkEnvelope(second) {
		t.Fatalf("constituent-first: want SingleAlpha on page 1 and chunk on page 2; got %+v then %+v", first, second)
	}
	if first.Score <= second.Score {
		t.Fatalf("constituent-first: singleton score %g must exceed chunk score %g", first.Score, second.Score)
	}
	union := testkit.UnionEnvelopes(pages)
	// Assert the chunk envelope actually landed on a page STRICTLY
	// AFTER a singleton so this scenario tests the mirror direction.
	firstChunk := -1
	firstSingleton := -1
	for i, e := range union {
		if testkit.IsChunkEnvelope(e) && firstChunk < 0 {
			firstChunk = i
		}
		if !testkit.IsChunkEnvelope(e) && firstSingleton < 0 {
			firstSingleton = i
		}
	}
	if firstChunk < 0 || firstSingleton < 0 {
		t.Fatalf("constituent-first: expected both a chunk envelope and a singleton in the union; got firstChunk=%d firstSingleton=%d",
			firstChunk, firstSingleton)
	}
	if !(firstSingleton < firstChunk) {
		t.Fatalf("constituent-first: expected a singleton to precede the chunk envelope in the union; got firstSingleton=%d firstChunk=%d",
			firstSingleton, firstChunk)
	}
	if msg := testkit.AssertNoChunkConstituentCoOccurrence(union, extByID); msg != "" {
		t.Errorf("constituent-first union violated: %s", msg)
	}
}

// TestAcceptance_Browse_SingletonsOverChunkedCorpus pins SR-1.3: a
// no-text browse over a scope containing a multi-item chunk returns
// only singleton envelopes — the chunk row exists in the store, but
// browse deliberately does not fold. Multi-page walk (k=3, 6 items)
// so the invariant holds across page boundaries too.
func TestAcceptance_Browse_SingletonsOverChunkedCorpus(t *testing.T) {
	t.Parallel()
	h := loadChunkingHandle(t)
	extByID := testkit.ExternalIDsByInternalID(h)
	ctx := context.Background()

	req := standupPageReq(t, core.FilterSpec{}, "", coretype.RetrievalModeBrowse, 3)
	pages := testkit.WalkAllPages(ctx, t, h, req, testkit.OpenVisibility, 8)
	if len(pages) < 2 {
		t.Fatalf("browse: expected >=2 pages for k=3 over a 6-item scope, got %d", len(pages))
	}
	union := testkit.UnionEnvelopes(pages)
	// Every envelope must be a singleton, and the union must cover
	// every corpus item in the scope exactly once (SR-1.3: browse
	// never folds items into chunks).
	seen := map[string]struct{}{}
	for i, e := range union {
		if testkit.IsChunkEnvelope(e) {
			t.Errorf("browse envelope[%d] is a chunk envelope; SR-1.3 requires singletons only", i)
		}
		if len(e.Constituents) != 1 {
			t.Errorf("browse envelope[%d]: Constituents length %d; want 1 (singleton)", i, len(e.Constituents))
			continue
		}
		ext := extByID[e.Constituents[0].ItemID]
		if _, dup := seen[ext]; dup {
			t.Errorf("browse envelope[%d]: duplicate item %q across pages", i, ext)
		}
		seen[ext] = struct{}{}
		if e.TopicSummary != "" {
			t.Errorf("browse envelope[%d]: TopicSummary = %q; want empty", i, e.TopicSummary)
		}
		if e.TimestampRange != nil {
			t.Errorf("browse envelope[%d]: TimestampRange = %+v; want nil", i, e.TimestampRange)
		}
	}
	// All 6 standup items must be present.
	wantAll := append([]string(nil), testkit.StandupChunkConstituentsInOrder...)
	wantAll = append(wantAll, testkit.StandupSingletons...)
	for _, ext := range wantAll {
		if _, ok := seen[ext]; !ok {
			t.Errorf("browse union missing item %q", ext)
		}
	}
}

// ------------------------------------------------------------------
// Local helpers.
// ------------------------------------------------------------------

func stringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func constituentExternalIDs(cs []coretype.Constituent, extByID map[int64]string) []string {
	out := make([]string, 0, len(cs))
	for _, c := range cs {
		out = append(out, extByID[c.ItemID])
	}
	return out
}
