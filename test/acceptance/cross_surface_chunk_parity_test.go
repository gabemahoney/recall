package acceptance

// Cross-surface chunk parity acceptance (chunk-envelope acceptance gate).
//
// Proves that chunk retrieval is surface-neutral: CLI and MCP return
// IDENTICAL envelope streams — including multi-constituent chunk
// envelopes, dedup, and cursor continuation — for the same query.
//
// # Setup
//
// A settled state dir is shared by both surfaces through a single
// `recall serve` subprocess. loadSettled drains every work queue before
// closing the handle, so background workers cannot change ranking
// statistics between the surfaces' reads.
//
// # Coverage
//
// Five cases exercise the acceptance criteria:
//
// 1. chunk_page1 — lexical query that returns a chunk envelope on page
//     1. Assert both surfaces agree on the full page (IDs, order,
//     scores, has_more, cursor presence) AND that the page contains at
//     least one chunk envelope (TimestampRange non-nil).
//
// 2. chunk_cursor_page2 — resume each surface's page-2 using the cursor
//     from case 1. Assert both surfaces agree on the resumed page.
//     Together with case 1 this pins the requirement "at least one
//     chunk hit and a cursor continuation" with cross-surface parity.
//
// 3. chunk_and_singleton — a k=10 query over the full standup scope
//     that returns the chunk envelope PLUS both singletons. Assert both
//     surfaces agree. This covers dedup: the constituents of the
//     chunk envelope must not also appear as separate singleton envelopes
//     on the same page.
//
// 4. chunk_dedup_across_pages — two-page walk (k=2) using TokenChunkable
//     over the chunk and both singletons. Assert
//     both pages agree across both surfaces AND that no constituent of the
//     chunk reappears as a singleton anywhere in the union (cross-page
//     dedup).
//
// 5. chunk_dedup_constituent_first_cross_surface — singleton-body query
//     with an explicit ordering assertion: the chunk must appear strictly
//     after at least one singleton in the two-page union. Covers the
//     constituent-first dedup direction across both surfaces.
//
// The bounded-excerpt regression also checks a generated 64-message
// chunk on CLI JSON and MCP TextContent, including rendered-page parity.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// TestCrossSurfaceChunkParity_BoundedExcerpts reproduces a long active
// conversation whose relevant passage would otherwise overflow a client.
func TestCrossSurfaceChunkParity_BoundedExcerpts(t *testing.T) {
	t.Parallel()
	// Keep roughly 100,000 text characters while leaving room for constituent
	// metadata and the three whole small results in the rendered-page budget.
	long := make([]string, 64)
	firstMatch, secondMatch := len(long)/4, 3*len(long)/4
	for i := range long {
		long[i] = fmt.Sprintf("message-%03d %s", i, strings.Repeat("背景 calm routine detail ", 70))
		if i == firstMatch || i == secondMatch {
			long[i] = testkit.QuerySizePhrase + fmt.Sprintf(" passage-%03d ", i) + long[i]
		}
	}
	conversations := [][]string{long}
	smallTexts := map[string]bool{}
	for i := range 3 {
		bodies := []string{fmt.Sprintf("%s small-%d", testkit.QuerySizePhrase, i), "short reply"}
		conversations = append(conversations, bodies)
		smallTexts[strings.Join(bodies, "\n")] = true
	}
	h := testkit.LoadQuerySizeCorpus(t, conversations)
	requireNoServeWork(t, h.Store)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	serve, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: h.StateDir,
		Secrets:  &testkit.SecretsFixture{},
		Env:      []string{config.FakeConceptTablePathEnvVar + "=" + testkit.WriteFakeConceptTableJSON(t)},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := 8
	req := testkit.SurfaceRequest{Mode: "hybrid", Text: testkit.QuerySizePhrase, K: &k,
		Caller: testkit.CallerEnv("RECALL_TEST_SIZE_ADMIN", serve.Secrets.AdminSecret.Reveal())}
	cli, err := testkit.RunCLIQueryOutcome(t.Context(), serve, req)
	if err != nil || cli.ExitCode != 0 {
		t.Fatalf("CLI query: exit=%d err=%v stderr=%s", cli.ExitCode, err, cli.Stderr)
	}
	mcp, err := testkit.RunMCPQueryResult(t.Context(), serve, req)
	if err != nil {
		t.Fatal(err)
	}
	if mcp.IsError {
		t.Fatalf("MCP query: %s", textOf(mcp))
	}
	rendered := map[string]string{"cli": cli.Stdout, "mcp": textOf(mcp)}
	normalized := map[string]string{}
	for surface, raw := range rendered {
		t.Run(surface, func(t *testing.T) {
			var page struct {
				Results   []map[string]any `json:"results"`
				RequestID string           `json:"request_id"`
			}
			if err := json.Unmarshal([]byte(raw), &page); err != nil {
				t.Fatal(err)
			}
			if len(page.Results) != len(conversations) {
				t.Fatalf("got %d results, want %d conversations", len(page.Results), len(conversations))
			}
			if n := utf8.RuneCountInString(raw); n > 20_000 {
				t.Errorf("rendered page = %d code points, want <= 20000", n)
			}
			foundLong, foundSmall := false, map[string]bool{}
			for i, result := range page.Results {
				text, ok := result["text"].(string)
				if !ok {
					t.Fatalf("result[%d] text is not a string", i)
				}
				if n := utf8.RuneCountInString(text); n > 2_000 {
					t.Errorf("result[%d] text = %d code points, want <= 2000", i, n)
				}
				constituents := result["constituents"].([]any)
				if len(constituents) == len(long) {
					foundLong = true
					if result["text_truncated"] != true {
						t.Errorf("long chunk text_truncated = %v, want true", result["text_truncated"])
					}
					wantLength := utf8.RuneCountInString(strings.Join(long, "\n"))
					if result["text_full_length"] != float64(wantLength) {
						t.Errorf("long chunk text_full_length = %v, want %d", result["text_full_length"], wantLength)
					}
					if !strings.Contains(text, testkit.QuerySizePhrase+fmt.Sprintf(" passage-%03d", firstMatch)) {
						t.Errorf("long chunk excerpt lost the matching passage in message %d", firstMatch)
					}
				} else {
					if !smallTexts[text] {
						t.Errorf("small result[%d] was changed", i)
					}
					foundSmall[text] = true
					for _, field := range []string{"text_truncated", "text_full_length"} {
						if _, present := result[field]; present {
							t.Errorf("whole result[%d] must omit %s", i, field)
						}
					}
				}
			}
			if !foundLong || len(foundSmall) != len(smallTexts) {
				t.Errorf("missing conversations: long=%v small=%d want=%d", foundLong, len(foundSmall), len(smallTexts))
			}
			if !testkit.WellFormedRequestID(page.RequestID) {
				t.Fatalf("missing or invalid request_id")
			}
			normalized[surface] = strings.ReplaceAll(raw, page.RequestID, "<request-id>")
		})
	}
	if normalized["cli"] != normalized["mcp"] {
		t.Error("CLI JSON and MCP TextContent differ after normalizing request_id")
	}
}

// startChunkParityHarness starts serve on a settled state dir and returns
// the singleton's full text for the singleton-first ranking fixture.
func startChunkParityHarness(t *testing.T) (*testkit.ServeHarness, string) {
	t.Helper()
	h := loadSettled(t)
	singletonText := h.Item(testkit.ItemStandupSingleAlpha).Text
	stateDir := h.StateDir
	ctPath := testkit.WriteFakeConceptTableJSON(t)

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env: []string{
			config.EmbedderEnvVar + "=" + config.EmbedderTierFake,
			config.FakeConceptTablePathEnvVar + "=" + ctPath,
		},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness, singletonText
}

// chunkParityEpsilon is the per-score tolerance for chunk parity
// comparisons. Chunk scores from FTS/BM25 are computed deterministically
// from the stored index; both surfaces call the same core engine
// against the same SQLite DB, so scores must be byte-identical. A tiny
// epsilon protects against a future JSON float-codec swap.
const chunkParityEpsilon = 1e-9

// TestCrossSurfaceChunkParity is the load-bearing acceptance pin.
// One settled serve subprocess, five query cases covering the
// acceptance criteria: chunk hit, cursor continuation, dedup.
func TestCrossSurfaceChunkParity(t *testing.T) {
	t.Parallel()
	h, singletonText := startChunkParityHarness(t)
	ctx := context.Background()

	all := []string{"cli", "mcp"}
	kOne := 1
	kTwo := 2
	kTen := 10

	// ----------------------------------------------------------------
	// Case 1: chunk_page1
	// Lexical query for TokenChunkPeak at k=1 on the standup scope.
	// TokenChunkPeak has an asymmetric distribution: 3× in C1 vs 1×
	// each in C2/C3/C4 and 1× in SingleAlpha (0× in SingleBeta). The
	// chunk envelope's MAX-score aggregation uses C1's BM25 (3× TF),
	// which outranks any singleton's BM25 (1× TF). Page 1 returns the
	// chunk envelope first; has_more=true (SingleAlpha on page 2).
	// ----------------------------------------------------------------
	t.Run("chunk_page1", func(t *testing.T) {
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkPeak,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kOne,
		}
		pages := make(map[string]*core.Page, len(all))
		for _, s := range all {
			p := servedSurfacePage(t, ctx, h, s, req)
			pages[s] = p
		}
		if err := testkit.CheckEquivalence(pages, chunkParityEpsilon); err != nil {
			t.Errorf("chunk_page1 cross-surface divergence:\n%v", err)
		}
		// Sanity: page 1 must be non-empty and carry a chunk envelope.
		base := pages[all[0]]
		if len(base.Results) == 0 {
			t.Fatalf("chunk_page1: got 0 results; want at least one envelope")
		}
		hasChunk := false
		for _, e := range base.Results {
			if e.TimestampRange != nil {
				hasChunk = true
				break
			}
		}
		if !hasChunk {
			t.Errorf("chunk_page1: no chunk envelope in page 1 results; " +
				"expected the standup chunk (C1..C4) to rank first under " +
				"TokenChunkable lexical query at k=1")
		}
		// has_more must be true: SingleAlpha and SingleBeta are on page 2.
		if !base.HasMore {
			t.Errorf("chunk_page1: has_more=false; want true (2 more envelopes on page 2)")
		}
		if base.NextCursor == nil || *base.NextCursor == "" {
			t.Fatalf("chunk_page1: NextCursor missing; want a non-empty resume token")
		}
	})

	// ----------------------------------------------------------------
	// Case 2: chunk_cursor_page2
	// Resume page 2 via the cursor from case 1 on both surfaces.
	// ----------------------------------------------------------------
	t.Run("chunk_cursor_page2", func(t *testing.T) {
		// Re-issue page 1 on CLI to get the cursor (we need one
		// surface's fresh cursor; CLI is chosen for determinism — every
		// surface routes the same core engine against the same DB).
		// Uses TokenChunkPeak so the chunk ranks first (same token as
		// chunk_page1; keeps the two cases coupled).
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkPeak,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kOne,
		}
		p1 := servedSurfacePage(t, ctx, h, "cli", req)
		if p1.NextCursor == nil || *p1.NextCursor == "" {
			t.Fatalf("CLI page 1 NextCursor missing; cursor resume requires it")
		}
		cursor := *p1.NextCursor

		resumeReq := testkit.SurfaceRequest{Cursor: cursor}
		pages := make(map[string]*core.Page, len(all))
		for _, s := range all {
			pages[s] = servedSurfacePage(t, ctx, h, s, resumeReq)
		}
		if err := testkit.CheckEquivalence(pages, chunkParityEpsilon); err != nil {
			t.Errorf("chunk_cursor_page2 cross-surface divergence:\n%v", err)
		}
		// Sanity: page 2 must be non-empty.
		p2base := pages[all[0]]
		if len(p2base.Results) == 0 {
			t.Fatalf("chunk_cursor_page2: got 0 results; want at least one envelope on page 2")
		}
		// No constituent of the chunk envelope from page 1 should appear
		// as a singleton on page 2 (cross-page dedup).
		// Re-issue page 1 via CLI to get the chunk envelope for the
		// dedup check (req is the same TokenChunkPeak page-1 request).
		p1check := servedSurfacePage(t, ctx, h, "cli", req)
		// Build chunk-constituent ID set from page 1.
		chunkConstituentIDs := map[int64]struct{}{}
		for _, e := range p1check.Results {
			if e.TimestampRange != nil {
				for _, c := range e.Constituents {
					chunkConstituentIDs[c.ItemID] = struct{}{}
				}
			}
		}
		// Verify page 2 has no singletons whose item ID is in the chunk's constituent set.
		for i, e := range p2base.Results {
			if e.TimestampRange != nil {
				continue // skip chunk envelopes on page 2
			}
			if len(e.Constituents) > 0 {
				if _, hit := chunkConstituentIDs[e.Constituents[0].ItemID]; hit {
					t.Errorf("chunk_cursor_page2: page 2 result[%d] is a constituent of the page-1 chunk — cross-page dedup violated", i)
				}
			}
		}
	})

	// ----------------------------------------------------------------
	// Case 3: chunk_and_singleton
	// k=10 returns all three envelopes (chunk + SingleAlpha + SingleBeta).
	// Assert both surfaces agree and that no constituent of the
	// chunk appears as a co-present singleton (within-page dedup).
	// ----------------------------------------------------------------
	t.Run("chunk_and_singleton", func(t *testing.T) {
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkable,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kTen,
		}
		pages := make(map[string]*core.Page, len(all))
		for _, s := range all {
			pages[s] = servedSurfacePage(t, ctx, h, s, req)
		}
		if err := testkit.CheckEquivalence(pages, chunkParityEpsilon); err != nil {
			t.Errorf("chunk_and_singleton cross-surface divergence:\n%v", err)
		}
		base := pages[all[0]]
		// Must contain both a chunk envelope and at least one singleton.
		hasChunk, hasSingleton := false, false
		for _, e := range base.Results {
			if e.TimestampRange != nil {
				hasChunk = true
			} else {
				hasSingleton = true
			}
		}
		if !hasChunk {
			t.Errorf("chunk_and_singleton: no chunk envelope in results")
		}
		if !hasSingleton {
			t.Errorf("chunk_and_singleton: no singleton envelope in results")
		}
		// Constituent-co-occurrence check (within-page dedup).
		chunkConstIDs := map[int64]struct{}{}
		for _, e := range base.Results {
			if e.TimestampRange != nil {
				for _, c := range e.Constituents {
					chunkConstIDs[c.ItemID] = struct{}{}
				}
			}
		}
		for i, e := range base.Results {
			if e.TimestampRange != nil {
				continue
			}
			if len(e.Constituents) > 0 {
				if _, hit := chunkConstIDs[e.Constituents[0].ItemID]; hit {
					t.Errorf("chunk_and_singleton: result[%d] is a constituent of a co-present chunk — within-page dedup violated", i)
				}
			}
		}
	})

	// ----------------------------------------------------------------
	// Case 4: chunk_dedup_across_pages
	// Two-page walk at k=2 using TokenChunkable. Singletons (SingleAlpha
	// + SingleBeta) rank equal to each other under TokenChunkable's
	// uniform 1× TF; the chunk envelope (4× constituent TF) outranks
	// both singletons but BM25 tiebreak places the chunk first, then
	// the two singletons trail on the same or next page (k=2 means two
	// per page).
	//
	// TokenChunkable + k=2 splits the three-envelope population across
	// two pages. the MAX merge can promote the direct chunk score
	// above the singleton scores; this case checks dedup for that order.
	// Case 5 explicitly exercises singleton-first ordering separately.
	//
	// This subtest asserts the cross-surface mirror:
	//   1. Both surfaces agree on both pages.
	//   2. The union carries no constituent of the chunk envelope as a
	//      co-present singleton (cross-page dedup).
	// ----------------------------------------------------------------
	t.Run("chunk_dedup_across_pages", func(t *testing.T) {
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkable,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kTwo,
		}

		// Walk both pages on each surface; collect surface→[]page.
		type surfaceWalk struct {
			page1 *core.Page
			page2 *core.Page
		}
		walks := make(map[string]surfaceWalk, len(all))
		for _, s := range all {
			p1 := servedSurfacePage(t, ctx, h, s, req)
			if !p1.HasMore || p1.NextCursor == nil || *p1.NextCursor == "" {
				t.Fatalf("chunk_dedup_across_pages: surface %q page 1: has_more=%v cursor=%v; expected paginated walk", s, p1.HasMore, p1.NextCursor)
			}
			resumeReq := testkit.SurfaceRequest{Cursor: *p1.NextCursor}
			p2 := servedSurfacePage(t, ctx, h, s, resumeReq)
			walks[s] = surfaceWalk{page1: p1, page2: p2}
		}

		// Cross-surface parity: page 1 must agree across all surfaces.
		page1map := make(map[string]*core.Page, len(all))
		page2map := make(map[string]*core.Page, len(all))
		for _, s := range all {
			page1map[s] = walks[s].page1
			page2map[s] = walks[s].page2
		}
		if err := testkit.CheckEquivalence(page1map, chunkParityEpsilon); err != nil {
			t.Errorf("chunk_dedup_across_pages page 1 cross-surface divergence:\n%v", err)
		}
		if err := testkit.CheckEquivalence(page2map, chunkParityEpsilon); err != nil {
			t.Errorf("chunk_dedup_across_pages page 2 cross-surface divergence:\n%v", err)
		}

		// dedup: no constituent of the chunk envelope on either
		// page should appear as a singleton on any other page in the
		// walk. We check via the CLI surface's union (all surfaces agreed
		// above, so one surface's union is representative).
		cliWalk := walks["cli"]
		var allEnvs []coretype.Envelope
		for _, p := range []*core.Page{cliWalk.page1, cliWalk.page2} {
			allEnvs = append(allEnvs, p.Results...)
		}

		// Build chunk-constituent ID set.
		chunkConstIDs := map[int64]struct{}{}
		for _, e := range allEnvs {
			if e.TimestampRange != nil {
				for _, c := range e.Constituents {
					chunkConstIDs[c.ItemID] = struct{}{}
				}
			}
		}
		if len(chunkConstIDs) == 0 {
			t.Fatalf("chunk_dedup_across_pages: no chunk envelope found in two-page union; fixture invariant broken")
		}
		for i, e := range allEnvs {
			if e.TimestampRange != nil {
				continue // skip the chunk envelope itself
			}
			if len(e.Constituents) > 0 {
				if _, hit := chunkConstIDs[e.Constituents[0].ItemID]; hit {
					t.Errorf("chunk_dedup_across_pages: union envelope[%d] (singleton) is a constituent of a co-present chunk — cross-page dedup violated", i)
				}
			}
		}
	})

	// ----------------------------------------------------------------
	// Case 5: chunk_dedup_constituent_first_cross_surface
	// Mirror of TestAcceptance_ChunkEnvelope_DedupAcrossPages_ConstituentFirst
	// but across both surfaces. The singleton's complete body gives it
	// a strong lexical match; the direct chunk's OR-token match scores
	// lower, including after the MAX merge. With k=1 the singleton
	// lands on page 1 and the chunk on page 2. Assert cross-surface
	// parity on both pages AND that no chunk constituent appears as a
	// singleton in the union (cross-page dedup, constituent-first
	// direction).
	//
	// This case explicitly verifies the
	// constituent-first ordering on the union — the chunk MUST appear
	// strictly after at least one singleton — so the scenario is not
	// trivially collapsed to a single-page result.
	// ----------------------------------------------------------------
	t.Run("chunk_dedup_constituent_first_cross_surface", func(t *testing.T) {
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   singletonText,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kOne,
		}

		// Walk both pages on both surfaces.
		type surfaceWalk struct {
			page1 *core.Page
			page2 *core.Page
		}
		walks := make(map[string]surfaceWalk, len(all))
		for _, s := range all {
			p1 := servedSurfacePage(t, ctx, h, s, req)
			if !p1.HasMore || p1.NextCursor == nil || *p1.NextCursor == "" {
				t.Fatalf("constituent_first: surface %q page 1: expected paginated walk", s)
			}
			resumeReq := testkit.SurfaceRequest{Cursor: *p1.NextCursor}
			p2 := servedSurfacePage(t, ctx, h, s, resumeReq)
			if len(p1.Results) != 1 || len(p2.Results) != 1 || p1.Results[0].TimestampRange != nil || p2.Results[0].TimestampRange == nil {
				t.Fatalf("constituent_first: surface %q: want singleton on page 1 and chunk on page 2; got %+v then %+v", s, p1.Results, p2.Results)
			}
			if p1.Results[0].Score <= p2.Results[0].Score {
				t.Errorf("constituent_first: surface %q: singleton score %g must exceed chunk score %g", s, p1.Results[0].Score, p2.Results[0].Score)
			}
			if p2.HasMore || p2.NextCursor != nil {
				t.Errorf("constituent_first: surface %q page 2: want terminal page, got has_more=%v cursor=%v", s, p2.HasMore, p2.NextCursor)
			}
			walks[s] = surfaceWalk{page1: p1, page2: p2}
		}

		// Cross-surface parity on both pages.
		page1map := make(map[string]*core.Page, len(all))
		page2map := make(map[string]*core.Page, len(all))
		for _, s := range all {
			page1map[s] = walks[s].page1
			page2map[s] = walks[s].page2
		}
		if err := testkit.CheckEquivalence(page1map, chunkParityEpsilon); err != nil {
			t.Errorf("constituent_first page 1 cross-surface divergence:\n%v", err)
		}
		if err := testkit.CheckEquivalence(page2map, chunkParityEpsilon); err != nil {
			t.Errorf("constituent_first page 2 cross-surface divergence:\n%v", err)
		}

		// Constituent-order assertion: in the union (using CLI as the
		// representative surface) at least one singleton must appear
		// before the first chunk envelope.
		cliP1 := walks["cli"].page1
		cliP2 := walks["cli"].page2
		var union []coretype.Envelope
		union = append(union, cliP1.Results...)
		union = append(union, cliP2.Results...)

		firstChunk := -1
		firstSingleton := -1
		for i, e := range union {
			if e.TimestampRange != nil && firstChunk < 0 {
				firstChunk = i
			}
			if e.TimestampRange == nil && firstSingleton < 0 {
				firstSingleton = i
			}
		}
		if firstChunk < 0 {
			t.Fatalf("constituent_first: no chunk envelope in union; fixture invariant broken")
		}
		if firstSingleton < 0 {
			t.Fatalf("constituent_first: no singleton in union; fixture invariant broken")
		}
		if !(firstSingleton < firstChunk) {
			t.Errorf("constituent_first: expected a singleton before the chunk in the union; got firstSingleton=%d firstChunk=%d", firstSingleton, firstChunk)
		}

		// dedup: chunk constituents must not appear as singletons.
		chunkConstIDs := map[int64]struct{}{}
		for _, e := range union {
			if e.TimestampRange != nil {
				for _, c := range e.Constituents {
					chunkConstIDs[c.ItemID] = struct{}{}
				}
			}
		}
		for i, e := range union {
			if e.TimestampRange != nil {
				continue
			}
			if len(e.Constituents) > 0 {
				if _, hit := chunkConstIDs[e.Constituents[0].ItemID]; hit {
					t.Errorf("constituent_first: union envelope[%d] (singleton) is a constituent of the chunk envelope — cross-page dedup violated", i)
				}
			}
		}
	})
}
