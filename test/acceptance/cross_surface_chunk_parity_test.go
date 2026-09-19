package acceptance

// Cross-surface chunk parity acceptance (b.dog scope 1 acceptance gate).
//
// Proves that chunk retrieval is surface-neutral: CLI, MCP, and REST
// return IDENTICAL envelope streams — including multi-constituent chunk
// envelopes, dedup, and cursor continuation — for the same query.
//
// # Setup
//
// A chunk-drained state dir is shared by all three surfaces through a
// single `recall serve` subprocess. The chunk drain runs through
// testkit.DrainChunkQueue BEFORE the handle is closed, so the SQLite
// file carries chunk rows when the subprocess opens it (WAL journal mode
// lets the subprocess read the committed chunk data without locking).
//
// # Coverage
//
// Five cases exercise the b.dog acceptance criteria:
//
//  1. chunk_page1 — lexical query that returns a chunk envelope on page
//     1. Assert all three surfaces agree on the full page (IDs, order,
//     scores, has_more, cursor presence) AND that the page contains at
//     least one chunk envelope (TimestampRange non-nil).
//
//  2. chunk_cursor_page2 — resume each surface's page-2 using the cursor
//     from case 1. Assert all three surfaces agree on the resumed page.
//     Together with case 1 this pins the b.dog requirement "at least one
//     chunk hit and a cursor continuation" with cross-surface parity.
//
//  3. chunk_and_singleton — a k=10 query over the full standup scope
//     that returns the chunk envelope PLUS both singletons. Assert all
//     three surfaces agree. This covers dedup: the constituents of the
//     chunk envelope must not also appear as separate singleton envelopes
//     on the same page.
//
//  4. chunk_dedup_across_pages — two-page walk (k=2) using TokenChunkable
//     where singletons land on page 1 and the chunk on page 2. Assert
//     both pages agree across surfaces AND that no constituent of the
//     chunk reappears as a singleton anywhere in the union (cross-page
//     dedup SR-5.4).
//
//  5. chunk_dedup_constituent_first_cross_surface — mirror of case 4
//     with an explicit ordering assertion: the chunk must appear strictly
//     after at least one singleton in the two-page union. Covers the
//     constituent-first dedup direction across all three surfaces.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// startChunkParityHarness prepares a state dir with:
//   - fake embedder drained (embed queue empty before serve starts)
//   - chunk queue drained (chunk rows present before serve starts)
//
// Closes the handle before starting the subprocess so the subprocess
// gets exclusive WAL access.
func startChunkParityHarness(t *testing.T) *testkit.ServeHarness {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	// Drain the chunk queue so chunk rows are in the SQLite file before
	// the subprocess opens it. DrainChunkQueue requires the embedder to
	// embed the derived chunk_text.
	testkit.DrainChunkQueue(t, h)

	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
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
	return harness
}

// chunkParityEpsilon is the per-score tolerance for chunk parity
// comparisons. Chunk scores from FTS/BM25 are computed deterministically
// from the stored index; the three surfaces call the same core engine
// against the same SQLite DB, so scores must be byte-identical. A tiny
// epsilon protects against a future JSON float-codec swap.
const chunkParityEpsilon = 1e-9

// TestCrossSurfaceChunkParity is the load-bearing b.dog acceptance pin.
// One chunk-drained serve subprocess, five query cases covering the b.dog
// acceptance criteria: chunk hit, cursor continuation, dedup.
func TestCrossSurfaceChunkParity(t *testing.T) {
	h := startChunkParityHarness(t)
	ctx := context.Background()

	all := []string{"cli", "rest", "mcp"}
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
			p := runSurface(ctx, t, s, h, req)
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
	// Resume page 2 via the cursor from case 1 on all three surfaces.
	// ----------------------------------------------------------------
	t.Run("chunk_cursor_page2", func(t *testing.T) {
		// Re-issue page 1 on REST to get the cursor (we need one
		// surface's fresh cursor; REST is chosen for determinism).
		// Uses TokenChunkPeak so the chunk ranks first (same token as
		// chunk_page1; keeps the two cases coupled).
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkPeak,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kOne,
		}
		p1, err := testkit.RunREST(ctx, h, req)
		if err != nil {
			t.Fatalf("REST page 1 for cursor: %v", err)
		}
		if p1.NextCursor == nil || *p1.NextCursor == "" {
			t.Fatalf("REST page 1 NextCursor missing; cursor resume requires it")
		}
		cursor := *p1.NextCursor

		resumeReq := testkit.SurfaceRequest{Cursor: cursor}
		pages := make(map[string]*core.Page, len(all))
		for _, s := range all {
			pages[s] = runSurface(ctx, t, s, h, resumeReq)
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
		// as a singleton on page 2 (cross-page dedup SR-5.4).
		// Re-issue page 1 via REST to get the chunk envelope for the
		// dedup check (req is the same TokenChunkPeak page-1 request).
		p1check, err := testkit.RunREST(ctx, h, req)
		if err != nil {
			t.Fatalf("chunk_cursor_page2: re-fetch page 1 for SR-5.4 dedup check: %v", err)
		}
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
					t.Errorf("chunk_cursor_page2: page 2 result[%d] is a constituent of the page-1 chunk — SR-5.4 cross-page dedup violated", i)
				}
			}
		}
	})

	// ----------------------------------------------------------------
	// Case 3: chunk_and_singleton
	// k=10 returns all three envelopes (chunk + SingleAlpha + SingleBeta).
	// Assert all three surfaces agree and that no constituent of the
	// chunk appears as a co-present singleton (within-page dedup SR-5.4).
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
			pages[s] = runSurface(ctx, t, s, h, req)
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
					t.Errorf("chunk_and_singleton: result[%d] is a constituent of a co-present chunk — SR-5.4 within-page dedup violated", i)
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
	// The fixture under TokenChunkable + k=2 splits the 3-envelope
	// population across two pages: page 1 carries the two singletons
	// (they rank first because per-constituent score under chunkify is
	// 1× TF, identical; chunk envelope scores via MAX of its
	// constituents, but chunkify uses 1× TF from the existing item
	// hits — single item-side hit per constituent). In practice, the
	// chunk's smallest-constituent-ID tiebreak trails both singleton
	// IDs, so singletons land on page 1 and the chunk on page 2.
	// See TestAcceptance_ChunkEnvelope_DedupAcrossPages_ConstituentFirst
	// in queries_chunking_behavioral_test.go for the single-surface pin.
	//
	// This subtest asserts the cross-surface mirror:
	//   1. All three surfaces agree on both pages.
	//   2. The union carries no constituent of the chunk envelope as a
	//      co-present singleton (SR-5.4 cross-page dedup).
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
			p1 := runSurface(ctx, t, s, h, req)
			if !p1.HasMore || p1.NextCursor == nil || *p1.NextCursor == "" {
				t.Fatalf("chunk_dedup_across_pages: surface %q page 1: has_more=%v cursor=%v; expected paginated walk", s, p1.HasMore, p1.NextCursor)
			}
			resumeReq := testkit.SurfaceRequest{Cursor: *p1.NextCursor}
			p2 := runSurface(ctx, t, s, h, resumeReq)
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

		// SR-5.4 dedup: no constituent of the chunk envelope on either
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
					t.Errorf("chunk_dedup_across_pages: union envelope[%d] (singleton) is a constituent of a co-present chunk — SR-5.4 cross-page dedup violated", i)
				}
			}
		}
	})

	// ----------------------------------------------------------------
	// Case 5: chunk_dedup_constituent_first_cross_surface
	// Mirror of TestAcceptance_ChunkEnvelope_DedupAcrossPages_ConstituentFirst
	// but across all three surfaces. TokenChunkable + k=2: singletons
	// rank first (page 1), chunk envelope on page 2. Assert cross-surface
	// parity on both pages AND that no chunk constituent appears as a
	// singleton in the union (SR-5.4 cross-page dedup, constituent-first
	// direction).
	//
	// This exercises the dedup direction that case 4 also covers at k=2;
	// the named distinction is that this case explicitly verifies the
	// constituent-first ordering on the union — the chunk MUST appear
	// strictly after at least one singleton — so the scenario is not
	// trivially collapsed to a single-page result.
	// ----------------------------------------------------------------
	t.Run("chunk_dedup_constituent_first_cross_surface", func(t *testing.T) {
		req := testkit.SurfaceRequest{
			Mode:   "lexical",
			Text:   testkit.TokenChunkable,
			Source: testkit.SourceSlackfake,
			Scope:  testkit.ChannelRecallStandup,
			K:      &kTwo,
		}

		// Walk both pages on all three surfaces.
		type surfaceWalk struct {
			page1 *core.Page
			page2 *core.Page
		}
		walks := make(map[string]surfaceWalk, len(all))
		for _, s := range all {
			p1 := runSurface(ctx, t, s, h, req)
			if !p1.HasMore || p1.NextCursor == nil || *p1.NextCursor == "" {
				t.Fatalf("constituent_first: surface %q page 1: expected paginated walk", s)
			}
			resumeReq := testkit.SurfaceRequest{Cursor: *p1.NextCursor}
			p2 := runSurface(ctx, t, s, h, resumeReq)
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

		// SR-5.4 dedup: chunk constituents must not appear as singletons.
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
					t.Errorf("constituent_first: union envelope[%d] (singleton) is a constituent of the chunk envelope — SR-5.4 cross-page dedup violated", i)
				}
			}
		}
	})
}
