package acceptance

// Cross-surface continuation attribution in query_log (SR-3.3 acceptance,
// E10 Task t2.vfd.ii.yy subtask t3.vfd.ii.yy.8b). Proves the PERSISTENCE
// side of a cursor chain paged across two DIFFERENT surfaces: every page of
// the chain attributes to ONE originating query_log row keyed by the
// original request_id — a continuation APPENDS to that single row (absolute
// cumulative counters), it never mints a second row, never re-stamps the
// surface, and never re-times latency.
//
// # Placement ruling (why a sibling file, not an extension)
//
// cross_surface_cursor_test.go proves RESPONSE-level binding neutrality (the
// resume token issued by one surface is accepted by any other and the
// resumed page equals the surface-native next page byte-for-byte). This test
// proves the ORTHOGONAL persistence-side invariant — one query_log row per
// chain, cumulative counters, immutable latency/surface — by reading the
// query_log table back through the testkit reader. Per the PM RULING on this
// subtask these are separate concerns with separate scope docstrings, so this
// lands as a SIBLING file rather than extending cross_surface_cursor_test.go.
// The two share only the harness PATTERN (browse over
// testkit.ChannelSecTriageRing at k=4 → exactly two pages over seven items);
// neither imports the other's helpers.
//
// # Chain direction
//
// The primary chain is REST page 1 → CLI page 2 (b.256, which proposes REST
// removal, is NOT landed, so REST is still a live surface). The originating
// surface is therefore REST: the single query_log row must carry
// core.SurfaceREST even though page 2 was fetched over the CLI. Were REST
// removed, the chain would substitute MCP page 1 → CLI page 2; that
// substitution is noted here for the future reader but is not active today.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// continuationKPageSize pins the browse page size at 4 so the seven-item
// ChannelSecTriageRing scope splits into exactly two pages (4 + 3). Named so
// a future scope-population change is a one-line edit. Mirrors the sibling
// file's cursorKPageSize without coupling to it.
const continuationKPageSize = 4

// TestQueryLogContinuation_CrossSurfaceAttribution drives REST page 1 → CLI
// page 2 and asserts the query_log persistence invariants for the chain,
// keyed by page 1's minted request_id:
//
//	after page 1 (snapshot): result_count = page-1 count, has_more = true,
//	  latency_ms captured (non-NULL), surface = originating (REST).
//	after page 2 on the OTHER surface: still EXACTLY one row for the chain
//	  (no second row minted); result_count updated to the cumulative full
//	  total; has_more = false; latency_ms BYTE-IDENTICAL to the snapshot;
//	  surface column UNCHANGED (still REST); the query_results ranks run
//	  contiguously 1..7 with item_ids matching both pages' delivered
//	  envelopes; and page 2's echoed request_id equals page 1's.
func TestQueryLogContinuation_CrossSurfaceAttribution(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	k := continuationKPageSize
	freshReq := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}

	// --- Page 1 over REST (the originating surface). ---
	restP1, err := testkit.RunREST(ctx, h, freshReq)
	if err != nil {
		t.Fatalf("REST page 1: %v", err)
	}
	if restP1.RequestID == nil || !testkit.WellFormedRequestID(*restP1.RequestID) {
		t.Fatalf("REST page 1 request_id absent or malformed; SR-2.1 mints one per fresh query")
	}
	if !restP1.HasMore {
		t.Fatalf("REST page 1 has_more=false; scope must span >1 page at k=%d "+
			"(page delivered %d envelope(s))", k, len(restP1.Results))
	}
	if restP1.NextCursor == nil || *restP1.NextCursor == "" {
		t.Fatalf("REST page 1 NextCursor missing; want a non-empty resume token")
	}
	chainID := *restP1.RequestID
	page1Count := len(restP1.Results)

	// Snapshot the freshly-inserted row keyed by the chain id.
	snap, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, h.StateDir, chainID)
	if err != nil {
		t.Fatalf("read query_log after page 1: %v", err)
	}
	if !found {
		t.Fatalf("no query_log row for chain %q after page 1; a fresh query inserts one (SR-1.1)", chainID)
	}
	if snap.Surface != core.SurfaceREST {
		t.Errorf("page-1 row surface = %q, want originating surface %q (core.SurfaceREST)",
			snap.Surface, core.SurfaceREST)
	}
	if !snap.ResultCount.Valid || snap.ResultCount.Int64 != int64(page1Count) {
		t.Errorf("page-1 row result_count = %v, want page-1 count %d",
			snap.ResultCount, page1Count)
	}
	if !snap.HasMore.Valid || !snap.HasMore.Bool {
		t.Errorf("page-1 row has_more = %v, want true (chain has a second page)", snap.HasMore)
	}
	if !snap.LatencyMS.Valid {
		t.Fatalf("page-1 row latency_ms is NULL; a fresh query captures latency (SR-3.3)")
	}

	// --- Page 2 over the CLI (the OTHER surface). ---
	cliP2, err := testkit.RunCLI(ctx, h, testkit.SurfaceRequest{Cursor: *restP1.NextCursor})
	if err != nil {
		t.Fatalf("CLI resume from REST cursor: %v", err)
	}
	// Page 2 is the terminal page (4 + 3 over seven items at k=4).
	if cliP2.HasMore {
		t.Errorf("CLI page 2 has_more=true; want false on the terminal page")
	}
	// The continuation must ECHO the chain id, never mint (SR-7.4).
	if cliP2.RequestID == nil {
		t.Fatalf("CLI page 2 request_id absent; a continuation echoes the chain id (SR-7.4)")
	}
	if *cliP2.RequestID != chainID {
		t.Errorf("CLI page 2 request_id=%q does not echo page-1 chain id %q; a continuation must NOT mint (SR-2.1/SR-7.4)",
			*cliP2.RequestID, chainID)
	}
	page2Count := len(cliP2.Results)
	total := page1Count + page2Count

	// Re-read the row keyed by the SAME chain id: exactly one row must still
	// exist — the continuation appended in place, it did not mint a sibling.
	after, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, h.StateDir, chainID)
	if err != nil {
		t.Fatalf("read query_log after page 2: %v", err)
	}
	if !found {
		t.Fatalf("no query_log row for chain %q after page 2; the continuation must not drop the row", chainID)
	}
	if after.ID != snap.ID {
		t.Errorf("chain row id changed across the continuation: page-1 id=%d, page-2 id=%d; "+
			"a continuation appends to the SAME row, it must not mint a new one", snap.ID, after.ID)
	}

	// Belt-and-braces: no SECOND row for the chain anywhere in the table.
	all, err := testkit.ReadQueryLogStateDir(ctx, h.StateDir)
	if err != nil {
		t.Fatalf("read all query_log rows: %v", err)
	}
	rowsForChain := 0
	for _, e := range all {
		if e.RequestID == chainID {
			rowsForChain++
		}
	}
	if rowsForChain != 1 {
		t.Errorf("query_log carries %d rows for chain %q; want exactly 1 (a continuation never mints)",
			rowsForChain, chainID)
	}

	// Cumulative counters: result_count is the ABSOLUTE full total, has_more
	// flips to false on the terminal page.
	if !after.ResultCount.Valid || after.ResultCount.Int64 != int64(total) {
		t.Errorf("post-continuation result_count = %v, want cumulative full total %d (page1=%d + page2=%d)",
			after.ResultCount, total, page1Count, page2Count)
	}
	if !after.HasMore.Valid || after.HasMore.Bool {
		t.Errorf("post-continuation has_more = %v, want false on the terminal page", after.HasMore)
	}

	// Latency is captured ONCE (on the fresh insert) and never touched by a
	// continuation — byte-identical to the snapshot.
	if !after.LatencyMS.Valid || after.LatencyMS.Int64 != snap.LatencyMS.Int64 {
		t.Errorf("post-continuation latency_ms = %v, want byte-identical to page-1 snapshot %d "+
			"(a continuation never re-times)", after.LatencyMS, snap.LatencyMS.Int64)
	}

	// Surface column preserved: still the ORIGINATING surface even though
	// page 2 arrived over the CLI.
	if after.Surface != core.SurfaceREST {
		t.Errorf("post-continuation surface = %q, want originating %q (core.SurfaceREST); "+
			"a continuation must not re-stamp the surface with the resuming binding",
			after.Surface, core.SurfaceREST)
	}

	// query_results: ranks contiguous 1..total, item_ids matching the
	// delivered envelopes of BOTH pages in order.
	results, err := testkit.ReadQueryResultsStateDir(ctx, h.StateDir, after.ID)
	if err != nil {
		t.Fatalf("read query_results for chain row %d: %v", after.ID, err)
	}
	if len(results) != total {
		t.Fatalf("query_results has %d rows for the chain, want cumulative total %d", len(results), total)
	}
	wantItemIDs := append(deliveredItemIDs(restP1), deliveredItemIDs(cliP2)...)
	for i, r := range results {
		wantRank := int64(i + 1)
		if r.Rank != wantRank {
			t.Errorf("query_results[%d] rank = %d, want contiguous %d (ranks run 1..%d across pages)",
				i, r.Rank, wantRank, total)
		}
		if r.ItemID != wantItemIDs[i] {
			t.Errorf("query_results[%d] item_id = %d, want %d (delivered envelope order across both pages)",
				i, r.ItemID, wantItemIDs[i])
		}
	}
}

// deliveredItemIDs returns the per-envelope item id the writer records in
// query_results — the SMALLEST constituent item id of each delivered envelope
// (see internal/store/querylog.go) — in page delivery order.
func deliveredItemIDs(p *core.Page) []int64 {
	out := make([]int64, 0, len(p.Results))
	for _, env := range p.Results {
		out = append(out, smallestConstituentID(env))
	}
	return out
}

// smallestConstituentID mirrors the store writer's item_id rule: the smallest
// constituent ItemID of an envelope. A constituent-less envelope yields 0
// (the writer would record whatever the store computes; browse envelopes over
// a ring always carry at least one constituent, so 0 here would itself be a
// signal worth surfacing in the item_id assertion).
func smallestConstituentID(env coretype.Envelope) int64 {
	if len(env.Constituents) == 0 {
		return 0
	}
	min := env.Constituents[0].ItemID
	for _, c := range env.Constituents[1:] {
		if c.ItemID < min {
			min = c.ItemID
		}
	}
	return min
}
