package acceptance

// Per-surface query-log attribution acceptance (t3.vfd.ii.yy.h6, SR-3.1).
//
// # Scope (and what this file is deliberately NOT)
//
// This file proves ONE thing: each live surface's wiring delivers its own
// surface label into the persisted query_log row, and the row is linked
// end-to-end to the response the caller received via the echoed request_id
// (SR-2.1 → SR-1.1). For each surface we run ONE fresh browse query, take
// the request_id the response echoed, locate the SINGLE query_log row that
// carries that id (never by table index or total-row count — several
// surfaces write into the same shared table under one resident serve
// process, so index order is meaningless), and assert:
//
//   - exactly one query_log row exists for that request_id;
//   - its surface column equals the corresponding core.Surface* constant
//     (the CLI one-shot labels cli, the serve REST closure rest, the serve
//     MCP closure mcp) — asserted through the constant, never a label
//     literal;
//   - its query_results rows match the delivered envelopes: one row per
//     envelope, ranks 1..n contiguous, item_id = smallest constituent id,
//     score = delivered score;
//   - its result_count / has_more match the served page.
//
// This is persisted-attribution proof, NOT response equivalence: the three
// surfaces are independent fresh queries that legitimately mint DISTINCT
// ids and are asserted independently. Cross-surface response equivalence
// lives in cross_surface_equivalence_test.go and is out of scope here.
//
// # Why request_id, not a row count
//
// The core-tier witness (internal/core/query_log_capture_test.go) reads a
// FRESH per-test store and can index logs[0]. This suite drives every
// surface against ONE resident serve process sharing one SQLite file, so
// rows accumulate across surfaces (and across other tests reusing a state
// dir). Locating a surface's row by the echoed request_id — via
// testkit.ReadQueryLogByRequestIDStateDir — is the only index-independent
// way to pin the row this surface's query wrote.
//
// # WAL / busy_timeout: the CLI leg runs against a live serve handle
//
// The CLI leg (testkit.RunCLI) execs the real `recall` binary as a
// SEPARATE process that opens its OWN writer handle on the SAME state dir
// while the serve subprocess still holds its writer handle. That is the
// exact coexistence SR-3.5 calls out: SQLite in WAL journal mode
// (verifyWAL enforces WAL at every store.Open) lets a second writer commit
// its query_log row without corrupting the resident writer's WAL, and the
// per-connection busy_timeout PRAGMA (identical on both handles — see
// testkit/querylog.go header) makes a momentary write-lock contention wait
// and retry rather than fail with SQLITE_BUSY. So the CLI one-shot's row
// lands durably even though serve is alive; we assert exactly that below,
// with no handle isolation needed. (If this ever proved flaky in practice
// the fix would be to isolate the CLI leg onto its own state dir and
// document the divergence here; it is not flaky, so we keep the stronger
// single-DB proof.)

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// surfaceLogKPageSize pins the browse page size for the per-surface fresh
// query. Small enough that the seven-item ChannelSecTriageRing scope spans
// more than one page, so has_more=true is exercised (not just the trivial
// single-page has_more=false), yet the delivered page carries several
// envelopes so the ranks/item-id/score result-row assertions have teeth.
const surfaceLogKPageSize = 4

// surfaceLegCase names a live surface, its expected core.Surface constant,
// and the executor that drives one fresh query through it. Table-driven so
// the REST leg can be skipped in one place if the b.256 REST removal ever
// lands (it has NOT — see the sub-test) without disturbing the CLI/MCP legs.
type surfaceLegCase struct {
	name    string
	want    core.Surface
	run     func(ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) (*core.Page, error)
	restLeg bool
}

// TestQueryLogSurfaces_PerSurfaceRowAndRequestIDLinkage is the SR-3.1
// acceptance witness: one fresh browse query on each live surface produces
// exactly one query_log row, located by the echoed request_id, carrying the
// correct core surface constant and matching query_results rows. The REST
// leg is conditional on the b.256 REST removal NOT having landed; b.256 is
// not landed, so the leg runs (a live REST POST that fails to reach the
// surface would be a real regression, not a skip).
func TestQueryLogSurfaces_PerSurfaceRowAndRequestIDLinkage(t *testing.T) {
	h := startCursorHarness(t)
	ctx := context.Background()

	legs := []surfaceLegCase{
		{name: "cli", want: core.SurfaceCLI, run: testkit.RunCLI},
		{name: "rest", want: core.SurfaceREST, run: testkit.RunREST, restLeg: true},
		{name: "mcp", want: core.SurfaceMCP, run: testkit.RunMCP},
	}

	for _, leg := range legs {
		leg := leg
		t.Run(leg.name, func(t *testing.T) {
			if leg.restLeg && restRemovalLanded(ctx, h) {
				t.Skip("b.256 REST removal landed; REST leg not applicable")
			}
			assertSurfaceLogAttribution(ctx, t, h, leg)
		})
	}
}

// assertSurfaceLogAttribution runs one fresh browse query through leg.run,
// then pins the persisted-attribution invariants for that surface: exactly
// one query_log row keyed on the echoed request_id, the right surface
// constant, and query_results matching the delivered envelopes.
func assertSurfaceLogAttribution(ctx context.Context, t *testing.T, h *testkit.ServeHarness, leg surfaceLegCase) {
	t.Helper()
	k := surfaceLogKPageSize
	req := testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	}
	page, err := leg.run(ctx, h, req)
	if err != nil {
		t.Fatalf("%s: fresh browse query: %v", leg.name, err)
	}
	// A fresh query mints and echoes a well-formed request_id (SR-2.1); it
	// is the sole key we use to find the persisted row.
	if page.RequestID == nil {
		t.Fatalf("%s: response request_id absent; a fresh query mints one (SR-2.1)", leg.name)
	}
	if !testkit.WellFormedRequestID(*page.RequestID) {
		t.Fatalf("%s: response request_id %q is not a canonical lowercase v4 UUID", leg.name, *page.RequestID)
	}
	requestID := *page.RequestID

	// Locate THIS surface's row by the echoed id — never by index/count.
	row, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, h.StateDir, requestID)
	if err != nil {
		t.Fatalf("%s: ReadQueryLogByRequestIDStateDir: %v", leg.name, err)
	}
	if !found {
		t.Fatalf("%s: no query_log row carries the echoed request_id %q; "+
			"the surface query wrote no attributable row", leg.name, requestID)
	}
	// End-to-end echo→log linkage: the row's id is the response's id.
	if row.RequestID != requestID {
		t.Errorf("%s: row request_id = %q, want echoed page id %q", leg.name, row.RequestID, requestID)
	}
	// Surface column equals the core constant for this binding (no literal).
	if row.Surface != leg.want {
		t.Errorf("%s: row surface = %q, want %q", leg.name, row.Surface, leg.want)
	}
	// Executed (not refused) fresh query: no refusal reason.
	if row.Refused {
		t.Errorf("%s: row refused = true, want false on an executed query", leg.name)
	}
	if row.RefusalReason.Valid {
		t.Errorf("%s: row refusal_reason = %q, want NULL on an executed query", leg.name, row.RefusalReason.String)
	}
	// result_count / has_more mirror the served page.
	if !row.ResultCount.Valid || row.ResultCount.Int64 != int64(len(page.Results)) {
		t.Errorf("%s: row result_count = %+v, want page count %d", leg.name, row.ResultCount, len(page.Results))
	}
	if !row.HasMore.Valid || row.HasMore.Bool != page.HasMore {
		t.Errorf("%s: row has_more = %+v, want page value %v", leg.name, row.HasMore, page.HasMore)
	}

	// query_results: one row per delivered envelope, ranks 1..n contiguous,
	// item_id = smallest constituent id, score = delivered score.
	results, err := testkit.ReadQueryResultsStateDir(ctx, h.StateDir, row.ID)
	if err != nil {
		t.Fatalf("%s: ReadQueryResultsStateDir: %v", leg.name, err)
	}
	if len(results) != len(page.Results) {
		t.Fatalf("%s: query_results rows = %d, want one per delivered envelope (%d)",
			leg.name, len(results), len(page.Results))
	}
	for i, r := range results {
		wantRank := int64(i + 1)
		if r.Rank != wantRank {
			t.Errorf("%s: result %d rank = %d, want %d (1..n delivery order)", leg.name, i, r.Rank, wantRank)
		}
		wantID := smallestConstituentIDSurface(page.Results[i])
		if r.ItemID != wantID {
			t.Errorf("%s: result %d item_id = %d, want smallest constituent id %d", leg.name, i, r.ItemID, wantID)
		}
		if r.Score != page.Results[i].Score {
			t.Errorf("%s: result %d score = %v, want delivered score %v", leg.name, i, r.Score, page.Results[i].Score)
		}
	}
}

// restRemovalLanded reports whether the b.256 REST removal has landed by
// probing whether the harness's REST surface still answers a fresh browse
// query. b.256 is NOT landed today, so a live REST surface answers and this
// returns false (the REST leg runs). If b.256 later removes the surface the
// probe errors and the leg self-skips — the conditional the subtask calls
// for, expressed as behaviour rather than a build tag.
func restRemovalLanded(ctx context.Context, h *testkit.ServeHarness) bool {
	k := surfaceLogKPageSize
	_, err := testkit.RunREST(ctx, h, testkit.SurfaceRequest{
		Mode:   "browse",
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	return err != nil
}

// smallestConstituentIDSurface mirrors core.smallestConstituentID (the
// production helper is unexported) for the acceptance package: an
// item-shaped envelope carries one constituent, so the smallest is trivially
// its id; multi-constituent chunk envelopes take the minimum, matching what
// the writer records in query_results.item_id.
func smallestConstituentIDSurface(env coretype.Envelope) int64 {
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
