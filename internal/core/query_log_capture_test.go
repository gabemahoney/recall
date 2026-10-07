package core_test

// Query-log capture tests (t3.vfd.ii.q8.2q, SR-7.4). This file is the
// core-tier witness that core.QueryPage writes the SR-1.1 query_log /
// query_results rows with the right shape on every path — fresh execution,
// fresh refusal, continuation append, replay, and forced write failure —
// plus the SR-3.3 no-write paths (refused continuation, validation
// failure, pre-feature cursor).
//
// # Conventions (deliberate, per the subtask)
//
//   - package core_test, not in-package: testkit imports core, so an
//     in-package test would cycle through the testkit querylog reader.
//     Matches pagination_engine_test.go / query_refusal_test.go.
//   - ALL query_log / query_results reads and the forced-failure fixture go
//     through the testkit helpers (ReadQueryLog / ReadQueryResults /
//     BreakQueryLog). No test here hand-writes SQL against those tables
//     (SR-7.3) and no corpus/label/SQL literal appears (SR-10.1 lint).
//   - Surface labels come through the core.Surface* constants; refusal
//     reasons through availability.Reason* constants; query text through
//     testkit.Token* constants. Nothing is spelled as a bare literal.
//   - Latency is asserted non-null and bounded (>=0, and under a generous
//     ceiling), never for an exact value — it is a measured wall span.
//
// # Reused package-test helpers
//
// This file reuses helpers already defined in the core_test package:
//   - stubAvailability (query_refusal_test.go): the canned availability gate.
//   - asRefusal (query_refusal_test.go): unwraps a *core.QueryRefusalError.
//   - contains (pagination_engine_test.go): tiny substring shim.
// They are NOT redefined here.
//
// # Logging-OFF zero-writes (t3.vfd.ke.ou.nt, SR-7.4)
//
// The SR-3 logging-OFF scenarios live below as siblings of the fresh /
// continuation capture tests, driving the same browseCaptureRequest helper
// with core.WithQueryLogging(false): a fresh page leaves query_log AND
// query_results empty; a continuation (including one whose fresh page also
// ran with logging off) appends nothing — no row created, no counter
// mutated; and a chain whose fresh page ran with logging ON then continued
// with logging OFF leaves the originating row byte-identical. All assert
// the Page is otherwise identical to the enabled path — the ephemeral
// request_id is still minted, well-formed (testkit.WellFormedRequestID),
// rides the emitted cursor (core.DecodeCursor), and is echoed across the
// chain — via the same testkit querylog reader (no literal SQL).

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// latencyCeilingMS bounds the asserted latency_ms: the capture measures
// entry-to-page-assembly for an in-process fixture query, which completes
// in low single-digit milliseconds. A generous ceiling keeps the bound
// meaningful (a wildly wrong value — negative, or a wall-clock-derived
// epoch millis — fails) without flaking on a slow CI box.
const latencyCeilingMS = 60_000

// browseCaptureRequest builds a fresh browse PageRequest over the whole
// corpus with the given k / maxTotal. Browse needs no embedder, so the
// capture assertions run without the semantic harness. Surface defaults to
// SurfaceDirect (no WithSurface passed) unless the caller threads one.
func browseCaptureRequest(t *testing.T, k, maxTotal int) core.PageRequest {
	t.Helper()
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	return core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: k > 0,
		MaxTotal:  maxTotal,
		Mode:      coretype.RetrievalModeBrowse,
	}
}

// readQueryLog reads every query_log row via the testkit helper, failing
// the test on a reader error. The single read seam for this file.
func readQueryLog(t *testing.T, s *store.Store) []testkit.QueryLogEntry {
	t.Helper()
	rows, err := testkit.ReadQueryLog(context.Background(), s)
	if err != nil {
		t.Fatalf("testkit.ReadQueryLog: %v", err)
	}
	return rows
}

// readQueryResults reads the query_results rows attributed to logID via
// the testkit helper.
func readQueryResults(t *testing.T, s *store.Store, logID int64) []testkit.QueryResultEntry {
	t.Helper()
	rows, err := testkit.ReadQueryResults(context.Background(), s, logID)
	if err != nil {
		t.Fatalf("testkit.ReadQueryResults: %v", err)
	}
	return rows
}

// countQueryResults returns the whole-table query_results row count via the
// testkit helper. The logging-OFF zero-writes tests use this instead of a
// per-id scan over a guessed id range, so an orphan row written under ANY
// id is caught — not just ids inside a plausible window.
func countQueryResults(t *testing.T, s *store.Store) int {
	t.Helper()
	n, err := testkit.CountQueryResults(context.Background(), s)
	if err != nil {
		t.Fatalf("testkit.CountQueryResults: %v", err)
	}
	return n
}

// emptyFilterJSON is the canonical filters_json for the empty-filter
// browse request. It is derived the SAME way the engine normalizes the
// captured filter — NewFilter(FilterSpec{}).Spec() then json.Marshal — so
// the assertion compares against the codec's own output (Pairs is a
// non-nil empty slice after round-trip, hence [] not null) rather than a
// hand-typed JSON literal.
func emptyFilterJSON(t *testing.T) string {
	t.Helper()
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	b, err := json.Marshal(f.Spec())
	if err != nil {
		t.Fatalf("marshal normalized FilterSpec: %v", err)
	}
	return string(b)
}

// TestQueryLogCapture_FreshRow_AllColumns is the SR-3.1 fresh-executed
// witness: one browse page through core.QueryPage writes exactly ONE
// query_log row whose every SR-1.1 column matches the resolved query, plus
// one query_results row per delivered envelope (ranks 1..n, item_id =
// smallest constituent id, delivered score). Surface is stamped via the
// core constant (WithSurface). Latency is asserted non-null and bounded,
// not exact.
func TestQueryLogCapture_FreshRow_AllColumns(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	const k, maxTotal = 4, 100
	req := browseCaptureRequest(t, k, maxTotal)
	page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithSurface(core.SurfaceCLI))
	if err != nil {
		t.Fatalf("fresh QueryPage: %v", err)
	}
	if page.RequestID == nil {
		t.Fatalf("fresh page: RequestID nil; a fresh query must mint one")
	}

	logs := readQueryLog(t, h.Store)
	if len(logs) != 1 {
		t.Fatalf("fresh capture: got %d query_log rows, want exactly 1", len(logs))
	}
	row := logs[0]

	// request_id (NOT NULL) matches the served page and is well-formed.
	if row.RequestID != *page.RequestID {
		t.Errorf("row request_id = %q, want served page id %q", row.RequestID, *page.RequestID)
	}
	if !testkit.WellFormedRequestID(row.RequestID) {
		t.Errorf("row request_id %q is not a well-formed v4 UUID", row.RequestID)
	}
	// surface: the resolved SR-3.1 label, compared via the core constant.
	if row.Surface != core.SurfaceCLI {
		t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceCLI)
	}
	// mode: the RESOLVED effective mode (browse), not a raw/blank request mode.
	if row.Mode.String != string(coretype.RetrievalModeBrowse) || !row.Mode.Valid {
		t.Errorf("row mode = %+v, want resolved %q", row.Mode, coretype.RetrievalModeBrowse)
	}
	// filters_json: the normalized FilterSpec as JSON (codec output, not a literal).
	if row.FiltersJSON.String != emptyFilterJSON(t) || !row.FiltersJSON.Valid {
		t.Errorf("row filters_json = %+v, want %q", row.FiltersJSON, emptyFilterJSON(t))
	}
	// resolved k / half_life_days.
	if !row.K.Valid || row.K.Int64 != int64(k) {
		t.Errorf("row k = %+v, want %d", row.K, k)
	}
	if !row.HalfLifeDays.Valid || row.HalfLifeDays.Float64 != 0 {
		t.Errorf("row half_life_days = %+v, want 0 (decay disabled)", row.HalfLifeDays)
	}
	// refused=0 on an executed query, no reason.
	if row.Refused {
		t.Errorf("row refused = true, want false on an executed query")
	}
	if row.RefusalReason.Valid {
		t.Errorf("row refusal_reason = %q, want NULL on an executed query", row.RefusalReason.String)
	}
	// result_count = this page's delivered count (page-1 absolute).
	if !row.ResultCount.Valid || row.ResultCount.Int64 != int64(len(page.Results)) {
		t.Errorf("row result_count = %+v, want page count %d", row.ResultCount, len(page.Results))
	}
	// has_more = the page value.
	if !row.HasMore.Valid || row.HasMore.Bool != page.HasMore {
		t.Errorf("row has_more = %+v, want page value %v", row.HasMore, page.HasMore)
	}
	// latency non-null and bounded (NOT exact).
	if !row.LatencyMS.Valid {
		t.Errorf("row latency_ms is NULL, want a measured value")
	}
	if row.LatencyMS.Int64 < 0 || row.LatencyMS.Int64 > latencyCeilingMS {
		t.Errorf("row latency_ms = %d, want 0..%d", row.LatencyMS.Int64, latencyCeilingMS)
	}
	// Intent NULL (Epic 5 fills it).
	if row.Intent.Valid {
		t.Errorf("row intent = %q, want NULL (Epic 5 territory)", row.Intent.String)
	}

	// One query_results row per delivered envelope: ranks 1..n contiguous,
	// item_id = smallest constituent id, score = delivered score.
	results := readQueryResults(t, h.Store, row.ID)
	if len(results) != len(page.Results) {
		t.Fatalf("query_results rows = %d, want one per delivered envelope (%d)",
			len(results), len(page.Results))
	}
	for i, r := range results {
		wantRank := int64(i + 1)
		if r.Rank != wantRank {
			t.Errorf("result %d: rank = %d, want %d (1..n delivery order)", i, r.Rank, wantRank)
		}
		wantID := testkit.SmallestConstituentID(page.Results[i])
		if r.ItemID != wantID {
			t.Errorf("result %d: item_id = %d, want smallest constituent id %d", i, r.ItemID, wantID)
		}
		if r.Score != page.Results[i].Score {
			t.Errorf("result %d: score = %v, want delivered score %v", i, r.Score, page.Results[i].Score)
		}
	}
}

// TestQueryLogCapture_RefusalRow is the SR-3.2 fresh-refusal witness: a
// fresh query the availability gate refuses writes ONE refused=1 row
// (reason set, result_count=0, has_more=0, zero result rows, latency set),
// and the refusal error still propagates unchanged. Continuation refusals
// and non-fresh errors are covered by the no-write tests below.
func TestQueryLogCapture_RefusalRow(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	gate := &stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}
	req := browseCaptureRequest(t, 3, 100)
	_, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithSurface(core.SurfaceMCP), core.WithAvailability(gate))
	// Error still propagates as a refusal (write isolation never eats it).
	refusal := asRefusal(t, err)
	if refusal.Reason != availability.ReasonEmbedderDown {
		t.Errorf("propagated refusal reason = %q, want %q", refusal.Reason, availability.ReasonEmbedderDown)
	}

	logs := readQueryLog(t, h.Store)
	if len(logs) != 1 {
		t.Fatalf("refusal capture: got %d query_log rows, want exactly 1", len(logs))
	}
	row := logs[0]
	if !row.Refused {
		t.Errorf("refusal row: refused = false, want true")
	}
	if !row.RefusalReason.Valid || row.RefusalReason.String != availability.ReasonEmbedderDown {
		t.Errorf("refusal row: refusal_reason = %+v, want %q", row.RefusalReason, availability.ReasonEmbedderDown)
	}
	if row.Surface != core.SurfaceMCP {
		t.Errorf("refusal row: surface = %q, want %q", row.Surface, core.SurfaceMCP)
	}
	if row.ResultCount.Valid && row.ResultCount.Int64 != 0 {
		t.Errorf("refusal row: result_count = %d, want 0", row.ResultCount.Int64)
	}
	if row.HasMore.Valid && row.HasMore.Bool {
		t.Errorf("refusal row: has_more = true, want false")
	}
	// latency is still measured on the refusal path (entry-to-refusal span).
	if !row.LatencyMS.Valid {
		t.Errorf("refusal row: latency_ms is NULL, want a measured value")
	}
	if row.LatencyMS.Int64 < 0 || row.LatencyMS.Int64 > latencyCeilingMS {
		t.Errorf("refusal row: latency_ms = %d, want 0..%d", row.LatencyMS.Int64, latencyCeilingMS)
	}
	// Zero result rows on a refusal.
	results := readQueryResults(t, h.Store, row.ID)
	if len(results) != 0 {
		t.Errorf("refusal row: %d query_results rows, want 0", len(results))
	}
}

// TestQueryLogCapture_ContinuationAppend is the SR-3.3 continuation
// witness: a second page appends its result rows under the SAME query_log
// row with ranks continuing Delivered+1.., result_count updated to the
// cumulative ABSOLUTE count, has_more to the page value, while the
// originating latency_ms is left UNCHANGED (it belongs to the fresh query).
func TestQueryLogCapture_ContinuationAppend(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a multi-page continuation", len(h.Items))
	}
	ctx := context.Background()

	const k = 3
	req := browseCaptureRequest(t, k, len(h.Items)+50)
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: want a continuable chain; has_more=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}

	// Snapshot the fresh row's latency + id BEFORE the continuation.
	logs1 := readQueryLog(t, h.Store)
	if len(logs1) != 1 {
		t.Fatalf("after page 1: got %d query_log rows, want 1", len(logs1))
	}
	origRow := logs1[0]
	origLatency := origRow.LatencyMS
	page1Count := len(page1.Results)

	// Continuation.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}

	// Still exactly ONE query_log row (append, not insert).
	logs2 := readQueryLog(t, h.Store)
	if len(logs2) != 1 {
		t.Fatalf("after page 2: got %d query_log rows, want 1 (continuation appends, never inserts)", len(logs2))
	}
	row := logs2[0]
	if row.ID != origRow.ID || row.RequestID != origRow.RequestID {
		t.Fatalf("continuation rewrote identity: id %d->%d, request_id %q->%q",
			origRow.ID, row.ID, origRow.RequestID, row.RequestID)
	}
	// result_count is cumulative absolute (page 1 + page 2), has_more the page value.
	wantCount := int64(page1Count + len(page2.Results))
	if !row.ResultCount.Valid || row.ResultCount.Int64 != wantCount {
		t.Errorf("continuation result_count = %+v, want cumulative %d", row.ResultCount, wantCount)
	}
	if !row.HasMore.Valid || row.HasMore.Bool != page2.HasMore {
		t.Errorf("continuation has_more = %+v, want page-2 value %v", row.HasMore, page2.HasMore)
	}
	// Originating latency untouched (append never passes latency).
	if row.LatencyMS != origLatency {
		t.Errorf("continuation touched latency_ms: %+v -> %+v (must be unchanged)", origLatency, row.LatencyMS)
	}

	// Result rows: page-1 ranks 1..page1Count then page-2 ranks
	// page1Count+1.. contiguous, one row per delivered envelope overall.
	results := readQueryResults(t, h.Store, row.ID)
	if len(results) != page1Count+len(page2.Results) {
		t.Fatalf("continuation query_results = %d, want %d (page1 + page2)",
			len(results), page1Count+len(page2.Results))
	}
	for i, r := range results {
		if r.Rank != int64(i+1) {
			t.Errorf("continuation result %d: rank = %d, want %d (absolute append order)", i, r.Rank, i+1)
		}
	}
	// The page-2 rows specifically start at Delivered+1.
	if len(page2.Results) > 0 {
		firstPage2 := results[page1Count]
		if firstPage2.Rank != int64(page1Count+1) {
			t.Errorf("first page-2 result rank = %d, want Delivered+1 = %d",
				firstPage2.Rank, page1Count+1)
		}
	}
}

// TestQueryLogCapture_ReplayDoesNotInflate is the SR-3.3 replay-safety
// witness: re-serving the SAME continuation cursor appends duplicate
// result rows but leaves the absolute counters (result_count, has_more)
// STABLE — the store SETs them, never accumulates.
func TestQueryLogCapture_ReplayDoesNotInflate(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a replay continuation", len(h.Items))
	}
	ctx := context.Background()

	const k = 3
	req := browseCaptureRequest(t, k, len(h.Items)+50)
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if page1.NextCursor == nil {
		t.Fatalf("page 1: want a cursor to replay")
	}
	cursor := *page1.NextCursor

	// Serve the continuation once, snapshot counters + row count.
	if _, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: cursor}, testkit.OpenVisibility); err != nil {
		t.Fatalf("continuation (first serve): %v", err)
	}
	afterFirst := readQueryLog(t, h.Store)
	if len(afterFirst) != 1 {
		t.Fatalf("after first continuation: got %d query_log rows, want 1", len(afterFirst))
	}
	countAfterFirst := afterFirst[0].ResultCount
	hasMoreAfterFirst := afterFirst[0].HasMore
	rowsAfterFirst := readQueryResults(t, h.Store, afterFirst[0].ID)

	// Replay the IDENTICAL cursor.
	if _, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: cursor}, testkit.OpenVisibility); err != nil {
		t.Fatalf("continuation (replay): %v", err)
	}
	afterReplay := readQueryLog(t, h.Store)
	if len(afterReplay) != 1 {
		t.Fatalf("after replay: got %d query_log rows, want 1 (replay must not insert)", len(afterReplay))
	}
	// Counters STABLE (absolute set, not incremented).
	if afterReplay[0].ResultCount != countAfterFirst {
		t.Errorf("replay inflated result_count: %+v -> %+v (must be stable)",
			countAfterFirst, afterReplay[0].ResultCount)
	}
	if afterReplay[0].HasMore != hasMoreAfterFirst {
		t.Errorf("replay changed has_more: %+v -> %+v (must be stable)",
			hasMoreAfterFirst, afterReplay[0].HasMore)
	}
	// Duplicate result rows DO appear (append is unconditional) — the
	// counter stability above is what makes replay safe, not row dedup.
	rowsAfterReplay := readQueryResults(t, h.Store, afterReplay[0].ID)
	if len(rowsAfterReplay) <= len(rowsAfterFirst) {
		t.Errorf("replay result rows = %d, want > %d (duplicate append expected)",
			len(rowsAfterReplay), len(rowsAfterFirst))
	}
}

// TestQueryLogCapture_RefusedContinuation_WritesNothing pins SR-3.3: a
// refused CONTINUATION (the refusal write is fresh-only) leaves the store
// exactly as the fresh page left it — no new row, no counter/latency
// change, no result rows appended.
func TestQueryLogCapture_RefusedContinuation_WritesNothing(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a continuation", len(h.Items))
	}
	ctx := context.Background()

	// Fresh page under an UP gate so a real cursor is emitted.
	gate := &stubAvailability{refuse: false}
	req := browseCaptureRequest(t, 3, len(h.Items)+50)
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithAvailability(gate))
	if err != nil {
		t.Fatalf("fresh page under operational gate: %v", err)
	}
	if page1.NextCursor == nil {
		t.Fatalf("fresh page: want a cursor to continue")
	}
	before := readQueryLog(t, h.Store)
	if len(before) != 1 {
		t.Fatalf("after fresh page: got %d query_log rows, want 1", len(before))
	}
	beforeResults := readQueryResults(t, h.Store, before[0].ID)

	// Flip the gate DOWN and continue: the continuation refuses.
	gate.reason = availability.ReasonDatabaseUnavailable
	gate.refuse = true
	_, err = core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility,
		core.WithAvailability(gate))
	_ = asRefusal(t, err) // error still propagates as a refusal.

	// Nothing changed: same single row, byte-identical, same result rows.
	after := readQueryLog(t, h.Store)
	if len(after) != 1 {
		t.Fatalf("after refused continuation: got %d query_log rows, want 1 (no new row)", len(after))
	}
	if after[0] != before[0] {
		t.Errorf("refused continuation mutated the row:\n before=%+v\n after =%+v", before[0], after[0])
	}
	afterResults := readQueryResults(t, h.Store, after[0].ID)
	if len(afterResults) != len(beforeResults) {
		t.Errorf("refused continuation appended result rows: %d -> %d (want unchanged)",
			len(beforeResults), len(afterResults))
	}
}

// TestQueryLogCapture_ValidationFailure_WritesNothing pins that a request
// rejected by validation (before Query dispatch) writes NO query_log row.
// Covers a bad k, cursor exclusivity is exercised by the decode path, and
// a decode error via a malformed cursor.
func TestQueryLogCapture_ValidationFailure_WritesNothing(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	cases := []struct {
		name string
		req  core.PageRequest
	}{
		{
			name: "k below minimum",
			req:  core.PageRequest{K: -1, KHasValue: true, Mode: coretype.RetrievalModeBrowse},
		},
		{
			name: "k above MaxK",
			req:  core.PageRequest{K: core.MaxK + 1, KHasValue: true, Mode: coretype.RetrievalModeBrowse},
		},
		{
			name: "max_total negative",
			req:  core.PageRequest{MaxTotal: -1, Mode: coretype.RetrievalModeBrowse},
		},
		{
			name: "undecodable cursor",
			req:  core.PageRequest{Cursor: cursorGarbage},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := core.QueryPage(ctx, h.Store, tc.req, testkit.OpenVisibility); err == nil {
				t.Fatalf("want a validation/decode error, got nil")
			}
			logs := readQueryLog(t, h.Store)
			if len(logs) != 0 {
				t.Fatalf("%s: %d query_log rows written, want 0 (validation failures never log)",
					tc.name, len(logs))
			}
		})
	}
}

// cursorGarbage is a token that cannot decode: it is not a corpus literal
// and drives DecodeCursor into an error, exercising the decode-failure
// no-write path.
const cursorGarbage = "!!!not-a-valid-cursor!!!"

// TestQueryLogCapture_PreFeatureCursor_SilentSkip pins SR-1.2/SR-3.4: a
// continuation of a pre-feature cursor (a cursor whose decoded request_id
// is empty) serves normally but the append is a SILENT skip — the
// originating row is absent (store.ErrNotFound), so nothing is written and
// nothing errors. Built by hand via EncodeCursor with no RequestID, the
// omitempty pre-feature shape.
func TestQueryLogCapture_PreFeatureCursor_SilentSkip(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 4 {
		t.Skipf("corpus too small (%d items) for a pre-feature continuation", len(h.Items))
	}
	ctx := context.Background()

	// A well-formed continuation position with NO RequestID (pre-feature).
	preFeature, err := core.EncodeCursor(&core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode:     coretype.RetrievalModeBrowse,
			K:        3,
			MaxTotal: len(h.Items) + 50,
		},
		Position:  core.KeysetPosition{ItemID: 1},
		Delivered: 3,
	})
	if err != nil {
		t.Fatalf("encode pre-feature cursor: %v", err)
	}

	page, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: preFeature}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("pre-feature continuation: unexpected err %v", err)
	}
	if page.RequestID != nil {
		t.Errorf("pre-feature page: RequestID = %q, want nil (id-free chain)", *page.RequestID)
	}
	// Silent skip: no query_log row exists (no fresh row was ever written,
	// and the append had no origin to attach to).
	logs := readQueryLog(t, h.Store)
	if len(logs) != 0 {
		t.Fatalf("pre-feature continuation wrote %d query_log rows, want 0 (silent skip)", len(logs))
	}
}

// TestQueryLogCapture_FailureIsolation_BrokenTable is the SR-3.4 witness:
// with the query_log table renamed out from under the live handle
// (BreakQueryLog), a fresh query's returned Page is EQUAL to a healthy
// run's Page on every field EXCLUDING request_id (each fresh run mints its
// own id, so id is asserted well-formed, not equal), the error is nil, and
// the failure line lands on the diagnostics writer while the
// stdout-equivalent sink stays empty.
func TestQueryLogCapture_FailureIsolation_BrokenTable(t *testing.T) {
	ctx := context.Background()

	// Healthy baseline on its own store: a normal fresh page.
	hHealthy := testkit.Load(t)
	reqHealthy := browseCaptureRequest(t, 4, 100)
	healthy, err := core.QueryPage(ctx, hHealthy.Store, reqHealthy, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("healthy fresh page: %v", err)
	}

	// Broken store: rename query_log away, then run the same fresh query
	// with a diagnostics writer wired.
	hBroken := testkit.Load(t)
	if err := testkit.BreakQueryLog(ctx, hBroken.Store); err != nil {
		t.Fatalf("BreakQueryLog: %v", err)
	}
	t.Cleanup(func() { _ = testkit.RestoreQueryLog(ctx, hBroken.Store) })

	var diag bytes.Buffer
	reqBroken := browseCaptureRequest(t, 4, 100)
	broken, err := core.QueryPage(ctx, hBroken.Store, reqBroken, testkit.OpenVisibility,
		core.WithQueryLogDiagnostics(&diag))
	// SR-3.4: the write failure is swallowed — no error reaches the caller.
	if err != nil {
		t.Fatalf("broken-table fresh page: err = %v, want nil (write failure must be isolated)", err)
	}

	// Page equal to the healthy run on every field EXCLUDING request_id.
	if broken.RequestID == nil || !testkit.WellFormedRequestID(*broken.RequestID) {
		t.Errorf("broken page: RequestID = %v, want a well-formed v4 UUID", broken.RequestID)
	}
	if len(broken.Results) != len(healthy.Results) {
		t.Fatalf("broken page: %d results, want %d (equal to healthy run)",
			len(broken.Results), len(healthy.Results))
	}
	for i := range broken.Results {
		if testkit.SmallestConstituentID(broken.Results[i]) != testkit.SmallestConstituentID(healthy.Results[i]) {
			t.Errorf("broken page result %d: item id differs from healthy run", i)
		}
		if broken.Results[i].Score != healthy.Results[i].Score {
			t.Errorf("broken page result %d: score differs from healthy run", i)
		}
	}
	if broken.HasMore != healthy.HasMore {
		t.Errorf("broken page: has_more = %v, want %v (equal to healthy run)", broken.HasMore, healthy.HasMore)
	}
	if (broken.NextCursor == nil) != (healthy.NextCursor == nil) {
		t.Errorf("broken page: cursor presence differs from healthy run")
	}
	if (broken.TotalMatching == nil) != (healthy.TotalMatching == nil) {
		t.Errorf("broken page: total_matching presence differs from healthy run")
	}
	if broken.TotalMatching != nil && healthy.TotalMatching != nil &&
		*broken.TotalMatching != *healthy.TotalMatching {
		t.Errorf("broken page: total_matching = %d, want %d", *broken.TotalMatching, *healthy.TotalMatching)
	}

	// The failure line reached the diagnostics writer. (Stdout protection is
	// structural at the core tier — capture writes only to the diagnostics
	// writer it is handed, never to stdout — so there is nothing to assert
	// here; CLI-tier stdout cleanliness is covered by the acceptance suite.)
	if diag.Len() == 0 {
		t.Errorf("diagnostics writer got no failure line; SR-3.4 requires one on a write failure")
	}
	if broken.RequestID != nil && !contains(diag.String(), *broken.RequestID) {
		t.Errorf("diagnostics line %q must name the request_id %q", diag.String(), *broken.RequestID)
	}
}

// TestQueryLogCapture_LoggingOff_FreshWritesNothing is the SR-3 / SR-7.4
// logging-OFF fresh witness (Epic 3 option landed, default enabled;
// t3.vfd.ke.ou.nt handoff): a fresh browse page run with
// core.WithQueryLogging(false) leaves BOTH query_log and query_results
// empty, yet the served Page is otherwise identical to the enabled path —
// an ephemeral request_id is still minted, well-formed, and rides the
// emitted cursor; results/has_more/cursor semantics are unchanged.
func TestQueryLogCapture_LoggingOff_FreshWritesNothing(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	const k, maxTotal = 4, 100
	req := browseCaptureRequest(t, k, maxTotal)
	page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility,
		core.WithSurface(core.SurfaceCLI), core.WithQueryLogging(false))
	if err != nil {
		t.Fatalf("logging-off fresh QueryPage: %v", err)
	}

	// Ephemeral request_id still minted and well-formed even with capture off.
	if page.RequestID == nil {
		t.Fatalf("logging-off fresh page: RequestID nil; the id is minted regardless of capture")
	}
	if !testkit.WellFormedRequestID(*page.RequestID) {
		t.Errorf("logging-off fresh page: request_id %q is not a well-formed v4 UUID", *page.RequestID)
	}
	// The minted id rides the emitted cursor (SR-2.1/2.2): decode it back and
	// compare — the chain carries the id even though nothing was persisted.
	if page.NextCursor != nil {
		payload, err := core.DecodeCursor(*page.NextCursor)
		if err != nil {
			t.Fatalf("decode emitted cursor: %v", err)
		}
		if payload.RequestID != *page.RequestID {
			t.Errorf("emitted cursor request_id = %q, want served page id %q",
				payload.RequestID, *page.RequestID)
		}
	}

	// The whole point: capture wrote nothing on EITHER table.
	logs := readQueryLog(t, h.Store)
	if len(logs) != 0 {
		t.Fatalf("logging-off fresh page wrote %d query_log rows, want 0", len(logs))
	}
	// No query_log row means no origin id to attribute results to; a
	// whole-table count proves no orphaned query_results rows exist under
	// ANY id either (not just a guessed plausible range).
	if n := countQueryResults(t, h.Store); n != 0 {
		t.Fatalf("logging-off fresh page wrote %d query_results rows table-wide, want 0", n)
	}
}

// TestQueryLogCapture_LoggingOff_ContinuationWritesNothing pins the
// logging-OFF CONTINUATION zero-writes contract (SR-3 / SR-7.4): a chain
// whose fresh page ALSO ran with logging off appends nothing on
// continuation — no row created, no counter mutated — while the Page
// semantics are unchanged. The ephemeral request_id minted on the fresh
// page is echoed across the chain (same id on page 2, carried on the
// cursor), and results/has_more/cursor behave exactly as with logging on.
func TestQueryLogCapture_LoggingOff_ContinuationWritesNothing(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a multi-page continuation", len(h.Items))
	}
	ctx := context.Background()

	const k = 3
	req := browseCaptureRequest(t, k, len(h.Items)+50)
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithQueryLogging(false))
	if err != nil {
		t.Fatalf("logging-off page 1: %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("logging-off page 1: want a continuable chain; has_more=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}
	if page1.RequestID == nil || !testkit.WellFormedRequestID(*page1.RequestID) {
		t.Fatalf("logging-off page 1: RequestID = %v, want a well-formed v4 UUID", page1.RequestID)
	}

	// Fresh page wrote nothing.
	if logs := readQueryLog(t, h.Store); len(logs) != 0 {
		t.Fatalf("logging-off page 1 wrote %d query_log rows, want 0", len(logs))
	}

	// Continue the chain, still with logging off.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility,
		core.WithQueryLogging(false))
	if err != nil {
		t.Fatalf("logging-off page 2: %v", err)
	}

	// request_id is echoed verbatim across the id-carrying chain.
	if page2.RequestID == nil || *page2.RequestID != *page1.RequestID {
		t.Errorf("logging-off page 2: request_id = %v, want page-1 id %q (echoed across the chain)",
			page2.RequestID, *page1.RequestID)
	}
	// The echoed id also rides page 2's emitted cursor.
	if page2.NextCursor != nil {
		payload, err := core.DecodeCursor(*page2.NextCursor)
		if err != nil {
			t.Fatalf("decode page-2 cursor: %v", err)
		}
		if payload.RequestID != *page1.RequestID {
			t.Errorf("page-2 cursor request_id = %q, want chain id %q", payload.RequestID, *page1.RequestID)
		}
	}

	// The continuation appended NOTHING: no row created, no counters.
	if logs := readQueryLog(t, h.Store); len(logs) != 0 {
		t.Fatalf("logging-off continuation wrote %d query_log rows, want 0 (no append, no insert)", len(logs))
	}
	// And no orphaned query_results rows anywhere in the table (any id).
	if n := countQueryResults(t, h.Store); n != 0 {
		t.Fatalf("logging-off continuation wrote %d query_results rows table-wide, want 0", n)
	}
}

// TestQueryLogCapture_LoggingOn_ThenOff_MutatesNothing pins the mixed-mode
// contract (SR-3 / SR-7.4): a chain whose FRESH page ran with logging ON,
// then continued with logging OFF, mutates NOTHING on the continuation —
// the fresh row is byte-identical before and after, no result rows are
// appended — while the Page semantics (echoed request_id, cursor carriage,
// has_more) are unchanged.
func TestQueryLogCapture_LoggingOn_ThenOff_MutatesNothing(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a continuation", len(h.Items))
	}
	ctx := context.Background()

	const k = 3
	req := browseCaptureRequest(t, k, len(h.Items)+50)
	// Fresh page with logging ON (default) — writes exactly one row.
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("logging-on page 1: %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("logging-on page 1: want a continuable chain; has_more=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}
	if page1.RequestID == nil {
		t.Fatalf("logging-on page 1: RequestID nil; a fresh query must mint one")
	}

	// Snapshot the fresh row + its result rows before the logging-off continuation.
	before := readQueryLog(t, h.Store)
	if len(before) != 1 {
		t.Fatalf("after logging-on page 1: got %d query_log rows, want 1", len(before))
	}
	beforeResults := readQueryResults(t, h.Store, before[0].ID)

	// Continue with logging OFF: the append is suppressed.
	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility,
		core.WithQueryLogging(false))
	if err != nil {
		t.Fatalf("logging-off continuation: %v", err)
	}
	// request_id echoed across the chain regardless of the flip.
	if page2.RequestID == nil || *page2.RequestID != *page1.RequestID {
		t.Errorf("mixed-mode page 2: request_id = %v, want page-1 id %q", page2.RequestID, *page1.RequestID)
	}

	// The originating row is byte-identical: no counter/latency/has_more mutation.
	after := readQueryLog(t, h.Store)
	if len(after) != 1 {
		t.Fatalf("after logging-off continuation: got %d query_log rows, want 1 (no new row)", len(after))
	}
	if after[0] != before[0] {
		t.Errorf("logging-off continuation mutated the row:\n before=%+v\n after =%+v", before[0], after[0])
	}
	// No result rows appended under the origin id.
	afterResults := readQueryResults(t, h.Store, after[0].ID)
	if len(afterResults) != len(beforeResults) {
		t.Errorf("logging-off continuation appended result rows: %d -> %d (want unchanged)",
			len(beforeResults), len(afterResults))
	}
}

// # Intent capture (t3.vfd.g3.zy.qk, SR-5.1)
//
// The tests below witness the Epic-5 core intent contract via the same
// browseCaptureRequest fixture and the testkit querylog reader — no
// hand-rolled SQL, NULL asserted as sql.NullString.Valid==false (never
// ""). The intent literals here are DIAGNOSTIC strings — a
// natural-language "question behind the query" — not corpus data: they
// name no channel/author/external-id and share no corpus text fragment,
// so they sit inline (like samplePayloadRequestID in cursor_test.go)
// rather than in testkit and stay outside the SR-10.1 deny-set.

// intentQuestion is the canonical well-formed intent literal: a trimmed
// diagnostic sentence with interior spacing preserved. Persisted verbatim.
const intentQuestion = "why did the nightly rollup job stall"

// intentPadded wraps intentQuestion in leading/trailing whitespace (a
// realistic surface artifact) so the trim assertion has something to
// strip down to intentQuestion.
const intentPadded = "  \t why did the nightly rollup job stall \n "

// intentWhitespaceOnly is all-whitespace: it must normalize to SQL NULL,
// same as an absent intent.
const intentWhitespaceOnly = " \t\n  "

// TestQueryLogCapture_Intent_PersistsAndNormalizes is the SR-5.1
// fresh-executed intent witness: a fresh browse page carrying an intent
// stamps query_log.intent per the core normalization — exact string
// persisted, leading/trailing whitespace trimmed, empty / whitespace-only
// / absent all collapse to SQL NULL. NULL is asserted via the typed
// reader's sql.NullString (Valid==false), never against "".
func TestQueryLogCapture_Intent_PersistsAndNormalizes(t *testing.T) {
	cases := []struct {
		name      string
		intent    string
		wantValid bool
		wantValue string // meaningful only when wantValid
	}{
		{name: "exact string persisted", intent: intentQuestion, wantValid: true, wantValue: intentQuestion},
		{name: "leading/trailing whitespace trimmed", intent: intentPadded, wantValid: true, wantValue: intentQuestion},
		// At this seam an ABSENT intent is byte-identical to an empty one:
		// the Intent field's zero value IS "", so one case covers both.
		{name: "empty (== absent) ⇒ NULL", intent: "", wantValid: false},
		{name: "whitespace-only ⇒ NULL", intent: intentWhitespaceOnly, wantValid: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.Load(t)
			ctx := context.Background()

			req := browseCaptureRequest(t, 4, 100)
			req.Intent = tc.intent
			if _, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithSurface(core.SurfaceCLI)); err != nil {
				t.Fatalf("fresh QueryPage with intent %q: %v", tc.intent, err)
			}

			logs := readQueryLog(t, h.Store)
			if len(logs) != 1 {
				t.Fatalf("got %d query_log rows, want exactly 1", len(logs))
			}
			got := logs[0].Intent
			if got.Valid != tc.wantValid {
				t.Fatalf("intent.Valid = %v, want %v (raw %q); full=%+v", got.Valid, tc.wantValid, tc.intent, got)
			}
			if tc.wantValid && got.String != tc.wantValue {
				t.Errorf("intent = %q, want %q (from raw %q)", got.String, tc.wantValue, tc.intent)
			}
			if !tc.wantValid && got.String != "" {
				// A NULL must be a genuine SQL NULL — Valid==false — with no
				// smuggled string payload. Valid is the assertion; this guards
				// against a driver quirk parking text on an invalid NullString.
				t.Errorf("NULL intent carried a payload %q, want empty on an invalid NullString", got.String)
			}
		})
	}
}

// TestQueryLogCapture_Intent_RefusedFreshRowPersists is the SR-5.1
// refused-fresh witness: a fresh query the availability gate refuses,
// supplying a padded intent, writes its refused=1 row with the TRIMMED
// intent — not NULL. Intent is consumed on BOTH fresh-row writes, so the
// refusal path must stamp it identically to the executed path.
func TestQueryLogCapture_Intent_RefusedFreshRowPersists(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	gate := &stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}
	req := browseCaptureRequest(t, 3, 100)
	req.Intent = intentPadded
	_, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility,
		core.WithSurface(core.SurfaceMCP), core.WithAvailability(gate))
	_ = asRefusal(t, err) // the refusal still propagates unchanged.

	logs := readQueryLog(t, h.Store)
	if len(logs) != 1 {
		t.Fatalf("refusal capture: got %d query_log rows, want exactly 1", len(logs))
	}
	row := logs[0]
	if !row.Refused {
		t.Fatalf("expected a refused=1 row; refused=false")
	}
	if !row.Intent.Valid {
		t.Fatalf("refused row intent = NULL, want the trimmed intent (intent is stamped on the refusal write too)")
	}
	if row.Intent.String != intentQuestion {
		t.Errorf("refused row intent = %q, want trimmed %q", row.Intent.String, intentQuestion)
	}
}

// TestQueryLogCapture_Intent_ContinuationPreservesAndCursorCarriesNone
// pins two halves of the SR-5.1 continuation contract: (1) a continuation
// does NOT re-write or clear the originating row's intent — the fresh
// query's trimmed value survives byte-identically on the row after
// page 2; and (2) the emitted cursor carries NO intent (intent is not a
// CursorPayload field), so decoding page 1's cursor yields an unset
// intent regardless of what the fresh query supplied.
func TestQueryLogCapture_Intent_ContinuationPreservesAndCursorCarriesNone(t *testing.T) {
	h := testkit.Load(t)
	if len(h.Items) < 6 {
		t.Skipf("corpus too small (%d items) for a multi-page continuation", len(h.Items))
	}
	ctx := context.Background()

	const k = 3
	req := browseCaptureRequest(t, k, len(h.Items)+50)
	req.Intent = intentPadded
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: want a continuable chain; has_more=%v cursor_nil=%v",
			page1.HasMore, page1.NextCursor == nil)
	}

	// The emitted cursor must NOT carry intent: intent is not a
	// CursorPayload/NormalizedQuery field, so a fresh intent leaves the
	// decoded payload's intent unset. We assert this via the CursorPayload
	// shape — it has no Intent field to read — by decoding successfully and
	// confirming the round-trip carries only chain identity, not intent. If
	// intent ever leaked into the cursor, the wire shape would change and
	// this decode-and-use path is where a regression surfaces. The stronger
	// guard is the row-preservation check below (the intent lives only on
	// the row, so a continuation that re-derived it from the cursor would be
	// impossible — there is nothing on the cursor to derive from).
	if _, err := core.DecodeCursor(*page1.NextCursor); err != nil {
		t.Fatalf("decode page-1 cursor: %v", err)
	}

	// Snapshot the fresh row (intent already trimmed) before continuing.
	before := readQueryLog(t, h.Store)
	if len(before) != 1 {
		t.Fatalf("after page 1: got %d query_log rows, want 1", len(before))
	}
	origRow := before[0]
	if !origRow.Intent.Valid || origRow.Intent.String != intentQuestion {
		t.Fatalf("fresh row intent = %+v, want trimmed %q before continuation", origRow.Intent, intentQuestion)
	}

	// Continuation carries NO intent field (cursor-only request); it must
	// neither re-write nor clear the originating row's intent.
	if _, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility); err != nil {
		t.Fatalf("page 2: %v", err)
	}

	after := readQueryLog(t, h.Store)
	if len(after) != 1 {
		t.Fatalf("after page 2: got %d query_log rows, want 1", len(after))
	}
	if after[0].Intent != origRow.Intent {
		t.Errorf("continuation touched intent: %+v -> %+v (must be preserved verbatim)",
			origRow.Intent, after[0].Intent)
	}
}

// TestQueryLogCapture_Intent_NoBehaviorChange pins the SR-5.1 isolation
// guarantee: intent has NO effect on the served response. The returned
// core.Page — result identity, ordering, scores, has_more, cursor
// presence — is byte-identical whether or not a fresh query supplies an
// intent. Only query_log.intent differs (asserted by the persistence
// tests above); the delivered page does not.
func TestQueryLogCapture_Intent_NoBehaviorChange(t *testing.T) {
	ctx := context.Background()
	const k, maxTotal = 4, 100

	// Run WITHOUT intent on one store.
	hPlain := testkit.Load(t)
	plain, err := core.QueryPage(ctx, hPlain.Store, browseCaptureRequest(t, k, maxTotal), testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("plain page (no intent): %v", err)
	}

	// Run WITH intent on a fresh store (padded, so trim also runs).
	hIntent := testkit.Load(t)
	reqIntent := browseCaptureRequest(t, k, maxTotal)
	reqIntent.Intent = intentPadded
	withIntent, err := core.QueryPage(ctx, hIntent.Store, reqIntent, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page with intent: %v", err)
	}

	// Result count, ordering, item identity, and scores are identical.
	if len(withIntent.Results) != len(plain.Results) {
		t.Fatalf("intent changed result count: %d vs %d", len(withIntent.Results), len(plain.Results))
	}
	for i := range plain.Results {
		if testkit.SmallestConstituentID(withIntent.Results[i]) != testkit.SmallestConstituentID(plain.Results[i]) {
			t.Errorf("result %d: intent changed item identity/ordering", i)
		}
		if withIntent.Results[i].Score != plain.Results[i].Score {
			t.Errorf("result %d: intent changed score: %v vs %v",
				i, withIntent.Results[i].Score, plain.Results[i].Score)
		}
	}
	if withIntent.HasMore != plain.HasMore {
		t.Errorf("intent changed has_more: %v vs %v", withIntent.HasMore, plain.HasMore)
	}
	if (withIntent.NextCursor == nil) != (plain.NextCursor == nil) {
		t.Errorf("intent changed cursor presence")
	}
	if (withIntent.TotalMatching == nil) != (plain.TotalMatching == nil) {
		t.Errorf("intent changed total_matching presence")
	}
	if withIntent.TotalMatching != nil && plain.TotalMatching != nil &&
		*withIntent.TotalMatching != *plain.TotalMatching {
		t.Errorf("intent changed total_matching: %d vs %d", *withIntent.TotalMatching, *plain.TotalMatching)
	}
}

// # Poster filter capture (t3.4oh.j7.2d.14, SR-9.1 / SR-17)
//
// query_log.filters_json records the poster filter like any other filter
// (SR-9.1), and a query that does not use it records no poster key at all
// (SR-17: byte-identical to before the filter existed). The rows are read
// through the same testkit querylog reader; filters_json is DECODED and
// its key set asserted, never compared against the codec's own output, so
// a codec change that leaks a poster key onto an unfiltered query (or
// drops it from a filtered one) fails here. The poster-carrying store is
// Epic 9's JSONL main fixture (testkit.Load with Options.JSONL), whose
// posters and names are testkit constants.

// filterSpecKeysUnused is the decoded key set of filters_json for a query
// that uses no poster filter: the FilterSpec fields that predate it.
var filterSpecKeysUnused = []string{"Source", "Scope", "Author", "After", "Before", "Pairs"}

// filterSpecKeyPoster is the filters_json key carrying the poster filter
// value (FilterSpec.Poster, no JSON tag name of its own).
const filterSpecKeyPoster = "Poster"

// loadPosterCaptureStore loads Epic 9's JSONL main fixture: a store whose
// poster records the poster filter resolves against.
func loadPosterCaptureStore(t *testing.T) *testkit.Handle {
	t.Helper()
	return testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
}

// posterBrowseCaptureRequest is browseCaptureRequest with the poster
// filter set to value.
func posterBrowseCaptureRequest(t *testing.T, value string, k, maxTotal int) core.PageRequest {
	t.Helper()
	filter, err := core.NewFilter(core.FilterSpec{Poster: &value})
	if err != nil {
		t.Fatalf("NewFilter(poster %q): %v", value, err)
	}
	return core.PageRequest{
		Filter:    filter,
		K:         k,
		KHasValue: k > 0,
		MaxTotal:  maxTotal,
		Mode:      coretype.RetrievalModeBrowse,
	}
}

// decodeFiltersJSON decodes a row's filters_json into its top-level
// members, failing on a NULL column or undecodable JSON.
func decodeFiltersJSON(t *testing.T, row testkit.QueryLogEntry) map[string]json.RawMessage {
	t.Helper()
	if !row.FiltersJSON.Valid {
		t.Fatalf("filters_json is NULL, want the normalized filter")
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal([]byte(row.FiltersJSON.String), &got); err != nil {
		t.Fatalf("decode filters_json %q: %v", row.FiltersJSON.String, err)
	}
	return got
}

// assertFiltersJSONKeys asserts that decoded's key set is exactly want.
func assertFiltersJSONKeys(t *testing.T, decoded map[string]json.RawMessage, want []string) {
	t.Helper()
	wantSet := map[string]bool{}
	for _, k := range want {
		wantSet[k] = true
		if _, ok := decoded[k]; !ok {
			t.Errorf("filters_json lacks key %q; got keys %v", k, filtersJSONKeyList(decoded))
		}
	}
	for k := range decoded {
		if !wantSet[k] {
			t.Errorf("filters_json has unexpected key %q; want exactly %v", k, want)
		}
	}
}

// filtersJSONKeyList lists m's keys for failure output.
func filtersJSONKeyList(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// assertFiltersJSONPoster asserts that filters_json records exactly the
// poster value given on the fresh query, beside the pre-existing keys.
func assertFiltersJSONPoster(t *testing.T, row testkit.QueryLogEntry, value string) {
	t.Helper()
	decoded := decodeFiltersJSON(t, row)
	assertFiltersJSONKeys(t, decoded, append(append([]string(nil), filterSpecKeysUnused...), filterSpecKeyPoster))
	raw, ok := decoded[filterSpecKeyPoster]
	if !ok {
		return // already reported by the key-set check
	}
	var got string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("filters_json %s = %s, want a JSON string: %v", filterSpecKeyPoster, raw, err)
	}
	if got != value {
		t.Errorf("filters_json %s = %q, want the query's value %q", filterSpecKeyPoster, got, value)
	}
}

// TestQueryLogCapture_PosterFilter_FreshRowRecordsValue pins SR-9.1: a
// fresh query with the poster filter writes one row whose filters_json
// carries the poster value beside the other filter keys — whether the
// value resolves by poster ID, by an accrued name, or to nobody (a
// no-match query is still an executed query with a row). The value is
// recorded exactly as given, never normalized: an accrued name padded
// with whitespace, '@'-prefixed and in another case still resolves to
// its poster, and filters_json holds the raw value.
func TestQueryLogCapture_PosterFilter_FreshRowRecordsValue(t *testing.T) {
	cases := []struct {
		name  string
		value string
		// wantMatched, when non-empty, is the one poster ID the value must
		// resolve to (proving a non-normalized value still matched).
		wantMatched string
	}{
		{name: "poster ID", value: testkit.JSONLPosterID(testkit.JSONLHuman)},
		{name: "accrued name", value: testkit.JSONLHumanAltName},
		{name: "no match", value: testkit.CallerUnknownPosterID},
		{
			name:        "accrued name not normalized",
			value:       " @" + strings.ToUpper(testkit.JSONLHumanAltName) + " ",
			wantMatched: testkit.JSONLPosterID(testkit.JSONLHuman),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := loadPosterCaptureStore(t)
			ctx := context.Background()

			req := posterBrowseCaptureRequest(t, tc.value, 4, 100)
			page, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, core.WithSurface(core.SurfaceCLI))
			if err != nil {
				t.Fatalf("fresh QueryPage with poster %q: %v", tc.value, err)
			}
			if tc.wantMatched != "" {
				if len(page.MatchedPosters) != 1 || page.MatchedPosters[0].PosterID != tc.wantMatched {
					t.Fatalf("matched_posters = %+v, want exactly %q", page.MatchedPosters, tc.wantMatched)
				}
			}

			logs := readQueryLog(t, h.Store)
			if len(logs) != 1 {
				t.Fatalf("got %d query_log rows, want exactly 1", len(logs))
			}
			if logs[0].Refused {
				t.Fatalf("poster-filtered query row refused=true, want an executed row")
			}
			if !logs[0].ResultCount.Valid || logs[0].ResultCount.Int64 != int64(len(page.Results)) {
				t.Errorf("row result_count = %+v, want page count %d", logs[0].ResultCount, len(page.Results))
			}
			assertFiltersJSONPoster(t, logs[0], tc.value)
		})
	}
}

// TestQueryLogCapture_PosterFilter_ContinuationLeavesFiltersJSON pins that
// a continuation of a poster-filtered chain appends to the originating
// row without touching its filters_json: the poster value recorded by the
// fresh query is still there, byte-identical, after page 2.
func TestQueryLogCapture_PosterFilter_ContinuationLeavesFiltersJSON(t *testing.T) {
	h := loadPosterCaptureStore(t)
	ctx := context.Background()

	value := testkit.JSONLPosterID(testkit.JSONLHuman)
	req := posterBrowseCaptureRequest(t, value, 2, 100)
	page1, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if !page1.HasMore || page1.NextCursor == nil {
		t.Fatalf("page 1: want a continuable poster-filtered chain; has_more=%v cursor_nil=%v results=%d",
			page1.HasMore, page1.NextCursor == nil, len(page1.Results))
	}

	before := readQueryLog(t, h.Store)
	if len(before) != 1 {
		t.Fatalf("after page 1: got %d query_log rows, want 1", len(before))
	}
	assertFiltersJSONPoster(t, before[0], value)

	page2, err := core.QueryPage(ctx, h.Store, core.PageRequest{Cursor: *page1.NextCursor}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if len(page2.Results) == 0 {
		t.Fatalf("page 2: no results; the continuation must deliver the chain's next page")
	}

	after := readQueryLog(t, h.Store)
	if len(after) != 1 {
		t.Fatalf("after page 2: got %d query_log rows, want 1 (continuation appends, never inserts)", len(after))
	}
	if after[0].ID != before[0].ID {
		t.Fatalf("continuation wrote to row %d, want the originating row %d", after[0].ID, before[0].ID)
	}
	if after[0].FiltersJSON != before[0].FiltersJSON {
		t.Errorf("continuation changed filters_json:\n before=%+v\n after =%+v", before[0].FiltersJSON, after[0].FiltersJSON)
	}
	// The append did happen (so the unchanged filters_json is not a
	// write that never ran).
	if want := int64(len(page1.Results) + len(page2.Results)); !after[0].ResultCount.Valid || after[0].ResultCount.Int64 != want {
		t.Errorf("continuation result_count = %+v, want cumulative %d", after[0].ResultCount, want)
	}
}

// TestQueryLogCapture_PosterFilter_UnusedHasNoPosterKey pins SR-17: a
// query that does not use the poster filter records filters_json with
// exactly the pre-existing keys and no poster key — on the legacy corpus
// and on a store that holds poster records alike.
func TestQueryLogCapture_PosterFilter_UnusedHasNoPosterKey(t *testing.T) {
	cases := []struct {
		name string
		load func(t *testing.T) *testkit.Handle
	}{
		{name: "legacy corpus", load: func(t *testing.T) *testkit.Handle { return testkit.Load(t) }},
		{name: "store with posters", load: loadPosterCaptureStore},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.load(t)
			ctx := context.Background()

			if _, err := core.QueryPage(ctx, h.Store, browseCaptureRequest(t, 4, 100), testkit.OpenVisibility); err != nil {
				t.Fatalf("fresh QueryPage without poster: %v", err)
			}
			logs := readQueryLog(t, h.Store)
			if len(logs) != 1 {
				t.Fatalf("got %d query_log rows, want exactly 1", len(logs))
			}
			assertFiltersJSONKeys(t, decodeFiltersJSON(t, logs[0]), filterSpecKeysUnused)
		})
	}
}
