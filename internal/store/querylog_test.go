package store

// Behavioural tests for the typed query-log write API (SR-1.1, SR-3.2–
// SR-3.5) in querylog.go: InsertQueryLog and AppendQueryResults. This
// file asserts the OBSERVABLE behaviour of those two methods — insert
// atomicity, the zero-result-row refusal shape, UNIQUE request_id
// surfacing, absolute continuation-append semantics (counts set not
// incremented, replay-safe), the not-found vs. I/O distinction, and
// round-trip column fidelity including preserved SQL NULLs.
//
// It deliberately does NOT re-assert schema/migration shape (table
// presence, column sets, constraints, indexes) — those are Task 1's
// scope in schema_test.go. Verification reads use raw SQL through
// s.DB() (annotations_test.go precedent); shared helpers (openStoreB,
// makeItemB) come from schema_test.go in this same package.

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// baseQueryLogRecord returns a fully-populated QueryLogRecord for a
// successful (non-refused) fresh query. Callers override individual
// fields for the case under test. Both nullable columns are set to a
// non-NULL value here so the NULL-preservation case is an explicit
// override rather than the default.
func baseQueryLogRecord(requestID string) QueryLogRecord {
	return QueryLogRecord{
		RequestID:     requestID,
		Timestamp:     1_700_000_123,
		Surface:       "cli",
		Text:          "who owns billing",
		Intent:        sql.NullString{String: "find an owner", Valid: true},
		Mode:          "hybrid",
		FiltersJSON:   `{"scope":["chan-a"]}`,
		K:             10,
		HalfLifeDays:  30.5,
		Refused:       false,
		RefusalReason: sql.NullString{},
		LatencyMS:     42,
		ResultCount:   2,
		HasMore:       true,
	}
}

// queryLogIDByRequest returns the query_log.id for a request_id via raw
// SQL, failing the test if the row is absent.
func queryLogIDByRequest(t *testing.T, s *Store, requestID string) int64 {
	t.Helper()
	var id int64
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT id FROM query_log WHERE request_id = ?`, requestID,
	).Scan(&id); err != nil {
		t.Fatalf("locate query_log by request_id %q: %v", requestID, err)
	}
	return id
}

// countQueryResults returns the number of query_results rows attributed
// to the given query_log id.
func countQueryResults(t *testing.T, s *Store, logID int64) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM query_results WHERE query_log_id = ?`, logID,
	).Scan(&n); err != nil {
		t.Fatalf("count query_results for log %d: %v", logID, err)
	}
	return n
}

// countQueryLog returns the total number of query_log rows.
func countQueryLog(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM query_log`,
	).Scan(&n); err != nil {
		t.Fatalf("count query_log: %v", err)
	}
	return n
}

// TestInsertQueryLog_AtomicSuccess covers the happy path: a successful
// insert lands the query_log row and every one of its query_results
// rows together, with ranks/scores as supplied.
func TestInsertQueryLog_AtomicSuccess(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := baseQueryLogRecord("req-ok-1")
	results := []QueryResultRow{
		{Rank: 1, ItemID: 101, Score: 0.9},
		{Rank: 2, ItemID: 202, Score: 0.8},
	}
	if err := s.InsertQueryLog(ctx, rec, results); err != nil {
		t.Fatalf("InsertQueryLog: %v", err)
	}

	logID := queryLogIDByRequest(t, s, rec.RequestID)
	if got := countQueryResults(t, s, logID); got != len(results) {
		t.Fatalf("query_results count: got %d want %d", got, len(results))
	}

	rows, err := s.DB().QueryContext(ctx,
		`SELECT rank, item_id, score FROM query_results WHERE query_log_id = ? ORDER BY rank`,
		logID)
	if err != nil {
		t.Fatalf("select query_results: %v", err)
	}
	defer rows.Close()
	var i int
	for rows.Next() {
		var rank, itemID int64
		var score float64
		if err := rows.Scan(&rank, &itemID, &score); err != nil {
			t.Fatalf("scan result row: %v", err)
		}
		want := results[i]
		if rank != want.Rank || itemID != want.ItemID || score != want.Score {
			t.Errorf("result row %d: got {rank:%d item:%d score:%v} want %+v", i, rank, itemID, score, want)
		}
		i++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate result rows: %v", err)
	}
}

// TestInsertQueryLog_MidTxFailureLeavesNothing induces a failure AFTER
// the query_log row inserts but before commit (the query_results insert
// fails because the table has been dropped). The whole transaction must
// roll back: no query_log row and no query_results rows survive
// (SR-3.5, no half-written record).
func TestInsertQueryLog_MidTxFailureLeavesNothing(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// Drop query_results so the log row inserts but the result insert
	// fails mid-transaction.
	if _, err := s.DB().ExecContext(ctx, `DROP TABLE query_results`); err != nil {
		t.Fatalf("drop query_results: %v", err)
	}

	rec := baseQueryLogRecord("req-midtx-1")
	results := []QueryResultRow{{Rank: 1, ItemID: 1, Score: 0.5}}
	if err := s.InsertQueryLog(ctx, rec, results); err == nil {
		t.Fatalf("expected InsertQueryLog to fail after dropping query_results, got nil")
	}

	// The log row must NOT have been left behind by the rolled-back tx.
	if got := countQueryLog(t, s); got != 0 {
		t.Errorf("half-written record: query_log has %d rows, want 0", got)
	}
}

// TestInsertQueryLog_ZeroResultRefusalShape covers the PM-required
// refusal row shape (SR-3.2): a refused fresh query inserts one
// query_log row with refused=1 and refusal_reason set, and NO
// query_results rows.
func TestInsertQueryLog_ZeroResultRefusalShape(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := baseQueryLogRecord("req-refused-1")
	rec.Refused = true
	rec.RefusalReason = sql.NullString{String: "fresh query gated", Valid: true}
	rec.ResultCount = 0
	rec.HasMore = false

	if err := s.InsertQueryLog(ctx, rec, nil); err != nil {
		t.Fatalf("InsertQueryLog (refusal): %v", err)
	}

	logID := queryLogIDByRequest(t, s, rec.RequestID)
	var refused int
	var reason sql.NullString
	if err := s.DB().QueryRowContext(ctx,
		`SELECT refused, refusal_reason FROM query_log WHERE id = ?`, logID,
	).Scan(&refused, &reason); err != nil {
		t.Fatalf("read refusal columns: %v", err)
	}
	if refused != 1 {
		t.Errorf("refused: got %d want 1", refused)
	}
	if !reason.Valid || reason.String != "fresh query gated" {
		t.Errorf("refusal_reason: got %+v want valid %q", reason, "fresh query gated")
	}
	if got := countQueryResults(t, s, logID); got != 0 {
		t.Errorf("refusal must carry no result rows, got %d", got)
	}
}

// TestInsertQueryLog_DuplicateRequestID covers SR-3.4: a second insert
// reusing an existing request_id surfaces the UNIQUE constraint
// violation as an error (nothing swallowed).
func TestInsertQueryLog_DuplicateRequestID(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := baseQueryLogRecord("req-dup-1")
	if err := s.InsertQueryLog(ctx, rec, nil); err != nil {
		t.Fatalf("first InsertQueryLog: %v", err)
	}

	// Same request_id, different payload.
	dup := baseQueryLogRecord("req-dup-1")
	dup.Text = "different text"
	err := s.InsertQueryLog(ctx, dup, nil)
	if err == nil {
		t.Fatalf("expected UNIQUE(request_id) violation on duplicate insert, got nil")
	}
	// A UNIQUE violation is a driver error, not the not-found sentinel.
	if errors.Is(err, ErrNotFound) {
		t.Errorf("UNIQUE violation misclassified as ErrNotFound: %v", err)
	}
	// Only the original row survives.
	if got := countQueryLog(t, s); got != 1 {
		t.Errorf("query_log rows after rejected duplicate: got %d want 1", got)
	}
}

// TestInsertQueryLog_RoundTripFidelity covers SR-1.1 column fidelity:
// every column written through the typed API reads back with the same
// value, including a NULL intent and NULL refusal_reason preserved as
// SQL NULL (not coerced to empty string).
func TestInsertQueryLog_RoundTripFidelity(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := baseQueryLogRecord("req-fidelity-1")
	// Force both nullable columns to NULL for the preservation check.
	rec.Intent = sql.NullString{}
	rec.RefusalReason = sql.NullString{}

	if err := s.InsertQueryLog(ctx, rec, nil); err != nil {
		t.Fatalf("InsertQueryLog: %v", err)
	}

	var got QueryLogRecord
	var refusedInt, hasMoreInt int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT request_id, timestamp, surface, text, intent, mode,
		        filters_json, k, half_life_days, refused, refusal_reason,
		        latency_ms, result_count, has_more
		 FROM query_log WHERE request_id = ?`, rec.RequestID,
	).Scan(
		&got.RequestID, &got.Timestamp, &got.Surface, &got.Text, &got.Intent, &got.Mode,
		&got.FiltersJSON, &got.K, &got.HalfLifeDays, &refusedInt, &got.RefusalReason,
		&got.LatencyMS, &got.ResultCount, &hasMoreInt,
	); err != nil {
		t.Fatalf("read back query_log: %v", err)
	}
	got.Refused = refusedInt != 0
	got.HasMore = hasMoreInt != 0

	if got.RequestID != rec.RequestID {
		t.Errorf("request_id: got %q want %q", got.RequestID, rec.RequestID)
	}
	if got.Timestamp != rec.Timestamp {
		t.Errorf("timestamp: got %d want %d", got.Timestamp, rec.Timestamp)
	}
	if got.Surface != rec.Surface {
		t.Errorf("surface: got %q want %q", got.Surface, rec.Surface)
	}
	if got.Text != rec.Text {
		t.Errorf("text: got %q want %q", got.Text, rec.Text)
	}
	if got.Intent.Valid {
		t.Errorf("intent: got valid %q, want SQL NULL", got.Intent.String)
	}
	if got.Mode != rec.Mode {
		t.Errorf("mode: got %q want %q", got.Mode, rec.Mode)
	}
	if got.FiltersJSON != rec.FiltersJSON {
		t.Errorf("filters_json: got %q want %q", got.FiltersJSON, rec.FiltersJSON)
	}
	if got.K != rec.K {
		t.Errorf("k: got %d want %d", got.K, rec.K)
	}
	if got.HalfLifeDays != rec.HalfLifeDays {
		t.Errorf("half_life_days: got %v want %v", got.HalfLifeDays, rec.HalfLifeDays)
	}
	if got.Refused != rec.Refused {
		t.Errorf("refused: got %v want %v", got.Refused, rec.Refused)
	}
	if got.RefusalReason.Valid {
		t.Errorf("refusal_reason: got valid %q, want SQL NULL", got.RefusalReason.String)
	}
	if got.LatencyMS != rec.LatencyMS {
		t.Errorf("latency_ms: got %d want %d", got.LatencyMS, rec.LatencyMS)
	}
	if got.ResultCount != rec.ResultCount {
		t.Errorf("result_count: got %d want %d", got.ResultCount, rec.ResultCount)
	}
	if got.HasMore != rec.HasMore {
		t.Errorf("has_more: got %v want %v", got.HasMore, rec.HasMore)
	}
}

// TestAppendQueryResults_ContinuationAbsolute covers SR-3.3: a
// continuation append lands rows under the originating query_log row
// with caller-supplied ranks, sets result_count/has_more to the
// supplied ABSOLUTE values (not incremented), and never touches
// latency_ms.
func TestAppendQueryResults_ContinuationAbsolute(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// Fresh page: 2 rows, result_count=2, has_more=true, latency 42.
	rec := baseQueryLogRecord("req-append-1")
	fresh := []QueryResultRow{
		{Rank: 1, ItemID: 11, Score: 0.9},
		{Rank: 2, ItemID: 22, Score: 0.8},
	}
	if err := s.InsertQueryLog(ctx, rec, fresh); err != nil {
		t.Fatalf("InsertQueryLog: %v", err)
	}
	logID := queryLogIDByRequest(t, s, rec.RequestID)

	// Continuation: 2 more rows with caller ranks 3,4; absolute count 4.
	cont := []QueryResultRow{
		{Rank: 3, ItemID: 33, Score: 0.7},
		{Rank: 4, ItemID: 44, Score: 0.6},
	}
	if err := s.AppendQueryResults(ctx, rec.RequestID, cont, 4, false); err != nil {
		t.Fatalf("AppendQueryResults: %v", err)
	}

	// All 4 rows present under the originating log row.
	if got := countQueryResults(t, s, logID); got != 4 {
		t.Errorf("result rows after append: got %d want 4", got)
	}

	// Counts set absolutely; latency_ms untouched.
	var resultCount, latency int64
	var hasMore int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT result_count, has_more, latency_ms FROM query_log WHERE id = ?`, logID,
	).Scan(&resultCount, &hasMore, &latency); err != nil {
		t.Fatalf("read counts: %v", err)
	}
	if resultCount != 4 {
		t.Errorf("result_count: got %d want 4 (absolute)", resultCount)
	}
	if hasMore != 0 {
		t.Errorf("has_more: got %d want 0", hasMore)
	}
	if latency != rec.LatencyMS {
		t.Errorf("latency_ms was modified: got %d want %d (untouched)", latency, rec.LatencyMS)
	}

	// The appended ranks are present verbatim.
	var maxRank int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT MAX(rank) FROM query_results WHERE query_log_id = ?`, logID,
	).Scan(&maxRank); err != nil {
		t.Fatalf("read max rank: %v", err)
	}
	if maxRank != 4 {
		t.Errorf("max appended rank: got %d want 4", maxRank)
	}
}

// TestAppendQueryResults_ReplayNotInflated covers the replay case
// (SR-3.3 absolute semantics): appending the same continuation twice
// with the same absolute count leaves duplicate rank rows but does NOT
// inflate result_count — the count is set, never accumulated.
func TestAppendQueryResults_ReplayNotInflated(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := baseQueryLogRecord("req-replay-1")
	if err := s.InsertQueryLog(ctx, rec, []QueryResultRow{{Rank: 1, ItemID: 11, Score: 0.9}}); err != nil {
		t.Fatalf("InsertQueryLog: %v", err)
	}
	logID := queryLogIDByRequest(t, s, rec.RequestID)

	cont := []QueryResultRow{{Rank: 2, ItemID: 22, Score: 0.8}}
	// Append the same continuation twice with identical absolute count.
	for i := 0; i < 2; i++ {
		if err := s.AppendQueryResults(ctx, rec.RequestID, cont, 2, false); err != nil {
			t.Fatalf("AppendQueryResults replay %d: %v", i, err)
		}
	}

	// Duplicate rank rows DO exist (store performs no dedup): 1 fresh + 2 appends.
	if got := countQueryResults(t, s, logID); got != 3 {
		t.Errorf("result rows after replay: got %d want 3 (duplicates allowed)", got)
	}

	// But the count is the absolute value, not inflated by the replay.
	var resultCount int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT result_count FROM query_log WHERE id = ?`, logID,
	).Scan(&resultCount); err != nil {
		t.Fatalf("read result_count: %v", err)
	}
	if resultCount != 2 {
		t.Errorf("result_count inflated by replay: got %d want 2 (absolute)", resultCount)
	}
}

// TestAppendQueryResults_NotFoundLeavesDBUnmodified covers SR-1.2/
// SR-3.4: an append against a missing request_id returns
// errors.Is(err, ErrNotFound) and writes nothing — no query_results
// rows, and a co-resident originating row is left untouched.
func TestAppendQueryResults_NotFoundLeavesDBUnmodified(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// A real, unrelated originating row whose columns must not change.
	rec := baseQueryLogRecord("req-bystander-1")
	if err := s.InsertQueryLog(ctx, rec, []QueryResultRow{{Rank: 1, ItemID: 11, Score: 0.9}}); err != nil {
		t.Fatalf("InsertQueryLog bystander: %v", err)
	}
	bystanderID := queryLogIDByRequest(t, s, rec.RequestID)
	beforeRows := countQueryResults(t, s, bystanderID)

	err := s.AppendQueryResults(ctx, "req-does-not-exist", []QueryResultRow{{Rank: 9, ItemID: 99, Score: 0.1}}, 5, true)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing request_id: got err %v, want errors.Is ErrNotFound", err)
	}

	// No new query_results rows anywhere.
	var total int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM query_results`).Scan(&total); err != nil {
		t.Fatalf("count all query_results: %v", err)
	}
	if total != beforeRows {
		t.Errorf("not-found append wrote result rows: got %d total want %d", total, beforeRows)
	}

	// The bystander originating row's mutable columns are untouched.
	var resultCount, hasMore int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT result_count, has_more FROM query_log WHERE id = ?`, bystanderID,
	).Scan(&resultCount, &hasMore); err != nil {
		t.Fatalf("read bystander columns: %v", err)
	}
	if resultCount != rec.ResultCount {
		t.Errorf("bystander result_count changed: got %d want %d", resultCount, rec.ResultCount)
	}
	wantHasMore := int64(0)
	if rec.HasMore {
		wantHasMore = 1
	}
	if hasMore != wantHasMore {
		t.Errorf("bystander has_more changed: got %d want %d", hasMore, wantHasMore)
	}
}

// TestAppendQueryResults_IOFailureNotNotFound covers the not-found vs.
// I/O distinction: a genuine driver failure (here, the query_results
// table dropped so the append's insert fails) must NOT be classified as
// ErrNotFound — the two cases stay distinguishable (SR-3.4).
func TestAppendQueryResults_IOFailureNotNotFound(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// A real originating row so the request_id LOOKUP succeeds; the
	// failure then comes from the result-insert step, not from a
	// missing row.
	rec := baseQueryLogRecord("req-iofail-1")
	if err := s.InsertQueryLog(ctx, rec, nil); err != nil {
		t.Fatalf("InsertQueryLog: %v", err)
	}

	// Drop query_results: the append locates the log row, then fails to
	// insert.
	if _, err := s.DB().ExecContext(ctx, `DROP TABLE query_results`); err != nil {
		t.Fatalf("drop query_results: %v", err)
	}

	err := s.AppendQueryResults(ctx, rec.RequestID, []QueryResultRow{{Rank: 1, ItemID: 1, Score: 0.5}}, 1, false)
	if err == nil {
		t.Fatalf("expected I/O failure from AppendQueryResults, got nil")
	}
	if errors.Is(err, ErrNotFound) {
		t.Errorf("genuine I/O failure misclassified as ErrNotFound: %v", err)
	}
}
