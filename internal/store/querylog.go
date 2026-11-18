package store

// Query-log write API. Migration 005 lays down
// query_log (one row per executed query or fresh-query refusal) and
// query_results (one row per delivered envelope). This file is the sole
// production write path for these tables. QueryPage writes message rows,
// unchanged and without a companion; core's Topic logging step writes Topic
// rows with nullable fields and NULL filters_json and half_life_days. Each
// Topic row and its topic_query_log companion share one transaction, with
// no query_results rows. Topic capture never stores values, owner text,
// cursor text or the caller's declaration. The read side lives elsewhere.
//
// # Caller-supplied time and counts
//
// Unlike annotations.go, this API does NOT stamp time.Now(): the
// timestamp is caller-supplied. QueryPage owns time
// semantics, and injecting the timestamp keeps store tests deterministic
// without an injectable clock. Likewise result_count and has_more are
// caller-supplied ABSOLUTE values and ranks are caller-supplied — the
// store performs no offset arithmetic and never increments a count.
//
// # Atomicity
//
// Each write runs in ONE transaction via BeginTx with a deferred
// rollback. A failure before commit leaves neither the query_log row nor
// any query_results rows on disk — no half-written record is possible.
// Both message operations tolerate zero result rows (a refusal carries none).
// A Topic write instead pairs its log row with its companion
// row, and a failure before commit leaves neither row on disk.
//
// # Failure isolation
//
// UNIQUE violations on request_id and any other driver error surface as
// wrapped errors; nothing is swallowed. Deciding whether a logging
// failure should abort the surrounding query is the caller's job.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// QueryLogRecord is one query_log row: the full column set for a
// fresh query or a fresh-query refusal. Nullable columns use sql.Null*
// wrappers (following items.go): an unset Intent/RefusalReason round-trips
// as SQL NULL. Timestamp is caller-supplied unix seconds (the store never
// calls time.Now()); ResultCount and HasMore are absolute values.
type QueryLogRecord struct {
	RequestID     string         // canonical UUIDv4; UNIQUE
	Timestamp     int64          // caller-supplied unix seconds
	Surface       string         // cli | rest | mcp | direct
	Text          string         // raw query text
	Intent        sql.NullString // nullable free-form intent
	Mode          string         // resolved effective mode
	FiltersJSON   string         // normalized FilterSpec as JSON
	K             int64          // resolved k
	HalfLifeDays  float64        // resolved decay half-life (may be fractional)
	Refused       bool           // gate refusal on fresh query
	RefusalReason sql.NullString // nullable refusal reason string
	LatencyMS     int64          // entry-to-page-assembly (fresh only)
	ResultCount   int64          // cumulative delivered count (absolute)
	HasMore       bool           // more pages available
}

// QueryResultRow is one query_results row: a delivered envelope
// attributed to its query_log row. Rank is caller-supplied delivery
// order (the store computes no offsets); ItemID is the envelope's
// smallest constituent item id; Score is the final delivered score.
type QueryResultRow struct {
	Rank   int64
	ItemID int64
	Score  float64
}

// InsertQueryLog writes one query_log row plus all its query_results rows
// in a single transaction: any error before commit leaves
// neither the log row nor any result rows on disk. A caller may pass zero
// result rows — a fresh-query refusal carries none.
//
// The record's Timestamp, ResultCount, HasMore and each row's Rank are
// used verbatim; the store performs no time or offset arithmetic.
//
// A UNIQUE violation on request_id and any other driver error surface as
// wrapped errors ("store.InsertQueryLog: step: %w") — nothing is
// swallowed, so the caller decides whether a logging failure aborts the
// surrounding query. A read-only store returns ErrReadOnly without a write.
func (s *Store) InsertQueryLog(ctx context.Context, rec QueryLogRecord, results []QueryResultRow) error {
	if s.readOnly {
		return ErrReadOnly
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.InsertQueryLog: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO query_log (
			request_id, timestamp, surface, text, intent, mode,
			filters_json, k, half_life_days, refused, refusal_reason,
			latency_ms, result_count, has_more
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.RequestID, rec.Timestamp, rec.Surface, rec.Text, rec.Intent, rec.Mode,
		rec.FiltersJSON, rec.K, rec.HalfLifeDays, boolToInt(rec.Refused), rec.RefusalReason,
		rec.LatencyMS, rec.ResultCount, boolToInt(rec.HasMore),
	)
	if err != nil {
		return fmt.Errorf("store.InsertQueryLog: insert log: %w", err)
	}

	logID, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("store.InsertQueryLog: log id: %w", err)
	}

	if err := insertQueryResultsTx(ctx, tx, logID, results, "store.InsertQueryLog"); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.InsertQueryLog: commit: %w", err)
	}
	return nil
}

// AppendQueryResults appends continuation-page result rows under an
// existing query_log row (located by request_id) and updates that row's
// result_count and has_more, all in one transaction.
//
// # Not-found vs I/O
//
// If no query_log row has the given request_id, the operation returns
// store.ErrNotFound (errors.Is-matchable) and writes nothing — the core
// caller skips silently on not-found. Every other failure
// (I/O, driver, constraint) returns a wrapped error
// ("store.AppendQueryResults: step: %w") that does NOT match the
// not-found sentinel, so the two cases are distinguishable.
//
// # Absolute update semantics
//
// resultCount and hasMore are set to the caller-supplied ABSOLUTE values,
// not incremented, so replaying a cursor cannot inflate them.
// Each row's Rank is used verbatim (no offset computation). latency_ms is
// never touched — it belongs to the originating fresh query. A caller may
// pass zero result rows; the count/has_more update still applies. A read-only
// store still distinguishes a missing origin from ErrReadOnly without writing.
//
// Rows are appended, never deduplicated: there is no UNIQUE(query_log_id,
// rank) on query_results, so replaying a cursor re-appends duplicate rank
// rows by design. Readers must tolerate duplicate rank rows from replays.
func (s *Store) AppendQueryResults(ctx context.Context, requestID string, results []QueryResultRow, resultCount int64, hasMore bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.AppendQueryResults: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var logID int64
	err = tx.QueryRowContext(ctx,
		`SELECT id FROM query_log WHERE request_id = ?`, requestID,
	).Scan(&logID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("store.AppendQueryResults: locate log: %w", err)
	}
	if s.readOnly {
		return ErrReadOnly
	}

	if err := insertQueryResultsTx(ctx, tx, logID, results, "store.AppendQueryResults"); err != nil {
		return err
	}

	// Absolute set: result_count/has_more replace, never
	// accumulate. latency_ms is intentionally left untouched.
	if _, err := tx.ExecContext(ctx,
		`UPDATE query_log SET result_count = ?, has_more = ? WHERE id = ?`,
		resultCount, boolToInt(hasMore), logID,
	); err != nil {
		return fmt.Errorf("store.AppendQueryResults: update counts: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.AppendQueryResults: commit: %w", err)
	}
	return nil
}

// insertQueryResultsTx inserts the given result rows under logID inside
// the caller's transaction. op names the calling method so errors carry
// the correct wrapping prefix. A nil/empty slice is a no-op (refusal and
// empty continuation shapes).
func insertQueryResultsTx(ctx context.Context, tx *sql.Tx, logID int64, results []QueryResultRow, op string) error {
	for _, r := range results {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO query_results (query_log_id, rank, item_id, score)
			 VALUES (?, ?, ?, ?)`,
			logID, r.Rank, r.ItemID, r.Score,
		); err != nil {
			return fmt.Errorf("%s: insert result: %w", op, err)
		}
	}
	return nil
}

// boolToInt maps a Go bool to the 0/1 INTEGER boolean idiom used by the
// query_log flag columns (refused, has_more), matching the annotations/
// pending_work convention noted in migration 005's header.
func boolToInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// TopicQueryLogRecord is a Topic query_log row and its companion. Absent
// fields are SQL NULL; filters_json and half_life_days are always NULL.
// TopicParamsJSON is text, never a byte slice (which SQLite stores as BLOB).
type TopicQueryLogRecord struct {
	RequestID       string
	Timestamp       int64
	Surface         string
	Text            sql.NullString
	Intent          sql.NullString
	Mode            sql.NullString
	K               sql.NullInt64
	Refused         bool
	RefusalReason   sql.NullString
	LatencyMS       int64
	ResultCount     sql.NullInt64
	HasMore         sql.NullBool
	Operation       string
	TopicParamsJSON string
}

// InsertTopicQueryLog atomically inserts a Topic row and its companion,
// outside any Topic transaction. Errors name the step, never a bound value.
func (s *Store) InsertTopicQueryLog(ctx context.Context, rec TopicQueryLogRecord) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.InsertTopicQueryLog: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `INSERT INTO query_log (
 request_id, timestamp, surface, text, intent, mode, k, refused,
 refusal_reason, latency_ms, result_count, has_more
 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.RequestID, rec.Timestamp, rec.Surface, rec.Text, rec.Intent, rec.Mode, rec.K,
		boolToInt(rec.Refused), rec.RefusalReason, rec.LatencyMS, rec.ResultCount, rec.HasMore)
	if err != nil {
		return fmt.Errorf("store.InsertTopicQueryLog: insert log: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("store.InsertTopicQueryLog: log id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO topic_query_log
 (query_log_id, operation, topic_params_json) VALUES (?, ?, ?)`, id, rec.Operation, rec.TopicParamsJSON); err != nil {
		return fmt.Errorf("store.InsertTopicQueryLog: insert companion: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.InsertTopicQueryLog: commit: %w", err)
	}
	return nil
}
