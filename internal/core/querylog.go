package core

// Query-log capture assembly + failure-swallowing write wrappers (SR-3).
//
// This file is the core-side machinery the QueryPage capture wiring
// (Task 2) consumes: it turns resolved query state into the store's
// typed QueryLogRecord + QueryResultRow shapes (SR-1.1 column semantics)
// and wraps the Epic-1 write API (InsertQueryLog / AppendQueryResults)
// in swallowing helpers that CANNOT return an error.
//
// # SR-3.4 write-isolation contract (pinned by the wrappers below)
//
//   - No error propagation: a log-write failure never reaches the query
//     caller. The returned Page and error are untouched regardless of
//     the write outcome.
//   - No Page/error mutation: these helpers observe only; they never read
//     or rewrite the served page or the propagated error.
//   - No blocking beyond SQLite's busy_timeout: the single BeginTx the
//     store issues is the only wait; there is no retry loop and no
//     application-level backoff here.
//   - Diagnostics are best-effort and side-channel: on failure the
//     wrapper writes AT MOST one line to the diagnostics writer (when the
//     caller set one) and returns normally. store.ErrNotFound on append is
//     the expected pre-feature / logging-off condition and is PURE
//     silence — not even a diagnostic.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// queryLogInputs bundles the resolved query state the fresh-row builder
// stamps into a query_log record. QueryPage assembles it from the
// normalized query, the resolved surface/mode, and the measured
// latency/counters — one flat struct so the builder signature stays
// stable as later epics fill more columns (Epic 5 wires Intent).
type queryLogInputs struct {
	requestID     string
	timestamp     int64 // frozen refTime, unix seconds (items convention)
	surface       Surface
	text          string
	mode          coretype.RetrievalMode
	filterSpec    FilterSpec
	k             int
	halfLifeDays  float64
	intent        sql.NullString // SR-5.1: trimmed fresh-query intent; invalid ⇒ SQL NULL.
	refused       bool
	refusalReason string
	latencyMS     int64
	resultCount   int64
	hasMore       bool
}

// buildQueryLogRecord assembles the SR-1.1 query_log row from resolved
// query state. Column semantics:
//
//   - request_id: the minted chain id (Epic 2).
//   - timestamp: the frozen refTime as unix seconds (the items
//     unix-seconds convention; the store never calls time.Now()).
//   - surface: the resolved SR-3.1 label.
//   - text: the raw query text.
//   - intent: the SR-5.1 fresh-query intent, already trimmed to a
//     nullable by the caller (empty-after-trim ⇒ SQL NULL). Only the
//     two fresh-row writes pass a present value; continuations never
//     touch this column.
//   - mode: the resolved effective mode string (resolveMode output).
//   - filters_json: the normalized FilterSpec marshalled to JSON. With a
//     poster filter it carries the raw value under "Poster" (SR-9.1);
//     unused, the key is absent and the JSON is unchanged (SR-17). The
//     resolved poster set is not recorded here.
//   - k / half_life_days: the resolved page knobs.
//   - refused / refusal_reason: the fresh-gate refusal flag + reason.
//   - latency_ms / result_count / has_more: caller-measured values.
func buildQueryLogRecord(in queryLogInputs) store.QueryLogRecord {
	rec := store.QueryLogRecord{
		RequestID:    in.requestID,
		Timestamp:    in.timestamp,
		Surface:      string(in.surface),
		Text:         in.text,
		Intent:       in.intent,
		Mode:         string(in.mode),
		FiltersJSON:  marshalFilterSpec(in.filterSpec),
		K:            int64(in.k),
		HalfLifeDays: in.halfLifeDays,
		Refused:      in.refused,
		LatencyMS:    in.latencyMS,
		ResultCount:  in.resultCount,
		HasMore:      in.hasMore,
	}
	if in.refused {
		rec.RefusalReason = sql.NullString{String: in.refusalReason, Valid: true}
	}
	return rec
}

// normalizeIntent applies the SR-5.1 core normalization to a raw intent
// string: whitespace-trimmed, and empty-after-trim collapses to SQL NULL
// (an invalid sql.NullString). This is the SINGLE place intent is
// normalized — surfaces pass the raw value; trim/NULL is the core's job.
func normalizeIntent(raw string) sql.NullString {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: trimmed, Valid: true}
}

// marshalFilterSpec serializes the normalized FilterSpec to the
// filters_json column. A marshal failure (not reachable for the plain
// FilterSpec shape) degrades to an empty JSON object rather than
// propagating — this builder never returns an error because the capture
// stage must never disturb the served query.
func marshalFilterSpec(spec FilterSpec) string {
	b, err := json.Marshal(spec)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// buildQueryResultRows maps delivered envelopes to SR-1.1 query_results
// rows. Rank is 1-based delivery order (startRank + position); item_id is
// the envelope's smallest constituent id (the same key the pagination
// keyset uses); score is the delivered score. startRank is 1 for a fresh
// page and cursor.Delivered+1 for a continuation append.
func buildQueryResultRows(envs []coretype.Envelope, startRank int64) []store.QueryResultRow {
	rows := make([]store.QueryResultRow, 0, len(envs))
	for i, env := range envs {
		rows = append(rows, store.QueryResultRow{
			Rank:   startRank + int64(i),
			ItemID: smallestConstituentID(env),
			Score:  env.Score,
		})
	}
	return rows
}

// swallowInsertQueryLog is the failure-swallowing wrapper around the
// Epic-1 InsertQueryLog. Per the SR-3.4 contract pinned in this file's
// header it CANNOT return an error: on failure it writes at most one line
// to diag (when non-nil) and returns. The caller's Page and error are
// untouched no matter the outcome.
func swallowInsertQueryLog(ctx context.Context, s *store.Store, diag io.Writer, rec store.QueryLogRecord, rows []store.QueryResultRow) {
	if s == nil {
		return // No store to log to (in-process/test caller); silent.
	}
	if err := s.InsertQueryLog(ctx, rec, rows); err != nil {
		noteLogFailure(diag, "insert", rec.RequestID, err)
	}
}

// swallowAppendQueryResults is the failure-swallowing wrapper around the
// Epic-1 AppendQueryResults. It CANNOT return an error. store.ErrNotFound
// is the expected pre-feature / logging-off condition (the originating
// row is absent) and is PURE silence — no diagnostic. Every other failure
// emits at most one diagnostics line. The caller's Page and error are
// untouched.
func swallowAppendQueryResults(ctx context.Context, s *store.Store, diag io.Writer, requestID string, rows []store.QueryResultRow, resultCount int64, hasMore bool) {
	if s == nil {
		return // No store to log to (in-process/test caller); silent.
	}
	err := s.AppendQueryResults(ctx, requestID, rows, resultCount, hasMore)
	if err == nil {
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		return // Expected pre-feature / missing-origin: silent (SR-3.4).
	}
	noteLogFailure(diag, "append", requestID, err)
}

// noteLogFailure writes the single best-effort diagnostics line the
// SR-3.4 contract permits. A nil writer (the silent default) drops it; a
// failing write is itself swallowed — the diagnostics side channel must
// never disturb the served query.
func noteLogFailure(diag io.Writer, op, requestID string, err error) {
	if diag == nil {
		return
	}
	_, _ = fmt.Fprintf(diag, "recall query-log: %s failed for request_id %s: %v\n", op, requestID, err)
}
