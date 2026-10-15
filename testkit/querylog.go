package testkit

// Typed message and Topic query-log readers and reversible forced-failure fixtures.
// Migration 016 adds topic_query_log; a LEFT JOIN preserves one entry per
// query_log row and NULL companion fields for message rows.
// Migration 005 lays down query_log (one row per
// executed query or fresh-query refusal) and query_results (one row per
// delivered envelope). The production WRITE path is the sole property of
// internal/store (querylog.go); this file is the sole TESTKIT READ path
// for all three tables, so no test outside package testkit hand-writes SQL
// against them (SR-7.3). Task 2's core tests and Task 3's acceptance
// tests both reach the tables through the helpers here.
//
// # Two readers, one shape
//
// ReadQueryLog takes a *store.Store and is the in-process path: a unit
// or core test that already holds a Handle.Store (or any open store)
// reads the live handle directly. ReadQueryLogStateDir takes a state-dir
// PATH and is the acceptance path: a test that only knows a
// ServeHarness.StateDir — where a separate `recall serve` subprocess
// owns the writer handle — opens its OWN reader handle against the same
// SQLite file. Both return the identical typed shape (QueryLogEntry) so a
// test can switch sources without reshaping its assertions.
//
// # WAL-safe reads under a live serve handle
//
// ReadQueryLogStateDir opens a SECOND handle via store.Open — the same
// door the resident subprocess used — so the DSN, driver name, and
// per-connection PRAGMAs (journal_mode=WAL, foreign_keys=ON,
// busy_timeout, synchronous=NORMAL) are BYTE-IDENTICAL to the writer's.
// This mirrors the openStateDB helper in release_faultinject.go. Because
// the database is in WAL mode (verifyWAL enforces it at every Open), a
// reader never blocks on the resident writer and vice versa: the reader
// sees the last committed snapshot without taking the write lock. The
// reader handle is opened, drained into typed structs, and closed inside
// the call, so it never outlives the read and can't leak past the test.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// QueryLogEntry is one query_log row (SR-1.1) as read back for
// assertions. Columns the schema leaves nullable are modeled explicitly
// with sql.Null* wrappers so a refusal row (which carries no result
// counts) or a partially-populated row round-trips its NULLs faithfully
// instead of masquerading as a zero value. The two NOT NULL columns —
// RequestID and Timestamp — plus the always-written Surface and Refused
// flag are plain typed fields.
//
// Surface carries the core.Surface constant type (not a bare string) so
// assertions compare against core.SurfaceCLI / core.SurfaceMCP / etc.
// rather than surface-label literals — the same no-literals discipline
// SR-10.1 enforces for corpus text.
type QueryLogEntry struct {
	Operation       sql.NullString  // NULL for message rows; set exactly for Topic rows
	TopicParamsJSON sql.NullString  // allowlisted submitted Topic parameters, or NULL
	ID              int64           // query_log.id (AUTOINCREMENT PK)
	RequestID       string          // canonical UUIDv4 (SR-2.1); UNIQUE NOT NULL
	Timestamp       int64           // unix seconds; NOT NULL
	Surface         core.Surface    // cli | rest | mcp | direct; NOT NULL
	Text            sql.NullString  // raw query text (nullable)
	Intent          sql.NullString  // free-form intent (nullable)
	Mode            sql.NullString  // resolved effective mode (nullable)
	FiltersJSON     sql.NullString  // normalized FilterSpec as JSON (nullable)
	K               sql.NullInt64   // resolved k (nullable)
	HalfLifeDays    sql.NullFloat64 // resolved decay half-life, may be fractional (nullable)
	Refused         bool            // 0/1 gate refusal on fresh query; NOT NULL
	RefusalReason   sql.NullString  // refusal reason string (nullable)
	LatencyMS       sql.NullInt64   // entry-to-page-assembly, fresh only (nullable)
	ResultCount     sql.NullInt64   // cumulative delivered count (nullable)
	HasMore         sql.NullBool    // more pages available (nullable)
}

// QueryResultEntry is one query_results row (SR-1.1) as read back for
// assertions: a delivered envelope attributed to its query_log row. All
// four columns are NOT NULL in the schema, so no wrappers are needed.
type QueryResultEntry struct {
	QueryLogID int64   // FK to query_log(id)
	Rank       int64   // 1..n delivery order
	ItemID     int64   // smallest constituent item id
	Score      float64 // final delivered score
}

// ReadQueryLog returns every query_log row from the given open store in
// deterministic order (by id ascending, which is insertion order under
// the AUTOINCREMENT PK). It reads the live handle directly — callable
// with a testkit Handle.Store — and performs no writes.
//
// Use ReadQueryResults to fetch the result rows attributed to a returned
// entry's ID.
func ReadQueryLog(ctx context.Context, s *store.Store) ([]QueryLogEntry, error) {
	if s == nil {
		return nil, fmt.Errorf("testkit.ReadQueryLog: nil store")
	}
	return readQueryLogDB(ctx, s.DB())
}

// ReadQueryResults returns the query_results rows attributed to the given
// query_log id, in deterministic order (by rank ascending — the delivery
// order the writer recorded). Reads the live handle directly.
func ReadQueryResults(ctx context.Context, s *store.Store, queryLogID int64) ([]QueryResultEntry, error) {
	if s == nil {
		return nil, fmt.Errorf("testkit.ReadQueryResults: nil store")
	}
	return readQueryResultsDB(ctx, s.DB(), queryLogID)
}

// CountQueryResults returns the TOTAL number of rows in query_results
// across the whole table on the given open store — no query_log_id filter.
// It exists for the logging-OFF zero-writes assertions, which must prove NO
// result row was persisted under ANY origin id: a per-id scan over a
// guessed "plausible id range" can only ever probe the ids it enumerates
// and would miss an orphan row written under an id outside that window. A
// whole-table COUNT closes that gap — zero means genuinely empty.
func CountQueryResults(ctx context.Context, s *store.Store) (int, error) {
	if s == nil {
		return 0, fmt.Errorf("testkit.CountQueryResults: nil store")
	}
	var n int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM query_results`).Scan(&n); err != nil {
		return 0, fmt.Errorf("testkit.CountQueryResults: %w", err)
	}
	return n, nil
}

// ReadQueryLogStateDir is the acceptance-path reader: it opens its own
// read handle against the SQLite file inside stateDir and returns every
// query_log row in the same deterministic order as ReadQueryLog. It is
// WAL-safe to call while a separate `recall serve` subprocess holds the
// writer handle for that state dir (see the file header): the reader sees
// the last committed snapshot without blocking the writer.
//
// The reader handle is opened via store.Open — byte-identical DSN to the
// resident writer — and closed before return, so it never outlives the
// read.
func ReadQueryLogStateDir(ctx context.Context, stateDir string) ([]QueryLogEntry, error) {
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryLogStateDir: open %q: %w", stateDir, err)
	}
	defer func() { _ = s.Close() }()
	return readQueryLogDB(ctx, s.DB())
}

// ReadQueryLogByRequestIDStateDir is the acceptance-path reader keyed by a
// chain's request_id: it opens its own WAL-safe read handle against stateDir
// and returns the SINGLE query_log row whose request_id matches, plus a found
// flag. request_id is UNIQUE NOT NULL in the schema, so at most one row can
// match; found=false means no row carries that id (e.g. a fresh insert has
// not committed yet, or a continuation minted a second row — the failure this
// helper is built to catch). Distinctly named (…ByRequestIDStateDir) so it
// does not collide with a by-request-id reader a concurrent test writer may
// also add.
func ReadQueryLogByRequestIDStateDir(ctx context.Context, stateDir, requestID string) (QueryLogEntry, bool, error) {
	rows, err := ReadQueryLogStateDir(ctx, stateDir)
	if err != nil {
		return QueryLogEntry{}, false, err
	}
	var match QueryLogEntry
	found := 0
	for _, e := range rows {
		if e.RequestID == requestID {
			match = e
			found++
		}
	}
	if found > 1 {
		// UNIQUE(request_id) makes this impossible at the schema level; if
		// it ever fires the caller wants the loud signal, not a silent pick.
		return QueryLogEntry{}, false, fmt.Errorf(
			"testkit.ReadQueryLogByRequestIDStateDir: %d rows carry request_id %q; want at most 1 (UNIQUE)",
			found, requestID)
	}
	return match, found == 1, nil
}

// ReadQueryResultsStateDir is the acceptance-path companion to
// ReadQueryResults: it opens its own WAL-safe read handle against
// stateDir and returns the result rows attributed to queryLogID. Safe to
// call while a serve subprocess holds the writer handle.
func ReadQueryResultsStateDir(ctx context.Context, stateDir string, queryLogID int64) ([]QueryResultEntry, error) {
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryResultsStateDir: open %q: %w", stateDir, err)
	}
	defer func() { _ = s.Close() }()
	return readQueryResultsDB(ctx, s.DB(), queryLogID)
}

// readQueryLogDB is the shared scan used by both the *store.Store and the
// state-dir readers. Ordering by id ascending makes the result
// deterministic (insertion order under AUTOINCREMENT). The column list is
// spelled out so a schema drift surfaces as a scan error here rather than
// as a silent column-position bug.
func readQueryLogDB(ctx context.Context, db *sql.DB) ([]QueryLogEntry, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT q.id, q.request_id, q.timestamp, q.surface, q.text, q.intent, q.mode,
                q.filters_json, q.k, q.half_life_days, q.refused, q.refusal_reason,
                q.latency_ms, q.result_count, q.has_more, t.operation, t.topic_params_json
           FROM query_log q LEFT JOIN topic_query_log t ON t.query_log_id = q.id
          ORDER BY q.id ASC`)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryLog: query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []QueryLogEntry
	for rows.Next() {
		var e QueryLogEntry
		var surface string
		if err := rows.Scan(
			&e.ID, &e.RequestID, &e.Timestamp, &surface, &e.Text, &e.Intent, &e.Mode,
			&e.FiltersJSON, &e.K, &e.HalfLifeDays, &e.Refused, &e.RefusalReason,
			&e.LatencyMS, &e.ResultCount, &e.HasMore, &e.Operation, &e.TopicParamsJSON,
		); err != nil {
			return nil, fmt.Errorf("testkit.ReadQueryLog: scan: %w", err)
		}
		e.Surface = core.Surface(surface)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryLog: rows: %w", err)
	}
	return out, nil
}

// readQueryResultsDB is the shared scan for the result-row readers.
// Ordering by rank ascending mirrors the writer's delivery order.
func readQueryResultsDB(ctx context.Context, db *sql.DB, queryLogID int64) ([]QueryResultEntry, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT query_log_id, rank, item_id, score
		   FROM query_results
		  WHERE query_log_id = ?
		  ORDER BY rank ASC`, queryLogID)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryResults: query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []QueryResultEntry
	for rows.Next() {
		var r QueryResultEntry
		if err := rows.Scan(&r.QueryLogID, &r.Rank, &r.ItemID, &r.Score); err != nil {
			return nil, fmt.Errorf("testkit.ReadQueryResults: scan: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("testkit.ReadQueryResults: rows: %w", err)
	}
	return out, nil
}

// SmallestConstituentID mirrors the store writer's query_results.item_id
// rule (and core's unexported smallestConstituentID): the smallest
// constituent ItemID of an envelope. Item-shaped envelopes carry a single
// constituent, so the result is trivially that id; multi-constituent chunk
// envelopes take the minimum. A constituent-less envelope yields 0 — the
// same signal the writer would surface, worth catching in an item_id
// assertion. Exported once here so core_test and acceptance tests share one
// predicate instead of hand-rolling per-file copies.
func SmallestConstituentID(env coretype.Envelope) int64 {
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

// BreakQueryLog is the SR-7.3 forced-write-failure fixture: it renames
// the query_log table out from under a LIVE store handle so the next
// InsertQueryLog / AppendQueryResults on that handle fails at the SQL
// layer ("no such table: query_log"). This is how a test drives the
// query-log capture write into a genuine write failure to exercise
// SR-3.4 failure-isolation — the caller decides whether a logging failure
// aborts the surrounding query — WITHOUT stubbing the store or mocking
// the driver.
//
// # Why a table rename, not testkit.DBFault
//
// testkit.DBFault is NOT the mechanism here, and the two must not be
// confused. DBFault is availability-probe machinery: it nil-swaps the
// *sql.DB fed to availability.ProbeDB so a STATUS probe reports "database
// unavailable" while the handle itself stays open and every other query
// keeps working. It cannot make a specific WRITE fail — a nil handle is
// only consulted by ProbeDB, not by InsertQueryLog. To force the query-
// log write itself to error, the table it targets must actually be
// absent, so BreakQueryLog performs a real DDL rename via Store.DB()
// under the live handle. The rename (rather than DROP) is reversible:
// RestoreQueryLog puts the table back for a test that wants to verify the
// write path recovers.
//
// The rename executes on the SAME *sql.DB the store's write path uses, so
// the effect is immediate for that handle and any other reader/writer of
// the file. The change is real on-disk schema, not an in-memory fault, so
// t.Cleanup should call RestoreQueryLog if the same state dir is reused.
func BreakQueryLog(ctx context.Context, s *store.Store) error {
	if s == nil {
		return fmt.Errorf("testkit.BreakQueryLog: nil store")
	}
	if _, err := s.DB().ExecContext(ctx,
		`ALTER TABLE query_log RENAME TO query_log_broken`); err != nil {
		return fmt.Errorf("testkit.BreakQueryLog: rename query_log: %w", err)
	}
	return nil
}

// SQLite rewrites foreign keys on rename, including topic_query_log and
// query_results; reversing the rename restores both references to query_log.
// RestoreQueryLog reverses BreakQueryLog by renaming the table back to
// query_log, so a test can verify the capture write recovers once the
// forced fault is cleared. Safe to defer / register with t.Cleanup.
func RestoreQueryLog(ctx context.Context, s *store.Store) error {
	if s == nil {
		return fmt.Errorf("testkit.RestoreQueryLog: nil store")
	}
	if _, err := s.DB().ExecContext(ctx,
		`ALTER TABLE query_log_broken RENAME TO query_log`); err != nil {
		return fmt.Errorf("testkit.RestoreQueryLog: rename query_log_broken: %w", err)
	}
	return nil
}

// TopicLogParams preserves omitted strings and omitted versus empty alias lists.
type TopicLogParams struct {
	Key     *string   `json:"key,omitempty"`
	IntoKey *string   `json:"into_key,omitempty"`
	FromKey *string   `json:"from_key,omitempty"`
	Aliases *[]string `json:"aliases,omitempty"`
}

// DecodeTopicLogParams requires a Topic companion and rejects unknown fields.
func DecodeTopicLogParams(tb testing.TB, e QueryLogEntry) TopicLogParams {
	tb.Helper()
	if !e.Operation.Valid || !e.TopicParamsJSON.Valid {
		tb.Fatal("Topic companion missing")
	}
	var p TopicLogParams
	d := json.NewDecoder(strings.NewReader(e.TopicParamsJSON.String))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		tb.Fatalf("decode Topic log parameters: %v", err)
	}
	return p
}

// CountTopicQueryLog counts the entire companion table, including orphan rows.
func CountTopicQueryLog(ctx context.Context, s *store.Store) (int, error) {
	var n int
	if s == nil {
		return 0, fmt.Errorf("testkit.CountTopicQueryLog: nil store")
	}
	err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM topic_query_log`).Scan(&n)
	return n, err
}

// CountTopicQueryLogStateDir is the served-state companion count.
func CountTopicQueryLogStateDir(ctx context.Context, dir string) (int, error) {
	s, err := store.Open(dir)
	if err != nil {
		return 0, err
	}
	defer s.Close()
	return CountTopicQueryLog(ctx, s)
}

// BreakTopicQueryLog renames the companion table to force a real write failure.
func BreakTopicQueryLog(ctx context.Context, s *store.Store) error {
	_, err := s.DB().ExecContext(ctx, `ALTER TABLE topic_query_log RENAME TO topic_query_log_broken`)
	return err
}

// RestoreTopicQueryLog reverses BreakTopicQueryLog.
func RestoreTopicQueryLog(ctx context.Context, s *store.Store) error {
	_, err := s.DB().ExecContext(ctx, `ALTER TABLE topic_query_log_broken RENAME TO topic_query_log`)
	return err
}

// QueryLogForeignKeys returns referenced tables via SQLite's foreign-key pragma.
func QueryLogForeignKeys(ctx context.Context, s *store.Store) (map[string][]string, error) {
	out := make(map[string][]string)
	for _, table := range []string{"topic_query_log", "query_results"} {
		rows, err := s.DB().QueryContext(ctx, `PRAGMA foreign_key_list(`+table+`)`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, seq int
			var target, from, to, update, del, match string
			if err := rows.Scan(&id, &seq, &target, &from, &to, &update, &del, &match); err != nil {
				rows.Close()
				return nil, err
			}
			out[table] = append(out[table], target)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// TopicParamsStorageClass checks that JSON parameters use SQLite TEXT storage.
func TopicParamsStorageClass(ctx context.Context, s *store.Store) ([]string, error) {
	rows, err := s.DB().QueryContext(ctx, `SELECT typeof(topic_params_json) FROM topic_query_log ORDER BY query_log_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// EncodeTopicLogParams builds expected JSON without copying a JSON literal.
func EncodeTopicLogParams(tb testing.TB, p TopicLogParams) string {
	tb.Helper()
	var b strings.Builder
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(p); err != nil {
		tb.Fatal(err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}
