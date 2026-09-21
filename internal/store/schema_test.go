package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
)

// openStoreB opens a Store rooted in t.TempDir() and registers Close()
// on cleanup. Named to avoid collision with test-writer-a's helpers in
// store_test.go (same package).
func openStoreB(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// openStoreBAt opens a Store rooted at a caller-supplied directory,
// so tests that need close/reopen can reuse the same state dir.
func openStoreBAt(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	return s
}

// makeItemB constructs a synthetic Item for tests. Distinct external_id
// per call keeps the (source, external_id) UNIQUE constraint out of the
// way when the caller only cares about "some item".
func makeItemB(externalID, text string) coretype.Item {
	return coretype.Item{
		Source:       "unit-test",
		ExternalID:   externalID,
		Scope:        "chan-a",
		Timestamp:    time.Unix(1_700_000_000, 0).UTC(),
		Author:       "alice",
		SourceRef:    "https://example.test/" + externalID,
		Text:         text,
		MetadataJSON: `{"k":"v"}`,
	}
}

// TestSchema_RequiredFieldsPersist covers SR-1.2: every non-optional
// column round-trips through InsertItem + LookupItemByExternalID.
func TestSchema_RequiredFieldsPersist(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	in := makeItemB("ext-req-1", "hello world")
	inserted, err := s.InsertItem(ctx, in)
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	if inserted.ID <= 0 {
		t.Fatalf("expected assigned ID > 0, got %d", inserted.ID)
	}

	got, err := s.LookupItemByExternalID(ctx, in.Source, in.ExternalID)
	if err != nil {
		t.Fatalf("LookupItemByExternalID: %v", err)
	}
	if got.ID != inserted.ID {
		t.Errorf("ID: got %d want %d", got.ID, inserted.ID)
	}
	if got.Source != in.Source {
		t.Errorf("Source: got %q want %q", got.Source, in.Source)
	}
	if got.ExternalID != in.ExternalID {
		t.Errorf("ExternalID: got %q want %q", got.ExternalID, in.ExternalID)
	}
	if got.Scope != in.Scope {
		t.Errorf("Scope: got %q want %q", got.Scope, in.Scope)
	}
	if !got.Timestamp.Equal(in.Timestamp) {
		t.Errorf("Timestamp: got %v want %v", got.Timestamp, in.Timestamp)
	}
	if got.Author != in.Author {
		t.Errorf("Author: got %q want %q", got.Author, in.Author)
	}
	if got.SourceRef != in.SourceRef {
		t.Errorf("SourceRef: got %q want %q", got.SourceRef, in.SourceRef)
	}
	if got.Text != in.Text {
		t.Errorf("Text: got %q want %q", got.Text, in.Text)
	}
}

// TestSchema_MetadataRoundTripsNestedJSON covers the acceptance
// criterion "metadata blob round-trips JSON-equal for nested values".
func TestSchema_MetadataRoundTripsNestedJSON(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	nested := map[string]any{
		"reactions": []any{
			map[string]any{"emoji": "🎉", "count": float64(3)},
			map[string]any{"emoji": "👀", "count": float64(1)},
		},
		"thread": map[string]any{
			"reply_count": float64(2),
			"root":        true,
			"authors":     []any{"alice", "bob"},
		},
		"note": "line1\nline2\t\"quoted\"",
	}
	raw, err := json.Marshal(nested)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	in := makeItemB("ext-json-1", "meta round trip")
	in.MetadataJSON = string(raw)

	inserted, err := s.InsertItem(ctx, in)
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	got, err := s.LookupItemByExternalID(ctx, inserted.Source, inserted.ExternalID)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}

	var back map[string]any
	if err := json.Unmarshal([]byte(got.MetadataJSON), &back); err != nil {
		t.Fatalf("unmarshal round-trip: %v (raw=%q)", err, got.MetadataJSON)
	}
	if !reflect.DeepEqual(back, nested) {
		t.Errorf("metadata not JSON-equal after round-trip\n got:  %#v\n want: %#v", back, nested)
	}
}

// TestSchema_EmptyOptionalFieldsAccepted covers PRD edge case: an item
// with no source-specific properties (empty scope/author/source_ref,
// '{}' metadata) is accepted.
func TestSchema_EmptyOptionalFieldsAccepted(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	in := coretype.Item{
		Source:     "unit-test",
		ExternalID: "ext-empty-1",
		Timestamp:  time.Unix(1_700_000_500, 0).UTC(),
		Text:       "bare item",
		// Scope, Author, SourceRef intentionally empty.
		// MetadataJSON intentionally empty → store should default to '{}'.
	}
	inserted, err := s.InsertItem(ctx, in)
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	got, err := s.LookupItemByExternalID(ctx, in.Source, in.ExternalID)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if got.ID != inserted.ID {
		t.Errorf("ID: got %d want %d", got.ID, inserted.ID)
	}
	if got.Scope != "" || got.Author != "" || got.SourceRef != "" {
		t.Errorf("expected empty optionals, got scope=%q author=%q sourceRef=%q",
			got.Scope, got.Author, got.SourceRef)
	}
	if got.MetadataJSON != "{}" {
		t.Errorf("MetadataJSON: got %q want %q", got.MetadataJSON, "{}")
	}

	// Confirm optionals were persisted as NULL, not empty strings.
	var scope, author, sourceRef *string
	err = s.DB().QueryRowContext(ctx,
		`SELECT scope, author, source_ref FROM items WHERE id = ?`, inserted.ID,
	).Scan(&scope, &author, &sourceRef)
	if err != nil {
		t.Fatalf("raw select: %v", err)
	}
	if scope != nil || author != nil || sourceRef != nil {
		t.Errorf("expected NULL optionals in DB, got scope=%v author=%v sourceRef=%v",
			scope, author, sourceRef)
	}
}

// TestSchema_IDsUniqueAndAutoIncrement asserts each insert yields a
// strictly greater ID than the last (SR-1.2 stability / no reuse).
func TestSchema_IDsUniqueAndAutoIncrement(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	seen := make(map[int64]bool)
	var last int64
	for i := 0; i < 5; i++ {
		it, err := s.InsertItem(ctx, makeItemB(
			"ext-uniq-"+time.Now().Format("150405.000000000")+string(rune('a'+i)),
			"row",
		))
		if err != nil {
			t.Fatalf("InsertItem %d: %v", i, err)
		}
		if seen[it.ID] {
			t.Fatalf("ID reused within run: %d", it.ID)
		}
		seen[it.ID] = true
		if it.ID <= last {
			t.Errorf("IDs not strictly increasing: got %d after %d", it.ID, last)
		}
		last = it.ID
	}
}

// TestSchema_IDStableAcrossContentUpdate — an in-place UPDATE of the
// text column keeps the same ID (SR-1.2 "ID never changes across edits").
// The store has no UpdateItem API yet (E11); the invariant is at the
// schema level, so we drive raw SQL.
func TestSchema_IDStableAcrossContentUpdate(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	in, err := s.InsertItem(ctx, makeItemB("ext-upd-1", "before"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	originalID := in.ID

	if _, err := s.DB().ExecContext(ctx,
		`UPDATE items SET text = ? WHERE id = ?`, "after", originalID,
	); err != nil {
		t.Fatalf("UPDATE items.text: %v", err)
	}

	got, err := s.LookupItemByExternalID(ctx, in.Source, in.ExternalID)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if got.ID != originalID {
		t.Errorf("ID changed across update: got %d want %d", got.ID, originalID)
	}
	if got.Text != "after" {
		t.Errorf("text not updated: got %q", got.Text)
	}
}

// TestSchema_IDNeverReusedAfterDelete: delete the highest item, insert
// a fresh one, assert the new ID is strictly greater than the deleted
// one (AUTOINCREMENT contract, load-bearing per SR-1.2).
func TestSchema_IDNeverReusedAfterDelete(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	first, err := s.InsertItem(ctx, makeItemB("ext-nr-1", "first"))
	if err != nil {
		t.Fatalf("InsertItem first: %v", err)
	}
	second, err := s.InsertItem(ctx, makeItemB("ext-nr-2", "second"))
	if err != nil {
		t.Fatalf("InsertItem second: %v", err)
	}
	if second.ID <= first.ID {
		t.Fatalf("precondition: second ID must be > first ID; got %d, %d", first.ID, second.ID)
	}

	// Delete the highest, then insert another.
	if _, err := s.DB().ExecContext(ctx,
		`DELETE FROM items WHERE id = ?`, second.ID,
	); err != nil {
		t.Fatalf("DELETE items: %v", err)
	}

	third, err := s.InsertItem(ctx, makeItemB("ext-nr-3", "third"))
	if err != nil {
		t.Fatalf("InsertItem third: %v", err)
	}
	if third.ID <= second.ID {
		t.Errorf("ID was reused after DELETE: deleted %d, new %d (must be strictly greater)",
			second.ID, third.ID)
	}
	if third.ID == first.ID || third.ID == second.ID {
		t.Errorf("ID collides with prior: first=%d second=%d third=%d",
			first.ID, second.ID, third.ID)
	}
}

// TestSchema_UniqueSourceExternalID verifies the natural-key UNIQUE
// constraint (source, external_id).
func TestSchema_UniqueSourceExternalID(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	if _, err := s.InsertItem(ctx, makeItemB("ext-dup", "one")); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if _, err := s.InsertItem(ctx, makeItemB("ext-dup", "two")); err == nil {
		t.Fatalf("expected UNIQUE(source, external_id) violation, got nil")
	}
}

// TestSchema_MigrationIdempotent verifies that opening the DB a second
// time is a no-op: user_version stable, previously written data still
// present.
func TestSchema_MigrationIdempotent(t *testing.T) {
	dir := t.TempDir()

	s1 := openStoreBAt(t, dir)
	ctx := context.Background()

	var v1 int
	if err := s1.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v1); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if v1 <= 0 {
		t.Fatalf("expected user_version > 0 after migrate, got %d", v1)
	}

	in, err := s1.InsertItem(ctx, makeItemB("ext-idem-1", "durable"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Sanity: DB file exists.
	if _, err := filepath.Abs(dir); err != nil {
		t.Fatalf("dir: %v", err)
	}

	s2 := openStoreBAt(t, dir)
	defer s2.Close()

	var v2 int
	if err := s2.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v2); err != nil {
		t.Fatalf("read user_version after reopen: %v", err)
	}
	if v2 != v1 {
		t.Errorf("user_version changed across reopen: got %d want %d", v2, v1)
	}

	got, err := s2.LookupItemByExternalID(ctx, in.Source, in.ExternalID)
	if err != nil {
		t.Fatalf("Lookup after reopen: %v", err)
	}
	if got.ID != in.ID {
		t.Errorf("data lost across reopen: got ID %d want %d", got.ID, in.ID)
	}
	if got.Text != in.Text {
		t.Errorf("text mismatch across reopen: got %q want %q", got.Text, in.Text)
	}

	// A third open should also be a no-op.
	if err := s2.Close(); err != nil {
		t.Fatalf("Close s2: %v", err)
	}
	s3 := openStoreBAt(t, dir)
	defer s3.Close()
	var v3 int
	if err := s3.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v3); err != nil {
		t.Fatalf("read user_version third open: %v", err)
	}
	if v3 != v1 {
		t.Errorf("user_version drifted on third open: got %d want %d", v3, v1)
	}
}

// ---------------------------------------------------------------------
// Migration 005 (query_log / query_results) — SR-1.1.
//
// These are schema-level assertions on the raw DB handle: no typed
// query-log API exists yet (Task 2), so every check runs through
// s.DB() with raw SQL. They cover fresh-migrate table presence and
// user_version, upgrade-from-004 + reopen idempotence, the exact
// column sets, the SRD-pinned constraints (UNIQUE request_id, NOT NULL
// surface, refused default 0), the query_results index, FK enforcement
// on query_log_id, and the deliberate absence of an item_id FK.
// ---------------------------------------------------------------------

// latestMigrationVersion returns the highest embedded migration version,
// so assertions on user_version track the migration set rather than a
// hard-coded literal that drifts when a later migration lands.
func latestMigrationVersion(t *testing.T) int {
	t.Helper()
	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	if len(ms) == 0 {
		t.Fatalf("no embedded migrations found")
	}
	max := 0
	for _, m := range ms {
		if m.version > max {
			max = m.version
		}
	}
	return max
}

// rawOpenMigratedTo opens a raw *sql.DB at the store's on-disk path using
// the same driver + pragmas store.Open applies, then drives the
// in-package migration loader/applier to advance the schema up to (and
// including) stopVersion, leaving user_version pinned there. It exists so
// the upgrade test can materialize a pre-005 database without hand-writing
// v1–v4 SQL. The returned handle is closed on cleanup.
func rawOpenMigratedTo(t *testing.T, dir string, stopVersion int) *sql.DB {
	t.Helper()
	dbPath := config.DBPath(dir)
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Set("_txlock", "immediate")
	db, err := sql.Open(DriverName, "file:"+dbPath+"?"+q.Encode())
	if err != nil {
		t.Fatalf("raw sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].version < ms[j].version })
	ctx := context.Background()
	for _, m := range ms {
		if m.version > stopVersion {
			break
		}
		if err := applyMigration(ctx, db, m); err != nil {
			t.Fatalf("applyMigration %03d: %v", m.version, err)
		}
	}
	return db
}

// tableExists reports whether a table with the given name is present in
// sqlite_master.
func tableExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var got string
	err := db.QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type='table' AND name=?`, name,
	).Scan(&got)
	switch {
	case err == sql.ErrNoRows:
		return false
	case err != nil:
		t.Fatalf("sqlite_master lookup for %q: %v", name, err)
	}
	return got == name
}

// columnNames returns the column names of a table via PRAGMA
// table_info, sorted for order-independent comparison.
func columnNames(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		t.Fatalf("PRAGMA table_info(%s): %v", table, err)
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var (
			cid        int
			name, typ  string
			notNull    int
			dflt       sql.NullString
			primaryKey int
		)
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &primaryKey); err != nil {
			t.Fatalf("scan table_info(%s): %v", table, err)
		}
		cols = append(cols, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate table_info(%s): %v", table, err)
	}
	sort.Strings(cols)
	return cols
}

// insertQueryLog inserts a minimal query_log row (only the NOT NULL
// columns without defaults) and returns its assigned id.
func insertQueryLog(t *testing.T, db *sql.DB, requestID, surface string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(),
		`INSERT INTO query_log (request_id, timestamp, surface) VALUES (?, ?, ?)`,
		requestID, int64(1_700_000_000), surface)
	if err != nil {
		t.Fatalf("insert query_log (%s): %v", requestID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	return id
}

// TestSchema005_FreshMigrateCreatesTables covers fresh migrate: opening
// a store on an empty dir yields both query_log and query_results and
// leaves user_version at the latest embedded migration version.
func TestSchema005_FreshMigrateCreatesTables(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	for _, tbl := range []string{"query_log", "query_results"} {
		if !tableExists(t, s.DB(), tbl) {
			t.Errorf("expected table %q to exist after fresh migrate", tbl)
		}
	}

	var v int
	if err := s.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if want := latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema005_UpgradeFrom004ThenReopen covers the upgrade path: a store
// migrated only through 004 lacks the 005 tables; opening it via
// store.Open advances it to 005 (tables appear, user_version bumps), and
// a subsequent reopen is a no-op with previously written query_log data
// intact — mirroring TestSchema_MigrationIdempotent.
func TestSchema005_UpgradeFrom004ThenReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Materialize a v4 database (pre-005) via the in-package loader.
	pre := rawOpenMigratedTo(t, dir, 4)
	var vPre int
	if err := pre.QueryRowContext(ctx, "PRAGMA user_version").Scan(&vPre); err != nil {
		t.Fatalf("read user_version at v4: %v", err)
	}
	if vPre != 4 {
		t.Fatalf("precondition: expected user_version 4, got %d", vPre)
	}
	if tableExists(t, pre, "query_log") || tableExists(t, pre, "query_results") {
		t.Fatalf("precondition: 005 tables must not exist at v4")
	}
	if err := pre.Close(); err != nil {
		t.Fatalf("close pre-005 db: %v", err)
	}

	// Open via store.Open — this runs the 004→005 upgrade.
	s1 := openStoreBAt(t, dir)
	for _, tbl := range []string{"query_log", "query_results"} {
		if !tableExists(t, s1.DB(), tbl) {
			t.Errorf("expected table %q after upgrade to 005", tbl)
		}
	}
	want := latestMigrationVersion(t)
	var v1 int
	if err := s1.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v1); err != nil {
		t.Fatalf("read user_version after upgrade: %v", err)
	}
	if v1 != want {
		t.Errorf("user_version after upgrade: got %d want %d", v1, want)
	}

	// Write a query_log row, then close.
	logID := insertQueryLog(t, s1.DB(), "req-upgrade-1", "cli")
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	// Reopen: no-op, user_version stable, data intact.
	s2 := openStoreBAt(t, dir)
	defer s2.Close()
	var v2 int
	if err := s2.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v2); err != nil {
		t.Fatalf("read user_version after reopen: %v", err)
	}
	if v2 != v1 {
		t.Errorf("user_version changed across reopen: got %d want %d", v2, v1)
	}
	var gotReq string
	if err := s2.DB().QueryRowContext(ctx,
		`SELECT request_id FROM query_log WHERE id = ?`, logID,
	).Scan(&gotReq); err != nil {
		t.Fatalf("query_log row lost across reopen: %v", err)
	}
	if gotReq != "req-upgrade-1" {
		t.Errorf("request_id mismatch across reopen: got %q want %q", gotReq, "req-upgrade-1")
	}
}

// TestSchema005_QueryLogColumns asserts the exact SR-1.1 column-name set
// on query_log. Type affinities are intentionally not asserted beyond the
// pinned constraints checked in the sibling tests.
func TestSchema005_QueryLogColumns(t *testing.T) {
	s := openStoreB(t)
	want := []string{
		"filters_json", "half_life_days", "has_more", "id", "intent",
		"k", "latency_ms", "mode", "refusal_reason", "refused",
		"request_id", "result_count", "surface", "text", "timestamp",
	}
	sort.Strings(want)
	got := columnNames(t, s.DB(), "query_log")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("query_log columns mismatch\n got:  %v\n want: %v", got, want)
	}
}

// TestSchema005_QueryResultsColumns asserts the exact column-name set on
// query_results.
func TestSchema005_QueryResultsColumns(t *testing.T) {
	s := openStoreB(t)
	want := []string{"item_id", "query_log_id", "rank", "score"}
	got := columnNames(t, s.DB(), "query_results")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("query_results columns mismatch\n got:  %v\n want: %v", got, want)
	}
}

// TestSchema005_QueryLogConstraints covers the SRD-pinned constraints on
// query_log: UNIQUE(request_id), NOT NULL surface, and refused DEFAULT 0.
func TestSchema005_QueryLogConstraints(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()
	db := s.DB()

	// UNIQUE request_id: a duplicate insert fails.
	id := insertQueryLog(t, db, "req-uniq", "cli")
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_log (request_id, timestamp, surface) VALUES (?, ?, ?)`,
		"req-uniq", int64(1_700_000_001), "mcp"); err == nil {
		t.Errorf("expected UNIQUE(request_id) violation on duplicate insert, got nil")
	}

	// NOT NULL surface: a NULL surface insert fails.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_log (request_id, timestamp, surface) VALUES (?, ?, ?)`,
		"req-nullsurface", int64(1_700_000_002), nil); err == nil {
		t.Errorf("expected NOT NULL(surface) violation on NULL insert, got nil")
	}

	// refused DEFAULT 0: an insert that omits refused reads back as 0.
	var refused int
	if err := db.QueryRowContext(ctx,
		`SELECT refused FROM query_log WHERE id = ?`, id,
	).Scan(&refused); err != nil {
		t.Fatalf("read refused default: %v", err)
	}
	if refused != 0 {
		t.Errorf("refused default: got %d want 0", refused)
	}
}

// TestSchema005_QueryResultsIndex asserts the query_results(query_log_id)
// index is present via sqlite_master introspection.
func TestSchema005_QueryResultsIndex(t *testing.T) {
	s := openStoreB(t)
	var name string
	err := s.DB().QueryRowContext(context.Background(),
		`SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='query_results' AND name='query_results_by_log'`,
	).Scan(&name)
	if err == sql.ErrNoRows {
		t.Fatalf("expected index query_results_by_log on query_results, none found")
	}
	if err != nil {
		t.Fatalf("index lookup: %v", err)
	}
	if name != "query_results_by_log" {
		t.Errorf("index name: got %q want %q", name, "query_results_by_log")
	}
}

// TestSchema005_QueryLogIDForeignKeyEnforced covers the enforced FK:
// inserting a query_results row referencing a nonexistent query_log id
// fails, while referencing a real row succeeds.
func TestSchema005_QueryLogIDForeignKeyEnforced(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()
	db := s.DB()

	// Dangling query_log_id: FK violation.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, ?, ?, ?)`,
		999999, 1, 1, 0.5); err == nil {
		t.Errorf("expected FK violation for dangling query_log_id, got nil")
	}

	// Real query_log_id: succeeds.
	logID := insertQueryLog(t, db, "req-fk-ok", "cli")
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, ?, ?, ?)`,
		logID, 1, 1, 0.5); err != nil {
		t.Errorf("insert query_results with valid query_log_id: %v", err)
	}
}

// TestSchema005_ItemIDHasNoForeignKey covers the deliberately-unenforced
// item_id reference: a query_results row whose item_id matches no items
// row inserts successfully, and deleting a real item does not cascade to
// or invalidate an existing query_results row that referenced it.
func TestSchema005_ItemIDHasNoForeignKey(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()
	db := s.DB()

	logID := insertQueryLog(t, db, "req-noitemfk", "cli")

	// Dangling item_id (no such items row) inserts fine.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, ?, ?, ?)`,
		logID, 1, 424242, 0.9); err != nil {
		t.Errorf("insert query_results with dangling item_id should succeed: %v", err)
	}

	// Insert a real item, reference it, then delete it. The query_results
	// row must survive (no cascade, no FK failure on delete).
	item, err := s.InsertItem(ctx, makeItemB("ext-noitemfk-1", "referenced"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, ?, ?, ?)`,
		logID, 2, item.ID, 0.8); err != nil {
		t.Fatalf("insert query_results referencing real item: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM items WHERE id = ?`, item.ID); err != nil {
		t.Fatalf("delete referenced item (should not be blocked by FK): %v", err)
	}

	var count int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM query_results WHERE query_log_id = ? AND item_id = ?`,
		logID, item.ID,
	).Scan(&count); err != nil {
		t.Fatalf("count surviving query_results: %v", err)
	}
	if count != 1 {
		t.Errorf("query_results row did not survive item deletion (no-cascade): got %d rows want 1", count)
	}
}

// ---------------------------------------------------------------------
// Migration 006 (invocation_log) — SR-1.1.
//
// Schema-level assertions on the raw DB handle mirroring the Schema005
// group: fresh-migrate table presence + user_version, upgrade-from-005 +
// reopen idempotence, the exact SR-1.1 column set (with an explicit
// assertion that no request_id column exists), and the deliberate absence
// of foreign keys. Behavioral write-path assertions (InsertInvocationLog,
// cap eviction) live in invocationlog_test.go, not here.
// ---------------------------------------------------------------------

// insertInvocationLog inserts a minimal invocation_log row (the NOT NULL
// columns) directly via raw SQL and returns its assigned id. Used by the
// upgrade test to prove data survives a reopen; behavioral coverage of the
// production write path lives in invocationlog_test.go.
func insertInvocationLog(t *testing.T, db *sql.DB, surface, errorText string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(),
		`INSERT INTO invocation_log (timestamp, surface, rejection_class, raw_input, error_text) VALUES (?, ?, ?, ?, ?)`,
		int64(1_700_000_000), surface, "cli_parse", "[]", errorText)
	if err != nil {
		t.Fatalf("insert invocation_log (%s): %v", errorText, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	return id
}

// TestSchema006_FreshMigrateCreatesTable covers fresh migrate: opening a
// store on an empty dir yields invocation_log and leaves user_version at
// the latest embedded migration version.
func TestSchema006_FreshMigrateCreatesTable(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	if !tableExists(t, s.DB(), "invocation_log") {
		t.Errorf("expected table %q to exist after fresh migrate", "invocation_log")
	}

	var v int
	if err := s.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if want := latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema006_UpgradeFrom005ThenReopen covers the upgrade path: a store
// migrated only through 005 lacks invocation_log; opening it via
// store.Open advances it to 006 (table appears, user_version bumps), and a
// subsequent reopen is a no-op with previously written invocation_log data
// intact — mirroring TestSchema005_UpgradeFrom004ThenReopen.
func TestSchema006_UpgradeFrom005ThenReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Materialize a v5 database (pre-006) via the in-package loader.
	pre := rawOpenMigratedTo(t, dir, 5)
	var vPre int
	if err := pre.QueryRowContext(ctx, "PRAGMA user_version").Scan(&vPre); err != nil {
		t.Fatalf("read user_version at v5: %v", err)
	}
	if vPre != 5 {
		t.Fatalf("precondition: expected user_version 5, got %d", vPre)
	}
	if tableExists(t, pre, "invocation_log") {
		t.Fatalf("precondition: invocation_log must not exist at v5")
	}
	if err := pre.Close(); err != nil {
		t.Fatalf("close pre-006 db: %v", err)
	}

	// Open via store.Open — this runs the 005→006 upgrade.
	s1 := openStoreBAt(t, dir)
	if !tableExists(t, s1.DB(), "invocation_log") {
		t.Errorf("expected table %q after upgrade to 006", "invocation_log")
	}
	want := latestMigrationVersion(t)
	var v1 int
	if err := s1.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v1); err != nil {
		t.Fatalf("read user_version after upgrade: %v", err)
	}
	if v1 != want {
		t.Errorf("user_version after upgrade: got %d want %d", v1, want)
	}

	// Write an invocation_log row, then close.
	logID := insertInvocationLog(t, s1.DB(), "cli", "boom-upgrade")
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	// Reopen: no-op, user_version stable, data intact.
	s2 := openStoreBAt(t, dir)
	defer s2.Close()
	var v2 int
	if err := s2.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v2); err != nil {
		t.Fatalf("read user_version after reopen: %v", err)
	}
	if v2 != v1 {
		t.Errorf("user_version changed across reopen: got %d want %d", v2, v1)
	}
	var gotErr string
	if err := s2.DB().QueryRowContext(ctx,
		`SELECT error_text FROM invocation_log WHERE id = ?`, logID,
	).Scan(&gotErr); err != nil {
		t.Fatalf("invocation_log row lost across reopen: %v", err)
	}
	if gotErr != "boom-upgrade" {
		t.Errorf("error_text mismatch across reopen: got %q want %q", gotErr, "boom-upgrade")
	}
}

// TestSchema006_InvocationLogColumns asserts the exact SR-1.1 column-name
// set on invocation_log — the seven names and nothing else — and includes
// an explicit assertion that no request_id column exists (the table is
// separate from query_log by construction: a rejected invocation never
// minted a request_id).
func TestSchema006_InvocationLogColumns(t *testing.T) {
	s := openStoreB(t)
	want := []string{
		"error_text", "id", "raw_input", "rejection_class",
		"surface", "timestamp", "tool_name",
	}
	sort.Strings(want)
	got := columnNames(t, s.DB(), "invocation_log")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("invocation_log columns mismatch\n got:  %v\n want: %v", got, want)
	}

	// Explicit deliberate-absence assertion: no request_id column.
	for _, c := range got {
		if c == "request_id" {
			t.Errorf("invocation_log must not have a request_id column; a rejected invocation never minted one")
		}
	}
}

// TestSchema006_InvocationLogHasNoForeignKey covers the
// deliberately-unenforced references: invocation_log carries no foreign
// keys, so PRAGMA foreign_key_list reports none. Mirrors
// TestSchema005_ItemIDHasNoForeignKey's intent (deliberate absence of a
// reference) at the schema level.
func TestSchema006_InvocationLogHasNoForeignKey(t *testing.T) {
	s := openStoreB(t)
	rows, err := s.DB().QueryContext(context.Background(),
		"PRAGMA foreign_key_list(invocation_log)")
	if err != nil {
		t.Fatalf("PRAGMA foreign_key_list(invocation_log): %v", err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Errorf("invocation_log must have no foreign keys; a rejected invocation references nothing")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate foreign_key_list: %v", err)
	}
}
