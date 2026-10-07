package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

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

// TestSchema_MigrationAnotherConnectionAppliedIsSkipped covers two
// processes opening a new database at once (b.2az): both read
// user_version before either migrated, so each goes on to apply every
// migration, one after the other under the write lock. The second
// connection's apply of a migration the first already applied must
// skip it: no error on the tables it created, no change to the schema,
// and user_version left at the latest version, not set back.
func TestSchema_MigrationAnotherConnectionAppliedIsSkipped(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	latest := latestMigrationVersion(t)
	first := rawOpenMigratedTo(t, dir, latest)
	second := rawOpenMigratedTo(t, dir, 0)
	schema := func() [][]any {
		return csDumpRows(t, first, "SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
	}
	before := schema()

	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	for _, m := range ms {
		if err := applyMigration(ctx, second, m); err != nil {
			t.Fatalf("applyMigration %03d after another connection applied it: %v", m.version, err)
		}
		if v := csUserVersion(t, second); v != latest {
			t.Fatalf("user_version after applying %03d again = %d, want %d", m.version, v, latest)
		}
	}
	if after := schema(); !reflect.DeepEqual(after, before) {
		t.Fatalf("schema changed by applying the applied migrations again")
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
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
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

// ---------------------------------------------------------------------
// Migrations 007 (posters, accrued names, observation sequence) and 008
// (conversations, ingest state, connector item data, memberships,
// snapshot state, connector health) — SR-2.1, SR-2.2, SR-2.3.
//
// Schema-level assertions on the raw DB handle: pinned digests of
// 001-006, fresh-migrate tables/columns/indexes/triggers, the forward
// migration of a version-6 (237ea59) and a pre-latch (version 8)
// database with every pre-existing row and schema object intact, and
// every uniqueness, CHECK, foreign
// key and trigger the 007/008 headers list as schema-enforced. The
// application-enforced rules those headers list are not asserted here.
//
// Values are schema-local placeholders (package store cannot import
// testkit, and none of these equals a testkit deny-set literal).
// ---------------------------------------------------------------------

const (
	csInstance      = "work"
	csInstanceOther = "home"
	csPosterNative  = "U0SCHEMA01"
	csConvNative    = "C0SCHEMA01"
	csPoster        = csInstance + ":" + csPosterNative
	csPoster2       = csInstance + ":U0SCHEMA02"
	csConv          = csInstance + ":" + csConvNative
	csConv2         = csInstance + ":C0SCHEMA02"
)

// csPinnedDigests are the SHA-256 digests of migrations 001-006 at
// 237ea59. SR-2.1: these files stay byte-unchanged forever.
var csPinnedDigests = map[string]string{
	"001_initial.sql":         "b899c0a444e6b6efc2e766527cd4ae123e3d514dbff0f9eac8f116aab4e84a43",
	"002_embeddings.sql":      "39ad5fd69400af26bf5ec7440b58e5a6263f4f3a3eae2008ac07d44156d9194f",
	"003_chunks.sql":          "41b87c2c0f5f7766f9987f45ddaada67abfc73eecc2b2ea48932e27a86ae3218",
	"004_pending_summary.sql": "b8661b35c02612fe35dd05c42ee6e5d74a7791163e1e75e0c75a1d18c164a94f",
	"005_query_log.sql":       "914bfa8c1e28523c9c49499ef62165491ac9e38095aa120dd6e6eee1c7a8c380",
	"006_invocation_log.sql":  "b7dc8d2b5183cb2717e34c4ac29355b91c2f704b74276dd871ba235085615919",
}

// csPreexistingTables lists every non-shadow table a version-6 database
// holds. The forward-migration test fails if the v6 schema has a table
// missing from this list, so a seeded row exists in every one.
var csPreexistingTables = []string{
	"annotations", "chunks", "embeddings", "invocation_log", "items",
	"pending_work", "query_log", "query_results", "search_fts",
	"service_metadata",
}

// csConnectorTables maps every table 007 and 008 add to its documented
// column set (sorted).
var csConnectorTables = map[string][]string{
	"posters":                   {"current_name", "gone", "id", "instance", "is_bot", "native_id"},
	"poster_names":              {"first_seen", "first_seen_seq", "id", "last_seen", "last_seen_seq", "lookup_form", "name", "poster_id"},
	"observation_sequence":      {"id", "last_value"},
	"conversations":             {"current_name", "included", "instance", "kind", "native_id", "ref"},
	"conversation_ingest_state": {"backfill_complete", "conversation_ref", "cursor", "fetched_count", "last_error_class", "last_successful_sync_at"},
	"connector_items":           {"author_name", "item_id", "raw_text_hash"},
	"memberships":               {"conversation_ref", "first_seen", "instance", "is_current", "last_seen", "poster_id"},
	"membership_snapshots":      {"complete", "conversation_ref", "last_attempt_at", "last_attempt_ok", "last_error_class", "last_successful_at"},
	"connector_health":          {"error_detail", "instance", "last_full_poster_refresh_at", "last_successful_cycle_at", "state"},
}

// csExec runs one statement and fails the test on error.
func csExec(t *testing.T, db *sql.DB, query string, args ...any) sql.Result {
	t.Helper()
	res, err := db.ExecContext(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return res
}

// csUserVersion reads PRAGMA user_version.
func csUserVersion(t *testing.T, db *sql.DB) int {
	t.Helper()
	var v int
	if err := db.QueryRowContext(context.Background(), "PRAGMA user_version").Scan(&v); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	return v
}

// csDumpRows returns every row of query as a slice of column values.
func csDumpRows(t *testing.T, db *sql.DB, query string) [][]any {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns of %s: %v", query, err)
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan %s: %v", query, err)
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate %s: %v", query, err)
	}
	return out
}

// csSnapshot captures every row (with its rowid) of the given tables,
// the sqlite_sequence counters, and each sqlite_master entry keyed by
// type and name, including its root page: a rebuilt table gets a new
// root page even when its SQL text is unchanged.
type csSnapshot struct {
	rows     map[string][][]any
	sequence map[string]any
	master   map[string][]any
}

func csTakeSnapshot(t *testing.T, db *sql.DB, tables []string) csSnapshot {
	t.Helper()
	s := csSnapshot{rows: map[string][][]any{}, sequence: map[string]any{}, master: map[string][]any{}}
	for _, tbl := range tables {
		q := "SELECT rowid, * FROM " + tbl + " ORDER BY rowid"
		if tbl == "embeddings" {
			// vec0 with a TEXT primary key exposes no rowid column;
			// its internal rowids live in the embeddings_rowids shadow.
			q = "SELECT * FROM embeddings ORDER BY row_key"
			s.rows["embeddings_rowids"] = csDumpRows(t, db, "SELECT rowid, * FROM embeddings_rowids ORDER BY rowid")
		}
		s.rows[tbl] = csDumpRows(t, db, q)
	}
	for _, r := range csDumpRows(t, db, "SELECT name, seq FROM sqlite_sequence") {
		s.sequence[r[0].(string)] = r[1]
	}
	for _, r := range csDumpRows(t, db, "SELECT type, name, tbl_name, rootpage, sql FROM sqlite_master") {
		s.master[r[0].(string)+" "+r[1].(string)] = r
	}
	return s
}

// csAssertPreserved fails unless every row, sequence counter and schema
// object in before is present and identical in after.
func csAssertPreserved(t *testing.T, before, after csSnapshot) {
	t.Helper()
	for tbl, want := range before.rows {
		if got := after.rows[tbl]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s rows changed\n got:  %v\n want: %v", tbl, got, want)
		}
	}
	for name, want := range before.sequence {
		if got, ok := after.sequence[name]; !ok || !reflect.DeepEqual(got, want) {
			t.Errorf("sqlite_sequence[%s] changed: got %v want %v", name, got, want)
		}
	}
	for key, want := range before.master {
		if got, ok := after.master[key]; !ok || !reflect.DeepEqual(got, want) {
			t.Errorf("schema object %q changed or rebuilt\n got:  %v\n want: %v", key, got, want)
		}
	}
}

// csSeedVersion6 writes at least one row into every pre-existing table
// of a version-6 database through raw SQL (the typed APIs may assume a
// later schema).
func csSeedVersion6(t *testing.T, db *sql.DB) {
	t.Helper()
	var itemIDs []int64
	for i, text := range []string{"forward migration first", "forward migration second", "forward migration third"} {
		res := csExec(t, db,
			`INSERT INTO items (source, external_id, scope, timestamp, author, source_ref, text, metadata_json)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			"unit-test", fmt.Sprintf("ext-fwd-%d", i), "chan-a", int64(1_700_000_000+i), "alice",
			"https://example.test/fwd", text, `{"k":"v"}`)
		id, err := res.LastInsertId()
		if err != nil {
			t.Fatalf("LastInsertId: %v", err)
		}
		itemIDs = append(itemIDs, id)
		csExec(t, db, `INSERT INTO search_fts (rowid, text, kind, ref_id) VALUES (?, ?, 'item', ?)`, id, text, id)
	}
	// Delete the last item so sqlite_sequence runs ahead of max(id).
	last := itemIDs[len(itemIDs)-1]
	csExec(t, db, `DELETE FROM search_fts WHERE rowid = ?`, last)
	csExec(t, db, `DELETE FROM items WHERE id = ?`, last)

	res := csExec(t, db,
		`INSERT INTO chunks (constituent_item_ids, source, scope, topic_summary, chunk_text, ts_start, ts_end)
		 VALUES (?, 'unit-test', 'chan-a', 'a summary', 'chunk body', ?, ?)`,
		fmt.Sprintf("[%d,%d]", itemIDs[0], itemIDs[1]), int64(1_700_000_000), int64(1_700_000_001))
	chunkID, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	csExec(t, db, `INSERT INTO search_fts (rowid, text, kind, ref_id) VALUES (?, 'chunk body', 'chunk', ?)`, -chunkID, chunkID)

	blob, err := sqlitevec.SerializeFloat32(mkVec(3, 1))
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	csExec(t, db,
		`INSERT INTO embeddings (row_key, source, scope, kind, model_id, embedding) VALUES (?, 'unit-test', 'chan-a', 'item', ?, ?)`,
		fmt.Sprintf("item:%d:fwd-model", itemIDs[0]), "fwd-model", blob)
	csExec(t, db, `UPDATE service_metadata SET value = 'fwd-model' WHERE key = 'active_embedding_model_id'`)

	csExec(t, db, `INSERT INTO annotations (item_id, kind, key, value, attached_at) VALUES (?, 'tag', 'fwd-tag', NULL, ?)`,
		itemIDs[0], int64(1_700_000_100))
	csExec(t, db, `INSERT INTO annotations (item_id, kind, key, value, attached_at) VALUES (?, 'kv', 'fwd-key', 'fwd-value', ?)`,
		itemIDs[1], int64(1_700_000_101))
	csExec(t, db, `INSERT INTO pending_work (kind, payload_json, enqueued_at, status) VALUES ('summary', '{"chunk_id":1}', ?, 'pending')`,
		int64(1_700_000_200))

	logID := insertQueryLog(t, db, "req-forward-1", "cli")
	csExec(t, db, `INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, 1, ?, 0.75)`, logID, itemIDs[0])
	insertInvocationLog(t, db, "mcp", "boom-forward")
}

// TestSchema_Migrations001To006MatchPinnedDigests proves migrations
// 001-006 are byte-identical to 237ea59 and that no other embedded
// file claims a version at or below 6.
func TestSchema_Migrations001To006MatchPinnedDigests(t *testing.T) {
	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	seen := map[string]bool{}
	for _, m := range ms {
		if m.version > 6 {
			continue
		}
		want, ok := csPinnedDigests[m.name]
		if !ok {
			t.Errorf("unexpected migration %q at version %d (001-006 are frozen)", m.name, m.version)
			continue
		}
		seen[m.name] = true
		sum := sha256.Sum256([]byte(m.sql))
		if got := hex.EncodeToString(sum[:]); got != want {
			t.Errorf("%s changed: sha256 %s, pinned %s", m.name, got, want)
		}
	}
	for name := range csPinnedDigests {
		if !seen[name] {
			t.Errorf("pinned migration %s is missing from the embedded set", name)
		}
	}
}

// csAssertObjects fails unless each named table has exactly its
// documented columns and each named index and trigger exists.
func csAssertObjects(t *testing.T, db *sql.DB, tables []string, indexes, triggers []string) {
	t.Helper()
	for _, tbl := range tables {
		if !tableExists(t, db, tbl) {
			t.Errorf("expected table %q", tbl)
			continue
		}
		if got, want := columnNames(t, db, tbl), csConnectorTables[tbl]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s columns mismatch\n got:  %v\n want: %v", tbl, got, want)
		}
	}
	for typ, names := range map[string][]string{"index": indexes, "trigger": triggers} {
		for _, name := range names {
			var n int
			if err := db.QueryRowContext(context.Background(),
				`SELECT COUNT(*) FROM sqlite_master WHERE type = ? AND name = ?`, typ, name,
			).Scan(&n); err != nil {
				t.Fatalf("sqlite_master lookup for %s %q: %v", typ, name, err)
			}
			if n != 1 {
				t.Errorf("expected %s %q", typ, name)
			}
		}
	}
}

// TestSchema007_FreshMigrate covers 007 on a fresh database: tables,
// exact columns, indexes, triggers, the seeded sequence row and the
// latest user_version.
func TestSchema007_FreshMigrate(t *testing.T) {
	s := openStoreB(t)
	db := s.DB()
	csAssertObjects(t, db,
		[]string{"posters", "poster_names", "observation_sequence"},
		[]string{"posters_by_instance", "poster_names_by_poster_seq", "poster_names_by_lookup_form"},
		[]string{"posters_identity_immutable", "poster_names_append_only",
			"observation_sequence_monotonic", "observation_sequence_no_delete"})

	got := csDumpRows(t, db, `SELECT id, last_value FROM observation_sequence`)
	if want := [][]any{{int64(1), int64(0)}}; !reflect.DeepEqual(got, want) {
		t.Errorf("observation_sequence seed: got %v want %v", got, want)
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema008_FreshMigrate covers 008 on a fresh database: tables,
// exact columns, the membership index and the latest user_version.
func TestSchema008_FreshMigrate(t *testing.T) {
	s := openStoreB(t)
	db := s.DB()
	csAssertObjects(t, db,
		[]string{"conversations", "conversation_ingest_state", "connector_items",
			"memberships", "membership_snapshots", "connector_health"},
		[]string{"memberships_by_poster"}, nil)
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// csTableNames returns the database's tables, sorted, without SQLite's
// own and the vec0/FTS5 shadow tables.
func csTableNames(t *testing.T, db *sql.DB) []string {
	t.Helper()
	var names []string
	for _, r := range csDumpRows(t, db, `SELECT name FROM sqlite_master WHERE type = 'table'
		AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'embeddings_%' AND name NOT LIKE 'search_fts_%' ORDER BY name`) {
		names = append(names, r[0].(string))
	}
	return names
}

// csPreLatchVersion is the last version before 009 added the
// enforcement latch.
const csPreLatchVersion = latchSchemaVersion - 1

// csPreLatchTables lists every non-shadow table a pre-latch database
// holds: the version-6 tables and those 007 and 008 add.
func csPreLatchTables() []string {
	tables := append([]string(nil), csPreexistingTables...)
	for tbl := range csConnectorTables {
		tables = append(tables, tbl)
	}
	sort.Strings(tables)
	return tables
}

// csSeedPreLatch writes at least one row into every table of a
// pre-latch database through raw SQL.
func csSeedPreLatch(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedVersion6(t, db)
	csSeedConnectorRows(t, db)
}

// csAssertLatchUnset fails unless the enforcement latch table holds no
// row and the store reads the latch as unset.
func csAssertLatchUnset(t *testing.T, s *Store) {
	t.Helper()
	if n := roCount(t, s.DB(), csLatchTable); n != 0 {
		t.Errorf("%s holds %d rows, want 0", csLatchTable, n)
	}
	got, err := s.EnforcementLatch(context.Background())
	if err != nil || got != (EnforcementLatch{}) {
		t.Errorf("EnforcementLatch = (%+v, %v), want unset and no error", got, err)
	}
}

// TestSchema_ForwardMigration covers SR-2.1 and SR-13.2: a version-6
// (237ea59) database, a pre-latch (version 8) database, a database
// before the thread-key index (version 10), one before the thread
// state (version 11), one before request accounting (version 12) and
// one before the list warning (version 13), each with a row in every
// table it holds, open
// through Open and reach the latest version with exactly a fresh
// database's tables, every row, rowid, AUTOINCREMENT counter and schema
// object intact (no table rebuilt; at version 11 the thread-key index
// too), and the enforcement latch as it was: unset when the database
// predates it, its row kept when set. A reopen is a no-op.
func TestSchema_ForwardMigration(t *testing.T) {
	latest := latestMigrationVersion(t)
	freshTables := csTableNames(t, openStoreB(t).DB())
	cases := []struct {
		name    string
		version int
		tables  []string // every non-shadow table at version
		seed    func(t *testing.T, db *sql.DB)
		latch   bool // the seed sets the enforcement latch
	}{
		{"237ea59 database (version 6)", 6, csPreexistingTables, csSeedVersion6, false},
		{"pre-latch database (version 8)", csPreLatchVersion, csPreLatchTables(), csSeedPreLatch, false},
		{"pre-thread-key-index database (version 10)", cs011Version - 1, csPreThreadTables(), csSeedPreThread, true},
		{"pre-thread-state database (version 11)", cs011Version, csPreThreadTables(), csSeedPreThread, true},
		{"pre-request-accounting database (version 12)", cs013Version - 1, csPreAccountingTables(), csSeedPreAccounting, true},
		{"pre-list-warning database (version 13)", cs014Version - 1, csPreListWarningTables(), csSeedPreListWarning, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pre := rawOpenMigratedTo(t, dir, tc.version)
			if v := csUserVersion(t, pre); v != tc.version {
				t.Fatalf("precondition: user_version %d, want %d", v, tc.version)
			}
			if got := csTableNames(t, pre); !reflect.DeepEqual(got, tc.tables) {
				t.Fatalf("precondition: version-%d tables %v, test seeds %v", tc.version, got, tc.tables)
			}
			tc.seed(t, pre)
			before := csTakeSnapshot(t, pre, tc.tables)
			for _, tbl := range tc.tables {
				if len(before.rows[tbl]) == 0 {
					t.Fatalf("precondition: seeded no row in %s", tbl)
				}
			}
			if err := pre.Close(); err != nil {
				t.Fatalf("close version-%d db: %v", tc.version, err)
			}

			s1 := openStoreBAt(t, dir)
			if v := csUserVersion(t, s1.DB()); v != latest {
				t.Errorf("user_version after forward migration: got %d want %d", v, latest)
			}
			if got := csTableNames(t, s1.DB()); !reflect.DeepEqual(got, freshTables) {
				t.Errorf("tables after forward migration %v, a fresh database has %v", got, freshTables)
			}
			migrated := csTakeSnapshot(t, s1.DB(), freshTables)
			csAssertPreserved(t, before, migrated)
			if !tc.latch {
				csAssertLatchUnset(t, s1)
			}
			if err := s1.Close(); err != nil {
				t.Fatalf("Close s1: %v", err)
			}

			s2 := openStoreBAt(t, dir)
			defer s2.Close()
			reopened := csTakeSnapshot(t, s2.DB(), freshTables)
			if !reflect.DeepEqual(reopened, migrated) {
				t.Errorf("reopen changed the database\n got:  %+v\n want: %+v", reopened, migrated)
			}
			if v := csUserVersion(t, s2.DB()); v != latest {
				t.Errorf("user_version after reopen: got %d want %d", v, latest)
			}
		})
	}
}

// csSeedConnectorRows writes one row into every 007/008 table and
// returns the connector item's items.id.
func csSeedConnectorRows(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	csExec(t, db, `INSERT INTO posters (id, instance, native_id) VALUES (?, ?, ?)`, csPoster, csInstance, csPosterNative)
	csExec(t, db, `INSERT INTO poster_names (poster_id, name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq)
		VALUES (?, 'Alice', 'alice', 100, 200, 1, 2)`, csPoster)
	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind, included) VALUES (?, ?, ?, 'public_channel', 1)`,
		csConv, csInstance, csConvNative)
	csExec(t, db, `INSERT INTO conversation_ingest_state (conversation_ref) VALUES (?)`, csConv)
	res := csExec(t, db, `INSERT INTO items (source, external_id, scope, timestamp, author, text)
		VALUES (?, 'C0SCHEMA01:1', ?, 1700000000, ?, 'connector text')`, csInstance, csConvNative, csPoster)
	itemID, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	csExec(t, db, `INSERT INTO connector_items (item_id, raw_text_hash, author_name) VALUES (?, 'abc123', 'Alice')`, itemID)
	csExec(t, db, `INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
		VALUES (?, ?, ?, 100, 200, 1)`, csInstance, csConv, csPoster)
	csExec(t, db, `INSERT INTO membership_snapshots (conversation_ref, last_successful_at, complete, last_attempt_at, last_attempt_ok)
		VALUES (?, 100, 1, 100, 1)`, csConv)
	csExec(t, db, `INSERT INTO connector_health (instance, state) VALUES (?, 'ok')`, csInstance)
	return itemID
}

// csCase is one statement run against the seeded connector rows inside
// a transaction that is always rolled back, so cases never interact.
// An empty want means the statement must succeed; otherwise its error
// must contain want.
type csCase struct {
	name string
	stmt string
	args []any
	want string
}

func csRunCases(t *testing.T, db *sql.DB, cases []csCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, tc.stmt, tc.args...)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("expected success, got %v", err)
			case tc.want != "" && err == nil:
				t.Fatalf("expected an error containing %q, got success", tc.want)
			case tc.want != "" && !strings.Contains(err.Error(), tc.want):
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

// csSeededStore opens a fresh store with one row in every 007/008
// table and returns its handle and the connector item's id.
func csSeededStore(t *testing.T) (*sql.DB, int64) {
	t.Helper()
	s := openStoreB(t)
	return s.DB(), csSeedConnectorRows(t, s.DB())
}

// TestSchema007_UniquenessConstraints covers the schema-enforced
// uniqueness of poster IDs and of accrued names per (poster, name),
// compared bytewise so case variants coexist.
func TestSchema007_UniquenessConstraints(t *testing.T) {
	db, _ := csSeededStore(t)
	insertName := `INSERT INTO poster_names (poster_id, name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq)
		VALUES (?, ?, 'alice', 300, 300, 5, 5)`
	csRunCases(t, db, []csCase{
		{"duplicate poster ID", `INSERT INTO posters (id, instance, native_id) VALUES (?, ?, ?)`,
			[]any{csPoster, csInstance, csPosterNative}, "UNIQUE constraint failed: posters.id"},
		{"same native ID in another instance coexists", `INSERT INTO posters (id, instance, native_id) VALUES (?, ?, ?)`,
			[]any{csInstanceOther + ":" + csPosterNative, csInstanceOther, csPosterNative}, ""},
		{"duplicate (poster, name)", insertName, []any{csPoster, "Alice"},
			"UNIQUE constraint failed: poster_names.poster_id, poster_names.name"},
		{"case variant of a name coexists", insertName, []any{csPoster, "alice"}, ""},
		{"name with a combining accent coexists (no normalization in SQL)", insertName, []any{csPoster, "Alice\u0301"}, ""},
	})
}

// TestSchema008_UniquenessConstraints covers one conversation per
// (instance, native ID), one membership per (instance, conversation,
// poster), and one ingest-state, snapshot, per-item and health row per
// key.
func TestSchema008_UniquenessConstraints(t *testing.T) {
	db, itemID := csSeededStore(t)
	csExec(t, db, `INSERT INTO posters (id, instance, native_id) VALUES (?, ?, 'U0SCHEMA02')`, csPoster2, csInstance)
	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, 'C0SCHEMA02', 'dm')`, csConv2, csInstance)
	insertMembership := `INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
		VALUES (?, ?, ?, 300, 300, 0)`
	csRunCases(t, db, []csCase{
		{"duplicate conversation", `INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, ?, 'dm')`,
			[]any{csConv, csInstance, csConvNative}, "UNIQUE constraint failed: conversations."},
		{"same native conversation ID in another instance coexists",
			`INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, ?, 'dm')`,
			[]any{csInstanceOther + ":" + csConvNative, csInstanceOther, csConvNative}, ""},
		{"duplicate membership", insertMembership, []any{csInstance, csConv, csPoster},
			"UNIQUE constraint failed: memberships.conversation_ref, memberships.poster_id"},
		{"same poster in another conversation coexists", insertMembership, []any{csInstance, csConv2, csPoster}, ""},
		{"another poster in the same conversation coexists", insertMembership, []any{csInstance, csConv, csPoster2}, ""},
		{"second ingest-state row for a conversation", `INSERT INTO conversation_ingest_state (conversation_ref) VALUES (?)`,
			[]any{csConv}, "UNIQUE constraint failed: conversation_ingest_state.conversation_ref"},
		{"second snapshot row for a conversation",
			`INSERT INTO membership_snapshots (conversation_ref, last_attempt_at, last_attempt_ok) VALUES (?, 300, 1)`,
			[]any{csConv}, "UNIQUE constraint failed: membership_snapshots.conversation_ref"},
		{"second per-item row for an item", `INSERT INTO connector_items (item_id, raw_text_hash) VALUES (?, 'def456')`,
			[]any{itemID}, "UNIQUE constraint failed: connector_items.item_id"},
		{"second health row for an instance", `INSERT INTO connector_health (instance, state) VALUES (?, 'backfilling')`,
			[]any{csInstance}, "UNIQUE constraint failed: connector_health.instance"},
	})
}

// TestSchema007_ChecksAndTriggers covers every CHECK, NOT NULL, foreign
// key and trigger 007's header lists as schema-enforced, each with the
// accepted counterpart where one exists.
func TestSchema007_ChecksAndTriggers(t *testing.T) {
	db, _ := csSeededStore(t)
	insertPoster := `INSERT INTO posters (id, instance, native_id, is_bot, gone, current_name) VALUES (?, ?, ?, ?, ?, ?)`
	insertName := `INSERT INTO poster_names (poster_id, name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq)
		VALUES (?, ?, ?, 300, 300, ?, ?)`
	const immutable = "posters: id, instance and native_id are immutable"
	const appendOnly = "poster_names: an entry only ever gets a later last-seen time and sequence number"
	const monotonic = "observation_sequence: the value only ever increases"
	csRunCases(t, db, []csCase{
		// posters
		{"poster with unknown flags and name", insertPoster, []any{csPoster2, csInstance, "U0SCHEMA02", nil, nil, nil}, ""},
		{"poster with known flags and name", insertPoster, []any{csPoster2, csInstance, "U0SCHEMA02", 1, 0, "Bob"}, ""},
		{"poster ID not instance:native", insertPoster, []any{csPoster2, csInstance, csPosterNative, nil, nil, nil}, "CHECK constraint failed"},
		{"poster with empty instance", insertPoster, []any{":U0SCHEMA02", "", "U0SCHEMA02", nil, nil, nil}, "CHECK constraint failed"},
		{"poster with empty native ID", insertPoster, []any{csInstance + ":", csInstance, "", nil, nil, nil}, "CHECK constraint failed"},
		{"poster is_bot outside 0/1", insertPoster, []any{csPoster2, csInstance, "U0SCHEMA02", 2, nil, nil}, "CHECK constraint failed"},
		{"poster gone outside 0/1", insertPoster, []any{csPoster2, csInstance, "U0SCHEMA02", nil, -1, nil}, "CHECK constraint failed"},
		{"poster with empty current name", insertPoster, []any{csPoster2, csInstance, "U0SCHEMA02", nil, nil, ""}, "CHECK constraint failed"},
		{"poster flags and current name update", `UPDATE posters SET is_bot = 0, gone = 1, current_name = 'Alice' WHERE id = ?`,
			[]any{csPoster}, ""},
		{"poster re-keyed consistently", `UPDATE posters SET id = ?, native_id = 'U0SCHEMA02' WHERE id = ?`,
			[]any{csPoster2, csPoster}, immutable},
		{"poster moved to another instance", `UPDATE posters SET id = ?, instance = ? WHERE id = ?`,
			[]any{csInstanceOther + ":" + csPosterNative, csInstanceOther, csPoster}, immutable},
		{"poster with names deleted", `DELETE FROM posters WHERE id = ?`, []any{csPoster}, "FOREIGN KEY constraint failed"},

		// poster_names
		{"name with empty lookup form", insertName, []any{csPoster, "@", "", 3, 3}, ""},
		{"name for an unknown poster", insertName, []any{csPoster2, "Bob", "bob", 3, 3}, "FOREIGN KEY constraint failed"},
		{"name without a lookup form", insertName, []any{csPoster, "Bob", nil, 3, 3}, "NOT NULL constraint failed: poster_names.lookup_form"},
		{"empty name", insertName, []any{csPoster, "", "", 3, 3}, "CHECK constraint failed"},
		{"last-seen sequence before first-seen", insertName, []any{csPoster, "Bob", "bob", 4, 3}, "CHECK constraint failed"},
		{"name last-seen moves forward", `UPDATE poster_names SET last_seen = 400, last_seen_seq = 9, lookup_form = 'alice2' WHERE poster_id = ?`,
			[]any{csPoster}, ""},
		{"name last-seen sequence unchanged", `UPDATE poster_names SET last_seen = 400 WHERE poster_id = ?`, []any{csPoster}, ""},
		{"name last-seen sequence moves backwards", `UPDATE poster_names SET last_seen_seq = 1 WHERE poster_id = ?`,
			[]any{csPoster}, appendOnly},
		{"name rewritten", `UPDATE poster_names SET name = 'Alicia' WHERE poster_id = ?`, []any{csPoster}, appendOnly},
		{"name first-seen rewritten", `UPDATE poster_names SET first_seen = 50 WHERE poster_id = ?`, []any{csPoster}, appendOnly},
		{"name first-seen sequence rewritten", `UPDATE poster_names SET first_seen_seq = 0 WHERE poster_id = ?`, []any{csPoster}, appendOnly},
		{"name moved to another poster", `UPDATE poster_names SET poster_id = ? WHERE poster_id = ?`,
			[]any{csInstanceOther + ":" + csPosterNative, csPoster}, appendOnly},

		// observation_sequence
		{"sequence advances", `UPDATE observation_sequence SET last_value = last_value + 1`, nil, ""},
		{"sequence unchanged", `UPDATE observation_sequence SET last_value = last_value`, nil, monotonic},
		{"sequence moves backwards", `UPDATE observation_sequence SET last_value = -1`, nil, monotonic},
		{"sequence row re-keyed", `UPDATE observation_sequence SET id = 2, last_value = last_value + 1`, nil, monotonic},
		{"second sequence row", `INSERT INTO observation_sequence (id, last_value) VALUES (2, 0)`, nil, "CHECK constraint failed"},
		{"sequence row deleted", `DELETE FROM observation_sequence`, nil, "observation_sequence: the counter is never deleted"},
	})
}

// TestSchema007_ObservationSequenceDurableAcrossReopen covers SR-7.2's
// durable counter: an advanced value survives close and reopen, and the
// migration does not re-seed it.
func TestSchema007_ObservationSequenceDurableAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s1 := openStoreBAt(t, dir)
	for i := 0; i < 3; i++ {
		csExec(t, s1.DB(), `UPDATE observation_sequence SET last_value = last_value + 1`)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}
	s2 := openStoreBAt(t, dir)
	defer s2.Close()
	got := csDumpRows(t, s2.DB(), `SELECT id, last_value FROM observation_sequence`)
	if want := [][]any{{int64(1), int64(3)}}; !reflect.DeepEqual(got, want) {
		t.Errorf("observation_sequence after reopen: got %v want %v", got, want)
	}
}

// TestSchema008_ChecksAndForeignKeys covers every CHECK, NOT NULL and
// foreign key 008's header lists as schema-enforced, plus the kind and
// error-class columns it deliberately leaves unchecked.
func TestSchema008_ChecksAndForeignKeys(t *testing.T) {
	db, _ := csSeededStore(t)
	insertConv := `INSERT INTO conversations (ref, instance, native_id, current_name, kind, included) VALUES (?, ?, ?, ?, ?, ?)`
	insertState := `INSERT INTO conversation_ingest_state (conversation_ref, backfill_complete, fetched_count) VALUES (?, ?, ?)`
	insertItemData := `INSERT INTO connector_items (item_id, raw_text_hash, author_name) VALUES (?, ?, ?)`
	insertMembership := `INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
		VALUES (?, ?, ?, 300, 300, ?)`
	insertSnapshot := `INSERT INTO membership_snapshots
		(conversation_ref, last_successful_at, complete, last_attempt_at, last_attempt_ok, last_error_class)
		VALUES (?, ?, ?, 300, ?, ?)`
	insertHealth := `INSERT INTO connector_health (instance, state) VALUES (?, ?)`
	// A fresh item with no connector_items row, for the per-item cases.
	res := csExec(t, db, `INSERT INTO items (source, external_id, timestamp, text) VALUES (?, 'C0SCHEMA01:2', 1700000001, 'second')`, csInstance)
	freeItem, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	// A second conversation with no state, snapshot or membership rows.
	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, 'C0SCHEMA02', 'dm')`, csConv2, csInstance)
	otherConv := csInstanceOther + ":" + csConvNative
	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, ?, 'dm')`, otherConv, csInstanceOther, csConvNative)
	// A poster with a membership but no names, for the delete case.
	const csPoster3 = csInstance + ":U0SCHEMA03"
	csExec(t, db, `INSERT INTO posters (id, instance, native_id) VALUES (?, ?, 'U0SCHEMA03')`, csPoster3, csInstance)
	csExec(t, db, `INSERT INTO memberships (instance, conversation_ref, poster_id, first_seen, last_seen, is_current)
		VALUES (?, ?, ?, 100, 100, 1)`, csInstance, csConv, csPoster3)
	csRunCases(t, db, []csCase{
		// conversations
		{"conversation kind is not enum-checked", insertConv, []any{"work:C0SCHEMA03", csInstance, "C0SCHEMA03", nil, "not-a-kind", 0}, ""},
		{"conversation ref not instance:native", insertConv, []any{"work:C0SCHEMA03", csInstance, "C0SCHEMA04", nil, "dm", 0}, "CHECK constraint failed"},
		{"conversation with empty instance", insertConv, []any{":C0SCHEMA03", "", "C0SCHEMA03", nil, "dm", 0}, "CHECK constraint failed"},
		{"conversation with empty native ID", insertConv, []any{csInstance + ":", csInstance, "", nil, "dm", 0}, "CHECK constraint failed"},
		{"conversation with empty current name", insertConv, []any{"work:C0SCHEMA03", csInstance, "C0SCHEMA03", "", "dm", 0}, "CHECK constraint failed"},
		{"conversation without a kind", insertConv, []any{"work:C0SCHEMA03", csInstance, "C0SCHEMA03", nil, nil, 0}, "NOT NULL constraint failed: conversations.kind"},
		{"conversation included outside 0/1", insertConv, []any{"work:C0SCHEMA03", csInstance, "C0SCHEMA03", nil, "dm", 2}, "CHECK constraint failed"},

		// conversation_ingest_state
		{"ingest state for an unknown conversation", insertState, []any{"work:C0SCHEMA09", 0, 0}, "FOREIGN KEY constraint failed"},
		{"backfill flag outside 0/1", insertState, []any{csConv2, 2, 0}, "CHECK constraint failed"},
		{"negative fetched count", insertState, []any{csConv2, 1, -1}, "CHECK constraint failed"},
		{"error class is not enum-checked", `UPDATE conversation_ingest_state SET last_error_class = 'not-a-class' WHERE conversation_ref = ?`,
			[]any{csConv}, ""},

		// connector_items
		{"per-item row for an unknown item", insertItemData, []any{freeItem + 1000, "abc", nil}, "FOREIGN KEY constraint failed"},
		{"empty raw-text hash", insertItemData, []any{freeItem, "", nil}, "CHECK constraint failed"},
		{"empty author name", insertItemData, []any{freeItem, "abc", ""}, "CHECK constraint failed"},
		{"per-item row without author name", insertItemData, []any{freeItem, "abc", nil}, ""},

		// memberships
		{"membership in an unknown conversation", insertMembership, []any{csInstance, "work:C0SCHEMA09", csPoster, 1}, "FOREIGN KEY constraint failed"},
		{"membership of an unknown poster", insertMembership, []any{csInstance, csConv2, csPoster2, 1}, "FOREIGN KEY constraint failed"},
		{"membership conversation in another instance", insertMembership, []any{csInstance, otherConv, csPoster, 1}, "CHECK constraint failed"},
		{"membership instance not the poster's", insertMembership, []any{csInstanceOther, otherConv, csPoster, 1}, "CHECK constraint failed"},
		{"membership with empty instance", insertMembership, []any{"", csConv2, csPoster, 1}, "CHECK constraint failed"},
		{"membership current flag outside 0/1", insertMembership, []any{csInstance, csConv2, csPoster, 2}, "CHECK constraint failed"},
		{"member leaves", `UPDATE memberships SET is_current = 0, last_seen = 300 WHERE poster_id = ?`, []any{csPoster}, ""},
		{"poster with memberships deleted", `DELETE FROM posters WHERE id = ?`, []any{csPoster3}, "FOREIGN KEY constraint failed"},
		{"conversation with state deleted", `DELETE FROM conversations WHERE ref = ?`, []any{csConv}, "FOREIGN KEY constraint failed"},

		// membership_snapshots
		{"snapshot never succeeded, last attempt failed", insertSnapshot, []any{csConv2, nil, nil, 0, "auth"}, ""},
		{"snapshot for an unknown conversation", insertSnapshot, []any{"work:C0SCHEMA09", nil, nil, 0, "auth"}, "FOREIGN KEY constraint failed"},
		{"snapshot success time without completeness", insertSnapshot, []any{csConv2, 100, nil, 1, nil}, "CHECK constraint failed"},
		{"snapshot completeness without success time", insertSnapshot, []any{csConv2, nil, 1, 1, nil}, "CHECK constraint failed"},
		{"snapshot completeness outside 0/1", insertSnapshot, []any{csConv2, 100, 2, 1, nil}, "CHECK constraint failed"},
		{"snapshot attempt flag outside 0/1", insertSnapshot, []any{csConv2, nil, nil, 2, "auth"}, "CHECK constraint failed"},
		{"successful attempt with an error class", insertSnapshot, []any{csConv2, 100, 1, 1, "auth"}, "CHECK constraint failed"},
		{"failed attempt without an error class", insertSnapshot, []any{csConv2, nil, nil, 0, nil}, "CHECK constraint failed"},

		// connector_health
		{"health state is not enum-checked", insertHealth, []any{csInstanceOther, "not-a-state"}, ""},
		{"health with empty instance", insertHealth, []any{"", "ok"}, "CHECK constraint failed"},
		{"health with empty state", insertHealth, []any{csInstanceOther, ""}, "CHECK constraint failed"},
		{"health without a state", insertHealth, []any{csInstanceOther, nil}, "NOT NULL constraint failed: connector_health.state"},
	})
}

// TestSchema008_DefaultsAndItemLifetime covers 008's column defaults
// and SR-4.2's per-item lifetime: deleting an item removes its
// connector_items row (no tombstone) and nothing else.
func TestSchema008_DefaultsAndItemLifetime(t *testing.T) {
	db, itemID := csSeededStore(t)

	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind) VALUES (?, ?, 'C0SCHEMA02', 'dm')`, csConv2, csInstance)
	csExec(t, db, `INSERT INTO conversation_ingest_state (conversation_ref) VALUES (?)`, csConv2)
	var included, backfill, fetched int
	var cursor sql.NullString
	if err := db.QueryRowContext(context.Background(),
		`SELECT c.included, s.backfill_complete, s.fetched_count, s.cursor
		 FROM conversations c JOIN conversation_ingest_state s ON s.conversation_ref = c.ref WHERE c.ref = ?`, csConv2,
	).Scan(&included, &backfill, &fetched, &cursor); err != nil {
		t.Fatalf("read defaults: %v", err)
	}
	if included != 0 || backfill != 0 || fetched != 0 || cursor.Valid {
		t.Errorf("defaults: included=%d backfill_complete=%d fetched_count=%d cursor=%v; want 0, 0, 0, NULL",
			included, backfill, fetched, cursor)
	}

	keep := []string{"posters", "poster_names", "conversations", "conversation_ingest_state",
		"memberships", "membership_snapshots", "connector_health"}
	before := csTakeSnapshot(t, db, keep)
	csExec(t, db, `DELETE FROM items WHERE id = ?`, itemID)
	var n int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM connector_items WHERE item_id = ?`, itemID).Scan(&n); err != nil {
		t.Fatalf("count connector_items: %v", err)
	}
	if n != 0 {
		t.Errorf("connector_items row survived its item's deletion (%d rows)", n)
	}
	after := csTakeSnapshot(t, db, keep)
	for _, tbl := range keep {
		if !reflect.DeepEqual(after.rows[tbl], before.rows[tbl]) {
			t.Errorf("%s changed when an item was deleted\n got:  %v\n want: %v", tbl, after.rows[tbl], before.rows[tbl])
		}
	}
}

// ---------------------------------------------------------------------
// Migration 009 (the enforcement latch) — SR-13.2, SR-2.1, SR-2.2.
//
// The table, its columns and the schema-enforced rules 009's header
// lists, plus the rules it deliberately leaves to the application. The
// forward migration into 009 is TestSchema_ForwardMigration; the
// accessors are latch_test.go.
// ---------------------------------------------------------------------

// csLatchTable is the table 009 adds.
const csLatchTable = "enforcement_latch"

// TestSchema009_FreshMigrate covers 009 on a fresh database: the latch
// table with exactly its documented columns, no row (the latch starts
// unset) and the latest user_version.
func TestSchema009_FreshMigrate(t *testing.T) {
	s := openStoreB(t)
	db := s.DB()
	if !tableExists(t, db, csLatchTable) {
		t.Fatalf("expected table %q after fresh migrate", csLatchTable)
	}
	if got, want := columnNames(t, db, csLatchTable), []string{"id", "set_at"}; !reflect.DeepEqual(got, want) {
		t.Errorf("%s columns mismatch\n got:  %v\n want: %v", csLatchTable, got, want)
	}
	csAssertLatchUnset(t, s)
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema009_Constraints covers the primary key and NOT NULL 009's
// header lists as schema-enforced, and the one-row and never-cleared
// rules it leaves to the application (no CHECK, no trigger).
func TestSchema009_Constraints(t *testing.T) {
	s := openStoreB(t)
	db := s.DB()
	csExec(t, db, `INSERT INTO enforcement_latch (id, set_at) VALUES (1, 100)`)
	insertLatch := `INSERT INTO enforcement_latch (id, set_at) VALUES (?, ?)`
	csRunCases(t, db, []csCase{
		{"second row with the same id", insertLatch, []any{1, 200}, "UNIQUE constraint failed: enforcement_latch.id"},
		{"row without a set time", insertLatch, []any{2, nil}, "NOT NULL constraint failed: enforcement_latch.set_at"},
		{"row with another id is not checked", insertLatch, []any{2, 200}, ""},
		{"set time rewrite is not blocked", `UPDATE enforcement_latch SET set_at = 50`, nil, ""},
		{"latch row delete is not blocked", `DELETE FROM enforcement_latch`, nil, ""},
	})
}

// ---------------------------------------------------------------------
// Migration 010 (the conversation recency index and the per-conversation
// item counts) — SR-20, SR-12.4, SR-2.1.
//
// The index, the table, its columns and the three triggers on a fresh
// database; the schema-enforced primary key, CHECK and NOT NULLs 010's
// header lists; the counts kept equal to the items per (source, scope)
// through inserts, deletes (a forgotten conversation leaves no row), a
// rolled-back write, and updates that move items between scopes and
// sources or to and from no scope; the fill on a forward migration from
// a 237ea59 (version 6), a pre-latch (version 8) and a latch-era
// (version 9) database with items; and a re-run of the migration over
// its own objects (user_version set back, as core's pre-latch fixture
// does) changing nothing. What reads the counts and the index (the
// restricted browse page and total) is visibility_items_test.go.
// ---------------------------------------------------------------------

// The objects 010 adds.
const (
	cs010Index = "items_by_conversation_recency"
	cs010Table = "item_conversation_counts"
)

var cs010Triggers = []string{
	"items_conversation_count_insert",
	"items_conversation_count_delete",
	"items_conversation_count_update",
}

// cs010Counts reads item_conversation_counts as "source/scope" -> n.
func cs010Counts(t *testing.T, db *sql.DB) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, r := range csDumpRows(t, db, `SELECT source, scope, n FROM item_conversation_counts`) {
		out[r[0].(string)+"/"+r[1].(string)] = r[2].(int64)
	}
	return out
}

// cs010ItemCounts is the independent count: the items per (source,
// scope) with a non-NULL scope, as "source/scope" -> n.
func cs010ItemCounts(t *testing.T, db *sql.DB) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, r := range csDumpRows(t, db, `SELECT source, scope, COUNT(*) FROM items WHERE scope IS NOT NULL GROUP BY source, scope`) {
		out[r[0].(string)+"/"+r[1].(string)] = r[2].(int64)
	}
	return out
}

// cs010AssertCounts fails unless the counts table equals the items'
// per-conversation counts, and, when want is non-nil, equals want.
func cs010AssertCounts(t *testing.T, db *sql.DB, want map[string]int64) {
	t.Helper()
	got, items := cs010Counts(t, db), cs010ItemCounts(t, db)
	if !reflect.DeepEqual(got, items) {
		t.Fatalf("%s %v; the items per (source, scope) are %v", cs010Table, got, items)
	}
	if want != nil && !reflect.DeepEqual(got, want) {
		t.Fatalf("%s %v; want %v", cs010Table, got, want)
	}
}

// TestSchema010_FreshMigrate covers 010 on a fresh database: the index on
// items in browse order within a conversation, the counts table with
// exactly its columns and no row, the three triggers on items, and the
// latest user_version.
func TestSchema010_FreshMigrate(t *testing.T) {
	db := openStoreB(t).DB()
	if !tableExists(t, db, cs010Table) {
		t.Fatalf("expected table %q", cs010Table)
	}
	if got, want := columnNames(t, db, cs010Table), []string{"n", "scope", "source"}; !reflect.DeepEqual(got, want) {
		t.Errorf("%s columns %v, want %v", cs010Table, got, want)
	}
	if n := roCount(t, db, cs010Table); n != 0 {
		t.Errorf("%s holds %d rows on a fresh database, want 0", cs010Table, n)
	}

	var on string
	if err := db.QueryRowContext(context.Background(),
		`SELECT tbl_name FROM sqlite_master WHERE type = 'index' AND name = ?`, cs010Index).Scan(&on); err != nil || on != "items" {
		t.Fatalf("index %s: on %q, %v; want an index on items", cs010Index, on, err)
	}
	// Key columns in order, with their sort direction.
	var keys []string
	for _, r := range csDumpRows(t, db, `SELECT name, "desc" FROM pragma_index_xinfo('`+cs010Index+`') WHERE key = 1 ORDER BY seqno`) {
		dir := "ASC"
		if r[1].(int64) == 1 {
			dir = "DESC"
		}
		keys = append(keys, r[0].(string)+" "+dir)
	}
	if want := []string{"source ASC", "scope ASC", "timestamp DESC", "id DESC"}; !reflect.DeepEqual(keys, want) {
		t.Errorf("index %s keys %v, want %v (the browse order within a conversation)", cs010Index, keys, want)
	}

	for _, name := range cs010Triggers {
		var tbl string
		if err := db.QueryRowContext(context.Background(),
			`SELECT tbl_name FROM sqlite_master WHERE type = 'trigger' AND name = ?`, name).Scan(&tbl); err != nil || tbl != "items" {
			t.Errorf("trigger %s: on %q, %v; want a trigger on items", name, tbl, err)
		}
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema010_Constraints covers the primary key, the n > 0 CHECK and
// the NOT NULLs 010's header lists as schema-enforced.
func TestSchema010_Constraints(t *testing.T) {
	s := openStoreB(t)
	if _, err := s.InsertItem(context.Background(), makeItemB("ext-010-constraints", "one")); err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	insert := `INSERT INTO item_conversation_counts (source, scope, n) VALUES (?, ?, ?)`
	csRunCases(t, s.DB(), []csCase{
		{"second row for a conversation", insert, []any{"unit-test", "chan-a", 1},
			"UNIQUE constraint failed: item_conversation_counts.source, item_conversation_counts.scope"},
		{"row for another conversation", insert, []any{"unit-test", "chan-b", 1}, ""},
		{"zero count", insert, []any{"unit-test", "chan-b", 0}, "CHECK constraint failed"},
		{"negative count", insert, []any{"unit-test", "chan-b", -1}, "CHECK constraint failed"},
		{"count decremented to zero", `UPDATE item_conversation_counts SET n = n - 1`, nil, "CHECK constraint failed"},
		{"no source", insert, []any{nil, "chan-b", 1}, "NOT NULL constraint failed: item_conversation_counts.source"},
		{"no scope", insert, []any{"unit-test", nil, 1}, "NOT NULL constraint failed: item_conversation_counts.scope"},
		{"no count", insert, []any{"unit-test", "chan-b", nil}, "NOT NULL constraint failed: item_conversation_counts.n"},
	})
}

// TestSchema010_CountsFollowItemWrites drives items through every write
// the triggers cover and checks, after each step, that the counts equal
// the items per (source, scope) and the expected counts. Inserts use
// InsertItem and deletes PropagateDelete (the store's only item delete);
// no store API moves an item, so moves are raw UPDATEs.
func TestSchema010_CountsFollowItemWrites(t *testing.T) {
	s := openStoreB(t)
	db := s.DB()
	ctx := context.Background()
	const (
		srcA, srcB = "src-010-a", "src-010-b"
		c1, c2, c3 = "conv-010-1", "conv-010-2", "conv-010-3"
	)
	ids := map[string]int64{}
	insert := func(t *testing.T, name, source, scope string) {
		t.Helper()
		it := makeItemB("ext-010-"+name, name)
		it.Source, it.Scope = source, scope
		got, err := s.InsertItem(ctx, it)
		if err != nil {
			t.Fatalf("InsertItem(%s): %v", name, err)
		}
		ids[name] = got.ID
	}
	del := func(t *testing.T, name string) {
		t.Helper()
		if err := s.PropagateDelete(ctx, DeletePropagation{ItemID: ids[name]}); err != nil {
			t.Fatalf("PropagateDelete(%s): %v", name, err)
		}
	}
	key := func(source, scope string) string { return source + "/" + scope }

	steps := []struct {
		name string
		do   func(t *testing.T)
		want map[string]int64
	}{
		{"inserts, one with no scope", func(t *testing.T) {
			for _, r := range [][3]string{
				{"a1-x", srcA, c1}, {"a1-y", srcA, c1}, {"a1-z", srcA, c1},
				{"a2-x", srcA, c2}, {"a2-y", srcA, c2},
				{"b1-x", srcB, c1}, {"b1-y", srcB, c1},
				{"a-none", srcA, ""},
			} {
				insert(t, r[0], r[1], r[2])
			}
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c2): 2, key(srcB, c1): 2}},
		{"a delete decrements", func(t *testing.T) { del(t, "a1-x") },
			map[string]int64{key(srcA, c1): 2, key(srcA, c2): 2, key(srcB, c1): 2}},
		{"a rolled-back insert leaves the counts alone", func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO items (source, external_id, scope, timestamp, text) VALUES (?, 'ext-010-rolled', ?, 1, 'x')`, srcA, c3); err != nil {
				t.Fatalf("insert in tx: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
		}, map[string]int64{key(srcA, c1): 2, key(srcA, c2): 2, key(srcB, c1): 2}},
		{"a move to a new scope", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET scope = ? WHERE id = ?`, c3, ids["a2-x"])
		}, map[string]int64{key(srcA, c1): 2, key(srcA, c2): 1, key(srcA, c3): 1, key(srcB, c1): 2}},
		{"a move to another source, same scope", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET source = ? WHERE id = ?`, srcA, ids["b1-x"])
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c2): 1, key(srcA, c3): 1, key(srcB, c1): 1}},
		{"a move of source and scope at once empties a conversation", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET source = ?, scope = ? WHERE id = ?`, srcB, c1, ids["a2-y"])
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c3): 1, key(srcB, c1): 2}},
		{"a move to no scope", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET scope = NULL WHERE id = ?`, ids["a2-x"])
		}, map[string]int64{key(srcA, c1): 3, key(srcB, c1): 2}},
		{"a move from no scope", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET scope = ? WHERE id = ?`, c2, ids["a-none"])
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c2): 1, key(srcB, c1): 2}},
		{"updates that keep source and scope change nothing", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET text = 'edited', scope = scope, source = source WHERE id = ?`, ids["a1-y"])
			csExec(t, db, `UPDATE items SET timestamp = timestamp + 60`)
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c2): 1, key(srcB, c1): 2}},
		{"one statement moving several items", func(t *testing.T) {
			csExec(t, db, `UPDATE items SET scope = ? WHERE source = ? AND scope = ?`, c3, srcB, c1)
		}, map[string]int64{key(srcA, c1): 3, key(srcA, c2): 1, key(srcB, c3): 2}},
		{"forgetting a conversation leaves no row", func(t *testing.T) {
			idents, err := s.ListItemIdentifiersBySourceScopeWithin(ctx, srcA, c1, Unrestricted())
			if err != nil || len(idents) != 3 {
				t.Fatalf("enumerate (%s, %s): %d items, %v; want 3", srcA, c1, len(idents), err)
			}
			for _, id := range idents {
				if err := s.PropagateDelete(ctx, DeletePropagation{ItemID: id.ID}); err != nil {
					t.Fatalf("PropagateDelete(%d): %v", id.ID, err)
				}
			}
		}, map[string]int64{key(srcA, c2): 1, key(srcB, c3): 2}},
		{"deleting every item empties the table", func(t *testing.T) {
			for _, r := range csDumpRows(t, db, `SELECT id FROM items`) {
				if err := s.PropagateDelete(ctx, DeletePropagation{ItemID: r[0].(int64)}); err != nil {
					t.Fatalf("PropagateDelete(%d): %v", r[0], err)
				}
			}
		}, map[string]int64{}},
	}
	for _, step := range steps {
		step.do(t)
		t.Run(step.name, func(t *testing.T) { cs010AssertCounts(t, db, step.want) })
	}
}

// cs010SeedItems writes items over several conversations through raw
// SQL (the typed APIs may assume a later schema): two sources sharing a
// scope, a scope under one source only, an item with no scope, one with
// an empty-string scope and a deleted item.
func cs010SeedItems(t *testing.T, db *sql.DB) {
	t.Helper()
	rows := []struct{ source, scope string }{
		{"src-010-a", "conv-010-1"}, {"src-010-a", "conv-010-1"}, {"src-010-a", "conv-010-1"},
		{"src-010-a", "conv-010-2"},
		{"src-010-b", "conv-010-1"}, {"src-010-b", "conv-010-1"},
		{"src-010-a", ""},
	}
	for i, r := range rows {
		var scope any = r.scope
		if r.scope == "" {
			scope = nil
		}
		csExec(t, db, `INSERT INTO items (source, external_id, scope, timestamp, text) VALUES (?, ?, ?, ?, 'seeded')`,
			r.source, fmt.Sprintf("ext-010-seed-%d", i), scope, int64(1_700_000_000+i))
	}
	csExec(t, db, `INSERT INTO items (source, external_id, scope, timestamp, text) VALUES ('src-010-b', 'ext-010-seed-blank', '', 1700000100, 'blank')`)
	csExec(t, db, `DELETE FROM items WHERE external_id = 'ext-010-seed-0'`)
}

// TestSchema010_ForwardMigrationFillsCounts covers the fill: a database
// at version 6 (237ea59), 8 (pre-latch) or 9 (latch, before 010) with
// items opens through Open with the counts equal to its items per
// (source, scope), and the triggers keep them equal afterwards.
func TestSchema010_ForwardMigrationFillsCounts(t *testing.T) {
	cases := []struct {
		name    string
		version int
		seed    func(t *testing.T, db *sql.DB)
	}{
		{"237ea59 database (version 6)", 6, csSeedVersion6},
		{"pre-latch database (version 8)", csPreLatchVersion, csSeedPreLatch},
		{"latch-era database (version 9)", latchSchemaVersion, csSeedPreLatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pre := rawOpenMigratedTo(t, dir, tc.version)
			if tableExists(t, pre, cs010Table) {
				t.Fatalf("precondition: version %d already has %s", tc.version, cs010Table)
			}
			tc.seed(t, pre)
			cs010SeedItems(t, pre)
			want := cs010ItemCounts(t, pre)
			if len(want) < 4 {
				t.Fatalf("precondition: seeded only %d conversations: %v", len(want), want)
			}
			if err := pre.Close(); err != nil {
				t.Fatalf("close version-%d db: %v", tc.version, err)
			}

			s := openStoreBAt(t, dir)
			defer s.Close()
			cs010AssertCounts(t, s.DB(), want)

			it := makeItemB("ext-010-after-migration", "after")
			it.Source, it.Scope = "src-010-a", "conv-010-2"
			if _, err := s.InsertItem(context.Background(), it); err != nil {
				t.Fatalf("InsertItem: %v", err)
			}
			want["src-010-a/conv-010-2"]++
			cs010AssertCounts(t, s.DB(), want)
		})
	}
}

// TestSchema010_RerunIsIdempotent covers a re-run of 010 over its own
// objects: a database whose user_version was set back below 10 (as
// core's pre-latch fixture does: 009's table dropped and user_version 8)
// reopens with the same counts, rows and 010 objects (same SQL, not
// rebuilt), and the triggers still count each write once.
func TestSchema010_RerunIsIdempotent(t *testing.T) {
	cases := []struct {
		name   string
		rewind []string
	}{
		{"user_version set back to 9", []string{`PRAGMA user_version = 9`}},
		{"pre-latch rewind (009's table dropped, user_version 8)", []string{`DROP TABLE enforcement_latch`, `PRAGMA user_version = 8`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			s1 := openStoreBAt(t, dir)
			for i, scope := range []string{"chan-a", "chan-a", "chan-b", ""} {
				it := makeItemB(fmt.Sprintf("ext-010-rerun-%d", i), "rerun")
				it.Scope = scope
				if _, err := s1.InsertItem(ctx, it); err != nil {
					t.Fatalf("InsertItem: %v", err)
				}
			}
			for _, stmt := range tc.rewind {
				csExec(t, s1.DB(), stmt)
			}
			before := csTakeSnapshot(t, s1.DB(), []string{"items", cs010Table})
			if err := s1.Close(); err != nil {
				t.Fatalf("Close s1: %v", err)
			}

			s2 := openStoreBAt(t, dir)
			defer s2.Close()
			if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
				t.Fatalf("user_version after the re-run: got %d want %d", v, want)
			}
			after := csTakeSnapshot(t, s2.DB(), []string{"items", cs010Table})
			csAssertPreserved(t, before, after)
			cs010AssertCounts(t, s2.DB(), map[string]int64{"unit-test/chan-a": 2, "unit-test/chan-b": 1})

			if _, err := s2.InsertItem(ctx, makeItemB("ext-010-rerun-after", "after")); err != nil {
				t.Fatalf("InsertItem: %v", err)
			}
			cs010AssertCounts(t, s2.DB(), map[string]int64{"unit-test/chan-a": 3, "unit-test/chan-b": 1})
		})
	}
}

// ---------------------------------------------------------------------
// Migrations 011 (the thread-key index) and 012 (per-root thread state)
// — SR-2.1, SR-2.2, SR-4.5, SR-5.4.
//
// 011: the partial expression index on a fresh database; its build over
// the rows of a version-10 database, including metadata that is not
// JSON; a re-run over its own objects. 012: the table, its columns and
// index on a fresh database; the primary key, foreign key, CHECKs and
// NOT NULLs its header lists as schema-enforced, and the forward-only
// mark it leaves to the application. Both headers' unenforced
// constraints are present. The forward migration from versions 10 and
// 11 with every row intact is TestSchema_ForwardMigration. The plan and
// answers of the thread-key lookups are thread_keys_test.go; the
// thread-state accessors are thread_state_test.go.
// ---------------------------------------------------------------------

// The version and objects 011 and 012 add.
const (
	cs011Version = 11
	cs011Index   = "items_by_thread_key"
	cs012Table   = "connector_thread_state"
	cs012Index   = "connector_thread_state_by_root_time"
)

// csPreThreadTables lists every non-shadow table a version-10 or -11
// database holds: the pre-latch tables and those 009 and 010 add.
func csPreThreadTables() []string {
	tables := append(csPreLatchTables(), csLatchTable, cs010Table)
	sort.Strings(tables)
	return tables
}

// csSeedPreThread writes at least one row into every table of a
// version-10 or -11 database through raw SQL, with cs011SeedItems'
// threaded items (010's triggers fill the counts table).
func csSeedPreThread(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedPreLatch(t, db)
	csExec(t, db, `INSERT INTO enforcement_latch (id, set_at) VALUES (1, 1700000300)`)
	cs011SeedItems(t, db)
}

// cs011Keys are the thread keys cs011SeedItems writes.
const (
	cs011Key      = "1700000400.000100"
	cs011KeyOther = "1700000400.000200"
)

// cs011SeedItems writes connector items through raw SQL into the
// primary conversation: a reply keyed cs011Key, an unthreaded item,
// one whose metadata is not JSON and one whose metadata is a JSON list;
// and a reply keyed cs011KeyOther in another conversation.
func cs011SeedItems(t *testing.T, db *sql.DB) {
	t.Helper()
	keyed := func(key string) string {
		raw, err := json.Marshal(map[string]string{coretype.MetaThreadKey: key})
		if err != nil {
			t.Fatalf("marshal metadata: %v", err)
		}
		return string(raw)
	}
	rows := []struct{ scope, metadata string }{
		{csConvNative, keyed(cs011Key)},
		{csConvNative, `{}`},
		{csConvNative, "not json at all"},
		{csConvNative, `["` + coretype.MetaThreadKey + `"]`},
		{"C0SCHEMA02", keyed(cs011KeyOther)},
	}
	for i, r := range rows {
		csExec(t, db, `INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json) VALUES (?, ?, ?, ?, 'threaded', ?)`,
			csInstance, fmt.Sprintf("%s:%d", r.scope, 1_700_000_400+i), r.scope, int64(1_700_000_400+i), r.metadata)
	}
}

// csIntegrityOK fails unless PRAGMA integrity_check, which compares
// every index entry with its row, reports ok.
func csIntegrityOK(t *testing.T, db *sql.DB) {
	t.Helper()
	if got := csDumpRows(t, db, `PRAGMA integrity_check`); !reflect.DeepEqual(got, [][]any{{"ok"}}) {
		t.Fatalf("integrity_check = %v, want ok", got)
	}
}

// csIndexKeys returns an index's key columns in order; an expression
// key is "<expr>".
func csIndexKeys(t *testing.T, db *sql.DB, index string) []string {
	t.Helper()
	var keys []string
	for _, r := range csDumpRows(t, db, `SELECT cid, name FROM pragma_index_xinfo('`+index+`') WHERE key = 1 ORDER BY seqno`) {
		if r[0].(int64) == -2 {
			keys = append(keys, "<expr>")
			continue
		}
		keys = append(keys, r[1].(string))
	}
	return keys
}

// csIndexOn returns the table an index is on and whether it is
// partial, fataling when the index does not exist.
func csIndexOn(t *testing.T, db *sql.DB, index string) (table string, partial bool) {
	t.Helper()
	if err := db.QueryRowContext(context.Background(),
		`SELECT tbl_name FROM sqlite_master WHERE type = 'index' AND name = ?`, index).Scan(&table); err != nil {
		t.Fatalf("index %s: %v", index, err)
	}
	var p int64
	if err := db.QueryRowContext(context.Background(),
		`SELECT partial FROM pragma_index_list(?) WHERE name = ?`, table, index).Scan(&p); err != nil {
		t.Fatalf("index_list of %s for %s: %v", table, index, err)
	}
	return table, p == 1
}

// TestSchema011_FreshMigrate covers 011 on a fresh database: a partial
// index on items keyed by source, scope and the thread-key expression,
// and the latest user_version.
func TestSchema011_FreshMigrate(t *testing.T) {
	db := openStoreB(t).DB()
	if tbl, partial := csIndexOn(t, db, cs011Index); tbl != "items" || !partial {
		t.Errorf("index %s: on %q, partial %v; want a partial index on items", cs011Index, tbl, partial)
	}
	if got, want := csIndexKeys(t, db, cs011Index), []string{"source", "scope", "<expr>"}; !reflect.DeepEqual(got, want) {
		t.Errorf("index %s keys %v, want %v", cs011Index, got, want)
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema011_ForwardMigrationIndexesExistingRows: a version-10
// database whose items include metadata that is not JSON and a JSON
// list opens through Open (building the index over those rows does not
// fail), the index is consistent with every row, and the thread-key
// lookup finds the pre-existing reply only in its own conversation.
func TestSchema011_ForwardMigrationIndexesExistingRows(t *testing.T) {
	dir := t.TempDir()
	pre := rawOpenMigratedTo(t, dir, cs011Version-1)
	cs011SeedItems(t, pre)
	if err := pre.Close(); err != nil {
		t.Fatalf("close version-10 db: %v", err)
	}

	s := openStoreBAt(t, dir)
	defer s.Close()
	csIntegrityOK(t, s.DB())
	ctx := context.Background()
	for _, tc := range []struct {
		scope, key string
		want       bool
	}{
		{csConvNative, cs011Key, true},
		{csConvNative, cs011KeyOther, false},
		{"C0SCHEMA02", cs011KeyOther, true},
		{"C0SCHEMA02", cs011Key, false},
	} {
		got, err := s.ThreadKeyHasReply(ctx, csInstance, tc.scope, tc.key)
		if err != nil || got != tc.want {
			t.Errorf("ThreadKeyHasReply(%s, %s) = %v, %v; want %v, nil", tc.scope, tc.key, got, err, tc.want)
		}
	}
}

// TestSchema012_FreshMigrate covers 012 on a fresh database: the thread
// state table with exactly its documented columns and no row, its
// foreign key to conversations, its root-time index, and the latest
// user_version.
func TestSchema012_FreshMigrate(t *testing.T) {
	db := openStoreB(t).DB()
	if !tableExists(t, db, cs012Table) {
		t.Fatalf("expected table %q", cs012Table)
	}
	want := []string{"conversation_ref", "latest_reply_id", "latest_reply_ns", "root_at", "root_id"}
	if got := columnNames(t, db, cs012Table); !reflect.DeepEqual(got, want) {
		t.Errorf("%s columns %v, want %v", cs012Table, got, want)
	}
	if n := roCount(t, db, cs012Table); n != 0 {
		t.Errorf("%s holds %d rows on a fresh database, want 0", cs012Table, n)
	}
	fks := csDumpRows(t, db, `SELECT "table", "from", "to" FROM pragma_foreign_key_list('`+cs012Table+`')`)
	if want := [][]any{{"conversations", "conversation_ref", "ref"}}; !reflect.DeepEqual(fks, want) {
		t.Errorf("%s foreign keys %v, want %v", cs012Table, fks, want)
	}
	if tbl, partial := csIndexOn(t, db, cs012Index); tbl != cs012Table || partial {
		t.Errorf("index %s: on %q, partial %v; want a full index on %s", cs012Index, tbl, partial, cs012Table)
	}
	if got, want := csIndexKeys(t, db, cs012Index), []string{"conversation_ref", "root_at"}; !reflect.DeepEqual(got, want) {
		t.Errorf("index %s keys %v, want %v", cs012Index, got, want)
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema012_Constraints covers what 012's header lists as
// schema-enforced (one mark per root, the foreign key to conversations,
// root and reply IDs never empty, every column NOT NULL) and what it
// leaves to the application: a mark moved back, a deleted row and a
// root no item backs are not refused by the schema.
func TestSchema012_Constraints(t *testing.T) {
	db, _ := csSeededStore(t)
	csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind, included) VALUES (?, ?, 'C0SCHEMA02', 'public_channel', 1)`,
		csConv2, csInstance)
	insert := `INSERT INTO connector_thread_state (conversation_ref, root_id, root_at, latest_reply_id, latest_reply_ns) VALUES (?, ?, ?, ?, ?)`
	csExec(t, db, insert, csConv, "1700000000.000100", 1700000000, "1700000060.000100", int64(1700000060000100000))
	notNull := "NOT NULL constraint failed: " + cs012Table + "."
	csRunCases(t, db, []csCase{
		{"second mark for the same root", insert, []any{csConv, "1700000000.000100", 1700000000, "1700000120.000100", 1},
			"UNIQUE constraint failed: connector_thread_state.conversation_ref, connector_thread_state.root_id"},
		{"same root ID in another conversation", insert, []any{csConv2, "1700000000.000100", 1700000000, "1700000120.000100", 1}, ""},
		{"another root in the same conversation", insert, []any{csConv, "1700000001.000100", 1700000001, "1700000120.000100", 1}, ""},
		{"a conversation recall does not know", insert, []any{csInstance + ":C0SCHEMA09", "1700000000.000100", 1700000000, "1700000120.000100", 1},
			"FOREIGN KEY constraint failed"},
		{"empty root ID", insert, []any{csConv, "", 1700000000, "1700000120.000100", 1}, "CHECK constraint failed"},
		{"empty latest reply ID", insert, []any{csConv, "1700000002.000100", 1700000002, "", 1}, "CHECK constraint failed"},
		{"no conversation", insert, []any{nil, "1700000002.000100", 1700000002, "1700000120.000100", 1}, notNull + "conversation_ref"},
		{"no root ID", insert, []any{csConv, nil, 1700000002, "1700000120.000100", 1}, notNull + "root_id"},
		{"no root time", insert, []any{csConv, "1700000002.000100", nil, "1700000120.000100", 1}, notNull + "root_at"},
		{"no latest reply ID", insert, []any{csConv, "1700000002.000100", 1700000002, nil, 1}, notNull + "latest_reply_id"},
		{"no latest reply time", insert, []any{csConv, "1700000002.000100", 1700000002, "1700000120.000100", nil}, notNull + "latest_reply_ns"},
		{"a mark moved back is not refused", `UPDATE connector_thread_state SET latest_reply_ns = latest_reply_ns - 1`, nil, ""},
		{"a row deleted is not refused", `DELETE FROM connector_thread_state`, nil, ""},
		{"a root no item backs is not refused", insert, []any{csConv, "1600000000.000100", 1600000000, "1600000060.000100", 1}, ""},
	})
}

// TestSchema011And012_RerunIsIdempotent covers a re-run of 011 and 012
// over their own objects: a database whose user_version was set back
// below them reopens with every item and thread-state row and both
// migrations' objects unchanged (same SQL, not rebuilt), the index
// consistent and the stored mark read back.
func TestSchema011And012_RerunIsIdempotent(t *testing.T) {
	for _, back := range []int{cs011Version, cs011Version - 1} {
		t.Run(fmt.Sprintf("user_version set back to %d", back), func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			s1 := openStoreBAt(t, dir)
			csSeedConnectorRows(t, s1.DB())
			cs011SeedItems(t, s1.DB())
			mark := ThreadMark{
				ConversationRef: csConv, RootID: "1700000000.000100", RootAt: time.Unix(1_700_000_000, 0).UTC(),
				LatestReplyID: "1700000060.000100", LatestReplyAt: time.Unix(1_700_000_060, 100_000).UTC(),
			}
			if moved, err := s1.AdvanceThreadMark(ctx, mark); err != nil || !moved {
				t.Fatalf("AdvanceThreadMark = %v, %v; want moved", moved, err)
			}
			csExec(t, s1.DB(), fmt.Sprintf(`PRAGMA user_version = %d`, back))
			tables := []string{"items", cs012Table}
			before := csTakeSnapshot(t, s1.DB(), tables)
			if err := s1.Close(); err != nil {
				t.Fatalf("Close s1: %v", err)
			}

			s2 := openStoreBAt(t, dir)
			defer s2.Close()
			if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
				t.Fatalf("user_version after the re-run: got %d want %d", v, want)
			}
			csAssertPreserved(t, before, csTakeSnapshot(t, s2.DB(), tables))
			csIntegrityOK(t, s2.DB())
			got, err := s2.ThreadMarks(ctx, csConv, mark.RootAt, mark.RootAt)
			if err != nil || !reflect.DeepEqual(got, []ThreadMark{mark}) {
				t.Fatalf("ThreadMarks after the re-run = %+v, %v; want [%+v]", got, err, mark)
			}
		})
	}
}

// ---------------------------------------------------------------------
// Migration 013 (request accounting and the rate-limited mark) —
// SR-2.1, SR-2.2, SR-4.3, SR-5.2.
//
// The two tables, their exact columns (no conversation column) and
// primary keys on a fresh database; every CHECK, NOT NULL and key its
// header lists as schema-enforced, and the rules it leaves to the
// application; a re-run over its own objects. The forward migration
// from version 12 with every row intact is TestSchema_ForwardMigration.
// The accounting reads and writes are connector_requests_test.go.
// ---------------------------------------------------------------------

// The version and tables 013 adds.
const (
	cs013Version = 13
	cs013Counts  = "connector_request_counts"
	cs013Limits  = "connector_rate_limits"
)

// cs013Minute is the start of a whole minute, in unix seconds.
const cs013Minute = 1_700_000_040

// csPreAccountingTables lists every non-shadow table a version-12
// database holds.
func csPreAccountingTables() []string {
	tables := append(csPreThreadTables(), cs012Table)
	sort.Strings(tables)
	return tables
}

// csSeedPreAccounting writes at least one row into every table of a
// version-12 database through raw SQL.
func csSeedPreAccounting(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedPreThread(t, db)
	csExec(t, db, `INSERT INTO connector_thread_state (conversation_ref, root_id, root_at, latest_reply_id, latest_reply_ns) VALUES (?, ?, ?, ?, ?)`,
		csConv, "1700000000.000100", 1700000000, "1700000060.000100", int64(1700000060000100000))
}

// TestSchema013_FreshMigrate covers 013 on a fresh database: both tables
// with exactly their documented columns (none names a conversation),
// their primary keys, no foreign key and no row, and the latest
// user_version.
func TestSchema013_FreshMigrate(t *testing.T) {
	db := openStoreB(t).DB()
	cases := []struct {
		table   string
		columns []string
		pk      []string
	}{
		{cs013Counts, []string{"count", "instance", "method", "minute_at"}, []string{"instance", "method", "minute_at"}},
		{cs013Limits, []string{"instance", "limited_since"}, []string{"instance"}},
	}
	for _, tc := range cases {
		if !tableExists(t, db, tc.table) {
			t.Fatalf("expected table %q", tc.table)
		}
		if got := columnNames(t, db, tc.table); !reflect.DeepEqual(got, tc.columns) {
			t.Errorf("%s columns %v, want %v", tc.table, got, tc.columns)
		}
		var pk []string
		for _, r := range csDumpRows(t, db, `SELECT name FROM pragma_table_info('`+tc.table+`') WHERE pk > 0 ORDER BY pk`) {
			pk = append(pk, r[0].(string))
		}
		if !reflect.DeepEqual(pk, tc.pk) {
			t.Errorf("%s primary key %v, want %v", tc.table, pk, tc.pk)
		}
		if fks := csDumpRows(t, db, `SELECT "table" FROM pragma_foreign_key_list('`+tc.table+`')`); len(fks) != 0 {
			t.Errorf("%s foreign keys %v, want none", tc.table, fks)
		}
		if n := roCount(t, db, tc.table); n != 0 {
			t.Errorf("%s holds %d rows on a fresh database, want 0", tc.table, n)
		}
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema013_Constraints covers what 013's header lists as
// schema-enforced (one row per instance, method and minute; one mark
// per instance; instance and method never empty; a whole minute; a
// count of at least 1; every column NOT NULL) and what it leaves to the
// application: a count lowered, a minute before the window and a mark
// for an instance with no health row are not refused by the schema.
func TestSchema013_Constraints(t *testing.T) {
	db := openStoreB(t).DB()
	counts := `INSERT INTO connector_request_counts (instance, method, minute_at, count) VALUES (?, ?, ?, ?)`
	limits := `INSERT INTO connector_rate_limits (instance, limited_since) VALUES (?, ?)`
	csExec(t, db, counts, csInstance, "test.read", cs013Minute, 3)
	csExec(t, db, limits, csInstance, 1700000000)
	countsNotNull := "NOT NULL constraint failed: " + cs013Counts + "."
	limitsNotNull := "NOT NULL constraint failed: " + cs013Limits + "."
	csRunCases(t, db, []csCase{
		{"second row for the same instance, method and minute", counts, []any{csInstance, "test.read", cs013Minute, 1},
			"UNIQUE constraint failed: connector_request_counts.instance, connector_request_counts.method, connector_request_counts.minute_at"},
		{"another method in the same minute", counts, []any{csInstance, "test.list", cs013Minute, 1}, ""},
		{"another instance", counts, []any{csInstanceOther, "test.read", cs013Minute, 1}, ""},
		{"the next minute", counts, []any{csInstance, "test.read", cs013Minute + 60, 1}, ""},
		{"empty instance", counts, []any{"", "test.read", cs013Minute, 1}, "CHECK constraint failed"},
		{"empty method", counts, []any{csInstance, "", cs013Minute, 1}, "CHECK constraint failed"},
		{"a minute that is not whole", counts, []any{csInstance, "test.read", cs013Minute + 1, 1}, "CHECK constraint failed"},
		{"a zero count", counts, []any{csInstance, "test.list", cs013Minute, 0}, "CHECK constraint failed"},
		{"a negative count", counts, []any{csInstance, "test.list", cs013Minute, -1}, "CHECK constraint failed"},
		{"no instance", counts, []any{nil, "test.read", cs013Minute, 1}, countsNotNull + "instance"},
		{"no method", counts, []any{csInstance, nil, cs013Minute, 1}, countsNotNull + "method"},
		{"no minute", counts, []any{csInstance, "test.read", nil, 1}, countsNotNull + "minute_at"},
		{"no count", counts, []any{csInstance, "test.read", cs013Minute + 60, nil}, countsNotNull + "count"},
		{"a count lowered is not refused", `UPDATE connector_request_counts SET count = 1`, nil, ""},
		{"a minute long before the window is not refused", counts, []any{csInstance, "test.read", 60, 1}, ""},
		{"second mark for the same instance", limits, []any{csInstance, 1700000060}, "UNIQUE constraint failed: connector_rate_limits.instance"},
		{"a mark for an instance with no health row is not refused", limits, []any{csInstanceOther, 1700000060}, ""},
		{"empty instance mark", limits, []any{"", 1700000060}, "CHECK constraint failed"},
		{"no instance mark", limits, []any{nil, 1700000060}, limitsNotNull + "instance"},
		{"no start", limits, []any{csInstanceOther, nil}, limitsNotNull + "limited_since"},
	})
}

// TestSchema013_RerunIsIdempotent covers a re-run of 013 over its own
// objects: a database whose user_version was set back to 12 reopens with
// both tables' rows and objects unchanged (same SQL, not rebuilt), and
// the counts and the mark read back.
func TestSchema013_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	minute := time.Unix(cs013Minute, 0).UTC()
	s1 := openStoreBAt(t, dir)
	if err := s1.AddRequestCounts(ctx, csInstance, []RequestCount{{Method: "test.read", Minute: minute, Count: 3}}, time.Time{}); err != nil {
		t.Fatalf("AddRequestCounts: %v", err)
	}
	if err := s1.UpdateConnectorHealth(ctx, csInstance, HealthUpdate{State: "rate_limited", RateLimited: true, At: minute}); err != nil {
		t.Fatalf("UpdateConnectorHealth: %v", err)
	}
	csExec(t, s1.DB(), fmt.Sprintf(`PRAGMA user_version = %d`, cs013Version-1))
	tables := []string{cs013Counts, cs013Limits}
	before := csTakeSnapshot(t, s1.DB(), tables)
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2 := openStoreBAt(t, dir)
	defer s2.Close()
	if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	csAssertPreserved(t, before, csTakeSnapshot(t, s2.DB(), tables))
	got, err := s2.RequestCounts(ctx, csInstance)
	if want := []RequestCount{{Method: "test.read", Minute: minute, Count: 3}}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("RequestCounts after the re-run = %+v, %v; want %+v", got, err, want)
	}
	if h, err := s2.GetConnectorHealth(ctx, csInstance); err != nil || !h.RateLimited {
		t.Fatalf("health after the re-run = %+v, %v; want rate limited", h, err)
	}
}

// TestSchema011To014_HeadersDocumentUnenforcedConstraints: each
// migration's header carries a DELIBERATELY UNENFORCED CONSTRAINT entry
// for every rule the schema leaves to the application.
func TestSchema011To014_HeadersDocumentUnenforcedConstraints(t *testing.T) {
	const marker = "DELIBERATELY UNENFORCED CONSTRAINT:"
	cases := []struct {
		file  string
		rules []string // a phrase of each entry, in header order
	}{
		{"011_thread_key_index.sql", []string{
			"spells the JSON path as the literal '$.thread_key'",
			"never written with INSERT OR REPLACE",
		}},
		{"012_thread_state.sql", []string{
			"a mark only moves forward",
			"a mark never passes a reply that recall has not stored",
			"rows exist only for roots inside the connector's thread-reply horizon",
			"the schema cannot check that against items",
		}},
		{"013_connector_requests.sql", []string{
			"instance (in both tables) is a valid instance name",
			"a row's count only grows",
			"rows older than the 60-minute window are deleted",
			"no column names a conversation, and no request is ever counted per conversation",
			"a connector_rate_limits row is written only with the instance's health",
		}},
		{"014_connector_list_exclusions.sql", []string{
			"instance is a valid instance name",
			"poster_id references no posters row",
			"an instance's rows are written only with its health",
		}},
	}
	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	byName := map[string]string{}
	for _, m := range ms {
		byName[m.name] = m.sql
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			src, ok := byName[tc.file]
			if !ok {
				t.Fatalf("migration %s is not embedded", tc.file)
			}
			// The header as prose: comment markers dropped, lines joined.
			var words []string
			for _, line := range strings.Split(src, "\n") {
				if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "--"); ok {
					words = append(words, strings.Fields(rest)...)
				}
			}
			entries := strings.Split(strings.Join(words, " "), marker)[1:]
			if len(entries) != len(tc.rules) {
				t.Fatalf("%d %q entries, want %d", len(entries), marker, len(tc.rules))
			}
			for i, rule := range tc.rules {
				if !strings.Contains(entries[i], rule) {
					t.Errorf("entry %d does not document %q:\n%s", i+1, rule, entries[i])
				}
			}
		})
	}
}

// ---------------------------------------------------------------------
// Migration 014 (the list warning's posters) — SR-2.1, SR-5.3, SR-14.2,
// SR-14.3.
//
// The table, its exact columns and primary key on a fresh database;
// every CHECK, NOT NULL and key its header lists as schema-enforced, and
// the rules it leaves to the application; a re-run over its own objects.
// The forward migration from version 13 with every row intact is
// TestSchema_ForwardMigration. The health reads and writes are
// connector_list_exclusions_test.go.
// ---------------------------------------------------------------------

// The version and table 014 adds.
const (
	cs014Version = 14
	cs014Table   = "connector_list_exclusions"
)

// csPreListWarningTables lists every non-shadow table a version-13
// database holds.
func csPreListWarningTables() []string {
	tables := append(csPreAccountingTables(), cs013Counts, cs013Limits)
	sort.Strings(tables)
	return tables
}

// csSeedPreListWarning writes at least one row into every table of a
// version-13 database through raw SQL.
func csSeedPreListWarning(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedPreAccounting(t, db)
	csExec(t, db, `INSERT INTO connector_request_counts (instance, method, minute_at, count) VALUES (?, ?, ?, ?)`,
		csInstance, "test.read", cs013Minute, 3)
	csExec(t, db, `INSERT INTO connector_rate_limits (instance, limited_since) VALUES (?, ?)`, csInstance, cs013Minute)
}

// TestSchema014_FreshMigrate covers 014 on a fresh database: the table
// with exactly its documented columns, its primary key, no foreign key
// (to posters or anything else) and no row, and the latest user_version.
func TestSchema014_FreshMigrate(t *testing.T) {
	db := openStoreB(t).DB()
	if !tableExists(t, db, cs014Table) {
		t.Fatalf("expected table %q", cs014Table)
	}
	if got, want := columnNames(t, db, cs014Table), []string{"instance", "poster_id"}; !reflect.DeepEqual(got, want) {
		t.Errorf("%s columns %v, want %v", cs014Table, got, want)
	}
	var pk []string
	for _, r := range csDumpRows(t, db, `SELECT name FROM pragma_table_info('`+cs014Table+`') WHERE pk > 0 ORDER BY pk`) {
		pk = append(pk, r[0].(string))
	}
	if want := []string{"instance", "poster_id"}; !reflect.DeepEqual(pk, want) {
		t.Errorf("%s primary key %v, want %v", cs014Table, pk, want)
	}
	if fks := csDumpRows(t, db, `SELECT "table" FROM pragma_foreign_key_list('`+cs014Table+`')`); len(fks) != 0 {
		t.Errorf("%s foreign keys %v, want none", cs014Table, fks)
	}
	if n := roCount(t, db, cs014Table); n != 0 {
		t.Errorf("%s holds %d rows on a fresh database, want 0", cs014Table, n)
	}
	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// TestSchema014_Constraints covers what 014's header lists as
// schema-enforced (one row per instance and poster ID; instance never
// empty; poster_id starting with the instance name and ':' and having a
// native part; every column NOT NULL) and what it leaves to the
// application: a poster with no posters row, an instance with no health
// row and a malformed native part are not refused by the schema.
func TestSchema014_Constraints(t *testing.T) {
	db := openStoreB(t).DB()
	ins := `INSERT INTO connector_list_exclusions (instance, poster_id) VALUES (?, ?)`
	csExec(t, db, ins, csInstance, csPoster)
	notNull := "NOT NULL constraint failed: " + cs014Table + "."
	const check = "CHECK constraint failed"
	csRunCases(t, db, []csCase{
		{"second row for the same instance and poster", ins, []any{csInstance, csPoster},
			"UNIQUE constraint failed: connector_list_exclusions.instance, connector_list_exclusions.poster_id"},
		{"another poster of the instance", ins, []any{csInstance, csPoster2}, ""},
		{"the same native ID on another instance", ins, []any{csInstanceOther, csInstanceOther + ":" + csPosterNative}, ""},
		{"empty instance", ins, []any{"", ":" + csPosterNative}, check},
		{"another instance's poster ID", ins, []any{csInstance, csInstanceOther + ":" + csPosterNative}, check},
		{"a poster ID of an instance whose name extends it", ins, []any{csInstance, csInstance + "x:" + csPosterNative}, check},
		{"a native ID alone", ins, []any{csInstance, csPosterNative}, check},
		{"no native part", ins, []any{csInstance, csInstance + ":"}, check},
		{"no instance", ins, []any{nil, csPoster2}, notNull + "instance"},
		{"no poster ID", ins, []any{csInstance, nil}, notNull + "poster_id"},
		{"a poster with no posters row is not refused", ins, []any{csInstance, csInstance + ":U0SCHEMA09"}, ""},
		{"an instance with no health row is not refused", ins, []any{csInstanceOther, csInstanceOther + ":U0SCHEMA09"}, ""},
		{"a malformed native part is not refused", ins, []any{csInstance, csInstance + ":U0 SCHEMA09"}, ""},
	})
}

// TestSchema014_RerunIsIdempotent covers a re-run of 014 over its own
// objects: a database whose user_version was set back to 13 reopens
// with the table's rows and objects unchanged, and the warning posters
// read back with the health.
func TestSchema014_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s1 := openStoreBAt(t, dir)
	if err := s1.UpdateConnectorHealth(ctx, csInstance, HealthUpdate{State: "ok", ReplaceListExcluded: true, ListExcluded: []string{csPoster2, csPoster}}); err != nil {
		t.Fatalf("UpdateConnectorHealth: %v", err)
	}
	csExec(t, s1.DB(), fmt.Sprintf(`PRAGMA user_version = %d`, cs014Version-1))
	tables := []string{cs014Table}
	before := csTakeSnapshot(t, s1.DB(), tables)
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2 := openStoreBAt(t, dir)
	defer s2.Close()
	if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	csAssertPreserved(t, before, csTakeSnapshot(t, s2.DB(), tables))
	h, err := s2.GetConnectorHealth(ctx, csInstance)
	if want := []string{csPoster, csPoster2}; err != nil || !reflect.DeepEqual(h.ListExcluded, want) {
		t.Fatalf("health after the re-run = %+v, %v; want posters %v", h, err, want)
	}
}
