package store

// Scope: embedded migrations, historical schema contracts, forward upgrades,
// constraints and durable reruns. Store API behavior has its own test files.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
)

// openSchemaStore opens a Store rooted in t.TempDir() and registers Close()
// on cleanup.
func openSchemaStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// openSchemaStoreAt opens a Store rooted at a caller-supplied directory,
// so tests that need close/reopen can reuse the same state dir.
func openSchemaStoreAt(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	return s
}

// makeSchemaItem constructs a synthetic Item for tests. Distinct external_id
// per call keeps the (source, external_id) UNIQUE constraint out of the
// way when the caller only cares about "some item".
func makeSchemaItem(externalID, text string) coretype.Item {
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

// TestSchema_RequiredFieldsPersist covers every non-optional
// column round-trips through InsertItem + LookupItemByExternalID.
func TestSchema_RequiredFieldsPersist(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	in := makeSchemaItem("ext-req-1", "hello world")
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
	s := openSchemaStore(t)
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
	in := makeSchemaItem("ext-json-1", "meta round trip")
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

// TestSchema_EmptyOptionalFieldsAccepted covers the optional-field edge case: an item
// with no source-specific properties (empty scope/author/source_ref,
// '{}' metadata) is accepted.
func TestSchema_EmptyOptionalFieldsAccepted(t *testing.T) {
	s := openSchemaStore(t)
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
// strictly greater ID than the last (stability / no reuse).
func TestSchema_IDsUniqueAndAutoIncrement(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	seen := make(map[int64]bool)
	var last int64
	for i := 0; i < 5; i++ {
		it, err := s.InsertItem(ctx, makeSchemaItem(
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
// text column keeps the same ID ("ID never changes across edits").
// The store has no UpdateItem API yet; the invariant is at the
// schema level, so we drive raw SQL.
func TestSchema_IDStableAcrossContentUpdate(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	in, err := s.InsertItem(ctx, makeSchemaItem("ext-upd-1", "before"))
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
// one (AUTOINCREMENT contract).
func TestSchema_IDNeverReusedAfterDelete(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	first, err := s.InsertItem(ctx, makeSchemaItem("ext-nr-1", "first"))
	if err != nil {
		t.Fatalf("InsertItem first: %v", err)
	}
	second, err := s.InsertItem(ctx, makeSchemaItem("ext-nr-2", "second"))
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

	third, err := s.InsertItem(ctx, makeSchemaItem("ext-nr-3", "third"))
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
	s := openSchemaStore(t)
	ctx := context.Background()

	if _, err := s.InsertItem(ctx, makeSchemaItem("ext-dup", "one")); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if _, err := s.InsertItem(ctx, makeSchemaItem("ext-dup", "two")); err == nil {
		t.Fatalf("expected UNIQUE(source, external_id) violation, got nil")
	}
}

// TestSchema_MigrationIdempotent verifies that opening the DB a second
// time is a no-op: user_version stable, previously written data still
// present.
func TestSchema_MigrationIdempotent(t *testing.T) {
	dir := t.TempDir()

	s1 := openSchemaStoreAt(t, dir)
	ctx := context.Background()

	var v1 int
	if err := s1.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&v1); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if v1 <= 0 {
		t.Fatalf("expected user_version > 0 after migrate, got %d", v1)
	}

	in, err := s1.InsertItem(ctx, makeSchemaItem("ext-idem-1", "durable"))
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

	s2 := openSchemaStoreAt(t, dir)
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
	s3 := openSchemaStoreAt(t, dir)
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
// processes opening a new database at once: both read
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
// Migration 005 (query_log / query_results).
//
// These are schema-level assertions on the raw DB handle: no typed
// query-log API exists yet, so every check runs through
// s.DB() with raw SQL. They cover fresh-migrate table presence and
// user_version, upgrade-from-004 + reopen idempotence, the exact
// column sets, the specified constraints (UNIQUE request_id, NOT NULL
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
	s := openSchemaStore(t)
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
	s1 := openSchemaStoreAt(t, dir)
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
	s2 := openSchemaStoreAt(t, dir)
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

// TestSchema005_QueryLogColumns asserts the exact column-name set
// on query_log. Type affinities are intentionally not asserted beyond the
// pinned constraints checked in the sibling tests.
func TestSchema005_QueryLogColumns(t *testing.T) {
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
	want := []string{"item_id", "query_log_id", "rank", "score"}
	got := columnNames(t, s.DB(), "query_results")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("query_results columns mismatch\n got:  %v\n want: %v", got, want)
	}
}

// TestSchema005_QueryLogConstraints covers the specified constraints on
// query_log: UNIQUE(request_id), NOT NULL surface, and refused DEFAULT 0.
func TestSchema005_QueryLogConstraints(t *testing.T) {
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	item, err := s.InsertItem(ctx, makeSchemaItem("ext-noitemfk-1", "referenced"))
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
// Migration 006 (invocation_log).
//
// Schema-level assertions on the raw DB handle mirroring the Schema005
// group: fresh-migrate table presence + user_version, upgrade-from-005 +
// reopen idempotence, the exact column set (with an explicit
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
	s := openSchemaStore(t)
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
	s1 := openSchemaStoreAt(t, dir)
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
	s2 := openSchemaStoreAt(t, dir)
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

// TestSchema006_InvocationLogColumns asserts the exact column-name
// set on invocation_log — the seven names and nothing else — and includes
// an explicit assertion that no request_id column exists (the table is
// separate from query_log by construction: a rejected invocation never
// minted a request_id).
func TestSchema006_InvocationLogColumns(t *testing.T) {
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
// snapshot state, connector health).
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
// 237ea59. These files stay byte-unchanged forever.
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

// csQueryer is a *sql.DB or a *sql.Tx.
type csQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// csDumpRows returns every row of query as a slice of column values.
func csDumpRows(t *testing.T, db csQueryer, query string) [][]any {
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
	textKeys := csVec0TextKeys(t, db)
	for _, tbl := range tables {
		q := "SELECT rowid, * FROM " + tbl + " ORDER BY rowid"
		if key, ok := textKeys[tbl]; ok {
			// vec0 with a TEXT primary key (embeddings, topic_vectors)
			// exposes no rowid column; its internal rowids live in the
			// <table>_rowids shadow.
			q = "SELECT * FROM " + tbl + " ORDER BY " + key
			s.rows[tbl+"_rowids"] = csDumpRows(t, db, "SELECT rowid, * FROM "+tbl+"_rowids ORDER BY rowid")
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

// csMigrationVersionProblems returns one problem per duplicate or
// missing version in a list of migration file names, or none when the
// versions run from 1 to the highest with no repeats. It works on file
// names, not loadMigrations' sorted output, so it sees a second file at
// one version, which Migrate would apply one of and silently skip the
// other.
func csMigrationVersionProblems(names []string) []string {
	var problems []string
	byVersion := map[int][]string{}
	highest := 0
	for _, name := range names {
		v, err := parseVersion(name)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		byVersion[v] = append(byVersion[v], name)
		highest = max(highest, v)
	}
	for v := 1; v <= highest; v++ {
		switch files := byVersion[v]; {
		case len(files) == 0:
			problems = append(problems, fmt.Sprintf("version %03d is missing", v))
		case len(files) > 1:
			problems = append(problems, fmt.Sprintf("version %03d is claimed by %s", v, strings.Join(files, ", ")))
		}
	}
	return problems
}

// TestSchema_MigrationVersionsUniqueAndContiguous proves the embedded
// migration files' versions are unique and run from 1 to the highest,
// so two parallel branches that each add a migration at one number
// collide here, not in a database. The table shows the check failing
// on a duplicate and on a gap, naming the files or the missing version.
func TestSchema_MigrationVersionsUniqueAndContiguous(t *testing.T) {
	t.Run("embedded set", func(t *testing.T) {
		entries, err := fs.ReadDir(migrationsFS, "migrations")
		if err != nil {
			t.Fatalf("read embedded migrations: %v", err)
		}
		var names []string
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
				names = append(names, e.Name())
			}
		}
		if len(names) == 0 {
			t.Fatal("no embedded migration files")
		}
		for _, p := range csMigrationVersionProblems(names) {
			t.Error(p)
		}
	})

	cases := []struct {
		name  string
		files []string
		want  []string // one substring per expected problem
	}{
		{"contiguous from 1", []string{"001_a.sql", "002_b.sql", "003_c.sql"}, nil},
		{"duplicate version", []string{"001_a.sql", "002_b.sql", "002_c.sql", "003_d.sql"},
			[]string{"version 002 is claimed by 002_b.sql, 002_c.sql"}},
		{"gap", []string{"001_a.sql", "002_b.sql", "004_d.sql"},
			[]string{"version 003 is missing"}},
		{"does not start at 1", []string{"002_b.sql", "003_c.sql"},
			[]string{"version 001 is missing"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := csMigrationVersionProblems(tc.files)
			if len(got) != len(tc.want) {
				t.Fatalf("problems = %q, want %d matching %q", got, len(tc.want), tc.want)
			}
			for i, w := range tc.want {
				if !strings.Contains(got[i], w) {
					t.Errorf("problem %d = %q, want it to contain %q", i, got[i], w)
				}
			}
		})
	}
}

// csTopicPinnedDigests are the SHA-256 digests of the Topic migrations
// 015 and 016 as merged. These files are never edited once merged: a
// later schema need takes a new forward migration with the next free
// number, never an edit to 015 or 016, and never a change to these
// digests.
var csTopicPinnedDigests = map[string]string{
	"015_topics.sql":          "30e1d481977b28238a866f9cf25d05c363a2b4a9d160940634600feb9f98d25b",
	"016_topic_query_log.sql": "030e5bf3913ce0bc42cdec7fb952685b11da31b8a2f5cc0aa4aa80973ce8e0cb",
}

// csDigestProblems returns one problem per pinned file whose bytes in
// files are missing or hash to a SHA-256 other than its pinned digest,
// naming the file, in file-name order; none when every pinned file
// matches. Files in the set that are not pinned are ignored.
func csDigestProblems(files map[string][]byte, pinned map[string]string) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(pinned)) {
		body, ok := files[name]
		if !ok {
			problems = append(problems, fmt.Sprintf("pinned migration %s is missing from the set", name))
			continue
		}
		sum := sha256.Sum256(body)
		if got := hex.EncodeToString(sum[:]); got != pinned[name] {
			problems = append(problems, fmt.Sprintf("%s changed: sha256 %s, pinned %s", name, got, pinned[name]))
		}
	}
	return problems
}

// TestSchema_Migrations015And016MatchPinnedDigests proves the embedded
// 015 and 016 are byte-identical to their pinned digests, so any edit
// after merge fails the suite: a later schema need takes a new
// migration with the next free number, never an edit. The table shows
// the check on test-only copies: an unchanged copy passes, a one-byte
// change fails naming the file, and a pinned file missing from the set
// fails.
func TestSchema_Migrations015And016MatchPinnedDigests(t *testing.T) {
	embedded := map[string][]byte{}
	for name := range csTopicPinnedDigests {
		body, err := fs.ReadFile(migrationsFS, "migrations/"+name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		embedded[name] = body
	}

	t.Run("embedded set", func(t *testing.T) {
		for _, p := range csDigestProblems(embedded, csTopicPinnedDigests) {
			t.Error(p)
		}
	})

	// copySet returns a test-only copy of the embedded bytes, so a case's
	// change never reaches the embedded files or another case.
	copySet := func() map[string][]byte {
		out := map[string][]byte{}
		for name, body := range embedded {
			out[name] = slices.Clone(body)
		}
		return out
	}
	cases := []struct {
		name   string
		mutate func(files map[string][]byte)
		want   []string // one substring per expected problem
	}{
		{"unchanged copy", func(map[string][]byte) {}, nil},
		{"one byte changed in 015", func(f map[string][]byte) { f["015_topics.sql"][len(f["015_topics.sql"])/2] ^= 0x01 },
			[]string{"015_topics.sql changed"}},
		{"one byte changed in 016", func(f map[string][]byte) { f["016_topic_query_log.sql"][0] ^= 0x01 },
			[]string{"016_topic_query_log.sql changed"}},
		{"pinned file missing", func(f map[string][]byte) { delete(f, "016_topic_query_log.sql") },
			[]string{"pinned migration 016_topic_query_log.sql is missing"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files := copySet()
			tc.mutate(files)
			got := csDigestProblems(files, csTopicPinnedDigests)
			if len(got) != len(tc.want) {
				t.Fatalf("problems = %q, want %d matching %q", got, len(tc.want), tc.want)
			}
			for i, w := range tc.want {
				if !strings.Contains(got[i], w) {
					t.Errorf("problem %d = %q, want it to contain %q", i, got[i], w)
				}
			}
		})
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
// own and the shadow tables of every virtual table (vec0 and FTS5: a
// table named <virtual table>_<suffix>). A shadow table stays covered
// by csSnapshot.master, root page included.
func csTableNames(t *testing.T, db *sql.DB) []string {
	t.Helper()
	var virtual []string
	for _, r := range csDumpRows(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND sql LIKE 'CREATE VIRTUAL TABLE %'`) {
		virtual = append(virtual, r[0].(string)+"_")
	}
	var names []string
	for _, r := range csDumpRows(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY name`) {
		name := r[0].(string)
		if !slices.ContainsFunc(virtual, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
			names = append(names, name)
		}
	}
	return names
}

// csVec0TextKeys maps every vec0 table with a TEXT primary key to that
// key column. Such a table exposes no rowid, so csTakeSnapshot reads it
// by its key.
func csVec0TextKeys(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	keys := map[string]string{}
	for _, r := range csDumpRows(t, db, `SELECT m.name, c.name FROM sqlite_master m, pragma_table_info(m.name) c
		WHERE m.type = 'table' AND m.sql LIKE 'CREATE VIRTUAL TABLE % USING vec0(%' AND c.pk > 0`) {
		keys[r[0].(string)] = r[1].(string)
	}
	return keys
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

// TestSchema_ForwardMigration covers a version-6
// (237ea59) database, a pre-latch (version 8) database, a database
// before the thread-key index (version 10), one before the thread
// state (version 11), one before request accounting (version 12), one
// before the list warning (version 13), one before Topics (version 14)
// and one before the Topic query-log companion table (version 15, every
// 015 table populated), each with a row in every table it holds, open
// through Open and reach the latest version with exactly a fresh
// database's tables, every row, rowid, AUTOINCREMENT counter and schema
// object intact except 022's retired instance request counts and list
// exclusions (no other table rebuilt, query_log included; at version 11
// the thread-key index too; the vec0 tables read by key with their
// rowids shadow), and the enforcement
// latch as it was: unset when the database predates it, its row kept
// when set. A reopen is a no-op.
func TestSchema_ForwardMigration(t *testing.T) {
	latest := latestMigrationVersion(t)
	freshTables := csTableNames(t, openSchemaStore(t).DB())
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
		{"pre-topics database (version 14)", cs015Version - 1, csPreTopicsTables(), csSeedPreTopics, true},
		{"pre-topic-query-log database (version 15)", cs016Version - 1, csPreTopicQueryLogTables(), csSeedPreTopicQueryLog, true},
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

			s1 := openSchemaStoreAt(t, dir)
			if v := csUserVersion(t, s1.DB()); v != latest {
				t.Errorf("user_version after forward migration: got %d want %d", v, latest)
			}
			if got := csTableNames(t, s1.DB()); !reflect.DeepEqual(got, freshTables) {
				t.Errorf("tables after forward migration %v, a fresh database has %v", got, freshTables)
			}
			migrated := csTakeSnapshot(t, s1.DB(), freshTables)
			// 022 deliberately discards 013's counts and 014's exclusions;
			// all other old objects and rows retain the same preservation
			// requirements.
			cs022ExcludeRetiredTables(&before)
			csAssertPreserved(t, before, migrated)
			if !tc.latch {
				csAssertLatchUnset(t, s1)
			}
			if err := s1.Close(); err != nil {
				t.Fatalf("Close s1: %v", err)
			}

			s2 := openSchemaStoreAt(t, dir)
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
	s := openSchemaStore(t)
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

// TestSchema007_ObservationSequenceDurableAcrossReopen covers the durable counter: an advanced value survives close and reopen, and the
// migration does not re-seed it.
func TestSchema007_ObservationSequenceDurableAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s1 := openSchemaStoreAt(t, dir)
	for i := 0; i < 3; i++ {
		csExec(t, s1.DB(), `UPDATE observation_sequence SET last_value = last_value + 1`)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}
	s2 := openSchemaStoreAt(t, dir)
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
// and per-item lifetime: deleting an item removes its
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
// Migration 009 (the enforcement latch).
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
// item counts).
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
	db := openSchemaStore(t).DB()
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
	s := openSchemaStore(t)
	if _, err := s.InsertItem(context.Background(), makeSchemaItem("ext-010-constraints", "one")); err != nil {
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
	s := openSchemaStore(t)
	db := s.DB()
	ctx := context.Background()
	const (
		srcA, srcB = "src-010-a", "src-010-b"
		c1, c2, c3 = "conv-010-1", "conv-010-2", "conv-010-3"
	)
	ids := map[string]int64{}
	insert := func(t *testing.T, name, source, scope string) {
		t.Helper()
		it := makeSchemaItem("ext-010-"+name, name)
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
		{"deleting a conversation's items leaves no row", func(t *testing.T) {
			items, err := s.ListItems(ctx, ListFilter{Source: srcA, Scope: c1})
			if err != nil || len(items) != 3 {
				t.Fatalf("enumerate (%s, %s): %d items, %v; want 3", srcA, c1, len(items), err)
			}
			for _, it := range items {
				if err := s.PropagateDelete(ctx, DeletePropagation{ItemID: it.ID}); err != nil {
					t.Fatalf("PropagateDelete(%d): %v", it.ID, err)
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

			s := openSchemaStoreAt(t, dir)
			defer s.Close()
			cs010AssertCounts(t, s.DB(), want)

			it := makeSchemaItem("ext-010-after-migration", "after")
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
			s1 := openSchemaStoreAt(t, dir)
			for i, scope := range []string{"chan-a", "chan-a", "chan-b", ""} {
				it := makeSchemaItem(fmt.Sprintf("ext-010-rerun-%d", i), "rerun")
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

			s2 := openSchemaStoreAt(t, dir)
			defer s2.Close()
			if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
				t.Fatalf("user_version after the re-run: got %d want %d", v, want)
			}
			after := csTakeSnapshot(t, s2.DB(), []string{"items", cs010Table})
			csAssertPreserved(t, before, after)
			cs010AssertCounts(t, s2.DB(), map[string]int64{"unit-test/chan-a": 2, "unit-test/chan-b": 1})

			if _, err := s2.InsertItem(ctx, makeSchemaItem("ext-010-rerun-after", "after")); err != nil {
				t.Fatalf("InsertItem: %v", err)
			}
			cs010AssertCounts(t, s2.DB(), map[string]int64{"unit-test/chan-a": 3, "unit-test/chan-b": 1})
		})
	}
}

// ---------------------------------------------------------------------
// Migrations 011 (the thread-key index) and 012 (per-root thread state)
//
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
	db := openSchemaStore(t).DB()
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

	s := openSchemaStoreAt(t, dir)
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
	db := openSchemaStore(t).DB()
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
			s1 := openSchemaStoreAt(t, dir)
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

			s2 := openSchemaStoreAt(t, dir)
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
//
// The two tables, their exact columns (no conversation column) and
// primary keys on a fresh database; every CHECK, NOT NULL and key its
// header lists as schema-enforced, and the rules it leaves to the
// application; a re-run over its own objects. The forward migration
// from version 12 with every row intact is TestSchema_ForwardMigration.
// This historical contract stops at 013: 022 retires its count table.
// Current accounting reads and writes are connector_requests_test.go.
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
// their primary keys, no foreign key and no row, and the historical
// user_version.
func TestSchema013_FreshMigrate(t *testing.T) {
	db := rawOpenMigratedTo(t, t.TempDir(), cs013Version)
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
	if v, want := csUserVersion(t, db), cs013Version; v != want {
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
	db := rawOpenMigratedTo(t, t.TempDir(), cs013Version)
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
// both tables' rows and objects unchanged at version 13, before 022's
// deliberate count retirement.
func TestSchema013_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, cs013Version)
	csSeedPreListWarning(t, db)
	tables := csTableNames(t, db)
	before := csTakeSnapshot(t, db, tables)
	csExec(t, db, fmt.Sprintf(`PRAGMA user_version = %d`, cs013Version-1))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = rawOpenMigratedTo(t, dir, cs013Version)
	if v, want := csUserVersion(t, db), cs013Version; v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	after := csTakeSnapshot(t, db, tables)
	csAssertPreserved(t, before, after)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("013 rerun changed schema or rows")
	}
}

// TestSchema011Onward_HeadersDocumentUnenforcedConstraints: the header
// of each migration from 011 onward carries a DELIBERATELY UNENFORCED
// CONSTRAINT entry for every rule the schema leaves to the application,
// exactly those entries, in the listed order.
func TestSchema011Onward_HeadersDocumentUnenforcedConstraints(t *testing.T) {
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
		{"015_topics.sql", []string{
			"a value's bytes are unique among the live values of the Topic it belongs to",
			"is derived, never stored. A value is live exactly when",
			"positions stay unique within the Topic a value belongs to",
			"the usage counters (topics_used, values_used, bytes_used) and every Topic's live_values and live_bytes equal the totals",
			"a merge target is a Topic of the same owner, and no value is ever more than one merge away",
			"a key's, a value's and a stage's owner_id equals the owner_id of every Topic it references",
			"the current Topic model is never on the model list",
			"a value row records a vector (vector_model, vector_key_version) only while that vector exists",
			"the awaiting-purge count is never below the owner's values that are no longer live and still have a vector",
			"hash is one fixed 64-bit function of the bytes alone",
			"vector_key is derived from the value number and the model by one function",
			"each owner's two lexical indexes exist from the creation of its owner record",
			"write these tables: the Topic write operations, the Topic embed worker",
			"every Topic with keys has exactly one key at place 0, its display key",
			"written and folded come from the key pipeline",
			"counters only move forward and hand out unique numbers",
			"A held lease's holder is a stage of the owner in state 'staging'",
			"stage marks name stages of the right kind and owner",
			"charged_failures and failed_retries as defined above; retry_due_ms is the failing attempt's time plus min(2 ^ failed_retries, 30) minutes",
			"pass progress belongs to the note or list it was made for",
		}},
		{"016_topic_query_log.sql", []string{
			"a companion row is written only in the same transaction as its query_log row",
			"operation is a Topic tool name without the recall_ prefix",
			"topic_params_json holds only key, into_key, from_key and aliases, as submitted",
			"message rows have no companion row",
			"query_log rows are never deleted",
		}},
		{"022_connector_credentials.sql", []string{
			"instance and Credential names (duplicate_of included), poster IDs, Tenant IDs, needed scopes and Credential states are validated before writes, without echoing rejected values",
			"report replacement is atomic with the instance's cycle health write",
			"request counts only grow through additive upserts",
			"creating pending and capturing every then-stored conversation in connector_purge_population is one transaction",
			"The Cutover Purge is 008's one exception to never deleting memberships/conversations",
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
// Migration 014 (the list warning's posters).
//
// The table, its exact columns and primary key on a fresh database;
// every CHECK, NOT NULL and key its header lists as schema-enforced, and
// the rules it leaves to the application; a re-run over its own objects.
// The forward migration from version 13 with every row intact is
// TestSchema_ForwardMigration. This historical contract stops at 014:
// 022 retires its table along with the list-warning APIs.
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

// csPreTopicsTables lists every non-shadow table a version-14 database
// holds.
func csPreTopicsTables() []string {
	tables := append(csPreListWarningTables(), cs014Table)
	sort.Strings(tables)
	return tables
}

// csSeedPreTopics writes at least one row into every table of a
// version-14 database through raw SQL.
func csSeedPreTopics(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedPreListWarning(t, db)
	csExec(t, db, `INSERT INTO connector_list_exclusions (instance, poster_id) VALUES (?, ?)`, csInstance, csPoster)
}

// TestSchema014_FreshMigrate covers 014 on a fresh database: the table
// with exactly its documented columns, its primary key, no foreign key
// (to posters or anything else) and no row, and the historical user_version.
func TestSchema014_FreshMigrate(t *testing.T) {
	db := rawOpenMigratedTo(t, t.TempDir(), cs014Version)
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
	if v, want := csUserVersion(t, db), cs014Version; v != want {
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
	db := rawOpenMigratedTo(t, t.TempDir(), cs014Version)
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
// at version 14 with all rows and objects unchanged. Later migrations
// deliberately retire counts and exclusions and rebuild indexes, so they
// run separately.
func TestSchema014_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, cs014Version)
	csSeedPreTopics(t, db)
	csExec(t, db, fmt.Sprintf(`PRAGMA user_version = %d`, cs014Version-1))
	tables := csTableNames(t, db)
	before := csTakeSnapshot(t, db, tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = rawOpenMigratedTo(t, dir, cs014Version)
	if v, want := csUserVersion(t, db), cs014Version; v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	after := csTakeSnapshot(t, db, tables)
	csAssertPreserved(t, before, after)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("014 rerun changed schema or rows")
	}
}

// ---------------------------------------------------------------------
// Migration 015 (the Topic store): vector layout, counters and seed.
//
// Here: the nine objects 015 creates, with exactly their columns, keys,
// foreign keys (none with an action), defaults and indexes, no trigger
// and no row but the seeded records; the Topic vector table's vec0
// layout and shadow tables under recall's WASM SQLite; every constraint
// 015's header lists as schema-enforced, and a not-refused case for
// each unenforced entry rows can exercise; the internal numbers never
// reused; a re-run over 015's own objects. The forward migration from
// version 14 is TestSchema_ForwardMigration, the header entries
// TestSchema011Onward_HeadersDocumentUnenforcedConstraints. Not here:
// which index each access path's query uses (schema_plan_test.go), and
// vec0's internal chunk behaviour (vec_test.go).
//
// Package store cannot import testkit, so testkit-literal
// rule is met through these schema-local placeholders, distinct from
// testkit's Topic and Topic-config fixture literals.
// ---------------------------------------------------------------------

// The version and tables 015 adds.
const (
	cs015Version     = 15
	cs015Owners      = "topic_owners"
	cs015Topics      = "topics"
	cs015Keys        = "topic_keys"
	cs015Values      = "topic_values"
	cs015Stages      = "topic_stages"
	cs015Vectors     = "topic_vectors"
	cs015State       = "topic_embedding_state"
	cs015Spacing     = "topic_batch_spacing"
	cs015KeyVersions = "topic_key_version_counter"
)

// cs015Tables lists every table 015 creates, sorted.
var cs015Tables = []string{
	cs015Spacing, cs015State, cs015KeyVersions, cs015Keys, cs015Owners,
	cs015Stages, cs015Values, cs015Vectors, cs015Topics,
}

// cs015Table is a 015 table's documented shape: its columns (sorted),
// primary key, foreign keys ("from -> table.to", sorted) and the number
// of rows a fresh database holds (its seeded records).
type cs015Table struct {
	columns []string
	pk      []string
	fks     []string
	rows    int
}

var cs015TableShapes = map[string]cs015Table{
	cs015Owners: {
		columns: []string{"awaiting_purge", "bytes_used", "lease_expires_ms", "lease_stage_id", "owner", "owner_id",
			"topic_counter", "topics_used", "values_used"},
		pk:  []string{"owner_id"},
		fks: []string{"lease_stage_id -> topic_stages.stage_id"},
	},
	cs015Topics: {
		columns: []string{"key_version", "live_bytes", "live_values", "merge_offset", "merged_into", "owner_id",
			"position_counter", "state", "topic_id", "topic_number"},
		pk:  []string{"topic_id"},
		fks: []string{"merged_into -> topics.topic_id", "owner_id -> topic_owners.owner_id"},
	},
	cs015Keys: {
		columns: []string{"folded", "key_bytes", "key_id", "owner_id", "place", "topic_id", "written"},
		pk:      []string{"key_id"},
		fks:     []string{"owner_id -> topic_owners.owner_id", "topic_id -> topics.topic_id"},
	},
	cs015Values: {
		columns: []string{"byte_length", "bytes", "charged_failures", "collapsed", "collapsed_by", "failed",
			"failed_retries", "first_outcome_phase", "hash", "latest_attempt_phase", "owner_id", "position",
			"removed", "removed_by", "retry_due_ms", "staged_by", "topic_id", "value_number",
			"vector_key_version", "vector_model"},
		pk: []string{"value_number"},
		fks: []string{"collapsed_by -> topic_stages.stage_id", "owner_id -> topic_owners.owner_id",
			"removed_by -> topic_stages.stage_id", "staged_by -> topic_stages.stage_id", "topic_id -> topics.topic_id"},
	},
	cs015Stages: {
		columns: []string{"from_topic_delta_bytes", "from_topic_delta_values", "from_topic_id", "kind",
			"owner_delta_awaiting_purge", "owner_delta_bytes", "owner_delta_topics", "owner_delta_values", "owner_id",
			"stage_id", "state", "topic_delta_bytes", "topic_delta_values", "topic_id"},
		pk:  []string{"stage_id"},
		fks: []string{"from_topic_id -> topics.topic_id", "owner_id -> topic_owners.owner_id", "topic_id -> topics.topic_id"},
	},
	cs015Vectors: {
		columns: []string{"embedding", "model_id", "owner", "vector_key"},
		pk:      []string{"vector_key"},
	},
	cs015State: {
		columns: []string{"current_model", "deletion_pass_progress", "id", "model_list", "phase", "phase_number",
			"stale_pass_progress", "stale_vector_model", "upgrade_start_number"},
		pk:   []string{"id"},
		rows: 1,
	},
	cs015Spacing:     {columns: []string{"id", "last_end_ms"}, pk: []string{"id"}, rows: 1},
	cs015KeyVersions: {columns: []string{"id", "last_value"}, pk: []string{"id"}, rows: 1},
}

// cs015Index is one index on a 015 table: unique or not, its key
// columns in order and its partial condition ("" for a full index).
// The sqlite_autoindex_* entries are the UNIQUE constraints.
type cs015Index struct {
	table  string
	unique bool
	keys   []string
	where  string
}

// cs015Indexes are the indexes 015's header lists, by name.
var cs015Indexes = map[string]cs015Index{
	"sqlite_autoindex_topic_owners_1": {cs015Owners, true, []string{"owner"}, ""},
	"topic_owners_with_topics":        {cs015Owners, false, []string{"owner"}, "topics_used > 0"},
	"topic_owners_by_lease_expiry":    {cs015Owners, false, []string{"lease_expires_ms"}, "lease_expires_ms IS NOT NULL"},
	"topic_owners_by_lease_stage":     {cs015Owners, false, []string{"lease_stage_id"}, "lease_stage_id IS NOT NULL"},

	"sqlite_autoindex_topics_1":  {cs015Topics, true, []string{"owner_id", "topic_number"}, ""},
	"topics_by_merged_into":      {cs015Topics, false, []string{"merged_into"}, "merged_into IS NOT NULL"},
	"topics_deleted":             {cs015Topics, false, []string{"owner_id"}, "state = 'deleted'"},
	"topics_live_by_key_version": {cs015Topics, true, []string{"key_version"}, "state = 'live'"},

	"sqlite_autoindex_topic_keys_1": {cs015Keys, true, []string{"owner_id", "folded"}, ""},
	"sqlite_autoindex_topic_keys_2": {cs015Keys, true, []string{"topic_id", "place"}, ""},
	"topic_keys_display":            {cs015Keys, false, []string{"owner_id", "folded", "topic_id"}, "place = 0"},

	"sqlite_autoindex_topic_values_1":  {cs015Values, true, []string{"topic_id", "position"}, ""},
	"topic_values_by_hash":             {cs015Values, false, []string{"topic_id", "hash"}, ""},
	"topic_values_by_length":           {cs015Values, false, []string{"topic_id", "byte_length"}, ""},
	"topic_values_by_topic_model":      {cs015Values, false, []string{"topic_id", "vector_model", "vector_key_version", "position"}, ""},
	"topic_values_by_model":            {cs015Values, false, []string{"vector_model", "first_outcome_phase"}, ""},
	"topic_values_by_staging_stage":    {cs015Values, false, []string{"staged_by"}, "staged_by IS NOT NULL"},
	"topic_values_by_removing_stage":   {cs015Values, false, []string{"removed_by"}, "removed_by IS NOT NULL"},
	"topic_values_by_collapsing_stage": {cs015Values, false, []string{"collapsed_by"}, "collapsed_by IS NOT NULL"},
	"topic_values_removed":             {cs015Values, false, []string{"owner_id"}, "removed = 1"},
	"topic_values_collapsed":           {cs015Values, false, []string{"owner_id"}, "collapsed = 1"},
	"topic_values_failed_by_due":       {cs015Values, false, []string{"retry_due_ms"}, "failed = 1"},
	"topic_values_failed_by_owner":     {cs015Values, false, []string{"owner_id"}, "failed = 1"},

	"topic_stages_by_owner_state": {cs015Stages, false, []string{"owner_id", "state"}, ""},
	"topic_stages_finished":       {cs015Stages, false, []string{"state"}, "state <> 'staging'"},
	"topic_stages_by_topic":       {cs015Stages, false, []string{"topic_id"}, "topic_id IS NOT NULL"},
	"topic_stages_by_from_topic":  {cs015Stages, false, []string{"from_topic_id"}, "from_topic_id IS NOT NULL"},
}

// cs015ActualIndexes reads every index on the 015 tables, failing on a
// key column that does not use binary collation (the owner identity and
// folded key compare bytewise).
func cs015ActualIndexes(t *testing.T, db *sql.DB) map[string]cs015Index {
	t.Helper()
	got := map[string]cs015Index{}
	for _, tbl := range cs015Tables {
		if tbl == cs015Vectors {
			continue
		}
		for _, r := range csDumpRows(t, db, `SELECT l.name, l."unique", m.sql FROM pragma_index_list('`+tbl+`') l
			JOIN sqlite_master m ON m.type = 'index' AND m.name = l.name`) {
			name := r[0].(string)
			idx := cs015Index{table: tbl, unique: r[1].(int64) == 1, keys: csIndexKeys(t, db, name)}
			if src, ok := r[2].(string); ok {
				if _, cond, partial := strings.Cut(strings.Join(strings.Fields(src), " "), " WHERE "); partial {
					idx.where = cond
				}
			}
			for _, c := range csDumpRows(t, db, `SELECT name, coll FROM pragma_index_xinfo('`+name+`') WHERE key = 1`) {
				if c[1] != "BINARY" {
					t.Errorf("index %s: column %v collates %v, want BINARY", name, c[0], c[1])
				}
			}
			got[name] = idx
		}
	}
	return got
}

// TestSchema015_FreshMigrate covers 015 on a fresh database: it creates
// exactly cs015Tables, each with exactly its columns, primary key and
// foreign keys (no ON DELETE or ON UPDATE action), no trigger on any of
// them, and no row but the seeded records; exactly the indexes its
// header lists, with their uniqueness, keys, partial conditions and
// binary collation, and an index usable by an equality on every foreign
// key whose parent rows a Topic path deletes; the defaults (the
// awaiting-purge count 0); the seeded embedding-state,
// batch-spacing and key-version records and the value-number counter at
// their starting state; and the latest user_version.
func TestSchema015_FreshMigrate(t *testing.T) {
	dir := t.TempDir()
	at15 := rawOpenMigratedTo(t, dir, cs015Version)
	want := append(csPreTopicsTables(), cs015Tables...)
	sort.Strings(want)
	if got := csTableNames(t, at15); !reflect.DeepEqual(got, want) {
		t.Fatalf("tables at version 15 %v, want version 14's plus 015's %v", got, want)
	}
	if err := at15.Close(); err != nil {
		t.Fatalf("close version-15 db: %v", err)
	}
	s := openSchemaStoreAt(t, dir)
	defer s.Close()
	db := s.DB()
	ctx := context.Background()

	for _, tbl := range cs015Tables {
		t.Run("table "+tbl, func(t *testing.T) {
			shape := cs015TableShapes[tbl]
			if got := columnNames(t, db, tbl); !reflect.DeepEqual(got, shape.columns) {
				t.Errorf("%s columns %v, want %v", tbl, got, shape.columns)
			}
			var pk []string
			for _, r := range csDumpRows(t, db, `SELECT name FROM pragma_table_info('`+tbl+`') WHERE pk > 0 ORDER BY pk`) {
				pk = append(pk, r[0].(string))
			}
			if !reflect.DeepEqual(pk, shape.pk) {
				t.Errorf("%s primary key %v, want %v", tbl, pk, shape.pk)
			}
			var fks []string
			for _, r := range csDumpRows(t, db, `SELECT "from", "table", "to", on_update, on_delete FROM pragma_foreign_key_list('`+tbl+`') ORDER BY "from"`) {
				fks = append(fks, fmt.Sprintf("%s -> %s.%s", r[0], r[1], r[2]))
				if r[3] != "NO ACTION" || r[4] != "NO ACTION" {
					t.Errorf("%s foreign key %s has ON UPDATE %v ON DELETE %v, want no action", tbl, fks[len(fks)-1], r[3], r[4])
				}
			}
			if !reflect.DeepEqual(fks, shape.fks) {
				t.Errorf("%s foreign keys %v, want %v", tbl, fks, shape.fks)
			}
			if n := roCount(t, db, tbl); n != shape.rows {
				t.Errorf("%s holds %d rows on a fresh database, want %d", tbl, n, shape.rows)
			}
		})
	}
	inList := "'" + strings.Join(cs015Tables, "', '") + "'"
	if got := csDumpRows(t, db, `SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger' AND tbl_name IN (`+inList+`)`); len(got) != 0 {
		t.Errorf("triggers on Topic tables %v, want none", got)
	}

	t.Run("indexes", func(t *testing.T) {
		got := cs015ActualIndexes(t, db)
		wantIndexes := maps.Clone(cs015Indexes)
		wantIndexes["topic_values_by_owner_number"] = cs015Index{cs015Values, false, []string{"owner_id", "value_number"}, "failed IN (0, 1)"}
		maps.Copy(wantIndexes, cs019Indexes)
		maps.Copy(wantIndexes, cs020Indexes)
		for name, want := range wantIndexes {
			if g, ok := got[name]; !ok {
				t.Errorf("index %s missing", name)
			} else if !reflect.DeepEqual(g, want) {
				t.Errorf("index %s = %+v, want %+v", name, g, want)
			}
		}
		for name, g := range got {
			if _, ok := wantIndexes[name]; !ok {
				t.Errorf("index %s (%+v) is not in the current migration inventory", name, g)
			}
		}
		// Clean-up deletes Topic and stage records, so each reference
		// to them needs an index an equality on the column alone uses.
		for _, tbl := range cs015Tables {
			for _, fk := range cs015TableShapes[tbl].fks {
				from, parent, _ := strings.Cut(fk, " -> ")
				if strings.HasPrefix(parent, cs015Owners+".") {
					continue // owner records are never deleted
				}
				if !slices.ContainsFunc(slices.Collect(maps.Values(got)), func(i cs015Index) bool {
					return i.table == tbl && i.keys[0] == from && (i.where == "" || i.where == from+" IS NOT NULL")
				}) {
					t.Errorf("foreign key %s.%s: no index an equality on %s alone can use", tbl, fk, from)
				}
			}
		}
	})

	t.Run("defaults", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		exec := func(q string, args ...any) {
			t.Helper()
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		exec(`INSERT INTO topic_owners (owner_id, owner) VALUES (1, ?)`, cs015Owner)
		exec(`INSERT INTO topics (topic_id, owner_id, topic_number, state, key_version) VALUES (1, 1, 1, 'live', 1)`)
		exec(`INSERT INTO topic_stages (stage_id, owner_id, kind) VALUES (1, 1, 'add')`)
		exec(`INSERT INTO topic_values (owner_id, topic_id, position, bytes, byte_length, hash) VALUES (1, 1, 0, x'61', 1, 1)`)
		for _, tc := range []struct {
			query string
			want  []any
		}{
			{`SELECT topics_used, values_used, bytes_used, topic_counter, awaiting_purge, lease_stage_id, lease_expires_ms FROM topic_owners`,
				[]any{int64(0), int64(0), int64(0), int64(0), int64(0), nil, nil}},
			{`SELECT position_counter, live_values, live_bytes, merged_into, merge_offset FROM topics`,
				[]any{int64(0), int64(0), int64(0), nil, nil}},
			{`SELECT state, topic_id, from_topic_id, owner_delta_topics, owner_delta_values, owner_delta_bytes,
				owner_delta_awaiting_purge, topic_delta_values, topic_delta_bytes, from_topic_delta_values, from_topic_delta_bytes FROM topic_stages`,
				[]any{"staging", nil, nil, int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0)}},
			{`SELECT staged_by, removed, removed_by, collapsed, collapsed_by, vector_model, vector_key_version, failed,
				charged_failures, failed_retries, retry_due_ms, first_outcome_phase, latest_attempt_phase FROM topic_values`,
				[]any{nil, int64(0), nil, int64(0), nil, nil, nil, int64(0), int64(0), int64(0), nil, nil, nil}},
		} {
			if got := csDumpRows(t, tx, tc.query); !reflect.DeepEqual(got, [][]any{tc.want}) {
				t.Errorf("%s\n got:  %v\n want: [%v]", tc.query, got, tc.want)
			}
		}
	})

	t.Run("seeded records and counters", func(t *testing.T) {
		for _, tc := range []struct {
			query string
			want  [][]any
		}{
			// Steady, phase 0, no current model, an
			// empty model list, no note, no progress on either pass.
			{`SELECT id, phase, phase_number, current_model, upgrade_start_number, model_list, stale_vector_model,
				deletion_pass_progress, stale_pass_progress FROM topic_embedding_state`,
				[][]any{{int64(1), "steady", int64(0), nil, nil, "[]", nil, nil, nil}}},
			{`SELECT id, last_end_ms FROM topic_batch_spacing`, [][]any{{int64(1), nil}}},
			{`SELECT id, last_value FROM topic_key_version_counter`, [][]any{{int64(1), int64(0)}}},
			// The value-number counter is topic_values' AUTOINCREMENT
			// sequence: no entry until the first value.
			{`SELECT name, seq FROM sqlite_sequence WHERE name IN (` + inList + `)`, nil},
		} {
			if got := csDumpRows(t, db, tc.query); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s\n got:  %v\n want: %v", tc.query, got, tc.want)
			}
		}
	})

	if v, want := csUserVersion(t, db), latestMigrationVersion(t); v != want {
		t.Errorf("user_version after fresh migrate: got %d want %d", v, want)
	}
}

// cs015Vec0Args returns a vec0 table's declaration, one column or
// option per entry, whitespace normalised.
func cs015Vec0Args(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	var src string
	if err := db.QueryRowContext(context.Background(),
		`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&src); err != nil {
		t.Fatalf("sqlite_master entry of %s: %v", table, err)
	}
	head, body, ok := strings.Cut(src, "(")
	if want := "CREATE VIRTUAL TABLE " + table + " USING vec0"; !ok || strings.Join(strings.Fields(head), " ") != want {
		t.Fatalf("%s is not a vec0 table: %q", table, src)
	}
	body = body[:strings.LastIndex(body, ")")]
	var args []string
	for _, a := range strings.Split(body, ",") {
		args = append(args, strings.Join(strings.Fields(a), " "))
	}
	return args
}

// TestSchema015_TopicVectorTable covers the Topic vector table's layout
// under recall's WASM SQLite: a vec0 table with
// a TEXT key, the owner then model_id partitions and an EmbeddingDim
// float column declared as embeddings' is (same element type, default
// distance metric), and nothing else (no chunk-size option, no metadata
// or auxiliary column), so exactly the four specified shadow tables;
// a vector stored under a key in an owner and model partition reads
// back by that key, and one of the wrong dimension is refused.
func TestSchema015_TopicVectorTable(t *testing.T) {
	db := openSchemaStore(t).DB()
	embedding := fmt.Sprintf("embedding float[%d]", EmbeddingDim)
	want := []string{"vector_key TEXT PRIMARY KEY", "owner TEXT PARTITION KEY", "model_id TEXT PARTITION KEY", embedding}
	if got := cs015Vec0Args(t, db, cs015Vectors); !reflect.DeepEqual(got, want) {
		t.Errorf("%s declares %q, want exactly %q", cs015Vectors, got, want)
	}
	if !slices.Contains(cs015Vec0Args(t, db, "embeddings"), embedding) {
		t.Errorf("embeddings does not declare %q: %s's vector column no longer matches it", embedding, cs015Vectors)
	}
	shadows := csDumpRows(t, db, `SELECT name FROM sqlite_master WHERE name LIKE 'topic\_vectors\_%' ESCAPE '\' ORDER BY name`)
	wantShadows := [][]any{{"topic_vectors_chunks"}, {"topic_vectors_info"}, {"topic_vectors_rowids"}, {"topic_vectors_vector_chunks00"}}
	if !reflect.DeepEqual(shadows, wantShadows) {
		t.Errorf("%s shadow tables %v, want exactly %v", cs015Vectors, shadows, wantShadows)
	}

	vec := make([]float32, EmbeddingDim)
	for i := range vec {
		vec[i] = float32(i) / EmbeddingDim
	}
	blob, err := sqlitevec.SerializeFloat32(vec)
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	insert := `INSERT INTO topic_vectors (vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`
	csExec(t, db, insert, cs015VectorKey, cs015Owner, cs015Model, blob)
	got := csDumpRows(t, db, `SELECT owner, model_id, embedding FROM topic_vectors WHERE vector_key = '`+cs015VectorKey+`'`)
	if want := [][]any{{cs015Owner, cs015Model, blob}}; !reflect.DeepEqual(got, want) {
		t.Errorf("vector read back by key: got %d rows, want the stored owner, model and %d bytes", len(got), len(blob))
	}
	short, err := sqlitevec.SerializeFloat32(vec[:EmbeddingDim-1])
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), insert, cs015VectorKey+"-short", cs015Owner, cs015Model, short); err == nil ||
		!strings.Contains(err.Error(), "Dimension mismatch") {
		t.Errorf("a %d-float vector: got %v, want a dimension mismatch", EmbeddingDim-1, err)
	}
}

// The schema-local placeholders 015's tests write.
const (
	cs015Owner      = csPoster  // owner A's identity
	cs015OwnerOther = csPoster2 // owner B's identity
	cs015Model      = "schema-model-a"
	cs015ModelOther = "schema-model-b"
	cs015VectorKey  = "schema-vector-1"
	cs015Due        = 1_700_000_060_000 // a time in unix milliseconds
)

// The ids cs015Seed writes. Owner A has a Topic in each state (the
// merged one merged into the live one); owner B has one live Topic.
// Stages cover each kind and each state; the two staging stages hold
// their owners' leases.
const (
	cs015OwnerA, cs015OwnerB = 1, 2

	cs015TopicLive, cs015TopicStaged, cs015TopicDeleted, cs015TopicMerged = 1, 2, 3, 4
	cs015TopicOther                                                       = 5 // owner B's

	cs015StageAdd, cs015StageAlias, cs015StageMerge, cs015StageRemove, cs015StageStaging = 1, 2, 3, 4, 5
	cs015StageOther                                                                      = 6 // owner B's
)

// cs015Seed writes, through raw SQL (no Topic store API exists yet), at
// least one row into every 015 table besides its seeded records: two
// owners, a Topic in each state, keys, values with hashes, positions,
// stage marks, a vector record and a failed value, a stage of each kind
// and state, held leases, a vector, and the key-version counter
// advanced past every Topic's key version. It fails if a 015 table is
// left without a row.
func cs015Seed(t *testing.T, db *sql.DB) {
	t.Helper()
	owner := `INSERT INTO topic_owners (owner_id, owner, topics_used, values_used, bytes_used, topic_counter, awaiting_purge)
		VALUES (?, ?, ?, ?, ?, ?, ?)`
	csExec(t, db, owner, cs015OwnerA, cs015Owner, 1, 2, 64, 4, 3)
	csExec(t, db, owner, cs015OwnerB, cs015OwnerOther, 1, 1, 40, 1, 0)

	topic := `INSERT INTO topics (topic_id, owner_id, topic_number, state, merged_into, merge_offset, key_version,
		position_counter, live_values, live_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	for _, r := range [][]any{
		{cs015TopicLive, cs015OwnerA, 1, "live", nil, nil, 1, 4, 2, 34},
		{cs015TopicStaged, cs015OwnerA, 2, "staged", nil, nil, 2, 1, 0, 0},
		{cs015TopicDeleted, cs015OwnerA, 3, "deleted", nil, nil, 3, 1, 0, 0},
		{cs015TopicMerged, cs015OwnerA, 4, "merged", cs015TopicLive, 2, 4, 2, 0, 0},
		{cs015TopicOther, cs015OwnerB, 1, "live", nil, nil, 5, 1, 1, 18},
	} {
		csExec(t, db, topic, r...)
	}

	stage := `INSERT INTO topic_stages (stage_id, owner_id, kind, state, topic_id, from_topic_id, owner_delta_topics,
		owner_delta_values, owner_delta_bytes, owner_delta_awaiting_purge, topic_delta_values, topic_delta_bytes,
		from_topic_delta_values, from_topic_delta_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	for _, r := range [][]any{
		{cs015StageAdd, cs015OwnerA, "add", "published", cs015TopicLive, nil, 1, 1, 16, 0, 1, 16, 0, 0},
		{cs015StageAlias, cs015OwnerA, "alias_add", "abandoned", cs015TopicLive, nil, 0, 0, 11, 0, 0, 0, 0, 0},
		{cs015StageMerge, cs015OwnerA, "merge", "published", cs015TopicLive, cs015TopicMerged, -1, -1, -18, 1, 1, 18, -2, -36},
		{cs015StageRemove, cs015OwnerA, "remove", "published", cs015TopicLive, nil, 0, -1, -16, 1, -1, -16, 0, 0},
		{cs015StageStaging, cs015OwnerA, "add", "staging", cs015TopicStaged, nil, 1, 1, 17, 0, 1, 17, 0, 0},
		{cs015StageOther, cs015OwnerB, "alias_add", "staging", cs015TopicOther, nil, 0, 0, 10, 0, 0, 0, 0, 0},
	} {
		csExec(t, db, stage, r...)
	}

	key := `INSERT INTO topic_keys (key_id, topic_id, owner_id, written, folded, place, key_bytes) VALUES (?, ?, ?, ?, ?, ?, ?)`
	for i, r := range []struct {
		topic, owner    int
		written, folded string
		place           int
	}{
		{cs015TopicLive, cs015OwnerA, "Schema Topic Alpha", "schema topic alpha", 0},
		{cs015TopicLive, cs015OwnerA, "Alpha Alias", "alpha alias", 1},
		{cs015TopicStaged, cs015OwnerA, "Schema Topic Staged", "schema topic staged", 0},
		{cs015TopicOther, cs015OwnerB, "Schema Topic Beta", "schema topic beta", 0},
	} {
		csExec(t, db, key, i+1, r.topic, r.owner, r.written, r.folded, r.place, len(r.written))
	}

	value := `INSERT INTO topic_values (value_number, owner_id, topic_id, position, bytes, byte_length, hash) VALUES (?, ?, ?, ?, ?, ?, ?)`
	for i, r := range []struct {
		owner, topic, position int
		bytes                  string
		hash                   int64
		set                    string // the value's marks and embedding facts
	}{
		{cs015OwnerA, cs015TopicLive, 0, "schema value one", 1001, fmt.Sprintf(
			"staged_by = %d, vector_model = '%s', vector_key_version = 1, first_outcome_phase = 0, latest_attempt_phase = 0",
			cs015StageAdd, cs015Model)},
		{cs015OwnerA, cs015TopicLive, 1, "schema value two", -1002, fmt.Sprintf("removed = 1, removed_by = %d", cs015StageRemove)},
		{cs015OwnerA, cs015TopicMerged, 0, "schema value three", 1003, fmt.Sprintf("collapsed = 1, collapsed_by = %d", cs015StageMerge)},
		{cs015OwnerA, cs015TopicMerged, 1, "schema value four", 1004, ""},
		{cs015OwnerA, cs015TopicStaged, 0, "schema value five", 1005, fmt.Sprintf("staged_by = %d", cs015StageStaging)},
		{cs015OwnerA, cs015TopicDeleted, 0, "schema value six", 1006, ""},
		{cs015OwnerB, cs015TopicOther, 0, "schema value seven", 1007, fmt.Sprintf(
			"failed = 1, charged_failures = 3, retry_due_ms = %d, first_outcome_phase = 0, latest_attempt_phase = 0", cs015Due)},
	} {
		csExec(t, db, value, i+1, r.owner, r.topic, r.position, []byte(r.bytes), len(r.bytes), r.hash)
		if r.set != "" {
			csExec(t, db, `UPDATE topic_values SET `+r.set+` WHERE value_number = ?`, i+1)
		}
	}

	lease := `UPDATE topic_owners SET lease_stage_id = ?, lease_expires_ms = ? WHERE owner_id = ?`
	csExec(t, db, lease, cs015StageStaging, cs015Due-30_000, cs015OwnerA)
	csExec(t, db, lease, cs015StageOther, cs015Due, cs015OwnerB)
	blob, err := sqlitevec.SerializeFloat32(mkVec(1, 1))
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	csExec(t, db, `INSERT INTO topic_vectors (vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`,
		cs015VectorKey, cs015Owner, cs015Model, blob)
	csExec(t, db, `UPDATE topic_key_version_counter SET last_value = 5`)

	for _, tbl := range cs015Tables {
		if roCount(t, db, tbl) == 0 {
			t.Fatalf("cs015Seed wrote no row in %s", tbl)
		}
	}
}

// cs015SeededStore opens a fresh store holding cs015Seed's rows.
func cs015SeededStore(t *testing.T) *sql.DB {
	t.Helper()
	db := openSchemaStore(t).DB()
	cs015Seed(t, db)
	return db
}

// cs015Insert returns a case inserting base with over applied (a nil
// override writes NULL), so each case changes only what it names.
func cs015Insert(name, table string, base, over map[string]any, want string) csCase {
	row := maps.Clone(base)
	maps.Copy(row, over)
	cols := slices.Sorted(maps.Keys(row))
	args := make([]any, len(cols))
	for i, c := range cols {
		args[i] = row[c]
	}
	stmt := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table, strings.Join(cols, ", "),
		strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", "))
	return csCase{name, stmt, args, want}
}

// Valid new rows for cs015Seed's database, owner B's unless named.
var (
	cs015OwnerRow = map[string]any{"owner": csInstance + ":U0SCHEMA09"}
	cs015TopicRow = map[string]any{"owner_id": cs015OwnerB, "topic_number": 2, "state": "live", "key_version": 6}
	cs015KeyRow   = map[string]any{"topic_id": cs015TopicOther, "owner_id": cs015OwnerB, "written": "Beta Alias",
		"folded": "beta alias", "place": 1, "key_bytes": 10}
	cs015ValueRow = map[string]any{"owner_id": cs015OwnerB, "topic_id": cs015TopicOther, "position": 1,
		"bytes": []byte("schema value eight"), "byte_length": 18, "hash": 1008}
	cs015StageRow = map[string]any{"owner_id": cs015OwnerB, "kind": "add"}
)

// TestSchema015_Constraints covers every constraint 015's header lists
// as schema-enforced, each with a refused case and, where it is scoped
// to an owner or a Topic, an accepted case just outside that scope:
// every NOT NULL, CHECK and foreign key; the owner identity, the
// owner-local Topic number, the folded key, the key place and the
// stored position unique within their scope; a live Topic's key version
// unique; the sets of the Topic state, stage kind and state and the
// embedding phase; the merged state's into-Topic and offset; a value's
// vector model and key version set together; the single-record tables;
// a duplicate Topic vector key; and no foreign key cascading a delete.
func TestSchema015_Constraints(t *testing.T) {
	db := cs015SeededStore(t)
	const fk = "FOREIGN KEY constraint failed"
	nn := func(col string) string { return "NOT NULL constraint failed: " + col }
	ck := func(expr string) string { return "CHECK constraint failed: " + expr }
	uq := func(cols string) string { return "UNIQUE constraint failed: " + cols }
	owner := func(name string, over map[string]any, want string) csCase {
		return cs015Insert(name, cs015Owners, cs015OwnerRow, over, want)
	}
	topic := func(name string, over map[string]any, want string) csCase {
		return cs015Insert(name, cs015Topics, cs015TopicRow, over, want)
	}
	key := func(name string, over map[string]any, want string) csCase {
		return cs015Insert(name, cs015Keys, cs015KeyRow, over, want)
	}
	value := func(name string, over map[string]any, want string) csCase {
		return cs015Insert(name, cs015Values, cs015ValueRow, over, want)
	}
	stage := func(name string, over map[string]any, want string) csCase {
		return cs015Insert(name, cs015Stages, cs015StageRow, over, want)
	}
	state := func(name, set, want string) csCase {
		return csCase{name, "UPDATE topic_embedding_state SET " + set, nil, want}
	}
	merged := map[string]any{"state": "merged", "merged_into": cs015TopicOther, "merge_offset": 1}
	with := func(m map[string]any, kv ...any) map[string]any {
		out := maps.Clone(m)
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1]
		}
		return out
	}
	blob, err := sqlitevec.SerializeFloat32(mkVec(2, 1))
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}

	cases := []csCase{
		// topic_owners
		owner("an owner identity already recorded", map[string]any{"owner": cs015Owner}, uq("topic_owners.owner")),
		owner("an owner identity differing only in case (bytewise)", map[string]any{"owner": strings.ToUpper(cs015Owner)}, ""),
		owner("an empty owner identity", map[string]any{"owner": ""}, ck("typeof(owner) = 'text' AND owner <> ''")),
		owner("an owner identity stored as a blob", map[string]any{"owner": []byte(cs015OwnerRow["owner"].(string))},
			ck("typeof(owner) = 'text' AND owner <> ''")),
		owner("a held lease", map[string]any{"lease_stage_id": cs015StageAlias, "lease_expires_ms": cs015Due}, ""),
		owner("a lease holder without an expiry", map[string]any{"lease_stage_id": cs015StageAlias},
			ck("(lease_stage_id IS NULL) = (lease_expires_ms IS NULL)")),
		owner("a lease expiry without a holder", map[string]any{"lease_expires_ms": cs015Due},
			ck("(lease_stage_id IS NULL) = (lease_expires_ms IS NULL)")),
		owner("a lease held by a stage that does not exist", map[string]any{"lease_stage_id": 99, "lease_expires_ms": cs015Due}, fk),
		{"a lease holder's stage deleted", `DELETE FROM topic_stages WHERE stage_id = ?`, []any{cs015StageOther}, fk},
		{"an owner with Topics deleted", `DELETE FROM topic_owners WHERE owner_id = ?`, []any{cs015OwnerB}, fk},

		// topics
		topic("a Topic number another owner uses", nil, ""),
		topic("a Topic number the owner already uses", map[string]any{"owner_id": cs015OwnerA, "topic_number": 1},
			uq("topics.owner_id, topics.topic_number")),
		topic("Topic number 0", map[string]any{"topic_number": 0}, ck("topic_number > 0")),
		topic("a state outside the four", map[string]any{"state": "archived"}, ck("state IN ('live', 'staged', 'deleted', 'merged')")),
		topic("a merged Topic with its into-Topic and offset", merged, ""),
		topic("a merged Topic without its into-Topic", with(merged, "merged_into", nil), ck("(state = 'merged') = (merged_into IS NOT NULL)")),
		topic("a merged Topic without its offset", with(merged, "merge_offset", nil), ck("(state = 'merged') = (merge_offset IS NOT NULL)")),
		topic("a live Topic with an into-Topic", map[string]any{"merged_into": cs015TopicOther}, ck("(state = 'merged') = (merged_into IS NOT NULL)")),
		topic("a live Topic with an offset", map[string]any{"merge_offset": 0}, ck("(state = 'merged') = (merge_offset IS NOT NULL)")),
		topic("a negative merge offset", with(merged, "merge_offset", -1), ck("merge_offset >= 0")),
		topic("a merge into a Topic that does not exist", with(merged, "merged_into", 99), fk),
		{"a Topic merged into itself", `UPDATE topics SET merged_into = topic_id WHERE topic_id = ?`, []any{cs015TopicMerged},
			ck("merged_into IS NULL OR merged_into <> topic_id")},
		topic("a Topic of an owner that does not exist", map[string]any{"owner_id": 99}, fk),
		topic("key version 0", map[string]any{"key_version": 0}, ck("key_version > 0")),
		topic("a live Topic with a live Topic's key version", map[string]any{"key_version": 1}, uq("topics.key_version")),
		topic("a live Topic with a staged Topic's key version", map[string]any{"key_version": 2}, ""),
		topic("a deleted Topic with a live Topic's key version", map[string]any{"state": "deleted", "key_version": 1}, ""),
		{"a Topic with keys, values and stages deleted", `DELETE FROM topics WHERE topic_id = ?`, []any{cs015TopicOther}, fk},
		{"a merge's into-Topic deleted", `DELETE FROM topics WHERE topic_id = ?`, []any{cs015TopicLive}, fk},

		// topic_keys
		key("a place another Topic uses", nil, ""),
		key("a place the Topic already uses", map[string]any{"place": 0}, uq("topic_keys.topic_id, topic_keys.place")),
		key("a folded form the owner already uses", map[string]any{"folded": "schema topic beta"},
			uq("topic_keys.owner_id, topic_keys.folded")),
		key("a folded form another owner uses", map[string]any{"folded": "schema topic alpha"}, ""),
		key("a folded form differing only in case (bytewise)", map[string]any{"folded": "Schema Topic Beta"}, ""),
		key("a negative place", map[string]any{"place": -1}, ck("place >= 0")),
		key("an empty written form", map[string]any{"written": ""}, ck("typeof(written) = 'text' AND written <> ''")),
		key("a written form stored as a blob", map[string]any{"written": []byte("Beta Alias")}, ck("typeof(written) = 'text' AND written <> ''")),
		key("an empty folded form", map[string]any{"folded": ""}, ck("typeof(folded) = 'text' AND folded <> ''")),
		key("a folded form stored as a blob", map[string]any{"folded": []byte("beta alias")}, ck("typeof(folded) = 'text' AND folded <> ''")),
		key("a zero byte length", map[string]any{"key_bytes": 0}, ck("key_bytes > 0 AND key_bytes = length(CAST(written AS BLOB))")),
		key("a byte length counting characters", map[string]any{"written": "Bêta Alias"},
			ck("key_bytes > 0 AND key_bytes = length(CAST(written AS BLOB))")),
		key("a byte length counting UTF-8 bytes", map[string]any{"written": "Bêta Alias", "key_bytes": 11}, ""),
		key("a key of a Topic that does not exist", map[string]any{"topic_id": 99}, fk),
		key("a key of an owner that does not exist", map[string]any{"owner_id": 99}, fk),
		{"a merge's key move after the into-Topic's keys", `UPDATE topic_keys SET topic_id = ?, place = place + 2 WHERE topic_id = ?`,
			[]any{cs015TopicLive, cs015TopicStaged}, ""},
		{"an alias add at the highest place + 1", `INSERT INTO topic_keys (topic_id, owner_id, written, folded, place, key_bytes)
			SELECT topic_id, owner_id, 'Alpha Second', 'alpha second', max(place) + 1, 12 FROM topic_keys WHERE topic_id = ?`,
			[]any{cs015TopicLive}, ""},

		// topic_values
		value("a position another Topic uses", nil, ""),
		value("a position the stored Topic already uses", map[string]any{"position": 0}, uq("topic_values.topic_id, topic_values.position")),
		value("a negative position", map[string]any{"position": -1}, ck("position >= 0")),
		value("bytes stored as text", map[string]any{"bytes": "schema value eight"}, ck("typeof(bytes) = 'blob' AND instr(bytes, x'00') = 0")),
		value("bytes with a 0x00 byte", map[string]any{"bytes": []byte("schema value\x00eight")},
			ck("typeof(bytes) = 'blob' AND instr(bytes, x'00') = 0")),
		value("a byte length other than the bytes' length", map[string]any{"byte_length": 17}, ck("byte_length > 0 AND byte_length = length(bytes)")),
		value("empty bytes", map[string]any{"bytes": []byte{}, "byte_length": 0}, ck("byte_length > 0 AND byte_length = length(bytes)")),
		value("a hash stored as text", map[string]any{"hash": "not a hash"}, ck("typeof(hash) = 'integer'")),
		value("a hash stored as a real", map[string]any{"hash": 1.5}, ck("typeof(hash) = 'integer'")),
		value("the largest 64-bit hash", map[string]any{"hash": int64(math.MaxInt64)}, ""),
		value("the smallest 64-bit hash", map[string]any{"hash": int64(math.MinInt64)}, ""),
		value("removed outside 0/1", map[string]any{"removed": 2}, ck("removed IN (0, 1)")),
		value("a remove stage's mark on a value not removed", map[string]any{"removed_by": cs015StageRemove}, ck("removed_by IS NULL OR removed = 1")),
		value("collapsed outside 0/1", map[string]any{"collapsed": 2}, ck("collapsed IN (0, 1)")),
		value("a merge stage's mark on a value not collapsed", map[string]any{"collapsed_by": cs015StageMerge},
			ck("collapsed_by IS NULL OR collapsed = 1")),
		value("a vector model and key version", map[string]any{"vector_model": cs015Model, "vector_key_version": 1}, ""),
		value("a vector model without a key version", map[string]any{"vector_model": cs015Model},
			ck("(vector_model IS NULL) = (vector_key_version IS NULL)")),
		value("a key version without a vector model", map[string]any{"vector_key_version": 1},
			ck("(vector_model IS NULL) = (vector_key_version IS NULL)")),
		value("an empty vector model", map[string]any{"vector_model": "", "vector_key_version": 1},
			ck("vector_model IS NULL OR (typeof(vector_model) = 'text' AND vector_model <> '')")),
		value("vector key version 0", map[string]any{"vector_model": cs015Model, "vector_key_version": 0},
			ck("vector_key_version IS NULL OR vector_key_version > 0")),
		value("failed outside 0/1", map[string]any{"failed": 2, "retry_due_ms": cs015Due}, ck("failed IN (0, 1)")),
		value("a failed value with a retry due time", map[string]any{"failed": 1, "retry_due_ms": cs015Due}, ""),
		value("a failed value without a retry due time", map[string]any{"failed": 1}, ck("failed = 0 OR retry_due_ms IS NOT NULL")),
		value("negative charged failures", map[string]any{"charged_failures": -1}, ck("charged_failures >= 0")),
		value("negative failed retries", map[string]any{"failed_retries": -1}, ck("failed_retries >= 0")),
		value("a negative first-outcome phase", map[string]any{"first_outcome_phase": -1}, ck("first_outcome_phase >= 0")),
		value("a negative latest-attempt phase", map[string]any{"latest_attempt_phase": -1}, ck("latest_attempt_phase >= 0")),
		value("a value of an owner that does not exist", map[string]any{"owner_id": 99}, fk),
		value("a value of a Topic that does not exist", map[string]any{"topic_id": 99}, fk),
		value("a value staged by a stage that does not exist", map[string]any{"staged_by": 99}, fk),
		value("a value removed by a stage that does not exist", map[string]any{"removed": 1, "removed_by": 99}, fk),
		value("a value collapsed by a stage that does not exist", map[string]any{"collapsed": 1, "collapsed_by": 99}, fk),
		{"a stage marking values deleted", `DELETE FROM topic_stages WHERE stage_id = ?`, []any{cs015StageRemove}, fk},

		// topic_stages
		stage("a stage", nil, ""),
		stage("a kind outside the four", map[string]any{"kind": "rename"}, ck("kind IN ('add', 'remove', 'merge', 'alias_add')")),
		stage("a state outside the three", map[string]any{"state": "done"}, ck("state IN ('staging', 'published', 'abandoned')")),
		stage("a merge with its into- and from-Topic", map[string]any{"kind": "merge", "topic_id": cs015TopicOther, "from_topic_id": cs015TopicLive}, ""),
		stage("a from-Topic on a stage that is not a merge", map[string]any{"topic_id": cs015TopicOther, "from_topic_id": cs015TopicLive},
			ck("from_topic_id IS NULL OR kind = 'merge'")),
		stage("a merge from its own into-Topic", map[string]any{"kind": "merge", "topic_id": cs015TopicOther, "from_topic_id": cs015TopicOther},
			ck("from_topic_id IS NULL OR topic_id IS NULL OR from_topic_id <> topic_id")),
		stage("a remove's negative usage and Topic deltas", map[string]any{"kind": "remove", "owner_delta_values": -1,
			"owner_delta_bytes": -16, "topic_delta_values": -1, "topic_delta_bytes": -16}, ""),
		stage("a negative awaiting-purge raise", map[string]any{"owner_delta_awaiting_purge": -1}, ck("owner_delta_awaiting_purge >= 0")),
		stage("a stage of an owner that does not exist", map[string]any{"owner_id": 99}, fk),
		stage("a stage acting on a Topic that does not exist", map[string]any{"topic_id": 99}, fk),
		stage("a merge from a Topic that does not exist", map[string]any{"kind": "merge", "from_topic_id": 99}, fk),

		// topic_embedding_state
		{"a second embedding-state record", `INSERT INTO topic_embedding_state (id, phase, phase_number, model_list) VALUES (1, 'steady', 0, '[]')`,
			nil, uq("topic_embedding_state.id")},
		{"an embedding-state record with another id", `INSERT INTO topic_embedding_state (id, phase, phase_number, model_list) VALUES (2, 'steady', 0, '[]')`,
			nil, ck("id = 1")},
		state("a phase outside the three", "phase = 'paused'", ck("phase IN ('steady', 'message_upgrade', 'topic_reembed')")),
		state("the message upgrade with a current model and start number",
			"current_model = '"+cs015Model+"', phase = 'message_upgrade', phase_number = 1, upgrade_start_number = 1", ""),
		state("the message upgrade without a current model", "phase = 'message_upgrade', upgrade_start_number = 0",
			ck("phase = 'steady' OR (current_model IS NOT NULL AND upgrade_start_number IS NOT NULL)")),
		state("the Topic re-embed phase without a start number", "current_model = '"+cs015Model+"', phase = 'topic_reembed'",
			ck("phase = 'steady' OR (current_model IS NOT NULL AND upgrade_start_number IS NOT NULL)")),
		state("a negative phase number", "phase_number = -1", ck("phase_number >= 0")),
		state("a negative start number", "upgrade_start_number = -1", ck("upgrade_start_number >= 0")),
		state("a start number above the phase number", "upgrade_start_number = 1",
			ck("upgrade_start_number IS NULL OR upgrade_start_number <= phase_number")),
		state("an empty current model", "current_model = ''", ck("current_model IS NULL OR (typeof(current_model) = 'text' AND current_model <> '')")),
		state("a model list of model ids", `model_list = '["`+cs015ModelOther+`"]'`, ""),
		state("a model list that is not JSON", "model_list = 'none'", ck("json_valid(model_list) AND json_type(model_list) = 'array'")),
		state("a model list that is a JSON object", "model_list = '{}'", ck("json_valid(model_list) AND json_type(model_list) = 'array'")),
		state("a stale-vector note on the current model", "current_model = '"+cs015Model+"', stale_vector_model = '"+cs015Model+"'", ""),
		state("a stale-vector note while no model is current", "stale_vector_model = '"+cs015Model+"'",
			ck("stale_vector_model IS NULL OR stale_vector_model IS current_model")),
		state("a stale-vector note on another model", "current_model = '"+cs015Model+"', stale_vector_model = '"+cs015ModelOther+"'",
			ck("stale_vector_model IS NULL OR stale_vector_model IS current_model")),
		state("negative vector-deletion pass progress", "deletion_pass_progress = -1", ck("deletion_pass_progress >= 0")),
		state("negative stale-vector pass progress", "stale_pass_progress = -1", ck("stale_pass_progress >= 0")),

		// topic_batch_spacing and topic_key_version_counter
		{"a second batch-spacing record", `INSERT INTO topic_batch_spacing (id, last_end_ms) VALUES (1, 0)`, nil, uq("topic_batch_spacing.id")},
		{"a batch-spacing record with another id", `INSERT INTO topic_batch_spacing (id, last_end_ms) VALUES (2, 0)`, nil, ck("id = 1")},
		{"a batch end recorded", `UPDATE topic_batch_spacing SET last_end_ms = ?`, []any{cs015Due}, ""},
		{"a negative batch end", `UPDATE topic_batch_spacing SET last_end_ms = -1`, nil, ck("last_end_ms >= 0")},
		{"a second key-version counter", `INSERT INTO topic_key_version_counter (id, last_value) VALUES (1, 0)`, nil,
			uq("topic_key_version_counter.id")},
		{"a key-version counter with another id", `INSERT INTO topic_key_version_counter (id, last_value) VALUES (2, 0)`, nil, ck("id = 1")},
		{"the key-version counter advanced", `UPDATE topic_key_version_counter SET last_value = last_value + 1`, nil, ""},
		{"no key-version counter value", `UPDATE topic_key_version_counter SET last_value = NULL`, nil, nn("topic_key_version_counter.last_value")},
		{"a negative key-version counter", `UPDATE topic_key_version_counter SET last_value = -1`, nil, ck("last_value >= 0")},

		// topic_vectors
		{"a Topic vector key already stored", `INSERT INTO topic_vectors (vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`,
			[]any{cs015VectorKey, cs015OwnerOther, cs015ModelOther, blob}, "UNIQUE constraint failed on topic_vectors primary key"},
	}
	// Every NOT NULL column, and every counter's floor.
	notNull := map[string][]string{
		cs015Owners: {"owner", "topics_used", "values_used", "bytes_used", "topic_counter", "awaiting_purge"},
		cs015Topics: {"owner_id", "topic_number", "state", "key_version", "position_counter", "live_values", "live_bytes"},
		cs015Keys:   {"topic_id", "owner_id", "written", "folded", "place", "key_bytes"},
		cs015Values: {"owner_id", "topic_id", "position", "bytes", "byte_length", "hash", "removed", "collapsed", "failed",
			"charged_failures", "failed_retries"},
		cs015Stages: {"owner_id", "kind", "state", "owner_delta_topics", "owner_delta_values", "owner_delta_bytes",
			"owner_delta_awaiting_purge", "topic_delta_values", "topic_delta_bytes", "from_topic_delta_values", "from_topic_delta_bytes"},
	}
	bases := map[string]map[string]any{cs015Owners: cs015OwnerRow, cs015Topics: cs015TopicRow, cs015Keys: cs015KeyRow,
		cs015Values: cs015ValueRow, cs015Stages: cs015StageRow}
	for _, tbl := range slices.Sorted(maps.Keys(notNull)) {
		for _, col := range notNull[tbl] {
			cases = append(cases, cs015Insert("no "+tbl+"."+col, tbl, bases[tbl], map[string]any{col: nil}, nn(tbl+"."+col)))
		}
	}
	for _, c := range [][2]string{
		{cs015Owners, "topics_used"}, {cs015Owners, "values_used"}, {cs015Owners, "bytes_used"}, {cs015Owners, "topic_counter"},
		{cs015Owners, "awaiting_purge"}, {cs015Topics, "position_counter"}, {cs015Topics, "live_values"}, {cs015Topics, "live_bytes"},
	} {
		cases = append(cases, cs015Insert("negative "+c[0]+"."+c[1], c[0], bases[c[0]], map[string]any{c[1]: -1}, ck(c[1]+" >= 0")))
	}
	for _, col := range []string{"phase", "phase_number", "model_list"} {
		cases = append(cases, state("no topic_embedding_state."+col, col+" = NULL", nn("topic_embedding_state."+col)))
	}
	csRunCases(t, db, cases)
}

// TestSchema015_UnenforcedConstraintsNotRefused shows the schema does not
// refuse what each DELIBERATELY UNENFORCED CONSTRAINT entry in 015's
// header leaves to the store, for every entry rows can exercise (the
// Topic-only writers cannot be). Each case breaks the rule in one
// rolled-back statement.
func TestSchema015_UnenforcedConstraintsNotRefused(t *testing.T) {
	db := cs015SeededStore(t)
	blob, err := sqlitevec.SerializeFloat32(mkVec(2, 1))
	if err != nil {
		t.Fatalf("serialize vector: %v", err)
	}
	set := func(name, table, set string, args ...any) csCase {
		return csCase{name, "UPDATE " + table + " SET " + set, args, ""}
	}
	csRunCases(t, db, []csCase{
		cs015Insert("two live values with the same bytes in one Topic", cs015Values, cs015ValueRow,
			map[string]any{"bytes": []byte("schema value seven"), "hash": 1007}, ""),
		cs015Insert("liveness is not stored: an unmarked value added to a deleted Topic", cs015Values, cs015ValueRow,
			map[string]any{"owner_id": cs015OwnerA, "topic_id": cs015TopicDeleted}, ""),
		cs015Insert("a stored position that meets a merged-in value's position plus the offset", cs015Values, cs015ValueRow,
			map[string]any{"owner_id": cs015OwnerA, "topic_id": cs015TopicLive, "position": 2}, ""),
		set("usage counters that are not the live totals", cs015Owners, "values_used = 99, bytes_used = 1, topics_used = 7 WHERE owner_id = ?", cs015OwnerA),
		set("a Topic's live count and bytes that are not its live values'", cs015Topics, "live_values = 7, live_bytes = 1 WHERE topic_id = ?", cs015TopicOther),
		set("a merge into another owner's Topic", cs015Topics, "merged_into = ? WHERE topic_id = ?", cs015TopicOther, cs015TopicMerged),
		set("a merge into a merged Topic (two merges away)", cs015Topics, "state = 'merged', merged_into = ?, merge_offset = 0 WHERE topic_id = ?",
			cs015TopicMerged, cs015TopicDeleted),
		cs015Insert("a key whose owner is not its Topic's owner", cs015Keys, cs015KeyRow, map[string]any{"owner_id": cs015OwnerA}, ""),
		cs015Insert("a value whose owner is not its Topic's owner", cs015Values, cs015ValueRow, map[string]any{"owner_id": cs015OwnerA}, ""),
		cs015Insert("a stage whose owner is not its Topic's owner", cs015Stages, cs015StageRow,
			map[string]any{"owner_id": cs015OwnerA, "topic_id": cs015TopicOther}, ""),
		set("the current Topic model on the model list", cs015State, "current_model = ?, model_list = ?", cs015Model, `["`+cs015Model+`"]`),
		set("a value row recording a vector that does not exist", cs015Values, "vector_model = ?, vector_key_version = 1 WHERE value_number = 4",
			cs015ModelOther),
		set("an awaiting-purge count below the owner's non-live values with a vector", cs015Owners, "awaiting_purge = 0 WHERE owner_id = ?", cs015OwnerA),
		set("a hash that is not the bytes' hash", cs015Values, "hash = 0 WHERE value_number = 7"),
		cs015Insert("a vector under a key no value derives, in a partition no owner has", cs015Vectors,
			map[string]any{"vector_key": "not-a-derived-key", "owner": csInstance + ":U0SCHEMA09", "model_id": cs015ModelOther, "embedding": blob}, nil, ""),
		cs015Insert("an owner record without its lexical indexes", cs015Owners, cs015OwnerRow, nil, ""),
		set("a Topic whose keys have no place 0", cs015Keys, "place = 5 WHERE key_id = 1"),
		cs015Insert("a key row on a deleted Topic", cs015Keys, cs015KeyRow,
			map[string]any{"topic_id": cs015TopicDeleted, "owner_id": cs015OwnerA, "place": 0}, ""),
		cs015Insert("a folded form that is not the written form's fold", cs015Keys, cs015KeyRow, map[string]any{"folded": "unrelated"}, ""),
		cs015Insert("a value that is not valid UTF-8", cs015Values, cs015ValueRow, map[string]any{"bytes": []byte{0xff, 0xfe}, "byte_length": 2}, ""),
		set("the key-version counter moved back", cs015KeyVersions, "last_value = 0"),
		set("an owner's Topic counter moved below its Topic numbers", cs015Owners, "topic_counter = 0 WHERE owner_id = ?", cs015OwnerA),
		set("a lease held by another owner's published stage", cs015Owners, "lease_stage_id = ? WHERE owner_id = ?", cs015StageAdd, cs015OwnerB),
		set("a value staged by a remove stage", cs015Values, "staged_by = ? WHERE value_number = 4", cs015StageRemove),
		set("a value's phase numbers above the state record's", cs015Values,
			"first_outcome_phase = 9, latest_attempt_phase = 9, failed_retries = 7 WHERE value_number = 7"),
		set("pass progress kept across a new stale-vector note", cs015State,
			"current_model = ?, stale_vector_model = ?, stale_pass_progress = 9", cs015Model, cs015Model),
	})
}

// TestSchema015_InternalNumbersNeverReused covers the AUTOINCREMENT
// numbers 015's header documents: owner, Topic, stage and value numbers
// come from sqlite_sequence counters (topic_keys has none), and a
// deleted highest value number is not handed out again (the
// value-number counter, which the derived vector key depends on).
func TestSchema015_InternalNumbersNeverReused(t *testing.T) {
	db := cs015SeededStore(t)
	inList := "'" + strings.Join(cs015Tables, "', '") + "'"
	got := csDumpRows(t, db, `SELECT name, seq FROM sqlite_sequence WHERE name IN (`+inList+`) ORDER BY name`)
	want := [][]any{{cs015Owners, int64(2)}, {cs015Stages, int64(6)}, {cs015Values, int64(7)}, {cs015Topics, int64(5)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sqlite_sequence for the Topic tables %v, want %v", got, want)
	}
	csExec(t, db, `DELETE FROM topic_values WHERE value_number = 7`)
	insert := cs015Insert("", cs015Values, cs015ValueRow, nil, "")
	id, err := csExec(t, db, insert.stmt, insert.args...).LastInsertId()
	if err != nil || id != 8 {
		t.Fatalf("value number after deleting value 7: %d, %v; want 8", id, err)
	}
}

// TestSchema015_RerunIsIdempotent covers a re-run of 015 over its own
// objects: a database holding cs015Seed's rows, with the embedding-state
// and batch-spacing records changed from their seeded values, whose
// user_version was set back to 14, reopens with every 015 table's rows
// (the Topic vector table's by key, with its rowids shadow), every
// sqlite_master entry (same SQL and root page) and every counter
// unchanged: no object rebuilt, no record reseeded.
func TestSchema015_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	s1 := openSchemaStoreAt(t, dir)
	db := s1.DB()
	cs015Seed(t, db)
	csExec(t, db, `UPDATE topic_embedding_state SET current_model = ?, phase = 'topic_reembed', phase_number = 3,
		upgrade_start_number = 2, model_list = ?, stale_vector_model = ?, deletion_pass_progress = 4, stale_pass_progress = 5`,
		cs015ModelOther, `["`+cs015Model+`"]`, cs015ModelOther)
	csExec(t, db, `UPDATE topic_batch_spacing SET last_end_ms = ?`, cs015Due)
	csExec(t, db, fmt.Sprintf(`PRAGMA user_version = %d`, cs015Version-1))
	before := csTakeSnapshot(t, db, cs015Tables)
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2 := openSchemaStoreAt(t, dir)
	defer s2.Close()
	if v, want := csUserVersion(t, s2.DB()), latestMigrationVersion(t); v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	after := csTakeSnapshot(t, s2.DB(), cs015Tables)
	csAssertPreserved(t, before, after)
	for key := range after.master {
		if _, ok := before.master[key]; !ok {
			t.Errorf("schema object %q added by the re-run", key)
		}
	}
}

// ---------------------------------------------------------------------
// Migration 016 (the Topic query-log companion table): schema and
// unchanged query_log columns.
//
// Here: the one table and the one (automatic) index 016 adds and
// nothing else, with exactly its columns, its unique reference and its
// foreign key to query_log (no action), no trigger and no row; every
// constraint 016's header lists as schema-enforced, and a not-refused
// case for each unenforced entry rows can exercise; a re-run over 016's
// own objects. The forward migration from version 15 is
// TestSchema_ForwardMigration (query_log's schema entry and rows byte-
// identical there), query_log's columns TestSchema005_QueryLogColumns,
// the header entries
// TestSchema011Onward_HeadersDocumentUnenforcedConstraints. Not here:
// writing companion rows and reading them back.
// ---------------------------------------------------------------------

// The version and table 016 adds.
const (
	cs016Version = 16
	cs016Table   = "topic_query_log"
)

// cs016Insert writes one companion row.
const cs016Insert = `INSERT INTO topic_query_log (query_log_id, operation, topic_params_json) VALUES (?, ?, ?)`

// csPreTopicQueryLogTables lists every non-shadow table a version-15
// database holds.
func csPreTopicQueryLogTables() []string {
	tables := append(csPreTopicsTables(), cs015Tables...)
	sort.Strings(tables)
	return tables
}

// csSeedPreTopicQueryLog writes at least one row into every table of a
// version-15 database through raw SQL.
func csSeedPreTopicQueryLog(t *testing.T, db *sql.DB) {
	t.Helper()
	csSeedPreTopics(t, db)
	cs015Seed(t, db)
}

// TestSchema016_FreshMigrate covers 016 over a version-15 database: it
// adds exactly the companion table and its UNIQUE constraint's index,
// and no other schema object; the table has exactly its documented
// columns, no declared primary key, one foreign key (query_log_id to
// query_log.id, no ON DELETE or ON UPDATE action), the unique
// query_log_id as its only index, no trigger and no row; and
// user_version is 16, so later migrations cannot obscure this contract.
func TestSchema016_FreshMigrate(t *testing.T) {
	dir := t.TempDir()
	at15 := rawOpenMigratedTo(t, dir, cs016Version-1)
	before := csTakeSnapshot(t, at15, nil)
	if err := at15.Close(); err != nil {
		t.Fatalf("close version-15 db: %v", err)
	}
	db := rawOpenMigratedTo(t, dir, cs016Version)

	var added []string
	for key := range csTakeSnapshot(t, db, nil).master {
		if _, ok := before.master[key]; !ok {
			added = append(added, key)
		}
	}
	sort.Strings(added)
	if want := []string{"index sqlite_autoindex_topic_query_log_1", "table " + cs016Table}; !reflect.DeepEqual(added, want) {
		t.Errorf("schema objects 016 added %v, want exactly %v", added, want)
	}

	if got, want := columnNames(t, db, cs016Table), []string{"operation", "query_log_id", "topic_params_json"}; !reflect.DeepEqual(got, want) {
		t.Errorf("%s columns %v, want %v", cs016Table, got, want)
	}
	if pk := csDumpRows(t, db, `SELECT name FROM pragma_table_info('`+cs016Table+`') WHERE pk > 0`); len(pk) != 0 {
		t.Errorf("%s primary key %v, want none declared", cs016Table, pk)
	}
	fks := csDumpRows(t, db, `SELECT "from", "table", "to", on_update, on_delete FROM pragma_foreign_key_list('`+cs016Table+`')`)
	if want := [][]any{{"query_log_id", "query_log", "id", "NO ACTION", "NO ACTION"}}; !reflect.DeepEqual(fks, want) {
		t.Errorf("%s foreign keys %v, want %v", cs016Table, fks, want)
	}
	idx := csDumpRows(t, db, `SELECT name, "unique", partial FROM pragma_index_list('`+cs016Table+`')`)
	if want := [][]any{{"sqlite_autoindex_topic_query_log_1", int64(1), int64(0)}}; !reflect.DeepEqual(idx, want) {
		t.Errorf("%s indexes %v, want %v", cs016Table, idx, want)
	} else if keys := csIndexKeys(t, db, "sqlite_autoindex_topic_query_log_1"); !reflect.DeepEqual(keys, []string{"query_log_id"}) {
		t.Errorf("%s unique index keys %v, want [query_log_id]", cs016Table, keys)
	}
	if n := roCount(t, db, cs016Table); n != 0 {
		t.Errorf("%s holds %d rows, want 0", cs016Table, n)
	}
	if v, want := csUserVersion(t, db), cs016Version; v != want {
		t.Errorf("user_version after migrate: got %d want %d", v, want)
	}
}

// TestSchema016_Constraints covers what 016's header lists as
// schema-enforced (one companion row per query_log row; a companion row
// only for an existing query_log row, which then cannot be deleted or
// renumbered; every column NOT NULL; operation non-empty text) and,
// for each DELIBERATELY UNENFORCED CONSTRAINT entry rows can exercise,
// that the schema does not refuse a row breaking it.
func TestSchema016_Constraints(t *testing.T) {
	db := openSchemaStore(t).DB()
	topicRow := insertQueryLog(t, db, "req-topic-1", "mcp")
	otherRow := insertQueryLog(t, db, "req-topic-2", "mcp")
	messageRow := insertQueryLog(t, db, "req-message-1", "cli")
	csExec(t, db, `INSERT INTO query_results (query_log_id, rank, item_id, score) VALUES (?, 1, 1, 0.5)`, messageRow)
	csExec(t, db, cs016Insert, topicRow, "topic_add", `{"key":"Schema Topic Alpha"}`)
	missing := messageRow + 100
	const fk = "FOREIGN KEY constraint failed"
	const ck = "CHECK constraint failed: typeof(operation) = 'text' AND operation <> ''"
	nn := "NOT NULL constraint failed: " + cs016Table + "."
	csRunCases(t, db, []csCase{
		// Schema-enforced.
		{"a companion row for another query_log row", cs016Insert, []any{otherRow, "topic_list", `{}`}, ""},
		{"a second companion row for one query_log row", cs016Insert, []any{topicRow, "topic_get", `{}`},
			"UNIQUE constraint failed: topic_query_log.query_log_id"},
		{"a companion row with no query_log row", cs016Insert, []any{missing, "topic_add", `{}`}, fk},
		{"a query_log row with a companion row deleted", `DELETE FROM query_log WHERE id = ?`, []any{topicRow}, fk},
		{"a query_log row with a companion row renumbered", `UPDATE query_log SET id = ? WHERE id = ?`, []any{missing, topicRow}, fk},
		{"no query_log row", cs016Insert, []any{nil, "topic_add", `{}`}, nn + "query_log_id"},
		{"no operation", cs016Insert, []any{otherRow, nil, `{}`}, nn + "operation"},
		{"no parameters", cs016Insert, []any{otherRow, "topic_add", nil}, nn + "topic_params_json"},
		{"an empty operation", cs016Insert, []any{otherRow, "", `{}`}, ck},
		{"an operation stored as a blob", cs016Insert, []any{otherRow, []byte("topic_add"), `{}`}, ck},

		// Deliberately unenforced: not refused by the schema.
		{"a companion row written after its query_log row's transaction", cs016Insert,
			[]any{otherRow, "topic_add", `{"key":"Schema Topic Beta"}`}, ""},
		{"a companion row updated", `UPDATE topic_query_log SET operation = 'topic_remove' WHERE query_log_id = ?`, []any{topicRow}, ""},
		{"a companion row deleted", `DELETE FROM topic_query_log WHERE query_log_id = ?`, []any{topicRow}, ""},
		{"an operation with the recall_ prefix", cs016Insert, []any{otherRow, "recall_topic_add", `{}`}, ""},
		{"an operation that is no Topic tool", cs016Insert, []any{otherRow, "search", `{}`}, ""},
		{"parameters that are not JSON", cs016Insert, []any{otherRow, "topic_add", "not json"}, ""},
		{"parameters that are a JSON array", cs016Insert, []any{otherRow, "topic_add", `["Schema Topic Beta"]`}, ""},
		{"parameters holding values and the owner", cs016Insert,
			[]any{otherRow, "topic_add", `{"key":"Schema Topic Beta","values":["schema value one"],"owner":"` + csPoster + `"}`}, ""},
		{"a companion row on a message row (one with query_results rows)", cs016Insert, []any{messageRow, "topic_get", `{}`}, ""},
		{"a query_log row with no companion row deleted", `DELETE FROM query_log WHERE id = ?`, []any{otherRow}, ""},
	})
}

// TestSchema016_RerunIsIdempotent covers a re-run of 016 over its own
// objects: a database holding a query_log row and its companion row
// (raw SQL), whose user_version was set back to 15, reopens at 16 with both
// tables' rows and every sqlite_master entry (same SQL and root page)
// unchanged, and no object added.
func TestSchema016_RerunIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, cs016Version)
	logID := insertQueryLog(t, db, "req-topic-rerun", "mcp")
	csExec(t, db, cs016Insert, logID, "topic_alias_add", `{"aliases":["Alpha Alias"],"key":"Schema Topic Alpha"}`)
	csExec(t, db, fmt.Sprintf(`PRAGMA user_version = %d`, cs016Version-1))
	tables := []string{"query_log", cs016Table}
	before := csTakeSnapshot(t, db, tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = rawOpenMigratedTo(t, dir, cs016Version)
	if v, want := csUserVersion(t, db), cs016Version; v != want {
		t.Fatalf("user_version after the re-run: got %d want %d", v, want)
	}
	after := csTakeSnapshot(t, db, tables)
	csAssertPreserved(t, before, after)
	for key := range after.master {
		if _, ok := before.master[key]; !ok {
			t.Errorf("schema object %q added by the re-run", key)
		}
	}
}

// The only 017 schema change is the owner-qualified worker index. Pin its
// complete CHECK-domain predicate and verify forward migration preserves data.
func TestSchema017_OwnerSelectionForwardAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, 16)
	cs015Seed(t, db)
	before := csTakeSnapshot(t, db, cs015Tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = rawOpenMigratedTo(t, dir, 17)
	if got := csUserVersion(t, db); got != 17 {
		t.Fatalf("migration version=%d, want 17", got)
	}
	after := csTakeSnapshot(t, db, cs015Tables)
	delete(after.master, "index topic_values_by_owner_number")
	csAssertPreserved(t, before, after)
	got := cs015ActualIndexes(t, db)["topic_values_by_owner_number"]
	want := cs015Index{cs015Values, false, []string{"owner_id", "value_number"}, "failed IN (0, 1)"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("017 index=%+v want %+v", got, want)
	}
	blob, err := fs.ReadFile(migrationsFS, "migrations/017_topic_worker_selection.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(blob)); err != nil {
		t.Fatal(err)
	}
	csIntegrityOK(t, db)
}

// 018 adds disjoint nonfailed ranges without changing data or older indexes.
func TestSchema018_KeyChangeSelectionForwardAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, 17)
	cs015Seed(t, db)
	before := csTakeSnapshot(t, db, cs015Tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = rawOpenMigratedTo(t, dir, 18)
	if got := csUserVersion(t, db); got != 18 {
		t.Fatalf("migration version=%d, want 18", got)
	}
	after := csTakeSnapshot(t, db, cs015Tables)
	for _, name := range []string{"topic_values_nonfailed_by_owner_model", "topic_values_nonfailed_by_topic_model"} {
		delete(after.master, "index "+name)
	}
	csAssertPreserved(t, before, after)
	indexes := cs015ActualIndexes(t, db)
	for name, want := range map[string]cs015Index{
		"topic_values_nonfailed_by_owner_model": {cs015Values, false, []string{"owner_id", "vector_model", "value_number"}, "failed = 0"},
		"topic_values_nonfailed_by_topic_model": {cs015Values, false, []string{"topic_id", "vector_model", "vector_key_version", "position"}, "failed = 0"},
	} {
		if !reflect.DeepEqual(indexes[name], want) {
			t.Fatalf("018 %s=%+v want %+v", name, indexes[name], want)
		}
	}
	baseline := csTakeSnapshot(t, db, cs015Tables)
	blob, err := fs.ReadFile(migrationsFS, "migrations/018_topic_keychange_selection.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(blob)); err != nil {
		t.Fatal(err)
	}
	csAssertPreserved(t, baseline, csTakeSnapshot(t, db, cs015Tables))
	csIntegrityOK(t, db)
}

// 019 preserves the original owner indexes and row bytes while making global
// sparse sets seekable and keeping 018's disjoint ranges owner/key qualified.
var cs019Indexes = map[string]cs015Index{
	"topic_values_nonfailed_by_owner_model": {cs015Values, false, []string{"owner_id", "vector_model", "value_number"}, "failed = 0 AND owner_id IS NOT NULL"},
	"topic_values_nonfailed_by_topic_model": {cs015Values, false, []string{"topic_id", "vector_model", "vector_key_version", "position"}, "failed = 0 AND vector_key_version IS NOT NULL"},
	"topic_values_failed_by_state":          {cs015Values, false, []string{"failed", "retry_due_ms", "owner_id"}, "failed = 1"},
	"topic_values_failed_by_phase":          {cs015Values, false, []string{"failed", "latest_attempt_phase", "owner_id"}, "failed = 1 AND latest_attempt_phase IS NOT NULL"},
	"topic_values_removed_by_state":         {cs015Values, false, []string{"removed", "owner_id"}, "removed = 1"},
	"topic_values_collapsed_by_state":       {cs015Values, false, []string{"collapsed", "owner_id"}, "collapsed = 1"},
}

func TestSchema019_SeekPathsForwardAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, 18)
	cs015Seed(t, db)
	before := csTakeSnapshot(t, db, cs015Tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = rawOpenMigratedTo(t, dir, 19)
	after := csTakeSnapshot(t, db, cs015Tables)
	indexes := cs015ActualIndexes(t, db)
	for name, want := range cs019Indexes {
		if !reflect.DeepEqual(indexes[name], want) {
			t.Errorf("019 %s=%+v want %+v", name, indexes[name], want)
		}
		delete(before.master, "index "+name)
		delete(after.master, "index "+name)
	}
	csAssertPreserved(t, before, after)
	if !reflect.DeepEqual(before.master, after.master) {
		t.Error("019 added unexpected schema objects")
	}
	baseline := csTakeSnapshot(t, db, cs015Tables)
	blob, err := fs.ReadFile(migrationsFS, "migrations/019_topic_seek_paths.sql")
	if err != nil {
		t.Fatal(err)
	}
	csExec(t, db, string(blob))
	csAssertPreserved(t, baseline, csTakeSnapshot(t, db, cs015Tables))
	csIntegrityOK(t, db)
}

var cs020Indexes = map[string]cs015Index{
	"topic_values_nonfailed_by_owner_model_outcome": {cs015Values, false, []string{"owner_id", "vector_model", "first_outcome_phase", "value_number"}, "failed = 0 AND owner_id IS NOT NULL"},
}

func TestSchema020_EmbedRangesForwardAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, 19)
	cs015Seed(t, db)
	before := csTakeSnapshot(t, db, cs015Tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = rawOpenMigratedTo(t, dir, 20)
	after := csTakeSnapshot(t, db, cs015Tables)
	indexes := cs015ActualIndexes(t, db)
	for name, want := range cs020Indexes {
		if !reflect.DeepEqual(indexes[name], want) {
			t.Errorf("020 %s=%+v want %+v", name, indexes[name], want)
		}
		delete(after.master, "index "+name)
	}
	csAssertPreserved(t, before, after)
	if !reflect.DeepEqual(before.master, after.master) {
		t.Error("020 added unexpected schema objects")
	}
	baseline := csTakeSnapshot(t, db, cs015Tables)
	blob, err := fs.ReadFile(migrationsFS, "migrations/020_topic_embed_ranges.sql")
	if err != nil {
		t.Fatal(err)
	}
	csExec(t, db, string(blob))
	csAssertPreserved(t, baseline, csTakeSnapshot(t, db, cs015Tables))
	csIntegrityOK(t, db)
}

// The pending-kind index preserves the queue and its allocation high-water
// mark, including IDs whose rows were deleted before migration.
const csPendingHighID = int64(100_000)

// csSeedPendingQueue includes every kind/status and a deleted high ID.
func csSeedPendingQueue(t *testing.T, db *sql.DB) {
	t.Helper()
	for i, kind := range []coretype.PendingKind{
		coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingSummary,
		coretype.PendingEditPropagate, coretype.PendingDeletePropagate,
	} {
		for j, status := range []string{"pending", "in_progress", "done", "failed"} {
			csExec(t, db, `INSERT INTO pending_work (kind, payload_json, enqueued_at, status) VALUES (?, ?, ?, ?)`,
				string(kind), fmt.Sprintf(`{"kind":%q,"status":%q}`, kind, status), 1_700_000_100-i*10-j, status)
		}
	}
	csExec(t, db, `INSERT INTO pending_work (id, kind, payload_json, enqueued_at, status) VALUES (?, 'embed', '{}', 1, 'done')`, csPendingHighID)
	csExec(t, db, `DELETE FROM pending_work WHERE id = ?`, csPendingHighID)
}

func TestSchema021_PendingKindForwardAndReopen(t *testing.T) {
	for _, populated := range []bool{false, true} {
		name := "fresh"
		if populated {
			name = "populated_version20"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			var before csSnapshot
			var tables []string
			if populated {
				db := rawOpenMigratedTo(t, dir, 20)
				csSeedPreTopicQueryLog(t, db)
				csSeedPendingQueue(t, db)
				tables = csTableNames(t, db)
				before = csTakeSnapshot(t, db, tables)
				if got := before.sequence["pending_work"]; got != csPendingHighID {
					t.Fatalf("pre-migration queue sequence = %v, want %d", got, csPendingHighID)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}

			db := rawOpenMigratedTo(t, dir, 21)
			if v, want := csUserVersion(t, db), 21; v != want {
				t.Fatalf("user_version = %d, want %d", v, want)
			}
			if table, partial := csIndexOn(t, db, "pending_work_kind_ready"); table != "pending_work" || partial {
				t.Fatalf("pending kind index: table=%q partial=%v", table, partial)
			}
			if got, want := csIndexKeys(t, db, "pending_work_kind_ready"), []string{"kind", "status", "enqueued_at", "id"}; !slices.Equal(got, want) {
				t.Fatalf("pending kind index keys = %v, want %v", got, want)
			}
			if populated {
				after := csTakeSnapshot(t, db, tables)
				delete(after.master, "index pending_work_kind_ready")
				csAssertPreserved(t, before, after)
				if !reflect.DeepEqual(before, after) {
					t.Fatal("migration changed more than the pending kind index")
				}
			}
			csIntegrityOK(t, db)
			tables = csTableNames(t, db)
			baseline := csTakeSnapshot(t, db, tables)
			if populated {
				// Reapply the migration over its own index, as the older
				// migration rerun tests do after rewinding user_version.
				blob, err := fs.ReadFile(migrationsFS, "migrations/021_pending_kind.sql")
				if err != nil {
					t.Fatal(err)
				}
				csExec(t, db, string(blob))
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := rawOpenMigratedTo(t, dir, 21)
			after := csTakeSnapshot(t, reopened, tables)
			csAssertPreserved(t, baseline, after)
			if !reflect.DeepEqual(baseline, after) {
				t.Fatal("reopen changed schema, queue rows or sequence counters")
			}
			csExec(t, reopened, `INSERT INTO pending_work (kind, payload_json, enqueued_at, status) VALUES ('embed', '{"after":"reopen"}', 2, 'pending')`)
			wantID := int64(1)
			if populated {
				wantID = csPendingHighID + 1
			}
			if got := csDumpRows(t, reopened, `SELECT id FROM pending_work WHERE payload_json = '{"after":"reopen"}'`); !reflect.DeepEqual(got, [][]any{{wantID}}) {
				t.Fatalf("new queue ID = %v, want %d", got, wantID)
			}
			csIntegrityOK(t, reopened)
		})
	}
}

// Migration 022: six Credential/Tenant/purge tables, retiring 013's instance
// counts and 014's list exclusions. Test schema constraints here; health
// atomicity, Tenant immutability and purge transitions have their own tests.
const cs022Counts = "connector_credential_request_counts"

var cs022Tables = []string{
	"connector_credential_request_counts", "connector_credentials",
	"connector_purge_conversations", "connector_purge_population",
	"connector_purges", "connector_tenants",
}

// A complete row per table also defines its expected columns; names and IDs
// are schema-local placeholders, never Credential values.
var cs022Rows = map[string]map[string]any{
	"connector_credentials": {"instance": csInstance, "credential": "reader", "state": "Working",
		"poster_id": csPoster, "duplicate_of": nil, "needed_scope": nil},
	cs022Counts:         {"instance": csInstance, "credential": "reader", "method": "test.read", "minute_at": cs013Minute, "count": 3},
	"connector_tenants": {"instance": csInstance, "tenant_id": "T0SCHEMA01", "bound_at": cs013Minute},
	"connector_purges": {"instance": csInstance, "state": "pending", "refused_at": cs013Minute,
		"refused_population_size": 2, "fixed_at": nil, "conversation_count": nil, "completed_at": nil},
	"connector_purge_population":    {"instance": csInstance, "conversation_ref": csConv},
	"connector_purge_conversations": {"instance": csInstanceOther, "conversation_ref": csInstanceOther + ":" + csConvNative},
}

var cs022Keys = map[string][]string{
	"connector_credentials": {"instance", "credential"},
	cs022Counts:             {"instance", "credential", "method", "minute_at"},
	"connector_tenants":     {"instance"}, "connector_purges": {"instance"},
	"connector_purge_population":    {"instance", "conversation_ref"},
	"connector_purge_conversations": {"instance", "conversation_ref"},
}

// Exclude exactly the two retired tables and their primary-key indexes. Other
// connector tables, triggers, rows and sequence counters stay protected.
func cs022ExcludeRetiredTables(s *csSnapshot) {
	for _, table := range []string{cs013Counts, cs014Table} {
		delete(s.rows, table)
		delete(s.master, "table "+table)
		delete(s.master, "index sqlite_autoindex_"+table+"_1")
	}
}

func cs022Seed(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, row := range []struct{ instance, native string }{
		{csInstance, "C0SCHEMA02"}, {csInstanceOther, csConvNative}, {csInstanceOther, "C0SCHEMA02"},
		{csInstance + "x", csConvNative},
	} {
		csExec(t, db, `INSERT INTO conversations (ref, instance, native_id, kind, included) VALUES (?, ?, ?, 'public_channel', 0)`,
			row.instance+":"+row.native, row.instance, row.native)
	}
	csExec(t, db, `INSERT INTO connector_purges (instance, state, fixed_at, conversation_count) VALUES (?, 'running', ?, 1)`,
		csInstanceOther, cs013Minute)
	// Parents precede the two sets; use the existing row builder and migration
	// harness rather than a second SQL setup path.
	for _, table := range []string{"connector_credentials", cs022Counts, "connector_tenants", "connector_purges", "connector_purge_population", "connector_purge_conversations"} {
		row := cs015Insert("seed", table, cs022Rows[table], nil, "")
		csExec(t, db, row.stmt, row.args...)
	}
	csExec(t, db, `INSERT INTO connector_credentials (instance, credential, state, duplicate_of, needed_scope) VALUES (?, 'reader_other', 'Failing', 'reader', 'channels:history')`, csInstance)
}

func TestSchema022_FreshAndPopulatedUpgradeRerunReopen(t *testing.T) {
	for _, populated := range []bool{false, true} {
		t.Run(fmt.Sprintf("populated_version21=%v", populated), func(t *testing.T) {
			dir := t.TempDir()
			var before csSnapshot
			var oldTables []string
			if populated {
				db := rawOpenMigratedTo(t, dir, 21)
				csSeedPreTopicQueryLog(t, db)
				logID := insertQueryLog(t, db, "req-credential-migration", "mcp")
				csExec(t, db, cs016Insert, logID, "topic_list", `{}`)
				csSeedPendingQueue(t, db)
				oldTables = csTableNames(t, db)
				before = csTakeSnapshot(t, db, oldTables)
				for _, table := range oldTables {
					if len(before.rows[table]) == 0 {
						t.Fatalf("precondition: version-21 table %s was not populated", table)
					}
				}
				if got := before.sequence["pending_work"]; got != csPendingHighID {
					t.Fatalf("precondition: queue sequence = %v, want %d", got, csPendingHighID)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}

			s := openSchemaStoreAt(t, dir)
			t.Cleanup(func() { _ = s.Close() })
			db := s.DB()
			if got := csUserVersion(t, db); got != latestMigrationVersion(t) || got < 22 {
				t.Fatalf("user_version = %d, want latest, at least 22", got)
			}
			for _, table := range []string{cs013Counts, cs014Table} {
				if tableExists(t, db, table) {
					t.Fatalf("retired table %s still exists", table)
				}
			}
			for _, table := range cs022Tables {
				if got, want := columnNames(t, db, table), slices.Sorted(maps.Keys(cs022Rows[table])); !slices.Equal(got, want) {
					t.Errorf("%s columns = %v, want %v", table, got, want)
				}
				if n := roCount(t, db, table); n != 0 {
					t.Errorf("%s has %d rows before any new writes; old counts must not transfer", table, n)
				}
				var keys []string
				for _, r := range csDumpRows(t, db, `SELECT name FROM pragma_table_info('`+table+`') WHERE pk > 0 ORDER BY pk`) {
					keys = append(keys, r[0].(string))
				}
				if !slices.Equal(keys, cs022Keys[table]) {
					t.Errorf("%s key = %v, want %v", table, keys, cs022Keys[table])
				}
				var wantFK [][]any
				if table == "connector_purge_population" || table == "connector_purge_conversations" {
					wantFK = [][]any{
						{"conversation_ref", "conversations", "ref", "NO ACTION", "NO ACTION"},
						{"instance", "connector_purges", "instance", "NO ACTION", "NO ACTION"},
					}
				}
				if got := csDumpRows(t, db, `SELECT "from", "table", "to", on_update, on_delete FROM pragma_foreign_key_list('`+table+`') ORDER BY "from"`); !reflect.DeepEqual(got, wantFK) {
					t.Errorf("%s foreign keys = %v, want %v", table, got, wantFK)
				}
			}
			if table, partial := csIndexOn(t, db, "pending_work_kind_ready"); table != "pending_work" || partial {
				t.Fatalf("pending-work index: table=%q partial=%v", table, partial)
			}
			if got, want := csIndexKeys(t, db, "pending_work_kind_ready"), []string{"kind", "status", "enqueued_at", "id"}; !slices.Equal(got, want) {
				t.Fatalf("pending-work index keys = %v, want %v", got, want)
			}
			if populated {
				wantTables := slices.DeleteFunc(slices.Clone(oldTables), func(s string) bool { return s == cs013Counts || s == cs014Table })
				wantTables = append(wantTables, cs022Tables...)
				slices.Sort(wantTables)
				if got := csTableNames(t, db); !slices.Equal(got, wantTables) {
					t.Fatalf("tables after 022 = %v, want %v", got, wantTables)
				}
				cs022ExcludeRetiredTables(&before)
				after := csTakeSnapshot(t, db, csTableNames(t, db))
				for _, table := range cs022Tables {
					delete(after.rows, table)
					delete(after.master, "table "+table)
					delete(after.master, "index sqlite_autoindex_"+table+"_1")
				}
				csAssertPreserved(t, before, after)
				if !reflect.DeepEqual(before, after) {
					t.Fatal("022 changed more than the six new tables and retired counts/exclusions")
				}
			} else {
				csSeedConnectorRows(t, db)
			}

			cs022Seed(t, db)
			tables := csTableNames(t, db)
			baseline := csTakeSnapshot(t, db, tables)
			blob, err := fs.ReadFile(migrationsFS, "migrations/022_connector_credentials.sql")
			if err != nil {
				t.Fatal(err)
			}
			csExec(t, db, string(blob))
			after := csTakeSnapshot(t, db, tables)
			csAssertPreserved(t, baseline, after)
			if !reflect.DeepEqual(baseline, after) {
				t.Fatal("022 SQL rerun changed populated schema or rows")
			}
			csIntegrityOK(t, db)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := openSchemaStoreAt(t, dir)
			t.Cleanup(func() { _ = reopened.Close() })
			after = csTakeSnapshot(t, reopened.DB(), tables)
			csAssertPreserved(t, baseline, after)
			if !reflect.DeepEqual(baseline, after) {
				t.Fatal("reopen changed schema, populated rows or allocation counters")
			}
			if populated {
				if err := reopened.EnqueuePending(t.Context(), PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: `{"after":"022"}`, EnqueuedAt: time.Unix(2, 0)}); err != nil {
					t.Fatal(err)
				}
				if got := csDumpRows(t, reopened.DB(), `SELECT id FROM pending_work WHERE payload_json = '{"after":"022"}'`); !reflect.DeepEqual(got, [][]any{{csPendingHighID + 1}}) {
					t.Fatalf("new queue ID = %v, want %d", got, csPendingHighID+1)
				}
			}
			csIntegrityOK(t, reopened.DB())
		})
	}
}

func TestSchema022_Constraints(t *testing.T) {
	db, _ := csSeededStore(t)
	cs022Seed(t, db)
	const check = "CHECK constraint failed"
	const fk = "FOREIGN KEY constraint failed"
	nullable := map[string][]string{
		"connector_credentials": {"poster_id", "duplicate_of", "needed_scope"},
		"connector_purges":      {"refused_at", "refused_population_size", "fixed_at", "conversation_count", "completed_at"},
	}
	nonempty := map[string][]string{
		"connector_credentials":         {"instance", "credential", "state", "poster_id", "duplicate_of", "needed_scope"},
		cs022Counts:                     {"instance", "credential", "method"},
		"connector_tenants":             {"instance", "tenant_id"},
		"connector_purges":              {"instance", "state"},
		"connector_purge_population":    {"instance", "conversation_ref"},
		"connector_purge_conversations": {"instance", "conversation_ref"},
	}
	for _, table := range cs022Tables {
		t.Run(table, func(t *testing.T) {
			cases := []csCase{cs015Insert("duplicate identity", table, cs022Rows[table], nil, "UNIQUE constraint failed")}
			for _, col := range slices.Sorted(maps.Keys(cs022Rows[table])) {
				if !slices.Contains(nullable[table], col) {
					cases = append(cases, csCase{"null " + col, "UPDATE " + table + " SET " + col + " = NULL", nil, "NOT NULL constraint failed: " + table + "." + col})
				}
			}
			for _, col := range nonempty[table] {
				cases = append(cases, csCase{"empty " + col, "UPDATE " + table + " SET " + col + " = ''", nil, check})
			}
			csRunCases(t, db, cases)
		})
	}
	row := func(table, name string, over map[string]any, want string) csCase {
		return cs015Insert(name, table, cs022Rows[table], over, want)
	}
	csRunCases(t, db, []csCase{
		row("connector_credentials", "same name on another instance", map[string]any{"instance": csInstanceOther}, ""),
		row("connector_credentials", "another name on same instance", map[string]any{"credential": "reader_next"}, ""),
		row(cs022Counts, "count on another instance", map[string]any{"instance": csInstanceOther}, ""),
		row(cs022Counts, "count on another credential", map[string]any{"credential": "reader_other"}, ""),
		row(cs022Counts, "count on another method", map[string]any{"method": "test.list"}, ""),
		row(cs022Counts, "count on another minute", map[string]any{"minute_at": cs013Minute + 60}, ""),
		row(cs022Counts, "fractional minute", map[string]any{"minute_at": cs013Minute + 1}, check),
		row(cs022Counts, "zero count", map[string]any{"count": 0}, check),
		row(cs022Counts, "negative count", map[string]any{"count": -1}, check),
		row("connector_tenants", "another instance tenant", map[string]any{"instance": csInstanceOther}, ""),
		row("connector_purges", "another instance purge", map[string]any{"instance": csInstance + "x"}, ""),
		{"null optional reports", `UPDATE connector_credentials SET poster_id = NULL, duplicate_of = NULL, needed_scope = NULL`, nil, ""},
		{"null optional purge fields", `UPDATE connector_purges SET refused_at = NULL, refused_population_size = NULL, fixed_at = NULL, conversation_count = NULL, completed_at = NULL`, nil, ""},
		{"refusal lacks size", `UPDATE connector_purges SET refused_at = 1, refused_population_size = NULL`, nil, check},
		{"refusal lacks time", `UPDATE connector_purges SET refused_at = NULL, refused_population_size = 2`, nil, check},
		{"refusal has empty population", `UPDATE connector_purges SET refused_at = 1, refused_population_size = 0`, nil, check},
		{"refusal has negative population", `UPDATE connector_purges SET refused_at = 1, refused_population_size = -1`, nil, check},
		{"fixed set lacks count", `UPDATE connector_purges SET fixed_at = 1, conversation_count = NULL`, nil, check},
		{"fixed set lacks time", `UPDATE connector_purges SET fixed_at = NULL, conversation_count = 2`, nil, check},
		{"fixed set has negative count", `UPDATE connector_purges SET fixed_at = 1, conversation_count = -1`, nil, check},
		{"empty fixed set is permitted", `UPDATE connector_purges SET state = 'done', fixed_at = 1, conversation_count = 0, completed_at = 1, refused_at = NULL, refused_population_size = NULL`, nil, ""},
	})
	for _, table := range []string{"connector_purge_population", "connector_purge_conversations"} {
		t.Run(table+" references", func(t *testing.T) {
			instance := cs022Rows[table]["instance"].(string)
			other := csInstanceOther
			if instance == other {
				other = csInstance
			}
			csRunCases(t, db, []csCase{
				row(table, "another conversation in same instance", map[string]any{"conversation_ref": instance + ":C0SCHEMA02"}, ""),
				row(table, "same native conversation in another instance", map[string]any{"instance": other, "conversation_ref": other + ":" + csConvNative}, ""),
				row(table, "cross instance conversation", map[string]any{"conversation_ref": other + ":" + csConvNative}, check),
				row(table, "extended instance prefix", map[string]any{"instance": csInstance, "conversation_ref": csInstance + "x:" + csConvNative}, check),
				row(table, "missing conversation", map[string]any{"conversation_ref": instance + ":missing"}, fk),
				row(table, "existing conversation without purge record", map[string]any{"instance": csInstance + "x", "conversation_ref": csInstance + "x:" + csConvNative}, fk),
			})
		})
	}
	csIntegrityOK(t, db)
}
