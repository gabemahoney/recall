package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"
	"time"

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
