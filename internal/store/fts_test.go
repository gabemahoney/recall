package store

import (
	"context"
	"testing"
)

// ftsRowCount returns the number of item-kind rows in search_fts.
func ftsItemRowCount(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM search_fts WHERE kind = 'item'`,
	).Scan(&n); err != nil {
		t.Fatalf("count search_fts: %v", err)
	}
	return n
}

// TestFTS_GainsEntryOnInsert confirms InsertItem writes an FTS row whose
// rowid == the item's id and kind == 'item'.
func TestFTS_GainsEntryOnInsert(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	before := ftsItemRowCount(t, s)

	it, err := s.InsertItem(ctx, makeSchemaItem("ext-fts-1", "hello searchable world"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}

	after := ftsItemRowCount(t, s)
	if after != before+1 {
		t.Errorf("FTS row count did not track insert: before=%d after=%d", before, after)
	}

	// The FTS rowid == item id, kind='item', ref_id == item id.
	var rowid, refID int64
	var kind string
	if err := s.DB().QueryRowContext(ctx,
		`SELECT rowid, kind, ref_id FROM search_fts WHERE rowid = ?`, it.ID,
	).Scan(&rowid, &kind, &refID); err != nil {
		t.Fatalf("select fts row: %v", err)
	}
	if rowid != it.ID {
		t.Errorf("fts rowid: got %d want %d", rowid, it.ID)
	}
	if kind != "item" {
		t.Errorf("fts kind: got %q want %q", kind, "item")
	}
	if refID != it.ID {
		t.Errorf("fts ref_id: got %d want %d", refID, it.ID)
	}
}

// TestFTS_LosesEntryOnItemDeleteSameTx exercises the "delete item +
// delete FTS row in the SAME transaction" pattern that atomicity requires.
// The store has no DeleteItem API yet; the schema-level invariant
// is what we're proving, so raw SQL is fair game.
func TestFTS_LosesEntryOnItemDeleteSameTx(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	it, err := s.InsertItem(ctx, makeSchemaItem("ext-fts-del", "delete me"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	before := ftsItemRowCount(t, s)
	if before < 1 {
		t.Fatalf("precondition: expected at least one FTS row, got %d", before)
	}

	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM items WHERE id = ?`, it.ID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("delete item: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM search_fts WHERE rowid = ?`, it.ID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("delete fts: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	after := ftsItemRowCount(t, s)
	if after != before-1 {
		t.Errorf("FTS row count did not track delete: before=%d after=%d", before, after)
	}

	// FTS row for this id is gone.
	var n int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM search_fts WHERE rowid = ?`, it.ID,
	).Scan(&n); err != nil {
		t.Fatalf("count residual: %v", err)
	}
	if n != 0 {
		t.Errorf("FTS row for deleted item id=%d still present (%d rows)", it.ID, n)
	}
}

// TestFTS_RolledBackInsertLeavesNoResidue: atomicity story.
// A failed InsertItem (here forced by a UNIQUE(source, external_id)
// collision) must leave FTS row count exactly unchanged.
func TestFTS_RolledBackInsertLeavesNoResidue(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	if _, err := s.InsertItem(ctx, makeSchemaItem("ext-fts-dup", "first")); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	baseline := ftsItemRowCount(t, s)

	// Second insert with same (source, external_id) must fail.
	if _, err := s.InsertItem(ctx, makeSchemaItem("ext-fts-dup", "second")); err == nil {
		t.Fatalf("expected duplicate insert to fail")
	}

	after := ftsItemRowCount(t, s)
	if after != baseline {
		t.Errorf("rolled-back insert left FTS residue: baseline=%d after=%d", baseline, after)
	}
}

// TestFTS_RowCountTracksItemCount inserts several items and asserts the
// FTS item-row count matches the items table item count throughout.
func TestFTS_RowCountTracksItemCount(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	check := func(label string) {
		t.Helper()
		var items int
		if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&items); err != nil {
			t.Fatalf("%s: count items: %v", label, err)
		}
		fts := ftsItemRowCount(t, s)
		if items != fts {
			t.Errorf("%s: items=%d fts=%d (must be equal)", label, items, fts)
		}
	}

	check("empty")

	ids := make([]int64, 0, 3)
	for i, ext := range []string{"ext-fts-c-1", "ext-fts-c-2", "ext-fts-c-3"} {
		it, err := s.InsertItem(ctx, makeSchemaItem(ext, "row"))
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		ids = append(ids, it.ID)
		check("after insert " + ext)
	}

	// Delete one item + its FTS row atomically, count still matches.
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM items WHERE id = ?`, ids[1]); err != nil {
		_ = tx.Rollback()
		t.Fatalf("delete item: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM search_fts WHERE rowid = ?`, ids[1]); err != nil {
		_ = tx.Rollback()
		t.Fatalf("delete fts: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	check("after delete")
}

// TestFTS_MatchQueryHitsInsertedItem — light end-to-end proof that the
// FTS index is actually searchable (not just row-counted). We're not
// exercising ranking, only that MATCH surfaces the row.
func TestFTS_MatchQueryHitsInsertedItem(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	it, err := s.InsertItem(ctx, makeSchemaItem("ext-fts-match", "the quick brown fox jumps"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}

	rows, err := s.DB().QueryContext(ctx,
		`SELECT rowid FROM search_fts WHERE search_fts MATCH ? AND kind = 'item'`,
		"quick",
	)
	if err != nil {
		t.Fatalf("MATCH query: %v", err)
	}
	defer rows.Close()

	var found bool
	for rows.Next() {
		var rowid int64
		if err := rows.Scan(&rowid); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if rowid == it.ID {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if !found {
		t.Errorf("MATCH 'quick' did not surface inserted item id=%d", it.ID)
	}
}
