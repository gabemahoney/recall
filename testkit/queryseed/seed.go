// Package queryseed supplies a bulk SQL fixture for query bind-limit tests.
// It deliberately imports no store or core code so their in-package tests
// can share the same seed without an import cycle.
package queryseed

import (
	"database/sql"
	"testing"
)

const (
	// VariableLimit is the shipped SQLite runtime's per-statement bind limit.
	VariableLimit = 32_766
	Source        = "bind-limit-source"
	Scope         = "bind-limit-visible"
	HiddenScope   = "bind-limit-hidden"
	Text          = "bindlimitword"
	SelectedText  = Text + " selectedword"
	SelectedKey   = "bind-limit-selected"
	SelectedValue = "yes"
)

// AllDistinctiveLiterals registers this fixture with the corpus-literal lint.
// Generic annotation keys and values are deliberately excluded.
var AllDistinctiveLiterals = []string{Source, Scope, HiddenScope, Text, SelectedText, SelectedKey}

// Seed inserts count items, their FTS rows and a distinct sequence annotation
// on each in one transaction. The first item has a selected metadata pair;
// the last has the same pair as an annotation. With pairs, every two items
// form one chunk and the last chunk is in HiddenScope. No vectors are needed
// for store reads; core tests embed just the two selected items.
func Seed(tb testing.TB, db *sql.DB, count int, pairs bool) (ids, chunks []int64) {
	tb.Helper()
	ctx := tb.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var first int64
	if err := tx.QueryRowContext(ctx, `SELECT coalesce(max(id), 0) + 1 FROM items`).Scan(&first); err != nil {
		tb.Fatal(err)
	}
	exec := func(q string, args ...any) {
		tb.Helper()
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			tb.Fatalf("seed bind-limit population: %v", err)
		}
	}
	exec(`WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x+1 < ?)
		INSERT INTO items(id, source, external_id, scope, timestamp, text, metadata_json)
		SELECT ?+x, ?, 'bind-' || x,
		       CASE WHEN ? AND x >= ?-2 THEN ? ELSE ? END,
		       1700000000+x, CASE WHEN x IN (0, ?-1) THEN ? ELSE ? END,
		       CASE WHEN x=0 THEN json_object(?, ?) ELSE '{}' END FROM n`,
		count, first, Source, pairs, count, HiddenScope, Scope, count, SelectedText, Text, SelectedKey, SelectedValue)
	exec(`INSERT INTO search_fts(rowid, text, kind, ref_id)
		SELECT id, text, 'item', id FROM items WHERE source=?`, Source)
	exec(`INSERT INTO annotations(item_id, kind, key, value, attached_at)
		SELECT id, 'kv', 'sequence', cast(id AS TEXT), timestamp FROM items WHERE source=?`, Source)
	exec(`INSERT INTO annotations(item_id, kind, key, value, attached_at)
		VALUES (?, 'kv', ?, ?, ?)`, first+int64(count)-1, SelectedKey, SelectedValue, 1700000000+count-1)
	for i := range count {
		ids = append(ids, first+int64(i))
	}
	if pairs {
		if count%2 != 0 {
			tb.Fatal("paired chunk seed needs an even item count")
		}
		var firstChunk int64
		if err := tx.QueryRowContext(ctx, `SELECT coalesce(max(id), 0)+1 FROM chunks`).Scan(&firstChunk); err != nil {
			tb.Fatal(err)
		}
		exec(`INSERT INTO chunks(id, source, scope, constituent_item_ids, chunk_text, ts_start, ts_end)
			SELECT ?+(id-?)/2, source, scope, json_array(id, id+1), text, timestamp, timestamp+1
			FROM items WHERE source=? AND (id-?)%2=0`, firstChunk, first, Source, first)
		for i := range count / 2 {
			chunks = append(chunks, firstChunk+int64(i))
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	return ids, chunks
}
