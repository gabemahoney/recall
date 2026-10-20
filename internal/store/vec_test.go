package store

// Vec0 embedding schema + write-path tests (t3.o7w.cc.gg.pc).
//
// Scope: the shape guarantees of the E3 embedding store — vec0 rows
// carry the source/scope/kind partition keys plus the item ID and
// model ID; vectors are 1024-dim; embedding writes never touch the
// canonical items table; the active-model row is a singleton; a
// re-embed replaces rather than duplicates; DeleteEmbedding cleans the
// vec0 row; EmbeddingIDsByModel lists, ascending and split by kind,
// exactly the IDs with a vector under one model (the upgrade's pre-flip
// coverage check, b.7qq); the upgrade write (WriteUpgradeEmbeddings)
// writes only the entries still holding the text they were embedded
// from, skipping and counting the rest, behind its active-model guard
// (b.kvg). It also pins the one sqlite-vec internal
// recall reads: the vec0 rowids shadow table that KNNSearch's candidate
// filter (b.xtx) and EmbeddingIDsByModel (b.7qq) depend on.
//
// Helpers here are file-local and suffixed `Vec` to avoid colliding
// with parallel test files in the same package (schema_test.go uses
// `B`, store_test.go uses `A6`, etc.).

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"

	"github.com/gabemahoney/recall/internal/coretype"
)

// -----------------------------------------------------------------------------
// Fixtures
// -----------------------------------------------------------------------------

const (
	testModelVec        = "test-model/v1"
	testModelVecAlt     = "test-model/v2"
	testEmbeddingSource = "vec-src"
	testEmbeddingScope  = "vec-scope"
)

// openVecStore opens a fresh store rooted at t.TempDir() with an
// active model ID already seeded. Most tests want the "steady state"
// where a model is active; unset-state tests open a raw store and
// manage the row themselves.
func openVecStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, testModelVec); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	return s, ctx
}

// seedItemVec inserts a canonical item so an embedding row has a real
// item ID to point at. The (source, scope, ExternalID) triple is
// distinct per caller so the UNIQUE constraint stays out of the way.
func seedItemVec(t *testing.T, s *Store, ctx context.Context, extID, text string) coretype.Item {
	t.Helper()
	it, err := s.InsertItem(ctx, coretype.Item{
		Source:     testEmbeddingSource,
		ExternalID: extID,
		Scope:      testEmbeddingScope,
		Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
		Author:     "vec-author",
		SourceRef:  "https://example.test/" + extID,
		Text:       text,
	})
	if err != nil {
		t.Fatalf("InsertItem(%q): %v", extID, err)
	}
	return it
}

// writeChunkVec writes a chunk with chunkText over items (seeded by
// seedItemVec, so one source and scope), under testModelVec, with each
// item's stored text and metadata as its constituent text and metadata,
// and fails the test unless it is written.
func writeChunkVec(t *testing.T, s *Store, ctx context.Context, chunkText string, items ...coretype.Item) coretype.Chunk {
	t.Helper()
	ids := make([]int64, len(items))
	texts := make([]string, len(items))
	metadata := make([]string, len(items))
	for i, it := range items {
		ids[i], texts[i], metadata[i] = it.ID, it.Text, it.MetadataJSON
	}
	ch, skipped, err := s.WriteChunk(ctx, ChunkWrite{
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ConstituentItemIDs: ids, ConstituentTexts: texts, ConstituentMetadata: metadata, ChunkText: chunkText,
		TSStart: items[0].Timestamp, TSEnd: items[len(items)-1].Timestamp,
		ModelID: testModelVec, Vector: mkVec(0, 1),
	})
	if err != nil || skipped {
		t.Fatalf("WriteChunk(%q) = (skipped %v, %v); want written", chunkText, skipped, err)
	}
	return ch
}

// mkVec returns a deterministic 1024-dim vector with a scalar loaded
// into one coordinate. Distinct scalars distinguish two embeddings for
// the "was it actually replaced" tests. All other coordinates are
// zero so query geometry is easy to reason about.
func mkVec(coord int, val float32) []float32 {
	if coord < 0 || coord >= EmbeddingDim {
		panic("mkVec: coord out of range")
	}
	v := make([]float32, EmbeddingDim)
	v[coord] = val
	return v
}

// snapshotItemsTable returns a deterministic serialization of every
// row in the canonical items table. Used to prove embedding writes
// don't perturb any items column, byte-for-byte.
func snapshotItemsTable(t *testing.T, s *Store) []byte {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB().QueryContext(ctx, `
		SELECT id, source, external_id, scope, timestamp, author, source_ref, text, metadata_json
		FROM items
		ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshotItemsTable query: %v", err)
	}
	defer rows.Close()

	type row struct {
		ID           int64   `json:"id"`
		Source       string  `json:"source"`
		ExternalID   string  `json:"external_id"`
		Scope        *string `json:"scope"`
		Timestamp    int64   `json:"timestamp"`
		Author       *string `json:"author"`
		SourceRef    *string `json:"source_ref"`
		Text         string  `json:"text"`
		MetadataJSON string  `json:"metadata_json"`
	}
	var out []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.ID, &r.Source, &r.ExternalID, &r.Scope,
			&r.Timestamp, &r.Author, &r.SourceRef, &r.Text, &r.MetadataJSON); err != nil {
			t.Fatalf("snapshotItemsTable scan: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("snapshotItemsTable rows: %v", err)
	}
	b, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("snapshotItemsTable marshal: %v", err)
	}
	return b
}

// countEmbeddings returns the total row count in the vec0 table.
func countEmbeddings(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM embeddings`).Scan(&n); err != nil {
		t.Fatalf("count embeddings: %v", err)
	}
	return n
}

// readVecEmbedding decodes the vec0 embedding column via vec_to_json
// so tests can verify the actual float length landed by WriteEmbedding.
// Uses vec_to_json rather than vec_length so a test failure prints the
// full vector prefix at the failure site.
func readVecEmbedding(t *testing.T, s *Store, rowKey string) []float32 {
	t.Helper()
	var raw string
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT vec_to_json(embedding) FROM embeddings WHERE row_key = ?`, rowKey,
	).Scan(&raw); err != nil {
		t.Fatalf("read embedding blob for %q: %v", rowKey, err)
	}
	var out []float32
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode embedding json for %q: %v (raw len=%d)", rowKey, err, len(raw))
	}
	return out
}

// insertRawVectorsVec inserts one vec0 row per entry under modelID, in
// one transaction, straight into the embeddings table: no item or chunk
// row is checked and no active-model guard runs (entry.Text is unused).
// It seeds vectors for IDs with no row, which WriteUpgradeEmbeddings
// skips (b.kvg), for tests of reads that look at vec0 alone.
func insertRawVectorsVec(t *testing.T, s *Store, modelID string, entries []UpgradeEmbedding) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("insertRawVectorsVec: begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO embeddings(row_key, source, scope, kind, model_id, embedding) VALUES(?, ?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatalf("insertRawVectorsVec: prepare: %v", err)
	}
	defer func() { _ = stmt.Close() }()
	for _, e := range entries {
		blob, err := sqlitevec.SerializeFloat32(e.Vector)
		if err != nil {
			t.Fatalf("insertRawVectorsVec: serialize %s %d: %v", e.Kind, e.ID, err)
		}
		if _, err := stmt.ExecContext(ctx,
			embeddingRowKey(e.Kind, e.ID, modelID), e.Source, e.Scope, string(e.Kind), modelID, blob); err != nil {
			t.Fatalf("insertRawVectorsVec: insert %s %d under %q: %v", e.Kind, e.ID, modelID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("insertRawVectorsVec: commit: %v", err)
	}
}

// -----------------------------------------------------------------------------
// sqlite-vec shadow-table dependency (b.xtx)
// -----------------------------------------------------------------------------

// TestVec0RowidsShadowTableMirrorsRowKeys pins the sqlite-vec internal
// that KNNSearch's candidate filter (b.xtx) and EmbeddingIDsByModel
// (b.7qq) read. KNNSearch drops every candidate key absent from
// embeddings_rowids.id before handing the set to vec0, because vec0
// v0.1.6 returns an empty KNN, with no error, when one key in its
// IN-set has no row; EmbeddingIDsByModel lists a model's vectors from
// the same column, so the upgrade's pre-flip coverage check sees which
// entries still need a vector. Both are only correct while the shadow
// table holds exactly the live row_keys, including after a replace, a
// write under another model, and a delete. If a sqlite-vec upgrade
// renames the table or column, or stops keeping it in step, this test
// fails before the KNN starts dropping or blanking results, or the
// coverage check starts missing entries.
func TestVec0RowidsShadowTableMirrorsRowKeys(t *testing.T) {
	const dependency = "b.xtx, b.7qq: store.KNNSearch filters candidate keys, and " +
		"store.EmbeddingIDsByModel lists a model's vectors, through sqlite-vec's vec0 " +
		"shadow table embeddings_rowids, whose id column must hold exactly the " +
		"embeddings.row_key values; rework both before changing sqlite-vec"
	s, ctx := openVecStore(t)
	a := seedItemVec(t, s, ctx, "rowids-a", "rowids a")
	b := seedItemVec(t, s, ctx, "rowids-b", "rowids b")
	c := seedItemVec(t, s, ctx, "rowids-c", "rowids c")
	write := func(id int64, kind EmbeddingKind, text string, v []float32) {
		t.Helper()
		if skipped, err := s.WriteEmbedding(ctx, Embedding{
			ID: id, Kind: kind, Source: testEmbeddingSource, Scope: testEmbeddingScope,
			ModelID: testModelVec, Text: text, Vector: v,
		}); err != nil || skipped {
			t.Fatalf("WriteEmbedding(%s %d) = (skipped %v, %v); want written", kind, id, skipped, err)
		}
	}
	// A chunk over a and b, so its chunk-kind vector has a chunk row
	// holding its text (WriteEmbedding writes no vector for an entry
	// without one, b.ug1). WriteChunk writes the chunk's vector; the
	// write below replaces it.
	ch := writeChunkVec(t, s, ctx, "rowids chunk", a, b)
	write(a.ID, EmbeddingKindItem, a.Text, mkVec(0, 1.0))
	write(ch.ID, EmbeddingKindChunk, ch.ChunkText, mkVec(1, 1.0))
	write(b.ID, EmbeddingKindItem, b.Text, mkVec(2, 1.0))
	write(b.ID, EmbeddingKindItem, b.Text, mkVec(3, 1.0)) // replace
	seedUnderModel(t, s, ctx, Embedding{
		ID: b.ID, Kind: EmbeddingKindItem, Source: testEmbeddingSource, Scope: testEmbeddingScope,
		Text: b.Text, Vector: mkVec(4, 1.0),
	}, testModelVecAlt)
	write(c.ID, EmbeddingKindItem, c.Text, mkVec(5, 1.0))
	if err := s.DeleteEmbedding(ctx, EmbeddingKindItem, c.ID); err != nil {
		t.Fatalf("DeleteEmbedding: %v", err)
	}

	column := func(query string) []string {
		t.Helper()
		rows, err := s.DB().QueryContext(ctx, query)
		if err != nil {
			t.Fatalf("%s\n%s: %v", dependency, query, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("%s\nscan %s: %v", dependency, query, err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s\n%s: %v", dependency, query, err)
		}
		return out
	}
	rowKeys := column(`SELECT row_key FROM embeddings ORDER BY row_key`)
	ids := column(`SELECT id FROM embeddings_rowids ORDER BY id`)
	if len(rowKeys) != 4 {
		t.Fatalf("embeddings row_keys = %q, want 4 (item a, the chunk, b under two models)", rowKeys)
	}
	if !slices.Equal(ids, rowKeys) {
		t.Fatalf("%s\nembeddings_rowids.id = %q\nembeddings.row_key  = %q", dependency, ids, rowKeys)
	}
}

// -----------------------------------------------------------------------------
// Constants / dim
// -----------------------------------------------------------------------------

// TestEmbeddingDimIs1024 pins SR-4.1's 1024-dim constant so any silent
// bump to the Go const (or the vec0 column declaration) fails a test
// rather than diverging from the migration.
func TestEmbeddingDimIs1024(t *testing.T) {
	if EmbeddingDim != 1024 {
		t.Fatalf("EmbeddingDim = %d, want 1024 (SR-4.1)", EmbeddingDim)
	}
}

// -----------------------------------------------------------------------------
// Row shape: partitions, kind, model_id, dim
// -----------------------------------------------------------------------------

// TestWriteEmbedding_RowShape verifies every column landed by
// WriteEmbedding on the vec0 table: row_key ("<kind>:<id>:<model_id>"
// — the model_id tail lets old and new model rows coexist during an
// E15 upgrade), source/scope/kind partition keys, model_id metadata,
// and a 1024-dim vector body.
func TestWriteEmbedding_RowShape(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "row-shape-1", "row-shape body")

	vec := mkVec(7, 0.75)
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID:      it.ID,
		Kind:    EmbeddingKindItem,
		Source:  testEmbeddingSource,
		Scope:   testEmbeddingScope,
		ModelID: testModelVec,
		Text:    it.Text,
		Vector:  vec,
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
	}

	// Metadata columns via a partition-scoped read.
	var (
		rowKey  string
		source  string
		scope   string
		kind    string
		modelID string
	)
	err := s.DB().QueryRowContext(ctx, `
		SELECT row_key, source, scope, kind, model_id
		FROM embeddings
		WHERE source = ? AND scope = ? AND kind = ? AND row_key = ?`,
		testEmbeddingSource, testEmbeddingScope, string(EmbeddingKindItem),
		embeddingRowKey(EmbeddingKindItem, it.ID, testModelVec),
	).Scan(&rowKey, &source, &scope, &kind, &modelID)
	if err != nil {
		t.Fatalf("read row shape: %v", err)
	}

	wantRowKey := embeddingRowKey(EmbeddingKindItem, it.ID, testModelVec)
	if rowKey != wantRowKey {
		t.Errorf("row_key = %q, want %q", rowKey, wantRowKey)
	}
	if source != testEmbeddingSource {
		t.Errorf("source = %q, want %q", source, testEmbeddingSource)
	}
	if scope != testEmbeddingScope {
		t.Errorf("scope = %q, want %q", scope, testEmbeddingScope)
	}
	if kind != string(EmbeddingKindItem) {
		t.Errorf("kind = %q, want %q", kind, EmbeddingKindItem)
	}
	if modelID != testModelVec {
		t.Errorf("model_id = %q, want %q", modelID, testModelVec)
	}

	// Vector body: exactly 1024 floats, and the loaded coordinate
	// round-trips (proves the DB actually stored what we passed).
	got := readVecEmbedding(t, s, rowKey)
	if len(got) != EmbeddingDim {
		t.Fatalf("stored embedding length = %d, want %d", len(got), EmbeddingDim)
	}
	if got[7] != 0.75 {
		t.Errorf("stored embedding[7] = %v, want 0.75", got[7])
	}
	// Sanity: coordinates we didn't touch stayed zero.
	for i, f := range got {
		if i == 7 {
			continue
		}
		if f != 0 {
			t.Errorf("stored embedding[%d] = %v, want 0 (only coord 7 was set)", i, f)
			break
		}
	}
}

// TestWriteEmbedding_ScopeEmptyStringPersistsAsPartition covers the
// contract that an item without a scope embeds under partition key
// scope="" — vec0 partition-key equality treats the empty string as a
// first-class value, so downstream KNN with Scope="" is a legitimate
// "no scope" filter rather than a wildcard.
func TestWriteEmbedding_ScopeEmptyStringPersistsAsPartition(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "empty-scope-1", "no scope")

	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID:      it.ID,
		Kind:    EmbeddingKindItem,
		Source:  testEmbeddingSource,
		Scope:   "", // deliberately empty
		ModelID: testModelVec,
		Text:    it.Text,
		Vector:  mkVec(3, 0.5),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
	}

	// The row is retrievable via scope="" equality.
	var scope string
	if err := s.DB().QueryRowContext(ctx,
		`SELECT scope FROM embeddings WHERE row_key = ? AND scope = ?`,
		embeddingRowKey(EmbeddingKindItem, it.ID, testModelVec), "",
	).Scan(&scope); err != nil {
		t.Fatalf("select empty-scope embedding: %v", err)
	}
	if scope != "" {
		t.Errorf("scope = %q, want empty string", scope)
	}
}

// -----------------------------------------------------------------------------
// Canonical-row isolation (SR-1.2 separation)
// -----------------------------------------------------------------------------

// TestWriteEmbedding_LeavesItemsBytewiseIdentical proves an embedding
// write does not read, write, or otherwise perturb any column of the
// canonical items table. Byte-identical serialization of the items
// snapshot before and after two WriteEmbedding calls (one insert, one
// replace) is the acceptance-criterion form of "embedding is data
// ABOUT an item, never state OF it".
func TestWriteEmbedding_LeavesItemsBytewiseIdentical(t *testing.T) {
	s, ctx := openVecStore(t)

	// Populate a few items so the snapshot has real content to
	// compare against, not just an empty table.
	itA := seedItemVec(t, s, ctx, "iso-a", "isolation A")
	itB := seedItemVec(t, s, ctx, "iso-b", "isolation B")
	itC := seedItemVec(t, s, ctx, "iso-c", "isolation C")

	before := snapshotItemsTable(t, s)

	for i, it := range []coretype.Item{itA, itB, itC} {
		if skipped, err := s.WriteEmbedding(ctx, Embedding{
			ID:      it.ID,
			Kind:    EmbeddingKindItem,
			Source:  testEmbeddingSource,
			Scope:   testEmbeddingScope,
			ModelID: testModelVec,
			Text:    it.Text,
			Vector:  mkVec(i, 1.0),
		}); err != nil || skipped {
			t.Fatalf("WriteEmbedding %d: skipped=%v err=%v", i, skipped, err)
		}
	}
	// Re-embed one item; the replace-not-duplicate path must also
	// leave items untouched.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID:      itB.ID,
		Kind:    EmbeddingKindItem,
		Source:  testEmbeddingSource,
		Scope:   testEmbeddingScope,
		ModelID: testModelVec,
		Text:    itB.Text,
		Vector:  mkVec(9, 0.9),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding replace: skipped=%v err=%v", skipped, err)
	}

	after := snapshotItemsTable(t, s)
	if string(before) != string(after) {
		t.Fatalf("items table mutated by embedding writes\n before: %s\n after:  %s", before, after)
	}
}

// TestDeleteEmbedding_LeavesItemsBytewiseIdentical is the symmetric
// guarantee on the delete path: removing an embedding row does not
// cascade into the canonical items table.
func TestDeleteEmbedding_LeavesItemsBytewiseIdentical(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "del-iso-1", "delete isolation")

	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID:      it.ID,
		Kind:    EmbeddingKindItem,
		Source:  testEmbeddingSource,
		Scope:   testEmbeddingScope,
		ModelID: testModelVec,
		Text:    it.Text,
		Vector:  mkVec(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
	}

	before := snapshotItemsTable(t, s)
	if err := s.DeleteEmbedding(ctx, EmbeddingKindItem, it.ID); err != nil {
		t.Fatalf("DeleteEmbedding: %v", err)
	}
	after := snapshotItemsTable(t, s)
	if string(before) != string(after) {
		t.Fatalf("items table mutated by DeleteEmbedding\n before: %s\n after:  %s", before, after)
	}
}

// -----------------------------------------------------------------------------
// Singleton active-model row
// -----------------------------------------------------------------------------

// TestActiveModelID_IsSingleton pins that SetActiveModelID cannot
// produce a second active_embedding_model_id row — SR-1.4's "one
// active model" invariant lives in the DB, not in convention.
func TestActiveModelID_IsSingleton(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()

	// Fresh DB: the seed row is present (from 002_embeddings) with
	// value NULL; count is already 1.
	assertActiveKeyRowCount(t, s, 1)
	if _, ok, err := s.GetActiveModelID(ctx); err != nil || ok {
		t.Fatalf("fresh GetActiveModelID = (_, %v, %v), want (_, false, nil)", ok, err)
	}

	// Set once — still one row.
	if err := s.SetActiveModelID(ctx, testModelVec); err != nil {
		t.Fatalf("SetActiveModelID first: %v", err)
	}
	assertActiveKeyRowCount(t, s, 1)
	if id, ok, err := s.GetActiveModelID(ctx); err != nil || !ok || id != testModelVec {
		t.Fatalf("GetActiveModelID after first set = (%q, %v, %v), want (%q, true, nil)", id, ok, err, testModelVec)
	}

	// Overwrite with a different ID — still one row, new value.
	if err := s.SetActiveModelID(ctx, testModelVecAlt); err != nil {
		t.Fatalf("SetActiveModelID second: %v", err)
	}
	assertActiveKeyRowCount(t, s, 1)
	if id, ok, err := s.GetActiveModelID(ctx); err != nil || !ok || id != testModelVecAlt {
		t.Fatalf("GetActiveModelID after overwrite = (%q, %v, %v), want (%q, true, nil)", id, ok, err, testModelVecAlt)
	}

	// Clear — still one row (NULL value), Get reports unset.
	if err := s.SetActiveModelID(ctx, ""); err != nil {
		t.Fatalf("SetActiveModelID clear: %v", err)
	}
	assertActiveKeyRowCount(t, s, 1)
	if id, ok, err := s.GetActiveModelID(ctx); err != nil || ok || id != "" {
		t.Fatalf("GetActiveModelID after clear = (%q, %v, %v), want (\"\", false, nil)", id, ok, err)
	}
}

func assertActiveKeyRowCount(t *testing.T, s *Store, want int) {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&n); err != nil {
		t.Fatalf("count active_model_key rows: %v", err)
	}
	if n != want {
		t.Fatalf("active_model_key row count = %d, want %d", n, want)
	}
}

// -----------------------------------------------------------------------------
// Replace-not-duplicate
// -----------------------------------------------------------------------------

// TestWriteEmbedding_ReEmbedReplaces asserts that re-embedding the
// same (kind, id) leaves exactly ONE vec0 row whose vector is the
// most recent write, not two rows (E11 delete-propagation would leak
// vectors otherwise).
func TestWriteEmbedding_ReEmbedReplaces(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "replace-1", "replace body")

	// Initial write.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 0.25),
	}); err != nil || skipped {
		t.Fatalf("first WriteEmbedding: skipped=%v err=%v", skipped, err)
	}
	if n := countEmbeddings(t, s); n != 1 {
		t.Fatalf("post-first-write count = %d, want 1", n)
	}

	// Re-embed with a different vector — still exactly one row,
	// and the stored vector matches the SECOND write.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(5, 0.99),
	}); err != nil || skipped {
		t.Fatalf("second WriteEmbedding: skipped=%v err=%v", skipped, err)
	}
	if n := countEmbeddings(t, s); n != 1 {
		t.Fatalf("post-second-write count = %d, want 1 (replace, not duplicate)", n)
	}

	got := readVecEmbedding(t, s, embeddingRowKey(EmbeddingKindItem, it.ID, testModelVec))
	if got[5] != 0.99 {
		t.Errorf("post-replace embedding[5] = %v, want 0.99", got[5])
	}
	if got[0] != 0 {
		t.Errorf("post-replace embedding[0] = %v, want 0 (first write's coord must not survive)", got[0])
	}
}

// TestWriteEmbedding_ReEmbedAcrossMovedScope covers the doc-comment
// promise that a re-embed can change partition-key columns
// (source/scope) — plain vec0 UPDATE cannot rewrite partition keys, so
// the store implements replace as DELETE+INSERT. The invariant: still
// one row, new partition values, no orphan under the old ones.
func TestWriteEmbedding_ReEmbedAcrossMovedScope(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "moved-scope-1", "scope move")

	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: "old-scope",
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("initial write: skipped=%v err=%v", skipped, err)
	}

	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: "new-scope",
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(1, 1.0),
	}); err != nil || skipped {
		t.Fatalf("moved-scope write: skipped=%v err=%v", skipped, err)
	}

	if n := countEmbeddings(t, s); n != 1 {
		t.Fatalf("post-move count = %d, want 1 (no orphan under old scope)", n)
	}
	var scope string
	if err := s.DB().QueryRowContext(ctx,
		`SELECT scope FROM embeddings WHERE row_key = ? AND scope = ?`,
		embeddingRowKey(EmbeddingKindItem, it.ID, testModelVec), "new-scope",
	).Scan(&scope); err != nil {
		t.Fatalf("read moved row: %v", err)
	}
	if scope != "new-scope" {
		t.Errorf("scope after move = %q, want new-scope", scope)
	}
}

// -----------------------------------------------------------------------------
// Delete
// -----------------------------------------------------------------------------

// TestDeleteEmbedding_RemovesRow: DeleteEmbedding on an existing row
// leaves HasEmbedding=false and COUNT(*)=0 for the target vec0 rows.
// A second delete on the same key must succeed (idempotent) per the
// doc-comment contract.
func TestDeleteEmbedding_RemovesRow(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "del-1", "delete body")

	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
	}
	has, err := s.HasEmbedding(ctx, EmbeddingKindItem, it.ID)
	if err != nil || !has {
		t.Fatalf("pre-delete HasEmbedding = (%v, %v), want (true, nil)", has, err)
	}

	if err := s.DeleteEmbedding(ctx, EmbeddingKindItem, it.ID); err != nil {
		t.Fatalf("DeleteEmbedding: %v", err)
	}
	has, err = s.HasEmbedding(ctx, EmbeddingKindItem, it.ID)
	if err != nil || has {
		t.Fatalf("post-delete HasEmbedding = (%v, %v), want (false, nil)", has, err)
	}
	if n := countEmbeddings(t, s); n != 0 {
		t.Fatalf("post-delete count = %d, want 0", n)
	}

	// Idempotent: a redundant delete is a no-op, not an error.
	if err := s.DeleteEmbedding(ctx, EmbeddingKindItem, it.ID); err != nil {
		t.Fatalf("second DeleteEmbedding: %v", err)
	}
}

// -----------------------------------------------------------------------------
// Write-path validation guards (engineer coverage sweep)
// -----------------------------------------------------------------------------

// TestWriteEmbedding_RejectsInvalidInputs exercises every field-level
// guard on the write path so a regression that drops one surfaces here
// rather than at a runtime that only kicks in for edge cases.
func TestWriteEmbedding_RejectsInvalidInputs(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "guard-1", "guard body")

	good := Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 1.0),
	}

	// Sanity: baseline is accepted.
	if skipped, err := s.WriteEmbedding(ctx, good); err != nil || skipped {
		t.Fatalf("baseline WriteEmbedding: skipped=%v err=%v", skipped, err)
	}

	cases := []struct {
		name string
		mut  func(*Embedding)
	}{
		{"empty kind", func(e *Embedding) { e.Kind = "" }},
		{"unknown kind", func(e *Embedding) { e.Kind = "bogus" }},
		{"zero id", func(e *Embedding) { e.ID = 0 }},
		{"negative id", func(e *Embedding) { e.ID = -1 }},
		{"empty model id", func(e *Embedding) { e.ModelID = "" }},
		{"empty source", func(e *Embedding) { e.Source = "" }},
		{"short vector", func(e *Embedding) { e.Vector = make([]float32, EmbeddingDim-1) }},
		{"long vector", func(e *Embedding) { e.Vector = make([]float32, EmbeddingDim+1) }},
		{"nil vector", func(e *Embedding) { e.Vector = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := good
			// Copy Vector so mut can safely swap it without aliasing.
			e.Vector = append([]float32(nil), good.Vector...)
			tc.mut(&e)
			if _, err := s.WriteEmbedding(ctx, e); err == nil {
				t.Fatalf("WriteEmbedding accepted invalid %s", tc.name)
			}
		})
	}
}

// TestWriteEmbedding_RefusesWhenActiveModelUnset pins the deliberate
// no-auto-bootstrap contract: a fresh DB (or one whose active row was
// cleared) rejects WriteEmbedding with ErrActiveModelUnset, so the
// embed worker's "probe then SetActiveModelID" step cannot be silently
// bypassed inside a write.
func TestWriteEmbedding_RefusesWhenActiveModelUnset(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()

	it := seedItemVec(t, s, ctx, "unset-1", "unset body")

	_, err = s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 1.0),
	})
	if !errors.Is(err, ErrActiveModelUnset) {
		t.Fatalf("WriteEmbedding on unset-active DB err = %v, want ErrActiveModelUnset", err)
	}
	if n := countEmbeddings(t, s); n != 0 {
		t.Fatalf("post-refusal count = %d, want 0 (no silent bootstrap)", n)
	}
}

// TestWriteEmbedding_RefusesWrongModelID: the write model ID must
// equal the DB's active ID. A mismatch returns ErrModelInactive — the
// structural SR-1.4 gate that startup routing (E15) keeps authoritative.
func TestWriteEmbedding_RefusesWrongModelID(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "wrong-mid-1", "wrong model body")

	_, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVecAlt, // active is testModelVec
		Text:    it.Text,
		Vector:  mkVec(0, 1.0),
	})
	if !errors.Is(err, ErrModelInactive) {
		t.Fatalf("WriteEmbedding with wrong model ID err = %v, want ErrModelInactive", err)
	}
	if n := countEmbeddings(t, s); n != 0 {
		t.Fatalf("post-refusal count = %d, want 0", n)
	}
}

// TestHasEmbedding_IgnoresActiveModel documents the deliberate quirk
// that HasEmbedding does NOT filter by the active model ID — E11's
// delete-propagation uses it to detect rows written under a
// since-deactivated model. This is different from the KNN read path,
// which does enforce active-model refusal (see modelid_test.go).
func TestHasEmbedding_IgnoresActiveModel(t *testing.T) {
	s, ctx := openVecStore(t)
	it := seedItemVec(t, s, ctx, "has-stale-1", "has stale body")

	// Write under active model testModelVec.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: testEmbeddingSource, Scope: testEmbeddingScope,
		ModelID: testModelVec, Text: it.Text, Vector: mkVec(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding: skipped=%v err=%v", skipped, err)
	}
	// Flip active model — the row is now written under a stale ID.
	if err := s.SetActiveModelID(ctx, testModelVecAlt); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	// HasEmbedding must still report true — the propagation queue
	// depends on being able to see stale rows.
	has, err := s.HasEmbedding(ctx, EmbeddingKindItem, it.ID)
	if err != nil {
		t.Fatalf("HasEmbedding: %v", err)
	}
	if !has {
		t.Fatalf("HasEmbedding on stale row = false, want true (HasEmbedding must not filter by active model)")
	}
}

// TestEmbeddingIDsByModel_SplitsKindsByModelAscending pins the listing
// the upgrade's pre-flip coverage check compares the pass against
// (b.7qq): for one model, exactly the item IDs and the chunk IDs with a
// vector, each in ascending numeric order (2 before 10, which a row_key
// order would reverse, and written out of order so an insertion order
// would too), whether the model is active or not. A vector under
// another model with the same ID is not listed, nor one under a model
// whose ID merely ends in ":"+model, which the query's suffix filter
// lets through and only the decoded model ID tells apart; a model with
// no vectors lists none. An empty model, a nil store and a row_key that
// passes the suffix filter but does not decode are errors.
//
// The listing reads vec0 alone, so the vectors are seeded for IDs with
// no item or chunk row, straight into vec0 (insertRawVectorsVec).
func TestEmbeddingIDsByModel_SplitsKindsByModelAscending(t *testing.T) {
	s, ctx := openVecStore(t) // active testModelVec
	suffixed := "x:" + testModelVecAlt
	seedVectors := func(model string, kind EmbeddingKind, ids ...int64) {
		t.Helper()
		var entries []UpgradeEmbedding
		for _, id := range ids {
			entries = append(entries, UpgradeEmbedding{
				Kind: kind, ID: id, Source: testEmbeddingSource, Scope: testEmbeddingScope, Vector: mkVec(0, 1),
			})
		}
		insertRawVectorsVec(t, s, model, entries)
	}
	seedVectors(testModelVec, EmbeddingKindItem, 10, 2)
	seedVectors(testModelVecAlt, EmbeddingKindItem, 10, 9)
	seedVectors(testModelVecAlt, EmbeddingKindChunk, 10, 2, 9, 3)
	seedVectors(suffixed, EmbeddingKindItem, 7)
	seedVectors(suffixed, EmbeddingKindChunk, 4)

	for _, tc := range []struct {
		name                  string
		model                 string
		wantItems, wantChunks []int64
	}{
		{"the active model: items only", testModelVec, []int64{2, 10}, nil},
		{"the upgrade's target, not the model whose ID ends in it", testModelVecAlt, []int64{9, 10}, []int64{2, 3, 9, 10}},
		{"a model ID holding a colon", suffixed, []int64{7}, []int64{4}},
		{"a model with no vectors: none", "test-model/none", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items, chunks, err := s.EmbeddingIDsByModel(ctx, tc.model)
			if err != nil {
				t.Fatalf("EmbeddingIDsByModel(%q): %v", tc.model, err)
			}
			if !slices.Equal(items, tc.wantItems) || !slices.Equal(chunks, tc.wantChunks) {
				t.Errorf("EmbeddingIDsByModel(%q) = items %v chunks %v; want items %v chunks %v",
					tc.model, items, chunks, tc.wantItems, tc.wantChunks)
			}
		})
	}

	t.Run("refused", func(t *testing.T) {
		// A store holding one row_key under the target whose ID does
		// not decode.
		bad, _ := openVecStore(t)
		blob, err := sqlitevec.SerializeFloat32(mkVec(0, 1))
		if err != nil {
			t.Fatalf("serialize vector: %v", err)
		}
		if _, err := bad.DB().ExecContext(ctx,
			`INSERT INTO embeddings (row_key, source, scope, kind, model_id, embedding) VALUES (?, ?, ?, 'item', ?, ?)`,
			"item:x9:"+testModelVecAlt, testEmbeddingSource, testEmbeddingScope, testModelVecAlt, blob); err != nil {
			t.Fatalf("insert undecodable row_key: %v", err)
		}
		for _, tc := range []struct {
			name  string
			s     *Store
			model string
		}{
			{"empty model", s, ""},
			{"nil store", nil, testModelVec},
			{"undecodable row_key under the model", bad, testModelVecAlt},
		} {
			if items, chunks, err := tc.s.EmbeddingIDsByModel(ctx, tc.model); err == nil {
				t.Errorf("%s: EmbeddingIDsByModel(%q) = items %v chunks %v, nil; want an error",
					tc.name, tc.model, items, chunks)
			}
		}
	})
}

// -----------------------------------------------------------------------------
// Upgrade write: only entries still holding their text (b.kvg)
// -----------------------------------------------------------------------------

// TestWriteUpgradeEmbeddings_WritesOnlyEntriesStillHoldingTheirText pins
// the upgrade write's check (b.kvg). The upgrade reads an entry's text,
// embeds it and only then writes, so an edit or a delete can land in
// between; an entry's vector is written only while its item's text, or
// its chunk's chunk_text, is still exactly the Text it was embedded
// from. In one batch, for both kinds, the entries still holding their
// text are written, and one whose text has changed (by as little as
// letter case) or whose row is gone is skipped and counted, leaving a
// target vector already at its row_key as it was. Replaying the batch,
// as a resume does, writes the same rows and skips the same entries.
// The active-model guard still refuses a batch first: nothing written
// and no skips counted.
func TestWriteUpgradeEmbeddings_WritesOnlyEntriesStillHoldingTheirText(t *testing.T) {
	s, ctx := openVecStore(t) // active testModelVec; the upgrade's target is testModelVecAlt
	itemA := seedItemVec(t, s, ctx, "kvg-a", "kvg item a")
	itemB := seedItemVec(t, s, ctx, "kvg-b", "kvg item b")
	itemC := seedItemVec(t, s, ctx, "kvg-c", "kvg item c")
	chunkA := writeChunkVec(t, s, ctx, "kvg chunk a", itemA, itemB)
	chunkB := writeChunkVec(t, s, ctx, "kvg chunk b", itemA, itemB)
	const gone = 1_000_000 // an ID with no item or chunk row
	entry := func(kind EmbeddingKind, id int64, text string, coord int) UpgradeEmbedding {
		return UpgradeEmbedding{
			Kind: kind, ID: id, Source: testEmbeddingSource, Scope: testEmbeddingScope, Text: text, Vector: mkVec(coord, 1),
		}
	}
	// Target vectors already at item B's and chunk B's row_keys, written
	// while their text was current.
	if skipped, err := s.WriteUpgradeEmbeddings(ctx, testModelVecAlt, []UpgradeEmbedding{
		entry(EmbeddingKindItem, itemB.ID, itemB.Text, 1),
		entry(EmbeddingKindChunk, chunkB.ID, chunkB.ChunkText, 2),
	}); err != nil || skipped != 0 {
		t.Fatalf("seed target vectors = (skipped %d, %v); want (0, nil)", skipped, err)
	}

	cases := []struct {
		name  string
		entry UpgradeEmbedding
		want  []float32 // the target vector at its row_key afterwards; nil = none
	}{
		{"item holding its text: written",
			entry(EmbeddingKindItem, itemA.ID, itemA.Text, 10), mkVec(10, 1)},
		{"item edited since its text was read: skipped, its target vector kept",
			entry(EmbeddingKindItem, itemB.ID, "kvg item b before an edit", 11), mkVec(1, 1)},
		{"item whose text differs only in letter case: skipped",
			entry(EmbeddingKindItem, itemC.ID, strings.ToUpper(itemC.Text), 12), nil},
		{"item deleted since its text was read: skipped",
			entry(EmbeddingKindItem, gone, "kvg item gone", 13), nil},
		{"chunk holding its text: written",
			entry(EmbeddingKindChunk, chunkA.ID, chunkA.ChunkText, 14), mkVec(14, 1)},
		{"chunk with another text: skipped, its target vector kept",
			entry(EmbeddingKindChunk, chunkB.ID, "kvg chunk b of another chunking", 15), mkVec(2, 1)},
		{"chunk dissolved since its text was read: skipped",
			entry(EmbeddingKindChunk, gone, "kvg chunk gone", 16), nil},
	}
	var batch []UpgradeEmbedding
	wantSkipped := 0
	for _, tc := range cases {
		batch = append(batch, tc.entry)
		if !slices.Equal(tc.want, tc.entry.Vector) { // its row_key does not end holding its vector: skipped
			wantSkipped++
		}
	}
	targetVector := func(e UpgradeEmbedding) []float32 {
		t.Helper()
		rowKey := embeddingRowKey(e.Kind, e.ID, testModelVecAlt)
		var n int
		if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM embeddings WHERE row_key = ?`, rowKey).Scan(&n); err != nil {
			t.Fatalf("count %q: %v", rowKey, err)
		}
		if n == 0 {
			return nil
		}
		return readVecEmbedding(t, s, rowKey)
	}

	for _, run := range []string{"first write", "replayed write"} {
		skipped, err := s.WriteUpgradeEmbeddings(ctx, testModelVecAlt, batch)
		if err != nil || skipped != wantSkipped {
			t.Fatalf("%s: WriteUpgradeEmbeddings = (skipped %d, %v); want (%d, nil)", run, skipped, err, wantSkipped)
		}
		for _, tc := range cases {
			if got := targetVector(tc.entry); !slices.Equal(got, tc.want) {
				t.Errorf("%s: %s: target vector has its 1 at %d (-1: no vector); want at %d (-1: none)",
					run, tc.name, slices.Index(got, 1), slices.Index(tc.want, 1))
			}
		}
	}
	var targetRows int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM embeddings WHERE model_id = ?`, testModelVecAlt).Scan(&targetRows); err != nil {
		t.Fatalf("count target rows: %v", err)
	}
	if targetRows != 4 {
		t.Errorf("target rows = %d; want 4 (items A and B, chunks A and B)", targetRows)
	}

	t.Run("under the active model the guard refuses first", func(t *testing.T) {
		before := countEmbeddings(t, s)
		skipped, err := s.WriteUpgradeEmbeddings(ctx, testModelVec, batch)
		if !errors.Is(err, ErrUpgradeModelIsActive) || skipped != 0 {
			t.Fatalf("WriteUpgradeEmbeddings under the active model = (skipped %d, %v); want (0, ErrUpgradeModelIsActive)", skipped, err)
		}
		if after := countEmbeddings(t, s); after != before {
			t.Errorf("vec0 rows = %d after the refusal; want %d (nothing written)", after, before)
		}
	})
}

// Topic vector-space layout pins. These use raw SQL, independently of the
// reclamation primitives, on the same pinned WASM runtime Store.Open uses.
const topicSpaceDependencyVec = "sqlite-vec v0.1.6 / SR-8.4: rework Topic vector-space reclamation and backup advice before changing this layout"
const topicSpaceOwnerVec = "vec-layout-owner"

func execTopicSpaceVec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("%s: %s: %v", topicSpaceDependencyVec, query, err)
	}
}

func insertTopicSpaceVec(t *testing.T, db *sql.DB, first, count int) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO topic_vectors(vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`)
	if err != nil {
		t.Fatalf("%s: %v", topicSpaceDependencyVec, err)
	}
	defer stmt.Close()
	for n := first; n < first+count; n++ {
		blob, err := sqlitevec.SerializeFloat32(mkVec(0, float32(n)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.Exec(topicVectorKey(int64(n), testModelVec), topicSpaceOwnerVec, testModelVec, blob); err != nil {
			t.Fatalf("%s: insert %d: %v", topicSpaceDependencyVec, n, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("%s: %v", topicSpaceDependencyVec, err)
	}
}

// A cold pooled connection must read a vector chunk once, rather than
// rereading its overflow pages for every point insert near its last slot.
// Page misses measure work in the shipped SQLite runtime, independently of
// the host speed that made b.b1p's small worker writes exceed their hold bound.
func TestTopicVectorSpace_BoundedColdBatchPageReads(t *testing.T) {
	s, _ := openVecStore(t)
	ctx := checkpointContext(t)
	const batch = 32
	insertTopicSpaceVec(t, s.DB(), 1, TopicChunkSlots-2*batch)
	conns := make([]*sql.Conn, 2)
	for i := range conns {
		conn, err := s.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
		t.Cleanup(func() { _ = conn.Close() })
	}
	for i, conn := range conns {
		if _, err := conn.ExecContext(ctx, `PRAGMA wal_autocheckpoint=0`); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, `PRAGMA shrink_memory`); err != nil {
			t.Fatal(err)
		}
		var pageSize int
		if err := conn.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err != nil {
			t.Fatal(err)
		}
		if err := conn.Raw(func(dc any) error {
			_, _, err := dc.(sqlite3driver.Conn).Raw().Status(sqlite3.DBSTATUS_CACHE_MISS, true)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		first := TopicChunkSlots - (2-i)*batch + 1
		for n := first; n < first+batch; n++ {
			blob, err := sqlitevec.SerializeFloat32(mkVec(0, float32(n)))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO topic_vectors(vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`,
				topicVectorKey(int64(n), testModelVec), topicSpaceOwnerVec, testModelVec, blob); err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := conn.Raw(func(dc any) error {
			misses, _, err := dc.(sqlite3driver.Conn).Raw().Status(sqlite3.DBSTATUS_CACHE_MISS, false)
			// Allow a whole cold chunk plus another chunk's worth of schema,
			// rowid and btree pages. Repeated chunk reads exceed this widely.
			bound := 2 * TopicChunkSlots * EmbeddingDim * 4 / pageSize
			t.Logf("connection %d: %d cold page misses for %d vector inserts (bound %d)", i+1, misses, batch, bound)
			if misses > bound {
				t.Errorf("connection %d rereads vector chunk pages: misses %d > %d", i+1, misses, bound)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var offset int
		if err := conn.QueryRowContext(ctx, `SELECT chunk_offset FROM topic_vectors_rowids WHERE id=?`,
			topicVectorKey(int64(first+batch-1), testModelVec)).Scan(&offset); err != nil {
			t.Fatal(err)
		}
		if want := first + batch - 2; offset != want {
			t.Fatalf("last inserted slot %d, want %d: fixture did not reach chunk end", offset, want)
		}
	}
}

func pairingTopicSpaceVec(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`SELECT c.chunk_id, v._rowid_, v.rowid FROM topic_vectors_chunks c
 LEFT JOIN topic_vectors_vector_chunks00 v ON v.rowid = c.chunk_id ORDER BY c.chunk_id`)
	if err != nil {
		t.Fatalf("%s: %v", topicSpaceDependencyVec, err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var chunk int64
		var real, declared sql.NullInt64
		if err := rows.Scan(&chunk, &real, &declared); err != nil {
			t.Fatal(err)
		}
		if !real.Valid || !declared.Valid || chunk != real.Int64 || chunk != declared.Int64 {
			t.Fatalf("%s: chunk_id=%d real _rowid_=%v declared rowid=%v; blob API pairing broken after chunk-id gaps", topicSpaceDependencyVec, chunk, real, declared)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		t.Fatalf("%s: vacuous pairing check", topicSpaceDependencyVec)
	}
}

func knnTopicSpaceVec(t *testing.T, db *sql.DB, inSet bool) []string {
	t.Helper()
	blob, err := sqlitevec.SerializeFloat32(mkVec(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	query := `SELECT vector_key, distance FROM topic_vectors WHERE embedding MATCH ? AND k = ? AND owner = ? AND model_id = ?`
	args := []any{blob, TopicCompactionBatchLimit, topicSpaceOwnerVec, testModelVec}
	if inSet {
		query += ` AND vector_key IN (?, ?)`
		args = append(args, topicVectorKey(TopicChunkSlots+1, testModelVec), topicVectorKey(TopicChunkSlots+2, testModelVec))
	}
	query += ` ORDER BY distance`
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatalf("%s: KNN: %v", topicSpaceDependencyVec, err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var key string
		var distance float64
		if err := rows.Scan(&key, &distance); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s:%g", key, distance))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: KNN: %v", topicSpaceDependencyVec, err)
	}
	if len(got) == 0 {
		t.Fatalf("%s: vacuous KNN check", topicSpaceDependencyVec)
	}
	return got
}

// First leave a gap by deleting an empty older chunk. A backup must preserve
// the real blob row ids, not merely its declared rowid column. Each copy must
// also answer both KNN forms unchanged and allocate a later chunk correctly.
func TestTopicVectorSpaceLayout_CopiesKeepPairingAfterGaps(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"vacuum_into", "backup_api", "vacuum_in_place"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			s, _ := openVecStore(t)
			insertTopicSpaceVec(t, s.DB(), 1, 2*TopicChunkSlots)
			for n := 1; n <= TopicChunkSlots; n++ {
				execTopicSpaceVec(t, s.DB(), `DELETE FROM topic_vectors WHERE vector_key = ?`, topicVectorKey(int64(n), testModelVec))
			}
			// No production reclamation helper participates in this layout pin.
			var older int64
			if err := s.DB().QueryRow(`SELECT min(chunk_id) FROM topic_vectors_chunks`).Scan(&older); err != nil {
				t.Fatal(err)
			}
			execTopicSpaceVec(t, s.DB(), `DELETE FROM topic_vectors_chunks WHERE chunk_id = ?`, older)
			execTopicSpaceVec(t, s.DB(), `DELETE FROM topic_vectors_vector_chunks00 WHERE _rowid_ = ?`, older)
			pairingTopicSpaceVec(t, s.DB())
			before := [][]string{knnTopicSpaceVec(t, s.DB(), false), knnTopicSpaceVec(t, s.DB(), true)}
			target := s.DB()
			if method == "vacuum_in_place" {
				execTopicSpaceVec(t, target, `VACUUM`)
			} else {
				path := filepath.Join(t.TempDir(), "copy.db")
				if method == "vacuum_into" {
					execTopicSpaceVec(t, target, `VACUUM INTO ?`, path)
				} else {
					conn, err := target.Conn(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					err = conn.Raw(func(c any) error { return c.(sqlite3driver.Conn).Raw().Backup("main", path) })
					conn.Close()
					if err != nil {
						t.Fatalf("%s: driver backup: %v", topicSpaceDependencyVec, err)
					}
				}
				db, err := sql.Open(DriverName, "file:"+path+"?_pragma=busy_timeout(5000)")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				target = db
			}
			pairingTopicSpaceVec(t, target)
			after := [][]string{knnTopicSpaceVec(t, target, false), knnTopicSpaceVec(t, target, true)}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("%s: copy changed KNN results/distances", topicSpaceDependencyVec)
			}
			var highest int64
			if err := target.QueryRow(`SELECT max(chunk_id) FROM topic_vectors_chunks`).Scan(&highest); err != nil {
				t.Fatal(err)
			}
			insertTopicSpaceVec(t, target, 2*TopicChunkSlots+1, 1)
			pairingTopicSpaceVec(t, target)
			var next int64
			if err := target.QueryRow(`SELECT max(chunk_id) FROM topic_vectors_chunks`).Scan(&next); err != nil {
				t.Fatal(err)
			}
			if next <= highest {
				t.Fatalf("%s: full newest chunk did not allocate a growing chunk id", topicSpaceDependencyVec)
			}
			var got []byte
			if err := target.QueryRow(`SELECT embedding FROM topic_vectors WHERE vector_key = ?`, topicVectorKey(2*TopicChunkSlots+1, testModelVec)).Scan(&got); err != nil {
				t.Fatalf("%s: new chunk point read: %v", topicSpaceDependencyVec, err)
			}
			want, _ := sqlitevec.SerializeFloat32(mkVec(0, 2*TopicChunkSlots+1))
			if !slices.Equal(got, want) {
				t.Fatalf("%s: new chunk vector changed", topicSpaceDependencyVec)
			}
		})
	}
}

// snapshotTopicSpaceVec retains every SQL storage class and every blob byte.
func snapshotTopicSpaceVec(t *testing.T, db *sql.DB, query string, args ...any) [][]any {
	t.Helper()
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatalf("%s: snapshot %s: %v", topicSpaceDependencyVec, query, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if blob, ok := v.([]byte); ok {
				values[i] = slices.Clone(blob)
			}
		}
		out = append(out, values)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestTopicVectorSpaceLayout_DeleteAndInsertRoles(t *testing.T) {
	t.Parallel()
	s, _ := openVecStore(t)
	db := s.DB()
	expectedColumns := map[string][]string{
		"topic_vectors_info":            {"key", "value"},
		"topic_vectors_chunks":          {"chunk_id", "size", "sequence_id", "partition00", "partition01", "validity", "rowids"},
		"topic_vectors_rowids":          {"rowid", "id", "chunk_id", "chunk_offset"},
		"topic_vectors_vector_chunks00": {"rowid", "vectors"},
	}
	tables := snapshotTopicSpaceVec(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'topic_vectors_*' ORDER BY name`)
	if len(tables) != len(expectedColumns) {
		t.Fatalf("%s: shadow tables=%v", topicSpaceDependencyVec, tables)
	}
	for name, want := range expectedColumns {
		columns := snapshotTopicSpaceVec(t, db, `SELECT name FROM pragma_table_info(?) ORDER BY cid`, name)
		var got []string
		for _, col := range columns {
			got = append(got, col[0].(string))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s: %s columns=%v want=%v", topicSpaceDependencyVec, name, got, want)
		}
	}

	// The blob primary key deliberately does not alias the real row id;
	// chunk and row-id allocators are INTEGER AUTOINCREMENT keys.
	for _, tc := range []struct {
		table, column, kind string
		pk                  int64
	}{
		{"topic_vectors_chunks", "chunk_id", "INTEGER", 1},
		{"topic_vectors_rowids", "rowid", "INTEGER", 1},
		{"topic_vectors_rowids", "id", "TEXT", 0},
		{"topic_vectors_vector_chunks00", "rowid", "", 1},
		{"topic_vectors_vector_chunks00", "vectors", "BLOB", 0},
	} {
		var kind string
		var pk int64
		if err := db.QueryRow(`SELECT type,pk FROM pragma_table_info(?) WHERE name=?`, tc.table, tc.column).Scan(&kind, &pk); err != nil {
			t.Fatalf("%s: %v", topicSpaceDependencyVec, err)
		}
		if kind != tc.kind || pk != tc.pk {
			t.Fatalf("%s: %s.%s type/primary role=(%s,%d), want (%s,%d)", topicSpaceDependencyVec, tc.table, tc.column, kind, pk, tc.kind, tc.pk)
		}
	}
	for _, table := range []string{"topic_vectors_chunks", "topic_vectors_rowids"} {
		var ddl string
		if err := db.QueryRow(`SELECT sql FROM sqlite_master WHERE name=?`, table).Scan(&ddl); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.ToUpper(ddl), "AUTOINCREMENT") {
			t.Fatalf("%s: %s lost monotonic allocation", topicSpaceDependencyVec, table)
		}
	}
	insertTopicSpaceVec(t, db, 1, 2*TopicChunkSlots+1)
	// Another owner/model each get their own chunk, never this owner's newest.
	blob, _ := sqlitevec.SerializeFloat32(mkVec(0, -1))
	for _, partition := range [][2]string{{topicSpaceOwnerVec + "-other", testModelVec}, {topicSpaceOwnerVec, testModelVecAlt}} {
		execTopicSpaceVec(t, db, `INSERT INTO topic_vectors(vector_key, owner, model_id, embedding) VALUES (?, ?, ?, ?)`, partition[0]+partition[1], partition[0], partition[1], blob)
	}
	pairingTopicSpaceVec(t, db)
	chunksBefore := snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_chunks ORDER BY chunk_id`)
	blobsBefore := snapshotTopicSpaceVec(t, db, `SELECT _rowid_, rowid, vectors FROM topic_vectors_vector_chunks00 ORDER BY _rowid_`)
	infoBefore := snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_info ORDER BY key`)
	seqBefore := snapshotTopicSpaceVec(t, db, `SELECT * FROM sqlite_sequence ORDER BY name`)
	var row, chunk, offset int64
	key := topicVectorKey(1, testModelVec)
	if err := db.QueryRow(`SELECT rowid, chunk_id, chunk_offset FROM topic_vectors_rowids WHERE id=?`, key).Scan(&row, &chunk, &offset); err != nil {
		t.Fatal(err)
	}
	mappingsBefore := snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_rowids WHERE rowid<>? ORDER BY rowid`, row)
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors WHERE vector_key=?`, key)
	chunksAfter := snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_chunks ORDER BY chunk_id`)
	expected := chunksBefore
	valid := slices.Clone(expected[0][5].([]byte))
	valid[offset/8] &^= 1 << uint(offset%8)
	expected[0][5] = valid
	if !reflect.DeepEqual(chunksAfter, expected) {
		t.Fatalf("%s: point deletion changed more than its single validity bit", topicSpaceDependencyVec)
	}
	if !reflect.DeepEqual(blobsBefore, snapshotTopicSpaceVec(t, db, `SELECT _rowid_, rowid, vectors FROM topic_vectors_vector_chunks00 ORDER BY _rowid_`)) ||
		!reflect.DeepEqual(infoBefore, snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_info ORDER BY key`)) ||
		!reflect.DeepEqual(seqBefore, snapshotTopicSpaceVec(t, db, `SELECT * FROM sqlite_sequence ORDER BY name`)) {
		t.Fatalf("%s: point deletion changed vector bytes, info or sequence", topicSpaceDependencyVec)
	}
	if got := snapshotTopicSpaceVec(t, db, `SELECT rowid FROM topic_vectors_rowids WHERE rowid=?`, row); len(got) != 0 {
		t.Fatalf("%s: deleted row-id mapping remains", topicSpaceDependencyVec)
	}
	if !reflect.DeepEqual(mappingsBefore, snapshotTopicSpaceVec(t, db, `SELECT * FROM topic_vectors_rowids ORDER BY rowid`)) {
		t.Fatalf("%s: point delete changed unrelated row-id mappings", topicSpaceDependencyVec)
	}
	// The old invalid slot stays unused while the newest's first free slot wins.
	insertTopicSpaceVec(t, db, 2*TopicChunkSlots+2, 1)
	var placed, slot int64
	if err := db.QueryRow(`SELECT chunk_id, chunk_offset FROM topic_vectors_rowids WHERE id=?`, topicVectorKey(2*TopicChunkSlots+2, testModelVec)).Scan(&placed, &slot); err != nil {
		t.Fatal(err)
	}
	if placed == chunk || slot != 1 {
		t.Fatalf("%s: insert reused older chunk or skipped newest first free slot: chunk=%d slot=%d", topicSpaceDependencyVec, placed, slot)
	}
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors WHERE vector_key=?`, topicVectorKey(2*TopicChunkSlots+1, testModelVec))
	insertTopicSpaceVec(t, db, 2*TopicChunkSlots+3, 1)
	if err := db.QueryRow(`SELECT chunk_id, chunk_offset FROM topic_vectors_rowids WHERE id=?`, topicVectorKey(2*TopicChunkSlots+3, testModelVec)).Scan(&placed, &slot); err != nil {
		t.Fatal(err)
	}
	if placed != chunksBefore[2][0].(int64) || slot != 0 {
		t.Fatalf("%s: newest deleted first slot not reused", topicSpaceDependencyVec)
	}
	// Each chunk's slot encoding independently mirrors its live row-id mappings.
	mappings := snapshotTopicSpaceVec(t, db, `SELECT rowid, chunk_id, chunk_offset FROM topic_vectors_rowids ORDER BY rowid`)
	validSlots := 0
	for _, c := range snapshotTopicSpaceVec(t, db, `SELECT chunk_id, size, partition00, partition01, validity, rowids FROM topic_vectors_chunks ORDER BY chunk_id`) {
		if c[1] != int64(TopicChunkSlots) || len(c[4].([]byte)) != TopicChunkSlots/8 || len(c[5].([]byte)) != TopicChunkSlots*8 {
			t.Fatalf("%s: chunk sizes changed", topicSpaceDependencyVec)
		}
		for slot := 0; slot < TopicChunkSlots; slot++ {
			if c[4].([]byte)[slot/8]&(1<<uint(slot%8)) == 0 {
				continue
			}
			validSlots++
			id := int64(binary.LittleEndian.Uint64(c[5].([]byte)[slot*8 : (slot+1)*8]))
			if !slices.ContainsFunc(mappings, func(m []any) bool { return m[0] == id && m[1] == c[0] && m[2] == int64(slot) }) {
				t.Fatalf("%s: valid slot missing matching row-id record", topicSpaceDependencyVec)
			}
		}
	}
	if validSlots != len(mappings) {
		t.Fatalf("%s: valid slots=%d row-id rows=%d", topicSpaceDependencyVec, validSlots, len(mappings))
	}
	for _, row := range snapshotTopicSpaceVec(t, db, `SELECT length(vectors) FROM topic_vectors_vector_chunks00`) {
		if row[0] != int64(TopicChunkSlots*EmbeddingDim*4) {
			t.Fatalf("%s: vector chunk byte length=%v", topicSpaceDependencyVec, row[0])
		}
	}
}

func TestTopicVectorSpaceLayout_EmptyOlderDeletionIsIsolated(t *testing.T) {
	t.Parallel()
	s, _ := openVecStore(t)
	db := s.DB()
	insertTopicSpaceVec(t, db, 1, 2*TopicChunkSlots)
	for n := 1; n <= TopicChunkSlots; n++ {
		execTopicSpaceVec(t, db, `DELETE FROM topic_vectors WHERE vector_key=?`, topicVectorKey(int64(n), testModelVec))
	}
	before := [][]string{knnTopicSpaceVec(t, db, false), knnTopicSpaceVec(t, db, true)}
	var older int64
	if err := db.QueryRow(`SELECT min(chunk_id) FROM topic_vectors_chunks`).Scan(&older); err != nil {
		t.Fatal(err)
	}
	pointKey := topicVectorKey(TopicChunkSlots+1, testModelVec)
	pointBefore := snapshotTopicSpaceVec(t, db, `SELECT embedding FROM topic_vectors WHERE vector_key=?`, pointKey)
	queries := []string{`SELECT * FROM topic_vectors_info ORDER BY key`, `SELECT * FROM topic_vectors_rowids ORDER BY rowid`, `SELECT * FROM sqlite_sequence ORDER BY name`, `SELECT * FROM topic_vectors_chunks WHERE chunk_id>? ORDER BY chunk_id`, `SELECT _rowid_,rowid,vectors FROM topic_vectors_vector_chunks00 WHERE _rowid_>? ORDER BY _rowid_`, `SELECT vector_key, owner, model_id, embedding FROM topic_vectors ORDER BY vector_key`}
	var snapshots [][][]any
	for _, query := range queries {
		var args []any
		if strings.Contains(query, "?") {
			args = []any{older}
		}
		snapshots = append(snapshots, snapshotTopicSpaceVec(t, db, query, args...))
	}
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors_chunks WHERE chunk_id=?`, older)
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors_vector_chunks00 WHERE _rowid_=?`, older)
	for i, query := range queries {
		var args []any
		if strings.Contains(query, "?") {
			args = []any{older}
		}
		if !reflect.DeepEqual(snapshots[i], snapshotTopicSpaceVec(t, db, query, args...)) {
			t.Fatalf("%s: older-chunk delete changed %s", topicSpaceDependencyVec, query)
		}
	}
	if !reflect.DeepEqual(before, [][]string{knnTopicSpaceVec(t, db, false), knnTopicSpaceVec(t, db, true)}) {
		t.Fatalf("%s: older-chunk deletion changed KNN", topicSpaceDependencyVec)
	}
	if !reflect.DeepEqual(pointBefore, snapshotTopicSpaceVec(t, db, `SELECT embedding FROM topic_vectors WHERE vector_key=?`, pointKey)) {
		t.Fatalf("%s: older deletion changed key point read", topicSpaceDependencyVec)
	}
	pairingTopicSpaceVec(t, db)
	insertTopicSpaceVec(t, db, 2*TopicChunkSlots+1, TopicChunkSlots+1)
	pairingTopicSpaceVec(t, db)
	blob, _ := sqlitevec.SerializeFloat32(mkVec(0, -1))
	execTopicSpaceVec(t, db, `INSERT INTO topic_vectors(vector_key,owner,model_id,embedding) VALUES(?,?,?,?)`, topicSpaceOwnerVec+"-later", topicSpaceOwnerVec+"-other", testModelVec, blob)
	pairingTopicSpaceVec(t, db)
}

// Deleting the table-highest pair makes AUTOINCREMENT and max+1 diverge.
// Reclamation must therefore always retain each partition's newest chunk.
func TestTopicVectorSpaceLayout_DeletingHighestBreaksNextBlobOpen(t *testing.T) {
	t.Parallel()
	s, _ := openVecStore(t)
	db := s.DB()
	insertTopicSpaceVec(t, db, 1, TopicChunkSlots+1)
	var highest int64
	if err := db.QueryRow(`SELECT max(chunk_id) FROM topic_vectors_chunks`).Scan(&highest); err != nil {
		t.Fatal(err)
	}
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors_chunks WHERE chunk_id=?`, highest)
	execTopicSpaceVec(t, db, `DELETE FROM topic_vectors_vector_chunks00 WHERE _rowid_=?`, highest)
	blob, _ := sqlitevec.SerializeFloat32(mkVec(0, -1))
	_, err := db.Exec(`INSERT INTO topic_vectors(vector_key,owner,model_id,embedding) VALUES(?,?,?,?)`, topicSpaceOwnerVec+"-failure", topicSpaceOwnerVec+"-new", testModelVec, blob)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "blob") {
		t.Fatalf("%s: deleting highest must fail next vector blob open, got %v", topicSpaceDependencyVec, err)
	}
}
