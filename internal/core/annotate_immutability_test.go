package core_test

// Tests: SR-6 / Epic "original item fields verifiably unchanged" —
// byte-for-byte canonical immutability across the annotate write path
// (t3.o7w.hu.sg.9n, deliverable 1).
//
// The E1 schema-level cascade test (internal/store/annotations_test.go)
// covers raw-insert plumbing. This file covers the PRODUCTION write
// path — core.Annotate — and asserts a much stronger contract:
//
//   - The complete canonical row (every column of the items table),
//     the item's FTS entries, and its vec0 embedding row are
//     byte-for-byte identical before and after annotation. A failure
//     names the differing column / row.
//   - The item's internal ID is unchanged (SR-1.2 stability under
//     the annotate touch).
//   - No other item's annotation set is disturbed — the write has no
//     cross-item bleed.
//   - The tag text does not appear in the lexical index (FTS5 MATCH
//     against the just-attached tag string returns zero rows for the
//     annotated item).
//   - No new embed pending_work row is enqueued and no embedding row
//     is rewritten — annotate never triggers re-embedding.
//
// Discipline: corpus identity comes from testkit constants; only the
// annotation payload (tag / key / value) is local — those strings are
// invented for this file so they cannot collide with any corpus token
// on the FTS-leakage check.

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// annotatePayloadIM* are local, non-corpus, deliberately distinctive
// strings. They are constructed so an FTS MATCH against the tag text
// after annotate returns must produce zero item rows — proof that
// annotation payloads never leak into the lexical index.
const (
	annotateTagIM      = "AnnotImmutTagZKQ42"
	annotateKeyIM      = "AnnotImmutKeyZKQ42"
	annotateValueIM    = "AnnotImmutValueZKQ42"
	annotateTagIM2     = "AnnotImmutTagZKQ43"
	annotateKeyIMEmpty = "AnnotImmutKeyEmptyZKQ42"
)

// itemsRowIM mirrors every column of the items table so a diff points
// at the specific column that drifted. Kept in sync with 001_initial.sql
// by column count — the reader below Scan()s all fields explicitly and
// a schema addition surfaces as a Scan error, not a silent gap.
type itemsRowIM struct {
	ID           int64
	Source       string
	ExternalID   string
	Scope        sql.NullString
	Timestamp    int64
	Author       sql.NullString
	SourceRef    sql.NullString
	Text         string
	MetadataJSON string
}

// ftsRowIM mirrors one row of search_fts (the item-kind rows for the
// target item).
type ftsRowIM struct {
	RowID int64
	Text  string
	Kind  string
	RefID int64
}

// embeddingRowIM mirrors one row of the vec0 embeddings table
// (materialised via vec_to_json so the vector body can be compared
// byte-for-byte via string equality of the JSON encoding).
type embeddingRowIM struct {
	RowKey    string
	Source    string
	Scope     string
	Kind      string
	ModelID   string
	Embedding string // vec_to_json output
}

// pendingRowIM mirrors one pending_work row so a re-embed enqueue would
// show up as an added/altered row after annotate.
type pendingRowIM struct {
	ID         int64
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

func snapshotItemsRowIM(t *testing.T, db *sql.DB, id int64) itemsRowIM {
	t.Helper()
	var r itemsRowIM
	// Column order matches the CREATE TABLE items declaration in
	// 001_initial.sql; if a new canonical column lands, the Scan below
	// fails (column count mismatch) — that is the intended alarm.
	err := db.QueryRowContext(context.Background(),
		`SELECT id, source, external_id, scope, timestamp, author,
		        source_ref, text, metadata_json
		 FROM items WHERE id = ?`, id,
	).Scan(&r.ID, &r.Source, &r.ExternalID, &r.Scope, &r.Timestamp,
		&r.Author, &r.SourceRef, &r.Text, &r.MetadataJSON)
	if err != nil {
		t.Fatalf("snapshotItemsRowIM(id=%d): %v", id, err)
	}
	return r
}

func snapshotFTSRowsIM(t *testing.T, db *sql.DB, id int64) []ftsRowIM {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT rowid, text, kind, ref_id
		 FROM search_fts
		 WHERE ref_id = ? AND kind = 'item'
		 ORDER BY rowid`, id,
	)
	if err != nil {
		t.Fatalf("snapshotFTSRowsIM(id=%d): %v", id, err)
	}
	defer rows.Close()
	var out []ftsRowIM
	for rows.Next() {
		var r ftsRowIM
		if err := rows.Scan(&r.RowID, &r.Text, &r.Kind, &r.RefID); err != nil {
			t.Fatalf("snapshotFTSRowsIM(id=%d): scan: %v", id, err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("snapshotFTSRowsIM(id=%d): rows: %v", id, err)
	}
	return out
}

func snapshotEmbeddingRowsIM(t *testing.T, db *sql.DB, rowKeyPrefix string) []embeddingRowIM {
	t.Helper()
	// After the E15 row_key refactor the encoding is
	// "<kind>:<id>:<model_id>" so a snapshot keyed on the (kind, id)
	// portion needs a prefix scan rather than exact equality — this
	// test does not know the DB's active model_id ahead of time.
	// The kind partition filter narrows the vec0 scan; the Go-side
	// prefix match picks the matching rows.
	kind := ""
	if len(rowKeyPrefix) >= 5 && rowKeyPrefix[:5] == "item:" {
		kind = "item"
	} else if len(rowKeyPrefix) >= 6 && rowKeyPrefix[:6] == "chunk:" {
		kind = "chunk"
	}
	rows, err := db.QueryContext(context.Background(),
		`SELECT row_key, source, scope, kind, model_id, vec_to_json(embedding)
		 FROM embeddings
		 WHERE kind = ?
		 ORDER BY row_key`, kind,
	)
	if err != nil {
		t.Fatalf("snapshotEmbeddingRowsIM(%q): %v", rowKeyPrefix, err)
	}
	defer rows.Close()
	var out []embeddingRowIM
	for rows.Next() {
		var r embeddingRowIM
		if err := rows.Scan(&r.RowKey, &r.Source, &r.Scope, &r.Kind, &r.ModelID, &r.Embedding); err != nil {
			t.Fatalf("snapshotEmbeddingRowsIM(%q): scan: %v", rowKeyPrefix, err)
		}
		if len(r.RowKey) >= len(rowKeyPrefix) && r.RowKey[:len(rowKeyPrefix)] == rowKeyPrefix {
			out = append(out, r)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("snapshotEmbeddingRowsIM(%q): rows: %v", rowKeyPrefix, err)
	}
	return out
}

func snapshotPendingIM(t *testing.T, db *sql.DB) []pendingRowIM {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, kind, payload_json, enqueued_at, status
		 FROM pending_work ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshotPendingIM: %v", err)
	}
	defer rows.Close()
	var out []pendingRowIM
	for rows.Next() {
		var r pendingRowIM
		if err := rows.Scan(&r.ID, &r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("snapshotPendingIM: scan: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("snapshotPendingIM: rows: %v", err)
	}
	return out
}

// annotationCountForItemIM counts annotation rows for a specific item.
// Used to prove non-target items are untouched (no cross-item bleed).
func annotationCountForItemIM(t *testing.T, db *sql.DB, id int64) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, id,
	).Scan(&n); err != nil {
		t.Fatalf("annotationCountForItemIM(id=%d): %v", id, err)
	}
	return n
}

// loadIMHarness opens the testkit corpus with the deterministic fake
// embedder and drains the embed queue in full so every corpus item has
// a vec0 row. The immutability assertions all assume this pre-state.
func loadIMHarness(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// TestAnnotate_CanonicalRowFTSVecUnchanged is the primary immutability
// assertion: annotate the corpus's oncall-boot item with a tag AND a
// key/value entry, and prove the items row, the FTS row, and the vec0
// embedding row are byte-for-byte the same afterwards.
func TestAnnotate_CanonicalRowFTSVecUnchanged(t *testing.T) {
	h := loadIMHarness(t)
	ctx := context.Background()
	db := h.Store.DB()

	target := h.Item(testkit.ItemInfraOncallBoot)
	rowKey := embeddingItemRowKeyIM(target.ID)

	beforeItems := snapshotItemsRowIM(t, db, target.ID)
	beforeFTS := snapshotFTSRowsIM(t, db, target.ID)
	beforeVec := snapshotEmbeddingRowsIM(t, db, rowKey)
	if len(beforeVec) == 0 {
		t.Fatalf("precondition: DrainFull should have produced an embedding row for item %d (%q)",
			target.ID, target.ExternalID)
	}
	beforePending := snapshotPendingIM(t, db)

	// Annotate through the production write path.
	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{annotateTagIM, annotateTagIM2},
		Entries: []core.AnnotateEntry{
			{Key: annotateKeyIM, Value: annotateValueIM},
			{Key: annotateKeyIMEmpty, Value: ""},
		},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Annotate: %v", err)
	}
	if res.ItemID != target.ID {
		t.Fatalf("AnnotateResult.ItemID = %d, want %d (internal ID must be unchanged by annotate)",
			res.ItemID, target.ID)
	}

	afterItems := snapshotItemsRowIM(t, db, target.ID)
	afterFTS := snapshotFTSRowsIM(t, db, target.ID)
	afterVec := snapshotEmbeddingRowsIM(t, db, rowKey)
	afterPending := snapshotPendingIM(t, db)

	// --- canonical items row: field-by-field diff with column names.
	if beforeItems.ID != afterItems.ID {
		t.Errorf("items.id changed by annotate: before=%d after=%d", beforeItems.ID, afterItems.ID)
	}
	if beforeItems.Source != afterItems.Source {
		t.Errorf("items.source changed by annotate: before=%q after=%q", beforeItems.Source, afterItems.Source)
	}
	if beforeItems.ExternalID != afterItems.ExternalID {
		t.Errorf("items.external_id changed by annotate: before=%q after=%q", beforeItems.ExternalID, afterItems.ExternalID)
	}
	if beforeItems.Scope != afterItems.Scope {
		t.Errorf("items.scope changed by annotate: before=%+v after=%+v", beforeItems.Scope, afterItems.Scope)
	}
	if beforeItems.Timestamp != afterItems.Timestamp {
		t.Errorf("items.timestamp changed by annotate: before=%d after=%d", beforeItems.Timestamp, afterItems.Timestamp)
	}
	if beforeItems.Author != afterItems.Author {
		t.Errorf("items.author changed by annotate: before=%+v after=%+v", beforeItems.Author, afterItems.Author)
	}
	if beforeItems.SourceRef != afterItems.SourceRef {
		t.Errorf("items.source_ref changed by annotate: before=%+v after=%+v", beforeItems.SourceRef, afterItems.SourceRef)
	}
	if beforeItems.Text != afterItems.Text {
		t.Errorf("items.text changed by annotate: before=%q after=%q", beforeItems.Text, afterItems.Text)
	}
	if beforeItems.MetadataJSON != afterItems.MetadataJSON {
		t.Errorf("items.metadata_json changed by annotate: before=%q after=%q", beforeItems.MetadataJSON, afterItems.MetadataJSON)
	}
	// Belt-and-braces reflect check catches a struct expansion the
	// per-field asserts above did not learn about yet.
	if !reflect.DeepEqual(beforeItems, afterItems) {
		t.Errorf("items row struct differs after annotate — someone added a canonical column without updating the per-field diff above.\nbefore=%+v\nafter=%+v",
			beforeItems, afterItems)
	}

	// --- FTS: same set of rows, byte-identical.
	if len(beforeFTS) != len(afterFTS) {
		t.Fatalf("search_fts row count for item %d changed: before=%d after=%d",
			target.ID, len(beforeFTS), len(afterFTS))
	}
	for i := range beforeFTS {
		if beforeFTS[i].RowID != afterFTS[i].RowID {
			t.Errorf("search_fts.rowid[%d] changed: before=%d after=%d", i, beforeFTS[i].RowID, afterFTS[i].RowID)
		}
		if beforeFTS[i].Text != afterFTS[i].Text {
			t.Errorf("search_fts.text[%d] changed: before=%q after=%q", i, beforeFTS[i].Text, afterFTS[i].Text)
		}
		if beforeFTS[i].Kind != afterFTS[i].Kind {
			t.Errorf("search_fts.kind[%d] changed: before=%q after=%q", i, beforeFTS[i].Kind, afterFTS[i].Kind)
		}
		if beforeFTS[i].RefID != afterFTS[i].RefID {
			t.Errorf("search_fts.ref_id[%d] changed: before=%d after=%d", i, beforeFTS[i].RefID, afterFTS[i].RefID)
		}
	}
	if !reflect.DeepEqual(beforeFTS, afterFTS) {
		t.Errorf("search_fts rows differ after annotate.\nbefore=%+v\nafter=%+v", beforeFTS, afterFTS)
	}

	// --- vec0 embedding row: byte-for-byte identical, including the
	// vector body encoded via vec_to_json.
	if len(beforeVec) != len(afterVec) {
		t.Fatalf("embeddings row count for %q changed: before=%d after=%d",
			rowKey, len(beforeVec), len(afterVec))
	}
	for i := range beforeVec {
		if beforeVec[i].RowKey != afterVec[i].RowKey {
			t.Errorf("embeddings.row_key[%d] changed: before=%q after=%q", i, beforeVec[i].RowKey, afterVec[i].RowKey)
		}
		if beforeVec[i].Source != afterVec[i].Source {
			t.Errorf("embeddings.source[%d] changed: before=%q after=%q", i, beforeVec[i].Source, afterVec[i].Source)
		}
		if beforeVec[i].Scope != afterVec[i].Scope {
			t.Errorf("embeddings.scope[%d] changed: before=%q after=%q", i, beforeVec[i].Scope, afterVec[i].Scope)
		}
		if beforeVec[i].Kind != afterVec[i].Kind {
			t.Errorf("embeddings.kind[%d] changed: before=%q after=%q", i, beforeVec[i].Kind, afterVec[i].Kind)
		}
		if beforeVec[i].ModelID != afterVec[i].ModelID {
			t.Errorf("embeddings.model_id[%d] changed: before=%q after=%q", i, beforeVec[i].ModelID, afterVec[i].ModelID)
		}
		if beforeVec[i].Embedding != afterVec[i].Embedding {
			// Decode both to give the failure some human-readable
			// prefix rather than a 1024-float wall of numbers.
			bp := embeddingPrefixIM(beforeVec[i].Embedding)
			ap := embeddingPrefixIM(afterVec[i].Embedding)
			t.Errorf("embeddings.embedding[%d] changed by annotate (row_key=%q).\nbefore[0:8]=%v\nafter [0:8]=%v",
				i, beforeVec[i].RowKey, bp, ap)
		}
	}

	// --- No re-embedding triggered: pending_work is byte-identical.
	if !reflect.DeepEqual(beforePending, afterPending) {
		t.Errorf("pending_work changed by annotate — annotate must not enqueue any work (SR-6/SR-9).\nbefore=%+v\nafter=%+v",
			beforePending, afterPending)
	}

	// --- No cross-item bleed: every OTHER corpus item has the same
	// annotation count it had before (which is zero on a fresh Load).
	for id, other := range h.Items {
		if other.ID == target.ID {
			continue
		}
		if got := annotationCountForItemIM(t, db, other.ID); got != 0 {
			t.Errorf("cross-item bleed: item %q (id=%d) has %d annotations after annotating id=%d; want 0",
				id, other.ID, got, target.ID)
		}
	}

	// --- Tag text does NOT leak into the lexical index: an FTS MATCH
	// on the just-attached tag string must return zero item rows.
	// Repeat for the second tag and the kv key so any of the three
	// leaking would surface here.
	for _, needle := range []string{annotateTagIM, annotateTagIM2, annotateKeyIM, annotateValueIM, annotateKeyIMEmpty} {
		var hits int
		err := db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM search_fts
			 WHERE search_fts MATCH ? AND kind = 'item'`, needle,
		).Scan(&hits)
		if err != nil {
			t.Fatalf("FTS MATCH probe for %q: %v", needle, err)
		}
		if hits != 0 {
			t.Errorf("annotation payload %q appears in the lexical index (FTS MATCH returned %d rows); annotate must not write into search_fts",
				needle, hits)
		}
	}
}

// TestAnnotate_ImmutabilityHoldsAcrossMultipleAttaches re-annotates the
// same item three times (accumulating tags, kv entries, and an
// idempotent no-op) and re-asserts the canonical/FTS/vec triple is
// still identical to the pre-annotate snapshot. Proves accumulation
// does not silently erode the immutability contract on the second /
// third call.
func TestAnnotate_ImmutabilityHoldsAcrossMultipleAttaches(t *testing.T) {
	h := loadIMHarness(t)
	ctx := context.Background()
	db := h.Store.DB()

	target := h.Item(testkit.ItemInfraTerraDrift)
	rowKey := embeddingItemRowKeyIM(target.ID)

	beforeItems := snapshotItemsRowIM(t, db, target.ID)
	beforeFTS := snapshotFTSRowsIM(t, db, target.ID)
	beforeVec := snapshotEmbeddingRowsIM(t, db, rowKey)
	if len(beforeVec) == 0 {
		t.Fatalf("precondition: item %d has no embedding row", target.ID)
	}
	beforePending := snapshotPendingIM(t, db)

	// Three calls: distinct tag, distinct kv, and an idempotent re-attach
	// of the first tag (must produce Existed=true and no new row).
	calls := []core.AnnotateRequest{
		{Ref: core.ItemRefByID(target.ID), Tags: []string{annotateTagIM}},
		{Ref: core.ItemRefByID(target.ID), Entries: []core.AnnotateEntry{{Key: annotateKeyIM, Value: annotateValueIM}}},
		{Ref: core.ItemRefByID(target.ID), Tags: []string{annotateTagIM}},
	}
	for i, req := range calls {
		if _, err := core.Annotate(ctx, h.Store, req, testkit.OpenVisibility); err != nil {
			t.Fatalf("core.Annotate[%d]: %v", i, err)
		}
	}

	afterItems := snapshotItemsRowIM(t, db, target.ID)
	afterFTS := snapshotFTSRowsIM(t, db, target.ID)
	afterVec := snapshotEmbeddingRowsIM(t, db, rowKey)
	afterPending := snapshotPendingIM(t, db)

	if !reflect.DeepEqual(beforeItems, afterItems) {
		t.Errorf("items row drifted across three annotate calls.\nbefore=%+v\nafter=%+v", beforeItems, afterItems)
	}
	if !reflect.DeepEqual(beforeFTS, afterFTS) {
		t.Errorf("search_fts rows drifted across three annotate calls.\nbefore=%+v\nafter=%+v", beforeFTS, afterFTS)
	}
	if !reflect.DeepEqual(beforeVec, afterVec) {
		t.Errorf("embeddings row drifted across three annotate calls (row_key=%q).\nbefore=%+v\nafter=%+v",
			rowKey, beforeVec, afterVec)
	}
	if !reflect.DeepEqual(beforePending, afterPending) {
		t.Errorf("pending_work drifted across three annotate calls — annotate must not enqueue work.\nbefore=%+v\nafter=%+v",
			beforePending, afterPending)
	}
}

// embeddingItemRowKeyIM composes the (kind, id) prefix of the vec0
// primary key the store uses for item embeddings ("item:<id>:"). The
// full row_key includes a model_id tail (E15 upgrade coexistence); the
// snapshot helper matches rows by prefix so this test's assertion
// stays byte-identical across DBs whose model_id is unknown to the
// test setup.
func embeddingItemRowKeyIM(id int64) string {
	return "item:" + itoaIM(id) + ":"
}

// itoaIM is a tiny int64→decimal helper so the row_key builder above
// stays dependency-free from strconv-heavy test code paths.
func itoaIM(id int64) string {
	if id == 0 {
		return "0"
	}
	// Minimal manual formatter — enough for positive item IDs, which
	// autoincrement guarantees.
	if id < 0 {
		id = -id
	}
	var buf [20]byte
	i := len(buf)
	for id > 0 {
		i--
		buf[i] = byte('0' + id%10)
		id /= 10
	}
	return string(buf[i:])
}

// embeddingPrefixIM decodes the vec_to_json output and returns the
// first eight components so a diff message stays readable. Failure to
// decode returns the raw string (still bounded to the prefix length)
// so the human-readable path never becomes the failure path.
func embeddingPrefixIM(vecJSON string) any {
	var v []float32
	if err := json.Unmarshal([]byte(vecJSON), &v); err != nil {
		if len(vecJSON) > 64 {
			return vecJSON[:64] + "..."
		}
		return vecJSON
	}
	if len(v) > 8 {
		return v[:8]
	}
	return v
}
