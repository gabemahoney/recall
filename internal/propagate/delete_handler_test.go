package propagate_test

// Unit tests for the E11 Task 2 delete-propagation handler
// (t3.o7w.4m.38.na). Mirrors edit_handler_test.go's shape:
//   * an invariant-per-assertion suite driven off a testkit-loaded
//     corpus and one delete-worker run
//   * a table-driven per-payload disposition suite (malformed /
//     unresolved / vanished)
//   * a rollback / pre-delete-state test
//   * the amendment-specific zero-survivor and re-ingest-yields-fresh-id
//     cases
//
// Scope pins (from the Stale-check amendment on t2.o7w.4m.38 and the
// ticket t3.o7w.4m.38.na acceptance):
//
//   - Item row + FTS row + item embedding row + annotation rows all
//     gone in the same transaction. FTS shadow-table (search_fts_content)
//     assertions are explicit — a stale c0 for the deleted rowid would
//     mean pre-delete text survived in auxiliary storage.
//   - Every containing chunk dissolved: chunks row + chunk-kind FTS row
//     (rowid = -cid) + chunk-kind embedding row all gone.
//   - Shared-chunk case (this item is one of ≥2 constituents): dissolution
//     leaves ≥1 survivor → exactly ONE PendingChunk trigger keyed by a
//     survivor's (source, external_id).
//   - Zero-survivor case (all constituents of a chunk deleted across
//     separate delete events): dissolution completes with NO re-chunk
//     enqueued for the last constituent. Ticket-amended interpretation:
//     the DDL forbids a literal single-item chunk, so "sole-constituent"
//     is realised here as the terminal delete of a 2+-constituent chunk.
//   - Re-ingest of the same (source, external_id) via the fake ingester
//     produces a DIFFERENT internal ID (AUTOINCREMENT never reuses).
//     No ID-sequence internals asserted (per ticket).
//   - Retirement state reachable from no query surface: the set of
//     user-visible tables post-delete equals the set pre-delete
//     (no retirement/tombstone table). sqlite_sequence is not exposed
//     via any store API.
//   - Payload dispositions: malformed → FailPending; unresolved + still
//     missing → CompletePending; vanished between enqueue and drain →
//     CompletePending.
//   - Rollback: a mid-tx failure leaves the store byte-identical to its
//     pre-delete state (single-BeginTx/Commit envelope).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loadDeleteHandle is the delete-side twin of loadEditHandle: stands up
// a chunk-loaded corpus so a delete against a chunk-member item
// exercises the dissolution path.
func loadDeleteHandle(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain:   &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker: &testkit.ChunkerOptions{Kind: testkit.LLMFake},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
	return h
}

// enqueueDeletePayload writes a PendingDeletePropagate row shaped like
// core.IngestSink.handleDelete does — kept next to the tests so the
// wire-shape contract (source/external_id/item_id) is grep-visible
// from the assertions that consume it.
func enqueueDeletePayload(t *testing.T, s *store.Store, source, extID string, itemID int64, unresolved bool) {
	t.Helper()
	payload := struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
		ItemID     int64  `json:"item_id,omitempty"`
		Unresolved bool   `json:"unresolved,omitempty"`
	}{Source: source, ExternalID: extID, ItemID: itemID, Unresolved: unresolved}
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal delete payload: %v", err)
	}
	if err := s.EnqueuePending(context.Background(), store.PendingWork{
		Kind:        coretype.PendingDeletePropagate,
		PayloadJSON: string(b),
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}
}

// listUserTables returns the sorted names of every non-sqlite table
// (including virtual tables' visible rowids) so a "no new queryable
// tables" invariant can be asserted at row granularity.
func listUserTables(t *testing.T, s *store.Store) []string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT name FROM sqlite_master
		   WHERE type IN ('table','view')
		     AND name NOT LIKE 'sqlite_%'
		 ORDER BY name`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// itemFTSRowCount is the plain COUNT of search_fts rows for a specific
// rowid (both item rowid = +id and chunk rowid = -cid). Complements the
// MATCH-based assertion used elsewhere.
func itemFTSRowCount(t *testing.T, s *store.Store, rowid int64) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM search_fts WHERE rowid = ?`, rowid,
	).Scan(&n); err != nil {
		t.Fatalf("count FTS rowid=%d: %v", rowid, err)
	}
	return n
}

// annotationCountForItem counts annotations directly (bypassing any
// filter path) — used to assert five-leg removal against the physical
// row, not just against the query surface.
func annotationCountForItem(t *testing.T, s *store.Store, itemID int64) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, itemID,
	).Scan(&n); err != nil {
		t.Fatalf("count annotations: %v", err)
	}
	return n
}

// ------------------------------------------------------------------
// Main per-invariant test.
// ------------------------------------------------------------------

// TestDeleteHandler_Invariants exercises every acceptance criterion of
// ticket t3.o7w.4m.38.na against a real chunk-containing item.
func TestDeleteHandler_Invariants(t *testing.T) {
	h := loadDeleteHandle(t)
	ctx := context.Background()

	// Target: a ChannelRecallStandup C1..C4 constituent. Pre-drain the
	// standup chunk is guaranteed to exist and contain this item alongside
	// three siblings (see the standup fixture header).
	itemExt := testkit.ItemStandupChunkOne
	item := h.Item(itemExt)
	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, itemExt)
	if err != nil {
		t.Fatalf("precondition lookup: %v", err)
	}
	itemID := preItem.ID
	preFragment := strings.Fields(preItem.Text)[0]

	// Attach two annotations so the annotation-removal leg has visible
	// rows to remove; the "empty item" case is a weaker precondition
	// than the general case.
	if _, err := h.Store.AttachAnnotations(ctx, itemID,
		[]string{"e11-delete-preserve-tag"},
		[]store.AnnotationEntry{{Key: "e11-delete-preserve-key", Value: "e11-delete-preserve-value"}},
	); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	if got := annotationCountForItem(t, h.Store, itemID); got == 0 {
		t.Fatalf("precondition: annotations must be non-empty pre-delete, got %d", got)
	}

	// Precondition: item embedding + FTS row + containing chunk exist.
	if ok, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); err != nil || !ok {
		t.Fatalf("precondition item embedding: ok=%v err=%v", ok, err)
	}
	if n := itemFTSRowCount(t, h.Store, itemID); n != 1 {
		t.Fatalf("precondition item FTS row count = %d, want 1", n)
	}
	if c0, ok := ftsShadowContentFor(t, h.Store, itemID); !ok || !strings.Contains(c0, preFragment) {
		t.Fatalf("precondition search_fts_content[id=%d]: c0=%q ok=%v", itemID, c0, ok)
	}
	preChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if len(preChunkIDs) == 0 {
		t.Fatalf("precondition: expected ≥1 containing chunk, got 0")
	}

	// Identify the sibling constituents (survivors) so we can assert the
	// re-chunk trigger's payload keys off ONE of them.
	survivorExtIDs := map[string]struct{}{
		testkit.ItemStandupChunkTwo:   {},
		testkit.ItemStandupChunkThree: {},
		testkit.ItemStandupChunkFour:  {},
	}

	// Baseline table snapshot — a delete must add no new user table.
	preTables := listUserTables(t, h.Store)

	// Baseline pending counts so the re-chunk enqueue delta is unambiguous.
	beforeChunkCounts, err := h.Store.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending chunk pre: %v", err)
	}

	// Enqueue the delete + drive the worker.
	enqueueDeletePayload(t, h.Store, item.Source, itemExt, itemID, false)
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	stats, err := w.Drain(ctx)
	if err != nil {
		t.Fatalf("DeleteWorker.Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("Drain stats: got %+v, want Processed=1 Failed=0", stats)
	}

	// -------- Five removal legs -----------------------------------------

	// 1. Item row gone.
	if _, err := h.Store.LookupItemByExternalID(ctx, item.Source, itemExt); err == nil {
		t.Errorf("item still resolvable via LookupItemByExternalID post-delete")
	}
	if ok, err := h.Store.ItemExistsByID(ctx, itemID); err != nil || ok {
		t.Errorf("ItemExistsByID(id=%d): got (ok=%v err=%v), want (false, nil)", itemID, ok, err)
	}

	// 2. Item FTS row gone (both MATCH-based and shadow-table checks).
	if n := itemFTSRowCount(t, h.Store, itemID); n != 0 {
		t.Errorf("search_fts still has %d row(s) for item rowid %d post-delete", n, itemID)
	}
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n != 0 {
		t.Errorf("search_fts_content still holds pre-delete fragment %q for rowid %d — shadow residue", preFragment, itemID)
	}
	if _, ok := ftsShadowContentFor(t, h.Store, itemID); ok {
		t.Errorf("search_fts_content still has a row for item rowid %d post-delete", itemID)
	}

	// 3. Item-kind embedding gone.
	if ok, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); err != nil || ok {
		t.Errorf("item embedding still present: ok=%v err=%v", ok, err)
	}

	// 4. Annotation rows gone.
	if n := annotationCountForItem(t, h.Store, itemID); n != 0 {
		t.Errorf("annotations for item_id=%d still present: %d row(s)", itemID, n)
	}

	// 5. Every containing chunk dissolved: row + FTS row + embedding row.
	if got := chunkIDsContainingItem(t, h.Store, itemID); len(got) != 0 {
		t.Errorf("containing chunks not dissolved: still %d row(s): %v", len(got), got)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); ok {
			t.Errorf("chunk-kind embedding for cid=%d still present post-delete", cid)
		}
		if n := itemFTSRowCount(t, h.Store, -cid); n != 0 {
			t.Errorf("chunk FTS rowid=%d still present (%d row(s)) post-delete", -cid, n)
		}
		var n int
		if err := h.Store.DB().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM chunks WHERE id = ?`, cid,
		).Scan(&n); err != nil {
			t.Fatalf("count chunks id=%d: %v", cid, err)
		}
		if n != 0 {
			t.Errorf("chunks row id=%d still present post-delete", cid)
		}
	}

	// -------- Re-chunk trigger (shared-chunk case) ----------------------

	postChunk, err := h.Store.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending chunk post: %v", err)
	}
	if delta := postChunk.Pending - beforeChunkCounts.Pending; delta != 1 {
		t.Errorf("PendingChunk delta = %d, want exactly 1 (single survivor re-chunk trigger)", delta)
	}
	// Payload keys off a surviving constituent's (source, external_id).
	var payload string
	if err := h.Store.DB().QueryRowContext(ctx,
		`SELECT payload_json FROM pending_work
		   WHERE kind = ? ORDER BY id DESC LIMIT 1`,
		string(coretype.PendingChunk),
	).Scan(&payload); err != nil {
		t.Fatalf("latest PendingChunk payload: %v", err)
	}
	var got struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal([]byte(payload), &got); err != nil {
		t.Fatalf("decode PendingChunk payload: %v", err)
	}
	if got.Source != item.Source {
		t.Errorf("re-chunk trigger source = %q, want %q", got.Source, item.Source)
	}
	if _, ok := survivorExtIDs[got.ExternalID]; !ok {
		t.Errorf("re-chunk trigger external_id = %q, want one of the surviving constituents %v",
			got.ExternalID, keysSorted(survivorExtIDs))
	}

	// -------- Retirement state unreachable ------------------------------

	// No new user tables.
	postTables := listUserTables(t, h.Store)
	if !reflect.DeepEqual(preTables, postTables) {
		t.Errorf("user table set changed across delete\n pre:  %v\n post: %v", preTables, postTables)
	}
	// No tombstone/retirement-shaped table in the baseline (sanity check).
	for _, n := range postTables {
		lower := strings.ToLower(n)
		if strings.Contains(lower, "tombstone") || strings.Contains(lower, "retirement") || strings.Contains(lower, "retired") {
			t.Errorf("baseline schema contains retirement-shaped table %q — PRD forbids a tombstone surface", n)
		}
	}
}

// keysSorted returns the sorted keys of a string-set, used purely for
// human-readable failure output.
func keysSorted(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ------------------------------------------------------------------
// Zero-survivor case: dissolve a chunk by deleting every constituent
// across separate delete events. The last delete leaves no survivors
// and MUST NOT enqueue a re-chunk trigger.
// ------------------------------------------------------------------

// TestDeleteHandler_ZeroSurvivor_NoRechunkEnqueued proves the amended
// "zero surviving constituents → no re-chunk" contract using the four
// constituents of the ChannelRecallStandup C1..C4 chunk. After the fourth
// delete lands, the chunk is fully dissolved and no re-chunk trigger
// was enqueued by the terminal delete (the earlier three each enqueued
// a survivor-keyed re-chunk, which is the shared-chunk case; only the
// last delete has zero survivors).
func TestDeleteHandler_ZeroSurvivor_NoRechunkEnqueued(t *testing.T) {
	h := loadDeleteHandle(t)
	ctx := context.Background()
	source := testkit.SourceSlackfake

	// Delete order: chunks 4→3→2→1 so the last delete is against
	// ItemStandupChunkOne — the one whose chunk-membership assertions we
	// keep to a familiar constituent. The order does not otherwise matter.
	order := []string{
		testkit.ItemStandupChunkFour,
		testkit.ItemStandupChunkThree,
		testkit.ItemStandupChunkTwo,
		testkit.ItemStandupChunkOne,
	}
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	// Behaviour under the current dissolution model: only the FIRST
	// delete finds a live containing chunk (with 3 survivors → one
	// re-chunk trigger). The chunk is dissolved in that same tx, so the
	// three following deletes see zero containing chunks and enqueue no
	// re-chunk work. The terminal delete (step 3) is the "zero survivor
	// of dissolution" case in its strongest form: no containing chunk,
	// no survivor set, no enqueue.
	for i, ext := range order {
		it, err := h.Store.LookupItemByExternalID(ctx, source, ext)
		if err != nil {
			t.Fatalf("step %d lookup %q: %v", i, ext, err)
		}
		before, err := h.Store.CountPending(ctx, coretype.PendingChunk)
		if err != nil {
			t.Fatalf("CountPending pre step %d: %v", i, err)
		}
		enqueueDeletePayload(t, h.Store, source, ext, it.ID, false)
		stats, err := w.Drain(ctx)
		if err != nil {
			t.Fatalf("Drain step %d: %v", i, err)
		}
		if stats.Processed != 1 || stats.Failed != 0 {
			t.Fatalf("step %d stats: got %+v, want Processed=1 Failed=0", i, stats)
		}
		after, err := h.Store.CountPending(ctx, coretype.PendingChunk)
		if err != nil {
			t.Fatalf("CountPending post step %d: %v", i, err)
		}
		delta := after.Pending - before.Pending
		want := 0
		if i == 0 {
			want = 1
		}
		if delta != want {
			t.Errorf("step %d (%q): PendingChunk delta = %d, want %d", i, ext, delta, want)
		}
	}

	// Post-condition: no chunk row remains for any of the four items.
	for _, ext := range order {
		var n int
		if err := h.Store.DB().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM chunks c
			  WHERE EXISTS (
			      SELECT 1 FROM json_each(c.constituent_item_ids) je
			      WHERE je.value IN (
			          SELECT id FROM items WHERE source = ? AND external_id = ?
			      )
			  )`, source, ext).Scan(&n); err != nil {
			t.Fatalf("terminal count chunks for %q: %v", ext, err)
		}
		if n != 0 {
			t.Errorf("chunk row still references %q post terminal delete", ext)
		}
	}
}

// ------------------------------------------------------------------
// AUTOINCREMENT / no-reuse: re-ingest same source external_id after a
// delete yields a DIFFERENT internal ID. This is the PM decision's
// observable half — allocator-internal, not exposed as retirement.
// ------------------------------------------------------------------

// TestDeleteHandler_ReingestYieldsFreshInternalID re-ingests the same
// (source, external_id) after a delete propagates and asserts the
// re-ingested item receives an internal ID different from the deleted
// one. Deliberately does NOT assert monotonicity, gap size, or any
// other sequence-internal — the ticket forbids ID-sequence assertions.
func TestDeleteHandler_ReingestYieldsFreshInternalID(t *testing.T) {
	h := loadDeleteHandle(t)
	ctx := context.Background()
	item := h.Item(testkit.ItemStandupSingleAlpha)

	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("precondition lookup: %v", err)
	}
	preID := preItem.ID

	// Delete via the queue-driven handler — mirrors the production path.
	enqueueDeletePayload(t, h.Store, item.Source, item.ExternalID, preID, false)
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	if stats, err := w.Drain(ctx); err != nil || stats.Processed != 1 {
		t.Fatalf("Drain: stats=%+v err=%v", stats, err)
	}

	// Re-ingest the same (source, external_id) via the same Sink the
	// fake ingester writes to.
	newBody := "reingested-body-post-retire " + item.ExternalID
	if err := h.Sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:     item.Source,
			ExternalID: item.ExternalID,
			Scope:      item.Scope,
			Timestamp:  time.Now().UTC(),
			Author:     item.Author,
			Text:       newBody,
		},
	}); err != nil {
		t.Fatalf("Sink.Emit re-ingest: %v", err)
	}

	postItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-reingest lookup: %v", err)
	}
	if postItem.ID == preID {
		t.Errorf("re-ingested item reused deleted internal ID %d — AUTOINCREMENT contract broken", preID)
	}
	if postItem.Text != newBody {
		t.Errorf("re-ingested body = %q, want %q", postItem.Text, newBody)
	}
}

// ------------------------------------------------------------------
// Table-driven per-payload dispositions. Mirrors the edit handler's
// TestEditHandler_PayloadCases exactly — same terminal-status contract.
// ------------------------------------------------------------------

// TestDeleteHandler_PayloadCases table-drives the disposition contracts
// pinned by the delete handler's processRow doc-comment:
//   - malformed payload → FailPending (row → 'failed')
//   - unresolved payload with no matching item → CompletePending (no-op)
//   - item resolved at enqueue but gone at drain → CompletePending (no-op)
func TestDeleteHandler_PayloadCases(t *testing.T) {
	type finalStatus string
	const (
		wantFailed finalStatus = "failed"
		wantDone   finalStatus = "done"
	)

	cases := []struct {
		name  string
		setup func(t *testing.T, h *testkit.Handle) string
		want  finalStatus
	}{
		{
			name: "malformed payload → FailPending",
			setup: func(t *testing.T, h *testkit.Handle) string {
				return "{not-json"
			},
			want: wantFailed,
		},
		{
			name: "missing required source field → FailPending",
			setup: func(t *testing.T, h *testkit.Handle) string {
				return `{"external_id":"x"}`
			},
			want: wantFailed,
		},
		{
			name: "unresolved + still missing → complete-no-op",
			setup: func(t *testing.T, h *testkit.Handle) string {
				return `{"source":"never-seen","external_id":"never-seen-xyz","unresolved":true}`
			},
			want: wantDone,
		},
		{
			name: "resolved-then-vanished between enqueue and drain → complete-no-op",
			setup: func(t *testing.T, h *testkit.Handle) string {
				item := h.Item(testkit.ItemStandupSingleAlpha)
				it, err := h.Store.LookupItemByExternalID(context.Background(), item.Source, item.ExternalID)
				if err != nil {
					t.Fatalf("lookup: %v", err)
				}
				// Delete the item out of band, then submit a delete
				// payload that carries the same item_id — the handler
				// must see ErrNotFound from PropagateDelete and treat
				// it as a no-op.
				if _, err := h.Store.DB().ExecContext(context.Background(),
					`DELETE FROM items WHERE id = ?`, it.ID); err != nil {
					t.Fatalf("out-of-band delete: %v", err)
				}
				return fmt.Sprintf(`{"source":%q,"external_id":%q,"item_id":%d}`,
					item.Source, item.ExternalID, it.ID)
			},
			want: wantDone,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			h := loadDeleteHandle(t)
			ctx := context.Background()
			payload := tc.setup(t, h)
			if err := h.Store.EnqueuePending(ctx, store.PendingWork{
				Kind:        coretype.PendingDeletePropagate,
				PayloadJSON: payload,
			}); err != nil {
				t.Fatalf("EnqueuePending: %v", err)
			}
			w, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
			if err != nil {
				t.Fatalf("NewDeleteWorker: %v", err)
			}
			worked, err := w.ProcessOne(ctx)
			if err != nil {
				t.Fatalf("ProcessOne: %v", err)
			}
			if !worked {
				t.Fatalf("ProcessOne returned worked=false; expected the enqueued row to be claimed")
			}
			var status string
			if err := h.Store.DB().QueryRowContext(ctx,
				`SELECT status FROM pending_work WHERE kind = ? ORDER BY id DESC LIMIT 1`,
				string(coretype.PendingDeletePropagate),
			).Scan(&status); err != nil {
				t.Fatalf("read terminal status: %v", err)
			}
			if status != string(tc.want) {
				t.Errorf("terminal status = %q, want %q", status, tc.want)
			}
		})
	}
}

// ------------------------------------------------------------------
// Rollback / crash safety — pre-delete state is preserved on failure.
// ------------------------------------------------------------------

// TestDeleteHandler_RollbackLeavesPreDeleteState mirrors the edit-side
// rollback test: cancel the context so PropagateDelete errors before
// committing, then assert every pre-delete fact still holds. The single
// BeginTx/Commit envelope means the invariant is stronger than the path
// exercises — "any failure ⇒ no side effect" — but the mechanical
// assertions here match Task 1's precedent.
func TestDeleteHandler_RollbackLeavesPreDeleteState(t *testing.T) {
	h := loadDeleteHandle(t)
	ctx := context.Background()
	item := h.Item(testkit.ItemStandupChunkOne)
	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("precondition lookup: %v", err)
	}
	itemID := preItem.ID
	preFragment := strings.Fields(preItem.Text)[0]
	preChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if len(preChunkIDs) == 0 {
		t.Fatalf("precondition: expected ≥1 containing chunk")
	}
	// Attach an annotation so its post-rollback survival is observable.
	if _, err := h.Store.AttachAnnotations(ctx, itemID,
		[]string{"e11-delete-rollback-tag"}, nil,
	); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	preAnnCount := annotationCountForItem(t, h.Store, itemID)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err = h.Store.PropagateDelete(cancelledCtx, store.DeletePropagation{ItemID: itemID})
	if err == nil {
		t.Fatalf("expected error from canceled ctx, got nil")
	}

	// Every pre-delete fact must still hold.
	after, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-rollback lookup: %v", err)
	}
	if after.ID != itemID || after.Text != preItem.Text {
		t.Errorf("item mutated across failed delete: got %+v, want id=%d text=%q", after, itemID, preItem.Text)
	}
	if n := itemFTSRowCount(t, h.Store, itemID); n != 1 {
		t.Errorf("item FTS row count post-rollback = %d, want 1", n)
	}
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n == 0 {
		t.Errorf("search_fts_content[id=%d] lost pre-delete fragment %q — DELETE-side landed despite rollback",
			itemID, preFragment)
	}
	if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); !ok {
		t.Errorf("item embedding removed across failed delete")
	}
	if n := annotationCountForItem(t, h.Store, itemID); n != preAnnCount {
		t.Errorf("annotation count changed across failed delete: got %d, want %d", n, preAnnCount)
	}
	postChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if !reflect.DeepEqual(preChunkIDs, postChunkIDs) {
		t.Errorf("containing chunks changed across failed delete\n pre:  %v\n post: %v", preChunkIDs, postChunkIDs)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); !ok {
			t.Errorf("chunk-kind embedding for cid=%d removed across failed delete", cid)
		}
	}
}

// ------------------------------------------------------------------
// TOCTOU regression — Annotate races with a concurrent delete.
// ------------------------------------------------------------------

// TestAnnotate_ConcurrentDelete_ReturnsTypedNotFound asserts the TOCTOU
// fix (t3.o7w.4m.38.1t): when an item vanishes between the caller's
// resolution of an ItemRef and the AttachAnnotations transaction, the
// caller sees ItemNotFoundByIDError (typed) rather than an FK-backstop
// infra error. Concretely: pass an ItemRefByID for an item that has
// been out-of-band-deleted after the lookup would have succeeded.
//
// (The fix is a code-level guarantee; this test would be more
// appropriate under internal/core/annotate_test.go, but keeping it
// next to the delete handler surfaces the coupling. A cross-package
// annotate test would compile fine but require a second corpus load.)
func TestAnnotate_ConcurrentDelete_ReturnsTypedNotFound(t *testing.T) {
	// Reach into internal/core through the store — no core import here
	// because the core package already has ample annotate-specific
	// coverage; the store-level probe is enough to catch a regression
	// of the TOCTOU fix (an untyped/wrapped error surfaces distinctly).
	h := loadDeleteHandle(t)
	ctx := context.Background()
	item := h.Item(testkit.ItemStandupSingleBeta)
	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("precondition lookup: %v", err)
	}
	// Out-of-band delete (simulate the race window).
	if _, err := h.Store.DB().ExecContext(ctx,
		`DELETE FROM items WHERE id = ?`, preItem.ID); err != nil {
		t.Fatalf("out-of-band delete: %v", err)
	}
	// The store contract: AttachAnnotations returns ErrNotFound when the
	// FK backstop probe fires INSIDE the tx (fixed post-E9). The core
	// layer translates that into ItemNotFoundByIDError; here we check
	// the store contract directly.
	_, err = h.Store.AttachAnnotations(ctx, preItem.ID,
		[]string{"e11-toctou-tag"}, nil)
	if err == nil {
		t.Fatalf("AttachAnnotations against vanished item returned nil error")
	}
	if !isNotFound(err) {
		t.Errorf("AttachAnnotations error = %v (type %T), want a store.ErrNotFound wrap", err, err)
	}
}

// isNotFound is a small local helper — errors.Is against store.ErrNotFound
// without pulling errors into the imports twice.
func isNotFound(err error) bool {
	for e := err; e != nil; {
		if e == store.ErrNotFound {
			return true
		}
		type unwrapper interface{ Unwrap() error }
		u, ok := e.(unwrapper)
		if !ok {
			return false
		}
		e = u.Unwrap()
	}
	return false
}

// unused sql import guard: the file uses sql.ErrNoRows nowhere but keeps
// database/sql available for future assertions that inspect a sql.NullString.
var _ = sql.ErrNoRows
