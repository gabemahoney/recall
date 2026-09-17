package propagate_test

// Same-transaction FTS / canonical / embedding / annotation atomicity
// fault-injection tests for the edit and delete propagation paths
// (E11 t3.o7w.4m.qq.3x, SR-1.5).
//
// # Contract under test
//
// Both PropagateEdit and PropagateDelete are one BeginTx / Commit
// envelope. A failure ANYWHERE inside that envelope must roll back
// every side effect together — canonical row, FTS row, embedding rows,
// annotation rows, chunk rows — leaving the store byte-identical to
// its pre-op state. The second half of the test then runs the SAME
// operation without a fault and asserts both views (canonical + FTS)
// updated together, so the "faulty pre-state" and "clean success
// post-state" halves share the same fixture path.
//
// # Fault seam
//
// Fault injection uses the testkit temp-trigger helper (see
// testkit/faultinject.go) — a BEFORE/AFTER trigger on a concrete
// physical table on the write path (search_fts is FTS5-virtual, so
// SQLite forbids a direct trigger on it). Per-path selections:
//
//   - Edit: BEFORE INSERT ON pending_work. Position within
//     PropagateEdit's step order: items row already UPDATE-ed, item
//     FTS row already DELETE-d and INSERT-ed, every containing chunk
//     dissolved, item embedding deleted, THEN the two pending_work
//     enqueues run — which is where the trigger fires. Every earlier
//     step has already touched the store, so a rollback here is the
//     most demanding rollback assertion possible: the whole tx must
//     unwind despite eight+ prior writes.
//   - Delete: BEFORE DELETE ON items. Position within
//     PropagateDelete's step order: item FTS row already deleted,
//     every containing chunk dissolved (row + FTS + embedding), item
//     embedding deleted, annotations deleted, THEN DELETE FROM items
//     — where the trigger fires. Same "many prior writes must unwind"
//     shape as the edit fault.
//
// Both faults sit AFTER the canonical write / dissolution work in
// their respective flows. The ticket's wording "after the canonical
// write but before the FTS update completes" is a directional pin —
// what matters mechanically is that failure ANYWHERE mid-tx rolls
// everything back, and the single Commit envelope guarantees that
// uniformly. Choosing the latest-possible fault point in each flow
// stresses the strongest form of that invariant.
//
// # Faulty pre-state assertions
//
// Every one of these must be true post-fault (the same pre-op invariant
// set the rollback test in delete_handler_test.go asserts, extended
// with the mutual-consistency check that FTS content equals canonical
// text for the target row):
//
//     1. items row: id, text (edit case) unchanged from pre.
//     2. search_fts rowid: still present; c0 in search_fts_content
//        still contains the pre-op text fragment; MATCH on the pre-op
//        token still returns 1.
//     3. embeddings: item-kind embedding row still present; every
//        pre-op chunk-kind embedding still present.
//     4. chunks: every pre-op containing chunk row still present.
//     5. annotations: row count for the item unchanged from pre.
//     6. FTS ↔ canonical mutual consistency: search_fts_content.c0 for
//        the item's rowid equals items.text for its id.
//
// # Clean-retry post-state
//
// After Clear() removes the fault, re-driving the same PendingRow
// through the same worker succeeds and both canonical + FTS update
// together (assertion: c0 == new text; MATCH pre-op token = 0).

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// canonicalText fetches items.text for the given id via a plain SELECT
// — used inside the mutual-consistency check where routing through
// LookupItemByExternalID would double-verify (source, external_id) too.
func canonicalText(t *testing.T, s *store.Store, itemID int64) (string, bool) {
	t.Helper()
	var text string
	err := s.DB().QueryRowContext(context.Background(),
		`SELECT text FROM items WHERE id = ?`, itemID,
	).Scan(&text)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("canonicalText: %v", err)
	}
	return text, true
}

// assertFTSCanonicalConsistent checks that the FTS shadow row for the
// item's rowid equals its canonical text — the SR-1.5 "FTS content
// exactly matches canonical rows" invariant.
func assertFTSCanonicalConsistent(t *testing.T, s *store.Store, itemID int64, ctx string) {
	t.Helper()
	canon, ok := canonicalText(t, s, itemID)
	if !ok {
		if _, ftsOK := ftsShadowContentFor(t, s, itemID); ftsOK {
			t.Errorf("[%s] items row gone but search_fts_content still holds rowid=%d — divergence", ctx, itemID)
		}
		return
	}
	c0, ftsOK := ftsShadowContentFor(t, s, itemID)
	if !ftsOK {
		t.Errorf("[%s] items row present but no search_fts_content for rowid=%d — divergence", ctx, itemID)
		return
	}
	if c0 != canon {
		t.Errorf("[%s] search_fts_content.c0 != items.text for id=%d\n c0:   %q\n text: %q", ctx, itemID, c0, canon)
	}
}

// ------------------------------------------------------------------
// Edit atomicity — fault, prove rollback, clear, re-run, prove commit.
// ------------------------------------------------------------------

// TestPropagateEdit_AtomicityUnderFault runs the full edit propagation
// twice: once with a mid-tx fault (assert nothing lands) and once
// without (assert everything lands together).
func TestPropagateEdit_AtomicityUnderFault(t *testing.T) {
	h := loadEditHandle(t)
	ctx := context.Background()

	item := h.Item(testkit.ItemStandupChunkOne)
	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("precondition lookup: %v", err)
	}
	itemID := preItem.ID
	preText := preItem.Text
	preToken := pickPreEditToken(preText)
	preFragment := strings.Fields(preText)[0]
	preChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if len(preChunkIDs) == 0 {
		t.Fatalf("precondition: expected ≥1 containing chunk")
	}
	// Attach an annotation so the "annotations survive rollback" check
	// has visible rows to preserve.
	if _, err := h.Store.AttachAnnotations(ctx, itemID,
		[]string{"e11-edit-atomicity-tag"}, nil); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	preAnn := snapshotAnnotations(t, h.Store, itemID)

	// Baseline mutual consistency between FTS and canonical.
	assertFTSCanonicalConsistent(t, h.Store, itemID, "pre-op")

	newText := "e11 atomicity edit replacement AtomicitySentinelEdit77"

	// -------- Faulty run ------------------------------------------------

	// Enqueue FIRST, then install the fault — otherwise the enqueue's
	// own INSERT INTO pending_work fires the trigger and the payload
	// never reaches the worker.
	enqueueEditPayload(t, h.Store, item.Source, item.ExternalID, itemID, newText, false)
	clear := testkit.InstallFault(t, h.Store, testkit.FaultSpec{
		Table:   "pending_work",
		Event:   testkit.FaultEventInsert,
		When:    testkit.FaultBefore,
		Message: "testkit atomicity edit fault",
		Name:    "_fault_edit_pending",
	})
	w, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	worked, err := w.ProcessOne(ctx)
	if err != nil {
		t.Fatalf("ProcessOne unexpected wrapper error: %v", err)
	}
	if !worked {
		t.Fatalf("ProcessOne worked=false; expected the enqueued row to be claimed")
	}

	// Pre-state must still hold.
	after, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-fault lookup: %v", err)
	}
	if after.Text != preText {
		t.Errorf("edit landed under fault: got text=%q, want %q", after.Text, preText)
	}
	if n := itemFTSMatches(t, h.Store, itemID, preToken); n != 1 {
		t.Errorf("post-fault MATCH pre-token: got %d, want 1", n)
	}
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n == 0 {
		t.Errorf("post-fault search_fts_content lost pre-fragment %q", preFragment)
	}
	if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); !ok {
		t.Errorf("post-fault item embedding removed")
	}
	postChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if !reflect.DeepEqual(preChunkIDs, postChunkIDs) {
		t.Errorf("post-fault chunks changed\n pre:  %v\n post: %v", preChunkIDs, postChunkIDs)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); !ok {
			t.Errorf("post-fault chunk embedding cid=%d removed", cid)
		}
	}
	if got := snapshotAnnotations(t, h.Store, itemID); !reflect.DeepEqual(got, preAnn) {
		t.Errorf("post-fault annotations changed\n pre:  %+v\n post: %+v", preAnn, got)
	}
	assertFTSCanonicalConsistent(t, h.Store, itemID, "post-fault")

	// The faulty pending row was retried (not marked failed) — a mid-tx
	// error is transient in the worker's disposition model. Verify that
	// exactly one edit-propagate row remains queryable and is pending.
	var status string
	if err := h.Store.DB().QueryRowContext(ctx,
		`SELECT status FROM pending_work
		   WHERE kind = ? ORDER BY id DESC LIMIT 1`,
		string(coretype.PendingEditPropagate),
	).Scan(&status); err != nil {
		t.Fatalf("post-fault status read: %v", err)
	}
	if status != "pending" {
		t.Errorf("post-fault edit-propagate status = %q, want %q (transient error → retry)", status, "pending")
	}

	// -------- Clean retry ----------------------------------------------

	clear()

	// Fresh worker so the prior worker's in-memory retry-backoff state
	// (which excludes the row from immediate reclaim) does not stall
	// the clean retry.
	w2, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewEditWorker (clean): %v", err)
	}
	stats, err := w2.Drain(ctx)
	if err != nil {
		t.Fatalf("clean Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("clean Drain stats: got %+v, want Processed=1 Failed=0", stats)
	}

	// Both views updated together.
	after2, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-clean lookup: %v", err)
	}
	if after2.Text != newText {
		t.Errorf("post-clean canonical text = %q, want %q", after2.Text, newText)
	}
	if n := itemFTSMatches(t, h.Store, itemID, preToken); n != 0 {
		t.Errorf("post-clean MATCH pre-token = %d, want 0", n)
	}
	if c0, ok := ftsShadowContentFor(t, h.Store, itemID); !ok || !strings.Contains(c0, "AtomicitySentinelEdit77") {
		t.Errorf("post-clean search_fts_content missing post-edit sentinel: c0=%q ok=%v", c0, ok)
	}
	assertFTSCanonicalConsistent(t, h.Store, itemID, "post-clean")
}

// ------------------------------------------------------------------
// Delete atomicity — fault, prove rollback, clear, re-run, prove commit.
// ------------------------------------------------------------------

// TestPropagateDelete_AtomicityUnderFault mirrors the edit-side test:
// mid-tx fault → rollback → clear → clean success. The trigger fires
// on BEFORE DELETE ON items, i.e., after FTS + chunk dissolution +
// embedding + annotation deletions but before the canonical item row
// vanishes. The rollback assertion is that every one of those prior
// writes unwinds.
func TestPropagateDelete_AtomicityUnderFault(t *testing.T) {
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
	if _, err := h.Store.AttachAnnotations(ctx, itemID,
		[]string{"e11-delete-atomicity-tag"}, nil); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	preAnnCount := annotationCountForItem(t, h.Store, itemID)

	assertFTSCanonicalConsistent(t, h.Store, itemID, "pre-op")

	// -------- Faulty run ------------------------------------------------

	clear := testkit.InstallFault(t, h.Store, testkit.FaultSpec{
		Table:   "items",
		Event:   testkit.FaultEventDelete,
		When:    testkit.FaultBefore,
		Message: "testkit atomicity delete fault",
		Name:    "_fault_delete_items",
	})

	enqueueDeletePayload(t, h.Store, item.Source, item.ExternalID, itemID, false)
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	if _, err := w.ProcessOne(ctx); err != nil {
		t.Fatalf("ProcessOne unexpected wrapper error: %v", err)
	}

	after, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-fault lookup: %v", err)
	}
	if after.ID != itemID {
		t.Errorf("post-fault item ID changed: got %d, want %d", after.ID, itemID)
	}
	if n := itemFTSRowCount(t, h.Store, itemID); n != 1 {
		t.Errorf("post-fault item FTS row count = %d, want 1", n)
	}
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n == 0 {
		t.Errorf("post-fault search_fts_content lost pre-fragment %q", preFragment)
	}
	if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); !ok {
		t.Errorf("post-fault item embedding removed")
	}
	if n := annotationCountForItem(t, h.Store, itemID); n != preAnnCount {
		t.Errorf("post-fault annotation count = %d, want %d", n, preAnnCount)
	}
	postChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if !reflect.DeepEqual(preChunkIDs, postChunkIDs) {
		t.Errorf("post-fault chunks changed\n pre:  %v\n post: %v", preChunkIDs, postChunkIDs)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); !ok {
			t.Errorf("post-fault chunk embedding cid=%d removed", cid)
		}
		if n := itemFTSRowCount(t, h.Store, -cid); n != 1 {
			t.Errorf("post-fault chunk FTS rowid=%d count = %d, want 1", -cid, n)
		}
	}
	assertFTSCanonicalConsistent(t, h.Store, itemID, "post-fault")

	// Terminal status should be 'pending' (transient error → retry).
	var status string
	if err := h.Store.DB().QueryRowContext(ctx,
		`SELECT status FROM pending_work
		   WHERE kind = ? ORDER BY id DESC LIMIT 1`,
		string(coretype.PendingDeletePropagate),
	).Scan(&status); err != nil {
		t.Fatalf("post-fault status read: %v", err)
	}
	if status != "pending" {
		t.Errorf("post-fault delete-propagate status = %q, want %q (transient error → retry)", status, "pending")
	}

	// -------- Clean retry ----------------------------------------------

	clear()

	w2, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker (clean): %v", err)
	}
	stats, err := w2.Drain(ctx)
	if err != nil {
		t.Fatalf("clean Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("clean Drain stats: got %+v, want Processed=1 Failed=0", stats)
	}
	if _, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID); err == nil {
		t.Errorf("post-clean: item still resolvable — delete did not land")
	}
	if n := itemFTSRowCount(t, h.Store, itemID); n != 0 {
		t.Errorf("post-clean item FTS still present: %d row(s)", n)
	}
	if _, ok := ftsShadowContentFor(t, h.Store, itemID); ok {
		t.Errorf("post-clean search_fts_content still holds rowid=%d", itemID)
	}
	if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); ok {
		t.Errorf("post-clean item embedding still present")
	}
	if n := annotationCountForItem(t, h.Store, itemID); n != 0 {
		t.Errorf("post-clean annotations still present: %d", n)
	}
}
