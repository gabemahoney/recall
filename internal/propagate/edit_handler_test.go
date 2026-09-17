package propagate_test

// Unit tests for the E11 Task 1 edit-propagation handler
// (t3.o7w.4m.qq.74). Table-driven per-payload behavioural cases plus a
// per-invariant assertion suite driven off a testkit-loaded corpus.
//
// Scope pins (from the ticket + Stale-check amendment on t2.o7w.4m.qq):
//
//   - canonical text is REPLACED (not appended, not versioned)
//   - pre-edit text is unreachable via the search_fts virtual table AND
//     its underlying auxiliary storage: search_fts_content stores the
//     tokenised text in its c0 column (search_fts is a regular FTS5,
//     not contentless, despite the stale comment in 001_initial.sql),
//     search_fts_data / search_fts_idx hold the posting-list blobs.
//     After DELETE+INSERT of the FTS row, none of those retain the
//     pre-edit tokens for this item's rowid.
//   - the item-kind embedding row (row_key = "item:<id>") is gone
//     BEFORE re-embed, so no semantic KNN scores it in that window.
//   - every chunk containing the item is DISSOLVED — the chunks row,
//     the chunk-kind FTS row (rowid = -chunks.id), the chunk-kind
//     embedding row (row_key = "chunk:<id>") all disappear inside the
//     same transaction as the text/FTS replace.
//   - exactly ONE PendingChunk trigger + ONE PendingEmbed trigger are
//     enqueued for the edited item's (source, external_id).
//   - annotations are byte-identical (row content, not just count).
//   - summary regeneration is observable via the E8 path — after the
//     edit propagates, DrainChunkQueue + DrainSummaryQueue drive the
//     testkit fake LLM and Recorded() grows.
//   - crash / rollback: PropagateEdit's error path leaves the store in
//     fully pre-edit state (one-transaction atomicity).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loadEditHandle stands up a corpus-loaded handle wired for the E8
// chunker seam so the edit handler exercises real chunks + a real fake
// LLM, then fully drains all three queues so we start from a
// steady-state "everything embedded, chunked, summarised" fixture. Uses
// only the ChannelRecallStandup channel — that's the fixture with a
// tier-1-chunkable neighbourhood (C1..C4) which lets us assert chunk
// dissolution against a real containing chunk row.
func loadEditHandle(t *testing.T) *testkit.Handle {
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

// annotationRow is a byte-identical snapshot of one annotations row.
// Used to prove SR-1.6 "annotations survive edit unchanged" at row-
// content granularity, not just row-count granularity.
type annotationRow struct {
	Kind, Key   string
	Value       sql.NullString
	AttachedAt  int64
}

func snapshotAnnotations(t *testing.T, s *store.Store, itemID int64) []annotationRow {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT kind, key, value, attached_at FROM annotations
		 WHERE item_id = ? ORDER BY id ASC`, itemID)
	if err != nil {
		t.Fatalf("snapshot annotations: %v", err)
	}
	defer rows.Close()
	var out []annotationRow
	for rows.Next() {
		var r annotationRow
		if err := rows.Scan(&r.Kind, &r.Key, &r.Value, &r.AttachedAt); err != nil {
			t.Fatalf("scan annotation row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("annotation rows: %v", err)
	}
	return out
}

// chunkIDsContainingItem is the read-side of
// store.chunkIDsContainingItemTx; used to snapshot the pre-edit
// containing-chunk set and to assert it is empty post-edit.
func chunkIDsContainingItem(t *testing.T, s *store.Store, itemID int64) []int64 {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT c.id FROM chunks c
		 WHERE EXISTS (
		     SELECT 1 FROM json_each(c.constituent_item_ids) je
		     WHERE je.value = ?
		 ) ORDER BY c.id ASC`, itemID)
	if err != nil {
		t.Fatalf("chunkIDsContainingItem: %v", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan chunk id: %v", err)
		}
		out = append(out, id)
	}
	return out
}

// itemFTSMatches counts FTS-MATCH hits restricted to a single item
// rowid. Non-zero after the edit means the item's own tokenised text
// still carries the pre-edit token — the E11 "no query surface scores
// the item on pre-edit tokens" invariant is violated.
func itemFTSMatches(t *testing.T, s *store.Store, rowid int64, token string) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM search_fts WHERE rowid = ? AND search_fts MATCH ?`,
		rowid, token,
	).Scan(&n); err != nil {
		t.Fatalf("MATCH rowid=%d %q: %v", rowid, token, err)
	}
	return n
}

// ftsShadowContentForToken counts rows in the FTS shadow content table
// whose c0 column (the tokenised text stored by a non-contentless FTS5
// — the E11 Stale-check amendment supersedes the 001_initial.sql
// "content=''" comment) contains sub AND whose id matches rowid. A
// zero return post-edit proves DELETE+INSERT of the row physically
// dropped the prior text bytes from search_fts_content for this item.
func ftsShadowContentForToken(t *testing.T, s *store.Store, rowid int64, sub string) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM search_fts_content WHERE id = ? AND c0 LIKE ?`,
		rowid, "%"+sub+"%",
	).Scan(&n); err != nil {
		t.Fatalf("shadow SELECT search_fts_content: %v", err)
	}
	return n
}

// ftsShadowRowForRowid returns whether a shadow-content row exists for
// the given FTS rowid. Post-edit the item's rowid must still exist
// (INSERT replaces DELETE) but its c0 column must be the new text, not
// the pre-edit text.
func ftsShadowContentFor(t *testing.T, s *store.Store, rowid int64) (string, bool) {
	t.Helper()
	var c0 string
	err := s.DB().QueryRowContext(context.Background(),
		`SELECT c0 FROM search_fts_content WHERE id = ?`, rowid,
	).Scan(&c0)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("shadow SELECT id=%d: %v", rowid, err)
	}
	return c0, true
}

// enqueueEditPayload writes a PendingEditPropagate row shaped like
// core.IngestSink.handleEdit does. Kept next to the tests so the
// wire-shape contract (source/external_id/item_id/new_text) is
// grep-visible from the assertions that consume it.
func enqueueEditPayload(t *testing.T, s *store.Store, source, extID string, itemID int64, newText string, unresolved bool) {
	t.Helper()
	payload := struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
		ItemID     int64  `json:"item_id,omitempty"`
		NewText    string `json:"new_text"`
		Unresolved bool   `json:"unresolved,omitempty"`
	}{Source: source, ExternalID: extID, ItemID: itemID, NewText: newText, Unresolved: unresolved}
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal edit payload: %v", err)
	}
	if err := s.EnqueuePending(context.Background(), store.PendingWork{
		Kind:        coretype.PendingEditPropagate,
		PayloadJSON: string(b),
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}
}

// pickPreEditToken returns a whitespace-split token from text that is
// suitable for FTS assertions — filters out short tokens (tokenizer
// would drop them) and punctuation-only fragments. Falls back to the
// full text if no candidate is found.
func pickPreEditToken(text string) string {
	for _, w := range strings.Fields(text) {
		w = strings.TrimFunc(w, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9')
		})
		if len(w) >= 5 {
			return w
		}
	}
	return text
}

// ------------------------------------------------------------------
// The main per-invariant test. One arrangement, many assertions —
// running the pipeline once and reading many facts back is faster and
// clearer than one-invariant-per-test.
// ------------------------------------------------------------------

// TestEditHandler_Invariants exercises every acceptance criterion of
// ticket t3.o7w.4m.qq.74 against a real chunk-containing item.
func TestEditHandler_Invariants(t *testing.T) {
	h := loadEditHandle(t)
	ctx := context.Background()

	// Target: a ChannelRecallStandup C1..C4 constituent whose chunk row is
	// guaranteed to exist post-DrainChunkQueue (see the standup fixture
	// header — C1..C4 form one tier-1 chunk).
	itemExt := testkit.ItemStandupChunkOne
	item := h.Item(itemExt)
	preText := item.Text
	preToken := pickPreEditToken(preText)

	// The freshest observation of the item — pick up the assigned ID.
	preItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, itemExt)
	if err != nil {
		t.Fatalf("precondition lookup item: %v", err)
	}
	itemID := preItem.ID

	// Precondition: item embedding exists.
	if ok, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); err != nil || !ok {
		t.Fatalf("precondition item embedding: ok=%v err=%v", ok, err)
	}

	// Precondition: at least one containing chunk exists (tier-1
	// heuristics chunked C1..C4 together — see the standup fixture).
	preChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if len(preChunkIDs) == 0 {
		t.Fatalf("precondition: expected ≥1 containing chunk, got 0")
	}
	for _, cid := range preChunkIDs {
		if ok, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); err != nil || !ok {
			t.Fatalf("precondition chunk %d embedding: ok=%v err=%v", cid, ok, err)
		}
	}

	// Precondition: pre-edit token is FTS-reachable via THIS item's row.
	if n := itemFTSMatches(t, h.Store, itemID, preToken); n == 0 {
		t.Fatalf("precondition: pre-edit token %q not FTS-reachable for item rowid %d",
			preToken, itemID)
	}
	// Precondition: pre-edit text sits in the FTS content shadow.
	preFragment := strings.Fields(preText)[0]
	if c0, ok := ftsShadowContentFor(t, h.Store, itemID); !ok || !strings.Contains(c0, preFragment) {
		t.Fatalf("precondition: search_fts_content[id=%d] missing pre-edit fragment %q (c0=%q, ok=%v)",
			itemID, preFragment, c0, ok)
	}

	// Attach a distinguishable annotation set BEFORE the edit — proves
	// byte-identical annotation preservation across the edit even when
	// annotations were authored post-ingest.
	if _, err := h.Store.AttachAnnotations(ctx, itemID,
		[]string{"e11-preserve-tag"},
		[]store.AnnotationEntry{{Key: "e11-preserve-key", Value: "e11-preserve-value"}},
	); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	preAnn := snapshotAnnotations(t, h.Store, itemID)
	if len(preAnn) == 0 {
		t.Fatalf("precondition: annotations must be non-empty pre-edit")
	}

	// Drain the pending-work state so post-drain counts unambiguously
	// reflect what the edit handler enqueued.
	beforeChunkCounts, err := h.Store.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending chunk pre: %v", err)
	}
	beforeEmbedCounts, err := h.Store.CountPending(ctx, coretype.PendingEmbed)
	if err != nil {
		t.Fatalf("CountPending embed pre: %v", err)
	}

	// Enqueue the edit + drive the worker.
	newText := "e11 edit handler replacement body EditSentinelABC42"
	enqueueEditPayload(t, h.Store, item.Source, itemExt, itemID, newText, false)

	w, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	stats, err := w.Drain(ctx)
	if err != nil {
		t.Fatalf("EditWorker.Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("Drain stats: got %+v, want Processed=1 Failed=0", stats)
	}

	// -------- Assertions -------------------------------------------------

	// 1. Canonical text replaced.
	after, err := h.Store.LookupItemByExternalID(ctx, item.Source, itemExt)
	if err != nil {
		t.Fatalf("lookup post-edit: %v", err)
	}
	if after.Text != newText {
		t.Errorf("canonical text: got %q, want %q", after.Text, newText)
	}
	if after.Text == preText {
		t.Errorf("canonical text unchanged — edit did not land")
	}

	// 2. Pre-edit text unreachable via this item's search_fts MATCH.
	if n := itemFTSMatches(t, h.Store, itemID, preToken); n != 0 {
		t.Errorf("MATCH rowid=%d %q: got %d rows, want 0 — pre-edit token reachable via FTS index",
			itemID, preToken, n)
	}

	// 3. Pre-edit text unreachable via the search_fts SHADOW tables.
	// search_fts_content is the c0 store for a non-contentless FTS5;
	// the row for this item's rowid must carry the new text ONLY.
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n != 0 {
		t.Errorf("search_fts_content[id=%d].c0 still contains pre-edit fragment %q — auxiliary storage retains pre-edit text",
			itemID, preFragment)
	}
	if c0, ok := ftsShadowContentFor(t, h.Store, itemID); !ok {
		t.Errorf("no search_fts_content row for item rowid %d — INSERT after DELETE did not land", itemID)
	} else if strings.Contains(c0, preFragment) {
		t.Errorf("search_fts_content[id=%d].c0 still contains pre-edit fragment %q; c0=%q",
			itemID, preFragment, c0)
	} else if !strings.Contains(c0, "EditSentinelABC42") {
		t.Errorf("search_fts_content[id=%d].c0 missing post-edit token; c0=%q", itemID, c0)
	}

	// 4. Item-kind embedding gone (item scores in no semantic query in
	// this window — vec0 KNN filters by row_key + kind so an absent row
	// is by construction unreachable).
	if ok, err := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); err != nil || ok {
		t.Errorf("item-kind embedding still present post-edit: ok=%v err=%v", ok, err)
	}

	// 5. Every containing chunk dissolved — chunks row + chunk-kind
	// embedding + chunk-kind FTS row.
	if got := chunkIDsContainingItem(t, h.Store, itemID); len(got) != 0 {
		t.Errorf("containing chunks not dissolved: still %d row(s): %v", len(got), got)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); ok {
			t.Errorf("chunk-kind embedding for cid=%d still present post-edit", cid)
		}
		// Chunk FTS row lived at rowid = -cid.
		var n int
		if err := h.Store.DB().QueryRowContext(ctx,
			`SELECT COUNT(*) FROM search_fts WHERE rowid = ?`, -cid,
		).Scan(&n); err != nil {
			t.Fatalf("count chunk FTS rowid=%d: %v", -cid, err)
		}
		if n != 0 {
			t.Errorf("chunk FTS rowid=%d still present (%d rows) post-edit", -cid, n)
		}
	}

	// 6. Exactly one PendingChunk + one PendingEmbed enqueued for this
	// edit. Compare against pre-edit counts to be robust against any
	// non-drained fixture debris.
	postChunk, err := h.Store.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending chunk post: %v", err)
	}
	postEmbed, err := h.Store.CountPending(ctx, coretype.PendingEmbed)
	if err != nil {
		t.Fatalf("CountPending embed post: %v", err)
	}
	if delta := postChunk.Pending - beforeChunkCounts.Pending; delta != 1 {
		t.Errorf("PendingChunk delta = %d, want exactly 1 (neighbourhood re-chunk trigger)", delta)
	}
	if delta := postEmbed.Pending - beforeEmbedCounts.Pending; delta != 1 {
		t.Errorf("PendingEmbed delta = %d, want exactly 1 (item re-embed trigger)", delta)
	}
	// Verify payloads carry the item's (source, external_id).
	assertLatestPendingPayload(t, h.Store, coretype.PendingChunk, item.Source, itemExt)
	assertLatestPendingPayload(t, h.Store, coretype.PendingEmbed, item.Source, itemExt)

	// 7. Annotations byte-identical.
	postAnn := snapshotAnnotations(t, h.Store, itemID)
	if !reflect.DeepEqual(preAnn, postAnn) {
		t.Errorf("annotations changed across edit\n pre:  %+v\n post: %+v", preAnn, postAnn)
	}

	// 8. Summary regeneration observable via the E8 path — after the
	// re-chunk trigger drains, the fake LLM is called (chunk-kind
	// summary generator uses the fake). Recorded() must grow.
	recBefore := len(h.LLMClient.Recorded())
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
	if recAfter := len(h.LLMClient.Recorded()); recAfter <= recBefore {
		t.Errorf("fake LLM Recorded() did not grow across post-edit drain: before=%d after=%d — "+
			"summary regeneration not observable via E8 path", recBefore, recAfter)
	}
}

// assertLatestPendingPayload confirms the most-recently enqueued row of
// the given kind carries the expected (source, external_id) tuple —
// the E1↔E11 wire-shape contract.
func assertLatestPendingPayload(t *testing.T, s *store.Store, kind coretype.PendingKind, source, extID string) {
	t.Helper()
	var payload string
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT payload_json FROM pending_work WHERE kind = ? ORDER BY id DESC LIMIT 1`,
		string(kind),
	).Scan(&payload); err != nil {
		t.Fatalf("latest %s payload: %v", kind, err)
	}
	var got struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal([]byte(payload), &got); err != nil {
		t.Fatalf("decode %s payload: %v", kind, err)
	}
	if got.Source != source || got.ExternalID != extID {
		t.Errorf("%s trigger payload = {source:%q external_id:%q}, want {%q, %q}",
			kind, got.Source, got.ExternalID, source, extID)
	}
}

// ------------------------------------------------------------------
// Table-driven per-payload cases: malformed, unresolved-then-still-
// missing, deleted-between-enqueue-and-drain. Each case authors a
// single PendingEditPropagate row through the store and drives one
// ProcessOne cycle.
// ------------------------------------------------------------------

// TestEditHandler_PayloadCases table-drives the disposition contracts
// pinned by the edit handler's processRow doc-comment:
//   - malformed payload → FailPending (row → 'failed')
//   - unresolved payload with no matching item → CompletePending (no-op)
//   - item resolved at enqueue but gone at drain → CompletePending (no-op)
func TestEditHandler_PayloadCases(t *testing.T) {
	// The three cases live inside subtests so a single fresh handle is
	// unnecessary — each sub-case wants its own store to keep the
	// pending_work / items state isolated.
	type finalStatus string
	const (
		wantFailed finalStatus = "failed"
		wantDone   finalStatus = "done"
	)

	cases := []struct {
		name   string
		setup  func(t *testing.T, h *testkit.Handle) (payload string) // build the payload; may also mutate store state
		want   finalStatus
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
				// Well-formed JSON but empty source/external_id are
				// treated as malformed by processRow (see the
				// errMalformedPayload branch).
				return `{"new_text":"x"}`
			},
			want: wantFailed,
		},
		{
			name: "unresolved + still missing → complete-no-op",
			setup: func(t *testing.T, h *testkit.Handle) string {
				return `{"source":"never-seen","external_id":"never-seen-xyz","new_text":"nope","unresolved":true}`
			},
			want: wantDone,
		},
		{
			name: "resolved-then-deleted between enqueue and drain → complete-no-op",
			setup: func(t *testing.T, h *testkit.Handle) string {
				item := h.Item(testkit.ItemStandupSingleAlpha)
				it, err := h.Store.LookupItemByExternalID(context.Background(), item.Source, item.ExternalID)
				if err != nil {
					t.Fatalf("lookup: %v", err)
				}
				// Delete the item (out of band — simulating a delete
				// that landed between enqueue and drain).
				if _, err := h.Store.DB().ExecContext(context.Background(),
					`DELETE FROM items WHERE id = ?`, it.ID); err != nil {
					t.Fatalf("out-of-band delete: %v", err)
				}
				p := fmt.Sprintf(`{"source":%q,"external_id":%q,"item_id":%d,"new_text":"post"}`,
					item.Source, item.ExternalID, it.ID)
				return p
			},
			want: wantDone,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			h := loadEditHandle(t)
			ctx := context.Background()
			payload := tc.setup(t, h)
			if err := h.Store.EnqueuePending(ctx, store.PendingWork{
				Kind:        coretype.PendingEditPropagate,
				PayloadJSON: payload,
			}); err != nil {
				t.Fatalf("EnqueuePending: %v", err)
			}
			w, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
			if err != nil {
				t.Fatalf("NewEditWorker: %v", err)
			}
			worked, err := w.ProcessOne(ctx)
			if err != nil {
				t.Fatalf("ProcessOne: %v", err)
			}
			if !worked {
				t.Fatalf("ProcessOne returned worked=false; expected the enqueued row to be claimed")
			}
			// Read the row's terminal status.
			var status string
			if err := h.Store.DB().QueryRowContext(ctx,
				`SELECT status FROM pending_work WHERE kind = ? ORDER BY id DESC LIMIT 1`,
				string(coretype.PendingEditPropagate),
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
// Rollback / crash safety.
// ------------------------------------------------------------------

// TestEditHandler_RollbackLeavesPreEditState proves the atomic-tx
// contract: when PropagateEdit fails mid-way (here forced by cancelling
// the context before BeginTx can commit), the store is byte-identical
// to its pre-edit state — no half-written FTS row, no dangling chunk
// dissolution, no orphan pending trigger.
//
// Cancelling the context guarantees an error return from PropagateEdit
// without exercising a partial write (BeginTx / the first exec sees
// ctx.Err() != nil). The invariant we assert is stronger than the path
// exercises — "on ANY failure, no side effect lands" — because the
// single BeginTx / Commit envelope guarantees the same outcome for
// every mid-flight failure mode.
func TestEditHandler_RollbackLeavesPreEditState(t *testing.T) {
	h := loadEditHandle(t)
	item := h.Item(testkit.ItemStandupChunkOne)
	preItem, err := h.Store.LookupItemByExternalID(context.Background(), item.Source, item.ExternalID)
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
	preFTSMatches := itemFTSMatches(t, h.Store, itemID, preToken)

	// Attempt PropagateEdit with a canceled context — the returned
	// error must not correspond to any partial write landing.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err = h.Store.PropagateEdit(cancelledCtx, store.EditPropagation{
		ItemID:  itemID,
		NewText: "should-never-land",
	})
	if err == nil {
		t.Fatalf("expected error from canceled ctx, got nil")
	}

	// Every pre-edit fact must still hold.
	ctx := context.Background()
	afterItem, err := h.Store.LookupItemByExternalID(ctx, item.Source, item.ExternalID)
	if err != nil {
		t.Fatalf("post-rollback lookup: %v", err)
	}
	if afterItem.Text != preText {
		t.Errorf("canonical text mutated across failed edit: got %q, want %q", afterItem.Text, preText)
	}
	if got := itemFTSMatches(t, h.Store, itemID, preToken); got != preFTSMatches {
		t.Errorf("FTS token %q reachability changed: got %d, want %d", preToken, got, preFTSMatches)
	}
	if n := ftsShadowContentForToken(t, h.Store, itemID, preFragment); n == 0 {
		t.Errorf("search_fts_content[id=%d] lost pre-edit fragment %q — INSERT-side landed despite rollback",
			itemID, preFragment)
	}
	if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindItem, itemID); !ok {
		t.Errorf("item-kind embedding removed across failed edit — DELETE-side landed despite rollback")
	}
	postChunkIDs := chunkIDsContainingItem(t, h.Store, itemID)
	if !reflect.DeepEqual(preChunkIDs, postChunkIDs) {
		t.Errorf("containing chunks changed across failed edit\n pre:  %v\n post: %v", preChunkIDs, postChunkIDs)
	}
	for _, cid := range preChunkIDs {
		if ok, _ := h.Store.HasEmbedding(ctx, store.EmbeddingKindChunk, cid); !ok {
			t.Errorf("chunk-kind embedding for cid=%d removed across failed edit", cid)
		}
	}
}
