// Chunker-worker behavioral tests (t3.o7w.23.x2.5k). These prove the
// SR-3.2 background-drain contract end-to-end against a real
// *store.Store + fake embedder:
//
//   - no chunk row before the worker runs; present after Drain.
//   - constituent-ID timestamp ordering, chunk_text = ordered verbatim
//     concatenation, TSStart/TSEnd bracket the constituents.
//   - FTS5: a distinctive term in one constituent is findable in the
//     shared search_fts index attributed to the chunk row (kind='chunk',
//     ref_id=chunk_id, rowid=-chunk_id).
//   - vec0 chunk embedding present post-drain, stamped with
//     EmbeddingKindChunk AND the active model ID (SR-1.4 gate).
//   - Singleton invariant: an item that never joins a chunk has no
//     chunk row and stays retrievable via LookupItemByExternalID.
//   - Query-path non-involvement (SR-9): browse + text queries with the
//     worker quiesced trigger no chunker work.
//   - Cross-source / cross-scope invariant: adjacent-in-time items in
//     different sources or different scopes never share a chunk row.
//   - Concurrent claimers (b.5vp): two claimers on one worker whose
//     rows share a source+scope write the shared chunk once, not twice.
//   - The embedder gate (SR-10.5, SR-17.5): the chunk harness and
//     retry_test.go's newPolicyChunkWorker build their workers with a
//     real gate (chunkHarness.gate), so every test here and in
//     retry_test.go runs through one; the tests that build a worker
//     with no harness run ungated, as every construction outside serve
//     does. The TestChunkWorker_Gate_* tests assert the worker as a
//     gate producer: one stretch per chunk span, each halved piece
//     included, ended on every outcome; one message batch of one input
//     per chunk-text embed and per embed-health re-send (the breaker's
//     probe), each inside its own stretch, so EmbedOne calls equal
//     admitted batches; tier-2 Resolver calls never inside a stretch
//     and never a batch; no wait behind Topic work when there is none;
//     a chunk-text embed held behind a synthetic Topic work batch
//     (testkit/embed_gate.go) with no database lock held, then written
//     as before; and stopped while held, no stretch left open. The
//     gate's admission rules themselves are internal/embedgate's tests.
//
// Synchronization is via testkit worker primitives and the
// ChunkWorker's Drain/DrainN calls — zero time.Sleep (the ticket's "NO
// time.Sleep synchronization allowed" rule). Tests that hold a call in
// flight do it with channel-gated fakes and bound every wait with a
// timeout; the gate tests that hold an embed at the gate poll the
// gate's waiting count or record under testkit.GatePollDeadline.
package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// chunkHarness bundles a store, fake embedder, fresh ChunkWorker, and a
// RecordingResolver for the seam-inspection sub-tests. The fake clock
// keeps backoff windows deterministic; every test drives the worker
// synchronously via Drain / DrainN so Sleep is never invoked in the
// happy path (SR-9 background-drain contract without a wall clock).
type chunkHarness struct {
	tb    testing.TB
	ctx   context.Context
	store *store.Store
	emb   core.Embedder
	wrk   *worker.ChunkWorker
	rec   *testkit.RecordingResolver
	dir   string
	// gate is the real embedder gate wrk, and every worker
	// newPolicyChunkWorker builds over this harness, passes.
	gate *embedgate.Gate
}

// newChunkHarness constructs a fresh store, fake embedder, and
// ChunkWorker with the recording handler wired in. The concept table
// is intentionally minimal — chunker tests care about text bytes and
// vector presence, not concept-ranking. The fake embedder returns a
// deterministic non-zero vector for every text (see fake package doc).
func newChunkHarness(tb testing.TB) *chunkHarness {
	tb.Helper()
	ctx := context.Background()
	dir := tb.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		tb.Fatalf("store.Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	// E15 t3.o7w.zn.3b.9m: seed the active model ID directly (startup
	// routing owns that row now; the worker no longer bootstraps it
	// from a first-drain probe).
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		tb.Fatalf("SetActiveModelID: %v", err)
	}

	tbl, err := fake.NewConceptTable(map[string][]string{
		"chunker": {"chunker"},
	})
	if err != nil {
		tb.Fatalf("fake.NewConceptTable: %v", err)
	}
	emb, err := fake.New(tbl)
	if err != nil {
		tb.Fatalf("fake.New: %v", err)
	}
	rec := &testkit.RecordingResolver{}
	gate := embedgate.New(embedgate.Options{})
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:       s,
		Embedder:    emb,
		Resolver:    rec,
		Clock:       newFakeClock(),
		Gate:        gate,
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("worker.NewChunkWorker: %v", err)
	}
	return &chunkHarness{tb: tb, ctx: ctx, store: s, emb: emb, wrk: w, rec: rec, dir: dir, gate: gate}
}

// seedChunkSequence inserts every message in specs as a canonical item
// plus a pending row of each kind in kinds (payload: source+external_id,
// the shape core.IngestSink.handleNewItem writes). With no kinds it
// enqueues a pending_chunk row only: most of these tests never exercise
// the embed worker, so leaving that queue empty keeps the CountPending
// assertions focused. Returns the fully-populated items with
// store-assigned IDs.
func (h *chunkHarness) seedChunkSequence(specs []testkit.ChunkMsgSpec, kinds ...coretype.PendingKind) []coretype.Item {
	h.tb.Helper()
	if len(kinds) == 0 {
		kinds = []coretype.PendingKind{coretype.PendingChunk}
	}
	items := testkit.BuildChunkSequence(specs)
	out := make([]coretype.Item, 0, len(items))
	for _, it := range items {
		it.ID = 0 // let the store assign
		payload, err := json.Marshal(map[string]string{
			"source":      it.Source,
			"external_id": it.ExternalID,
		})
		if err != nil {
			h.tb.Fatalf("marshal payload: %v", err)
		}
		pending := make([]store.PendingWork, 0, len(kinds))
		for _, k := range kinds {
			pending = append(pending, store.PendingWork{
				Kind:        k,
				PayloadJSON: string(payload),
				EnqueuedAt:  it.Timestamp,
			})
		}
		inserted, err := h.store.InsertItem(h.ctx, it, pending...)
		if err != nil {
			h.tb.Fatalf("InsertItem %q: %v", it.ExternalID, err)
		}
		out = append(out, inserted)
	}
	return out
}

// countChunks runs a raw COUNT(*) on the chunks table. Direct SQL is
// the least-brittle way to count rows without touching the query
// surface — the query surface has no chunk-listing API yet (that's a
// later Epic).
func (h *chunkHarness) countChunks() int {
	h.tb.Helper()
	var n int
	if err := h.store.DB().QueryRowContext(h.ctx,
		`SELECT COUNT(*) FROM chunks`).Scan(&n); err != nil {
		h.tb.Fatalf("count chunks: %v", err)
	}
	return n
}

// chunkRow scans one chunks row for assertion. Fields align with
// store.WriteChunk's schema.
type chunkRow struct {
	ID                 int64
	Source             string
	Scope              string
	ConstituentItemIDs []int64
	ChunkText          string
	TSStart            time.Time
	TSEnd              time.Time
}

// listChunks returns every chunks row ordered by ID. Ordering is
// deterministic (the store assigns monotonically increasing IDs) so
// assertions can index into the result.
func (h *chunkHarness) listChunks() []chunkRow {
	h.tb.Helper()
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT id, source, COALESCE(scope, ''), constituent_item_ids, chunk_text, ts_start, ts_end
		 FROM chunks
		 ORDER BY id ASC`)
	if err != nil {
		h.tb.Fatalf("list chunks: %v", err)
	}
	defer rows.Close()
	var out []chunkRow
	for rows.Next() {
		var (
			r    chunkRow
			raw  string
			s, e int64
		)
		if err := rows.Scan(&r.ID, &r.Source, &r.Scope, &raw, &r.ChunkText, &s, &e); err != nil {
			h.tb.Fatalf("scan chunk row: %v", err)
		}
		if err := json.Unmarshal([]byte(raw), &r.ConstituentItemIDs); err != nil {
			h.tb.Fatalf("unmarshal constituent ids: %v", err)
		}
		r.TSStart = time.Unix(s, 0).UTC()
		r.TSEnd = time.Unix(e, 0).UTC()
		out = append(out, r)
	}
	return out
}

// chunkEmbeddingModelID returns the model_id stamped on the
// embeddings row for (EmbeddingKindChunk, chunkID). Errors if no row.
//
// After the E15 row_key refactor the encoding is
// "chunk:<id>:<model_id>", so a lookup keyed by (kind, id) alone must
// use a prefix match instead of exact-row_key equality. Since the
// test setup writes exactly one model's row per chunk at a time (no
// upgrade in flight), the prefix scan yields a single match.
func (h *chunkHarness) chunkEmbeddingModelID(chunkID int64) string {
	h.tb.Helper()
	prefix := "chunk:" + itoa64(chunkID) + ":"
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT row_key, model_id FROM embeddings WHERE kind = ?`,
		string(store.EmbeddingKindChunk),
	)
	if err != nil {
		h.tb.Fatalf("chunk embedding model_id lookup: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var rk, mid string
		if err := rows.Scan(&rk, &mid); err != nil {
			h.tb.Fatalf("chunk embedding row scan: %v", err)
		}
		if len(rk) >= len(prefix) && rk[:len(prefix)] == prefix {
			got = append(got, mid)
		}
	}
	if err := rows.Err(); err != nil {
		h.tb.Fatalf("chunk embedding rows: %v", err)
	}
	if len(got) != 1 {
		h.tb.Fatalf("chunk %d embedding rows = %d, want 1", chunkID, len(got))
	}
	return got[0]
}

// findFTSChunkForTerm runs an FTS5 MATCH on the shared search_fts
// index filtered to kind='chunk' and returns the ref_id (chunks.id)
// of the sole hit. Errors if zero or >1 hits.
func (h *chunkHarness) findFTSChunkForTerm(term string) int64 {
	h.tb.Helper()
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT ref_id FROM search_fts WHERE search_fts MATCH ? AND kind = ?`,
		`"`+term+`"`, "chunk",
	)
	if err != nil {
		h.tb.Fatalf("fts chunk lookup: %v", err)
	}
	defer rows.Close()
	var found []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			h.tb.Fatalf("fts scan: %v", err)
		}
		found = append(found, id)
	}
	if len(found) != 1 {
		h.tb.Fatalf("fts chunk hits for %q = %v, want exactly 1", term, found)
	}
	return found[0]
}

// itoa64 is a tiny dependency-free int64 formatter used to build the
// embeddings row_key without pulling strconv into the assertion path.
func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// -----------------------------------------------------------------------
// Tests.
// -----------------------------------------------------------------------

// TestChunkWorker_NoRowBeforeDrain_PresentAfter proves the SR-3.2
// background-drain contract at the coarsest level: pending_chunk rows
// enqueued at ingest time do not become chunk rows until the worker
// runs, and a controlled Drain (no sleeps) produces them
// deterministically.
func TestChunkWorker_NoRowBeforeDrain_PresentAfter(t *testing.T) {
	h := newChunkHarness(t)

	// Three same-author messages with sub-borderline gaps: a single
	// confident-continuation span, so partitionSpans yields one span
	// of length 3 → exactly one chunk row.
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	})

	// Pre-drain: pending_chunk rows are queued, chunks table is empty.
	if got := h.countChunks(); got != 0 {
		t.Fatalf("pre-drain chunks = %d, want 0", got)
	}
	pre, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if pre.Pending != len(items) || pre.Done != 0 {
		t.Fatalf("pre-drain pending = %+v, want {P:%d,D:0}", pre, len(items))
	}

	// Controlled Drain — synchronous, deterministic.
	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != len(items) || stats.Failed != 0 {
		t.Fatalf("Drain stats = %+v, want {%d,0}", stats, len(items))
	}
	if got := h.countChunks(); got != 1 {
		t.Fatalf("post-drain chunks = %d, want 1", got)
	}
	post, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if post.Pending != 0 || post.Done != len(items) {
		t.Fatalf("post-drain pending = %+v, want {P:0,D:%d}", post, len(items))
	}
	if got := h.rec.Boundaries(); len(got) != 0 {
		t.Fatalf("recording resolver saw %d unresolved boundaries, want 0 (tier-1 resolvable → zero resolver dispatch)", len(got))
	}
	// Summary-generation pending row must land alongside the chunk row
	// in the SAME WriteChunk tx (E8 SR-3.2 follow-up work). Assert
	// exactly one summary row keyed at the chunk id.
	assertSummaryEnqueuedForChunk(t, h)
}

// assertSummaryEnqueuedForChunk pins the SR-3.2 follow-up rule: every
// WriteChunk emits one pending_work row of kind='summary' whose
// payload carries the chunk id. Called by tests that create at least
// one chunk and expect exactly one summary row per chunk.
func assertSummaryEnqueuedForChunk(t *testing.T, h *chunkHarness) {
	t.Helper()
	chunks := h.listChunks()
	if len(chunks) == 0 {
		t.Fatalf("assertSummaryEnqueuedForChunk: no chunks written; cannot assert summary follow-up")
	}
	wantByChunk := make(map[int64]struct{}, len(chunks))
	for _, c := range chunks {
		wantByChunk[c.ID] = struct{}{}
	}
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT payload_json FROM pending_work WHERE kind = ? ORDER BY id ASC`,
		string(coretype.PendingSummary))
	if err != nil {
		t.Fatalf("query summary rows: %v", err)
	}
	defer rows.Close()
	got := make(map[int64]int)
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			t.Fatalf("scan summary payload: %v", err)
		}
		var m struct {
			ChunkID int64 `json:"chunk_id"`
		}
		if err := json.Unmarshal([]byte(payload), &m); err != nil {
			t.Fatalf("unmarshal summary payload %q: %v", payload, err)
		}
		got[m.ChunkID]++
	}
	if len(got) != len(wantByChunk) {
		t.Fatalf("summary rows keyed by chunk_id = %v, want one per chunk %v", got, wantByChunk)
	}
	for id := range wantByChunk {
		if got[id] != 1 {
			t.Fatalf("summary rows for chunk %d = %d, want 1", id, got[id])
		}
	}
}

// TestChunkWorker_RowCorrectness_TSAscending_TextVerbatim_TSRange
// covers the three canonical-row assertions on a written chunk:
// constituent IDs are timestamp-ascending, chunk_text is the ordered
// verbatim concatenation of constituent texts (newline-joined per the
// tier-1 chunker), and TSStart/TSEnd bracket the first and last
// constituent timestamps exactly.
func TestChunkWorker_RowCorrectness_TSAscending_TextVerbatim_TSRange(t *testing.T) {
	h := newChunkHarness(t)
	specs := []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	}
	items := h.seedChunkSequence(specs)

	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	chunks := h.listChunks()
	if len(chunks) != 1 {
		t.Fatalf("chunks = %d, want 1", len(chunks))
	}
	c := chunks[0]

	// Constituent IDs: same set as items, in timestamp ASC order.
	if len(c.ConstituentItemIDs) != len(items) {
		t.Fatalf("constituent count = %d, want %d", len(c.ConstituentItemIDs), len(items))
	}
	for i := range items {
		if c.ConstituentItemIDs[i] != items[i].ID {
			t.Fatalf("constituent[%d] = %d, want %d (timestamp-ascending)",
				i, c.ConstituentItemIDs[i], items[i].ID)
		}
	}

	// chunk_text = ordered verbatim concatenation (newline-joined).
	wantText := strings.Join([]string{
		testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC,
	}, "\n")
	if c.ChunkText != wantText {
		t.Fatalf("chunk_text mismatch\n got:  %q\n want: %q", c.ChunkText, wantText)
	}

	// TSStart/TSEnd bracket first and last constituent timestamps.
	if !c.TSStart.Equal(items[0].Timestamp) {
		t.Fatalf("TSStart = %s, want %s", c.TSStart, items[0].Timestamp)
	}
	if !c.TSEnd.Equal(items[len(items)-1].Timestamp) {
		t.Fatalf("TSEnd = %s, want %s", c.TSEnd, items[len(items)-1].Timestamp)
	}
	if c.TSEnd.Before(c.TSStart) {
		t.Fatalf("TSEnd %s before TSStart %s", c.TSEnd, c.TSStart)
	}
}

// TestChunkWorker_FTSAttribution_UniqueTermFindsChunk proves the
// SR-1.5 chunk-side FTS write: a term present only in the derived
// chunk_text is findable through search_fts MATCH and attributed to
// exactly the enclosing chunk row (kind='chunk', ref_id=chunk.id).
// The distinctive marker lives in ONE constituent so the assertion is
// unambiguous.
func TestChunkWorker_FTSAttribution_UniqueTermFindsChunk(t *testing.T) {
	h := newChunkHarness(t)
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextWithUniqueTermA, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	chunks := h.listChunks()
	if len(chunks) != 1 {
		t.Fatalf("chunks = %d, want 1", len(chunks))
	}
	gotID := h.findFTSChunkForTerm(testkit.ChunkUniqueTermA)
	if gotID != chunks[0].ID {
		t.Fatalf("FTS attributed unique term to chunk id %d, want %d", gotID, chunks[0].ID)
	}
}

// TestChunkWorker_ChunkEmbedding_KindAndActiveModelID pins SR-1.4 for
// chunk-side writes: after Drain, the vec0 chunk embedding row exists
// (kind=chunk), and its model_id equals the DB's active model ID
// (bootstrapped from the fake's Probe result).
func TestChunkWorker_ChunkEmbedding_KindAndActiveModelID(t *testing.T) {
	h := newChunkHarness(t)
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	chunks := h.listChunks()
	if len(chunks) != 1 {
		t.Fatalf("chunks = %d, want 1", len(chunks))
	}
	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindChunk, chunks[0].ID)
	if err != nil {
		t.Fatalf("HasEmbedding: %v", err)
	}
	if !has {
		t.Fatalf("chunk embedding missing for chunk %d", chunks[0].ID)
	}
	got := h.chunkEmbeddingModelID(chunks[0].ID)
	active, ok, err := h.store.GetActiveModelID(h.ctx)
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	if !ok {
		t.Fatalf("active model ID unset after Drain")
	}
	if active != fake.ModelID {
		t.Fatalf("active model ID = %q, want %q (probe result)", active, fake.ModelID)
	}
	if got != active {
		t.Fatalf("chunk embedding model_id = %q, want active %q (SR-1.4)", got, active)
	}
}

// TestChunkWorker_SingletonInvariant_UnchunkedItemStaysRetrievable
// covers SR-1.3's singleton contract: an item that never joins a
// chunk (its span was length 1 because a confident boundary bounded
// it on both sides / on the only side that exists) produces no chunk
// row, and the item stays retrievable via the store's item lookup.
func TestChunkWorker_SingletonInvariant_UnchunkedItemStaysRetrievable(t *testing.T) {
	h := newChunkHarness(t)
	// Two-item sequence separated by a confident time-gap boundary:
	// both spans are length 1 → no chunk row written.
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkTimeGapThreshold + 5*time.Minute},
	})

	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks after drain = %d, want 0 (both spans singletons)", got)
	}

	// ChunksForItems returns no mapping for either singleton.
	ids := []int64{items[0].ID, items[1].ID}
	m, err := h.store.ChunksForItems(h.ctx, ids)
	if err != nil {
		t.Fatalf("ChunksForItems: %v", err)
	}
	for _, id := range ids {
		if _, ok := m[id]; ok {
			t.Fatalf("item %d incorrectly attributed to a chunk (singleton invariant)", id)
		}
	}

	// The items themselves remain retrievable via LookupItemByExternalID.
	for _, it := range items {
		got, err := h.store.LookupItemByExternalID(h.ctx, it.Source, it.ExternalID)
		if err != nil {
			t.Fatalf("LookupItemByExternalID %q: %v", it.ExternalID, err)
		}
		if got.ID != it.ID {
			t.Fatalf("lookup id = %d, want %d", got.ID, it.ID)
		}
	}
}

// TestChunkWorker_QueryPathNonInvolvement_BrowseAndText proves SR-9's
// negative claim: with the chunker worker QUIESCED, exercising the
// query path (browse + text mode) does not itself drain pending_chunk
// rows or write chunk rows. Any chunker involvement must come from
// the explicit worker Drain path, not the query dispatch.
func TestChunkWorker_QueryPathNonInvolvement_BrowseAndText(t *testing.T) {
	h := newChunkHarness(t)
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	})
	// Snapshot pending-chunk state and chunks-table count. Worker is
	// NOT started; only queries run.
	preChunks := h.countChunks()
	prePending, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}

	filter, err := core.NewFilter(core.FilterSpec{Source: items[0].Source, Scope: items[0].Scope})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	// Browse query — no text, default mode. Must not touch the
	// chunk queue.
	if _, err := core.Query(h.ctx, h.store, core.QueryRequest{
		Filter: filter,
		K:      core.DefaultK,
	}, testkit.OpenVisibility, core.WithEmbedder(h.emb)); err != nil {
		t.Fatalf("browse Query: %v", err)
	}

	// Text query — lexical mode against a token that appears in every
	// fixture body ("fixture") so the FTS path executes end-to-end and
	// the chunker's non-involvement claim is checked against a live
	// query path.
	if _, err := core.Query(h.ctx, h.store, core.QueryRequest{
		Filter: filter,
		K:      core.DefaultK,
		Text:   "fixture",
		Mode:   coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility, core.WithEmbedder(h.emb)); err != nil {
		t.Fatalf("lexical Query: %v", err)
	}

	// Assertions: chunk-table count unchanged; pending_chunk queue
	// unchanged in every dimension.
	if got := h.countChunks(); got != preChunks {
		t.Fatalf("chunks after queries = %d, want unchanged %d", got, preChunks)
	}
	postPending, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if postPending != prePending {
		t.Fatalf("pending_chunk after queries = %+v, want unchanged %+v", postPending, prePending)
	}
	// SR-9 tier-2 dimension: no query dispatches the resolver either
	// (the resolver seam belongs to the async chunker drain, not to
	// the query path).
	if got := h.rec.Boundaries(); len(got) != 0 {
		t.Fatalf("resolver dispatched %d times during query path, want 0 (SR-9 tier-2 isolation)", len(got))
	}
}

// TestChunkWorker_CrossSourceInvariant_NoSharedChunk pins the SR-3.1
// per-source isolation invariant: two adjacent-in-time items in
// DIFFERENT sources never share a chunk row. Even a sequence
// constructed to force chunking (same author, tight gaps) must
// produce chunks strictly WITHIN each source.
func TestChunkWorker_CrossSourceInvariant_NoSharedChunk(t *testing.T) {
	h := newChunkHarness(t)
	// Three items in source A + three items in source B. Timestamps
	// interleave so an adjacency-agnostic chunker would happily
	// merge across sources; the correct behavior partitions by
	// source first.
	specs := []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 1 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextE, OffsetFromBase: 4 * time.Minute, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextF, OffsetFromBase: 5 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
	}
	items := h.seedChunkSequence(specs)
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	sourceByID := map[int64]string{}
	for _, it := range items {
		sourceByID[it.ID] = it.Source
	}
	assertNoChunkCrossesField(t, h.listChunks(), sourceByID, "source")
}

// TestChunkWorker_CrossScopeInvariant_NoSharedChunk is the scope
// analogue of the source-isolation test.
func TestChunkWorker_CrossScopeInvariant_NoSharedChunk(t *testing.T) {
	h := newChunkHarness(t)
	specs := []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Scope: testkit.ChunkFixtureScope},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 1 * time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * time.Minute, Scope: testkit.ChunkFixtureScope},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 3 * time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextE, OffsetFromBase: 4 * time.Minute, Scope: testkit.ChunkFixtureScope},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextF, OffsetFromBase: 5 * time.Minute, Scope: testkit.ChunkFixtureScopeAlt},
	}
	items := h.seedChunkSequence(specs)
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	scopeByID := map[int64]string{}
	for _, it := range items {
		scopeByID[it.ID] = it.Scope
	}
	assertNoChunkCrossesField(t, h.listChunks(), scopeByID, "scope")
}

// assertNoChunkCrossesField loops the returned chunk rows and asserts
// that every constituent shares the same value of a caller-supplied
// per-item field (source or scope). Any cross-field constituent is a
// test-blocking violation of SR-3.1 isolation.
func assertNoChunkCrossesField(t *testing.T, chunks []chunkRow, fieldByID map[int64]string, fieldName string) {
	t.Helper()
	if len(chunks) == 0 {
		// The isolation invariant is vacuous if no chunk exists —
		// but the test intended to exercise chunking. Fail loudly
		// so a fixture regression that stops chunking gets
		// noticed rather than passing empty.
		t.Fatalf("no chunks written — %s isolation test cannot exercise the invariant", fieldName)
	}
	for _, c := range chunks {
		if len(c.ConstituentItemIDs) < 2 {
			t.Fatalf("chunk %d has %d constituents (must be >=2)", c.ID, len(c.ConstituentItemIDs))
		}
		first, ok := fieldByID[c.ConstituentItemIDs[0]]
		if !ok {
			t.Fatalf("chunk %d references unknown item %d", c.ID, c.ConstituentItemIDs[0])
		}
		for _, id := range c.ConstituentItemIDs[1:] {
			got, ok := fieldByID[id]
			if !ok {
				t.Fatalf("chunk %d references unknown item %d", c.ID, id)
			}
			if got != first {
				t.Fatalf("chunk %d crosses %s: item %d in %q, item %d in %q",
					c.ID, fieldName, c.ConstituentItemIDs[0], first, id, got)
			}
		}
	}
}

// TestChunkWorker_DrainN_ProcessesAtMostN pins the DrainN bound the
// worker exposes for callers that need controlled partial-drain state
// (SR-9 crash-recovery testing). Same shape as the embed worker's
// DrainN test but on the chunk kind.
func TestChunkWorker_DrainN_ProcessesAtMostN(t *testing.T) {
	h := newChunkHarness(t)
	const total = 4
	specs := make([]testkit.ChunkMsgSpec, 0, total)
	for i := 0; i < total; i++ {
		specs = append(specs, testkit.ChunkMsgSpec{
			Author:         testkit.ChunkAuthorAlpha,
			Text:           testkit.ChunkTextA,
			OffsetFromBase: time.Duration(i) * 2 * time.Minute,
		})
	}
	h.seedChunkSequence(specs)

	// DrainN(2) processes at most 2 pending rows; the remainder stays
	// pending regardless of scheduler timing.
	stats, err := h.wrk.DrainN(h.ctx, 2)
	if err != nil {
		t.Fatalf("DrainN: %v", err)
	}
	if stats.Processed != 2 {
		t.Fatalf("DrainN(2) processed = %d, want 2", stats.Processed)
	}
	c, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if c.Pending != total-2 || c.Done != 2 {
		t.Fatalf("counts after DrainN(2) = %+v, want {P:%d,D:2}", c, total-2)
	}

	// DrainN(0) is a no-op.
	if s, err := h.wrk.DrainN(h.ctx, 0); err != nil || s.Processed != 0 {
		t.Fatalf("DrainN(0) = (%+v,%v), want ({0,0},nil)", s, err)
	}
}

// TestChunkWorker_MalformedPayload_DeadLetters covers the sentinel
// errChunkMalformedPayload path: an undecodable or missing-field
// pending_chunk payload transitions to 'failed' via FailPending, not
// back to 'pending' — the terminal dead-letter contract — and each
// one gets a line in the worker's log.
func TestChunkWorker_MalformedPayload_DeadLetters(t *testing.T) {
	h := newChunkHarness(t)
	var log bytes.Buffer
	h.wrk = newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: h.rec, Clock: newFakeClock(), Log: &log})
	// A well-formed sequence alongside so the drain does more than
	// dead-letter — the good rows still land in 'done'.
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	// Enqueue three malformed rows: invalid JSON, missing external_id,
	// missing source.
	for _, bad := range []string{
		`{not json`,
		`{"source":"chunker-fixture-source"}`,
		`{"external_id":"orphan-1"}`,
	} {
		if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: bad,
		}); err != nil {
			t.Fatalf("enqueue malformed: %v", err)
		}
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Failed != 3 {
		t.Fatalf("Drain stats.Failed = %d, want 3", stats.Failed)
	}
	c, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if c.Failed != 3 {
		t.Fatalf("Failed = %d, want 3", c.Failed)
	}
	if got := linesWith(log.String(), "malformed payload, marked failed"); len(got) != 3 {
		t.Fatalf("malformed-payload lines = %d, want 3; log:\n%s", len(got), log.String())
	}
	// A second Drain is a no-op — the 'failed' rows are terminal.
	stats2, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain (second): %v", err)
	}
	if stats2.Processed != 0 || stats2.Failed != 0 {
		t.Fatalf("second Drain stats = %+v, want {0,0} (failed rows are terminal)", stats2)
	}
}

// TestChunkWorker_DeletedItem_NoOp mirrors the embed worker's
// deleted-item no-op path: a pending_chunk row whose item has been
// removed via raw SQL completes as no-op (moves to 'done'), no chunk
// row is written, no error surfaces.
func TestChunkWorker_DeletedItem_NoOp(t *testing.T) {
	h := newChunkHarness(t)
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	// Delete the first item's row before the chunker sees its
	// pending payload. The chunker resolves via
	// LookupItemByExternalID and expects ErrNotFound to complete
	// the row as no-op.
	if _, err := h.store.DB().ExecContext(h.ctx,
		`DELETE FROM items WHERE id = ?`, items[0].ID); err != nil {
		t.Fatalf("synthetic delete: %v", err)
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// The deleted-item pending row completes as 'done' (no chunk
	// written); the surviving item's pending row also completes as
	// 'done' (single-item span after filter → no chunk).
	if stats.Failed != 0 {
		t.Fatalf("Drain stats.Failed = %d, want 0", stats.Failed)
	}
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks = %d, want 0 (deleted-item + single-item span)", got)
	}
	c, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if c.Pending != 0 || c.Failed != 0 || c.Done != 2 {
		t.Fatalf("pending counts = %+v, want {P:0,F:0,D:2}", c)
	}
}

// TestChunkWorker_UnresolvedBoundary_ReachesResolver_NoSplitMerges
// couples the heuristic seam to the worker's actual invocation. A
// borderline pair (sub-confident gap + author change + short preceding
// run) is escalated to the tier-2 Resolver; a no-split verdict merges
// the two singletons into ONE chunk of length 2. The RecordingResolver
// captures the boundary the worker forwarded and returns a
// pre-configured verdict so the merge outcome is deterministic.
func TestChunkWorker_UnresolvedBoundary_ReachesResolver_NoSplitMerges(t *testing.T) {
	h := newChunkHarness(t)
	// Reply=no-split for every boundary the resolver receives.
	h.rec.Reply = []worker.BoundaryVerdict{{Split: false}}

	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 5*time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	bs := h.rec.Boundaries()
	if len(bs) == 0 {
		t.Fatalf("resolver saw 0 boundaries, want >= 1 (seam contract: unresolved must reach the resolver)")
	}
	// Every recorded boundary must carry the expected pair.
	for i, b := range bs {
		if b.Left.ID != items[0].ID || b.Right.ID != items[1].ID {
			t.Fatalf("boundary[%d] IDs = (%d,%d), want (%d,%d)",
				i, b.Left.ID, b.Right.ID, items[0].ID, items[1].ID)
		}
	}
	// A no-split verdict merges the two adjacent singletons into one
	// chunk spanning both items — the E8 merge contract.
	chunks := h.listChunks()
	if len(chunks) != 1 {
		t.Fatalf("chunks = %d, want 1 (no-split merges spans)", len(chunks))
	}
	if len(chunks[0].ConstituentItemIDs) != 2 ||
		chunks[0].ConstituentItemIDs[0] != items[0].ID ||
		chunks[0].ConstituentItemIDs[1] != items[1].ID {
		t.Fatalf("constituent ids = %v, want [%d,%d]",
			chunks[0].ConstituentItemIDs, items[0].ID, items[1].ID)
	}
	assertSummaryEnqueuedForChunk(t, h)
}

// TestChunkWorker_UnresolvedBoundary_SplitKeepsApart is the E7-
// equivalent branch: the resolver returns split=true and the two
// adjacent singletons stay apart (no chunk row) — proving split
// verdicts do not accidentally trigger a merge.
func TestChunkWorker_UnresolvedBoundary_SplitKeepsApart(t *testing.T) {
	h := newChunkHarness(t)
	h.rec.Reply = []worker.BoundaryVerdict{{Split: true}}

	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 5*time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks = %d, want 0 (split keeps singletons apart)", got)
	}
	bs := h.rec.Boundaries()
	if len(bs) == 0 {
		t.Fatalf("resolver saw 0 boundaries, want >= 1")
	}
	_ = items
}

// TestChunkWorker_ConsecutiveUnresolvedBoundaries_CascadeMerge proves
// applyBoundaryVerdicts' cascade rule: three items with two
// consecutive borderline boundaries, both resolved as no-split, must
// collapse into ONE chunk spanning all three (not two chunks of two).
func TestChunkWorker_ConsecutiveUnresolvedBoundaries_CascadeMerge(t *testing.T) {
	h := newChunkHarness(t)
	h.rec.Reply = []worker.BoundaryVerdict{{Split: false}, {Split: false}}

	borderline := worker.ChunkBorderlineGapThreshold + 3*time.Minute
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: borderline},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 2 * borderline},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	chunks := h.listChunks()
	if len(chunks) != 1 {
		t.Fatalf("chunks = %d, want 1 (consecutive no-split → cascade merge)", len(chunks))
	}
	got := chunks[0].ConstituentItemIDs
	if len(got) != 3 || got[0] != items[0].ID || got[1] != items[1].ID || got[2] != items[2].ID {
		t.Fatalf("constituent ids = %v, want [%d,%d,%d] (cascade)", got,
			items[0].ID, items[1].ID, items[2].ID)
	}
	// Resolver observed two boundaries (order: 0→1, 1→2). Re-drains
	// may repeat, so use >=; the first drain must have seen both.
	bs := h.rec.Boundaries()
	if len(bs) < 2 {
		t.Fatalf("resolver boundaries = %d, want >= 2 (both borderline pairs escalated)", len(bs))
	}
	assertSummaryEnqueuedForChunk(t, h)
}

// TestChunkWorker_NilResolver_DropsBoundaries pins the E7 fallback
// semantics of the new Resolver seam: a NIL Resolver on ChunkOptions
// preserves the exact E7 drop-the-boundary behaviour — an unresolved
// boundary produces no chunk row, no panic, and no resolver dispatch
// (because there is no resolver).
func TestChunkWorker_NilResolver_DropsBoundaries(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	tbl, _ := fake.NewConceptTable(map[string][]string{"chunker": {"chunker"}})
	emb, _ := fake.New(tbl)
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    s,
		Embedder: emb,
		Resolver: nil, // explicit — E7 drop-the-boundary semantics
		Clock:    newFakeClock(),
	})
	if err != nil {
		t.Fatalf("NewChunkWorker: %v", err)
	}

	for i, sp := range []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 5*time.Minute},
	} {
		items := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{sp})
		it := items[0]
		it.ID = 0
		it.ExternalID = "chunker-nil-resolver-" + itoa64(int64(i))
		payload, _ := json.Marshal(map[string]string{
			"source":      it.Source,
			"external_id": it.ExternalID,
		})
		if _, err := s.InsertItem(ctx, it, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: string(payload),
			EnqueuedAt:  it.Timestamp,
		}); err != nil {
			t.Fatalf("InsertItem: %v", err)
		}
	}
	if _, err := w.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks`).Scan(&n); err != nil {
		t.Fatalf("count chunks: %v", err)
	}
	if n != 0 {
		t.Fatalf("chunks = %d, want 0 (nil resolver drops boundaries)", n)
	}
}

// TestChunkWorker_Tier1Resolvable_ZeroResolverDispatch pins the
// escalation gate: a sequence whose every boundary is confidently
// resolved by tier-1 heuristics must NOT invoke the resolver at all —
// zero LLM cost for the pure-heuristic case (SR-3.2 bound on per-drain
// LLM load).
func TestChunkWorker_Tier1Resolvable_ZeroResolverDispatch(t *testing.T) {
	h := newChunkHarness(t)
	// Same-author, tight gaps — pure ConfidentContinuation, zero
	// unresolved boundaries.
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if got := h.rec.Boundaries(); len(got) != 0 {
		t.Fatalf("resolver Boundaries = %d, want 0 (tier-1 resolvable → zero resolver dispatch)", len(got))
	}
}

// TestChunkWorker_Rebuild_EmitsSummaryPerWrite pins the "every
// multi-item chunk write (creation AND rebuild/replace) emits one
// summary row" rule. Simulates a rebuild by writing two chunks against
// distinct sources in the same drain — every WriteChunk must contribute
// one summary row.
func TestChunkWorker_Rebuild_EmitsSummaryPerWrite(t *testing.T) {
	h := newChunkHarness(t)
	// Two independent source+scope batches, each producing a chunk.
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 0, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	chunks := h.listChunks()
	if len(chunks) != 2 {
		t.Fatalf("chunks = %d, want 2 (one per source batch)", len(chunks))
	}
	assertSummaryEnqueuedForChunk(t, h)
}

// TestChunkWorker_GracefulShutdown_CompletesInFlight proves the Stop
// contract: a Start-ed worker with an in-flight resolver call finishes
// that call and writes its chunk before Stop returns. Synchronization
// is via channels only — the resolver receives the boundary on a
// channel, the test releases it on a channel, and Stop's completion is
// observed on the returned nil.
func TestChunkWorker_GracefulShutdown_CompletesInFlight(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	tbl, _ := fake.NewConceptTable(map[string][]string{"chunker": {"chunker"}})
	emb, _ := fake.New(tbl)

	gate := &gatedResolver{
		received: make(chan struct{}, 1),
		release:  make(chan struct{}),
	}
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:        s,
		Embedder:     emb,
		Resolver:     gate,
		Clock:        newFakeClock(),
		PollInterval: 10 * time.Millisecond,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   10 * time.Millisecond,
		PoolSize:     1,
	})
	if err != nil {
		t.Fatalf("NewChunkWorker: %v", err)
	}
	// Seed a borderline pair so the worker escalates to the gated
	// resolver.
	items := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 5*time.Minute},
	})
	for _, it := range items {
		it.ID = 0
		payload, _ := json.Marshal(map[string]string{
			"source":      it.Source,
			"external_id": it.ExternalID,
		})
		if _, err := s.InsertItem(ctx, it, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: string(payload),
			EnqueuedAt:  it.Timestamp,
		}); err != nil {
			t.Fatalf("InsertItem: %v", err)
		}
	}
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Wait for the worker to reach the resolver.
	select {
	case <-gate.received:
	case <-time.After(5 * time.Second):
		t.Fatalf("resolver never called within timeout — worker did not reach the escalation seam")
	}
	// Kick Stop off in a goroutine so we can prove it blocks until
	// the in-flight call completes.
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stopErr := make(chan error, 1)
	go func() { stopErr <- w.Stop(stopCtx) }()

	// Release the in-flight resolver call. Reply=no-split so the two
	// items merge into a single chunk.
	close(gate.release)

	select {
	case err := <-stopErr:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Stop did not return within 5s after in-flight call released")
	}
	// The in-flight chunk write must have completed before Stop
	// returned — the merged chunk is on disk.
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks`).Scan(&n); err != nil {
		t.Fatalf("count chunks: %v", err)
	}
	if n != 1 {
		t.Fatalf("chunks = %d, want 1 (graceful shutdown completes in-flight write)", n)
	}
}

// gatedResolver signals reception on `received` and blocks on `release`
// before returning an all-no-split verdict slice. Used by the graceful-
// shutdown test to hold a resolver call in-flight without a sleep.
type gatedResolver struct {
	received chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (g *gatedResolver) Resolve(ctx context.Context, bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
	g.once.Do(func() { g.received <- struct{}{} })
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	out := make([]worker.BoundaryVerdict, len(bs))
	// no-split default so consumer merges spans
	return out, nil
}

// TestChunkWorker_StartRequeuesPriorInProgress covers the SR-9 crash-
// safety Start-side backstop: rows left in 'in_progress' by a crashed
// predecessor are requeued by Start's RequeueInProgress call, then
// drained. The chunker mirrors the embed worker's contract; the test
// pattern mirrors TestEmbedWorker_Start_RequeuesPriorInProgress.
func TestChunkWorker_StartRequeuesPriorInProgress(t *testing.T) {
	h := newChunkHarness(t)
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	// Force pending rows into 'in_progress' as if a prior process
	// died mid-claim.
	if _, err := h.store.DB().ExecContext(h.ctx,
		`UPDATE pending_work SET status = 'in_progress' WHERE kind = ?`,
		string(coretype.PendingChunk),
	); err != nil {
		t.Fatalf("force in_progress: %v", err)
	}
	pre, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if pre.InProgress != 2 || pre.Pending != 0 {
		t.Fatalf("pre-Start counts = %+v, want IP:2,P:0", pre)
	}

	// A fresh ChunkWorker (simulating restart) so Start runs the
	// bootstrap + RequeueInProgress against a clean instance.
	w2, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    h.store,
		Embedder: h.emb,
		Clock:    newFakeClock(),
		Gate:     h.gate,
	})
	if err != nil {
		t.Fatalf("NewChunkWorker: %v", err)
	}
	startCtx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	if err := w2.Start(startCtx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Drive a synchronous Drain to guarantee terminal state
	// regardless of pool scheduling.
	if _, err := w2.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	if err := w2.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	post, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if post.InProgress != 0 || post.Pending != 0 || post.Done != 2 {
		t.Fatalf("post-Drain counts = %+v, want IP:0,P:0,D:2", post)
	}
	if got := h.countChunks(); got != 1 {
		t.Fatalf("chunks = %d, want 1 (Start+recover produced the chunk)", got)
	}
}

// TestChunkWorker_ConcurrentClaimers_WriteSharedChunkOnce is the b.5vp
// regression. Two items in one span give two pending rows, and each
// row derives the same span. Two ProcessOne callers on one worker
// each claim one row. The first is held inside the chunk embed
// (after its covered-item read, before its WriteChunk). If the second
// can derive and write in that window, it reads the same empty
// covered set and writes the same chunk again.
//
// The second claimer gets up to 200ms to reach the embed gate before
// the first is released; that is the window the race needs. Only the
// outcome is asserted (one chunk holding both items, both rows done),
// not whether the second claimer embedded. A slow scheduler can only
// make the test pass falsely, never fail falsely. The claimers run
// on a context the t.Cleanup cancels; the cleanup also releases the
// gate and joins them with a bound, so a mid-test failure cannot
// leak a goroutine past the store's Close.
func TestChunkWorker_ConcurrentClaimers_WriteSharedChunkOnce(t *testing.T) {
	h := newChunkHarness(t)
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})

	gate := &gatedEmbedder{
		Embedder: h.emb,
		entered1: make(chan struct{}),
		entered2: make(chan struct{}),
		release:  make(chan struct{}),
	}
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    h.store,
		Embedder: gate,
		Clock:    newFakeClock(),
		Gate:     h.gate,
	})
	if err != nil {
		t.Fatalf("NewChunkWorker: %v", err)
	}

	type result struct {
		worked bool
		err    error
	}
	ctx, cancel := context.WithCancel(h.ctx)
	results := make(chan result, 2)
	var wg sync.WaitGroup
	claim := func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worked, err := w.ProcessOne(ctx)
			results <- result{worked, err}
		}()
	}
	// joined reports whether every launched claimer returned within
	// d. Call it only from the test goroutine, after the last claim.
	joined := func(d time.Duration) bool {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
			return true
		case <-time.After(d):
			return false
		}
	}
	// Registered after newChunkHarness's store Close, so it runs
	// first: no claimer is still using the store when it closes.
	t.Cleanup(func() {
		cancel()
		gate.open()
		if !joined(5 * time.Second) {
			t.Errorf("claimers still running at cleanup; the store closes under them")
		}
	})

	claim()
	select {
	case <-gate.entered1:
	case r := <-results:
		t.Fatalf("first claimer returned (%v, %v) before reaching the chunk embed", r.worked, r.err)
	case <-time.After(5 * time.Second):
		t.Fatalf("first claimer never reached the chunk embed")
	}

	claim()
	select {
	case <-gate.entered2:
	case <-time.After(200 * time.Millisecond):
	}
	gate.open()
	if !joined(5 * time.Second) {
		t.Fatalf("claimers did not return within 5s of releasing the embed gate")
	}
	close(results)

	for r := range results {
		if r.err != nil || !r.worked {
			t.Errorf("ProcessOne = (%v, %v), want (true, nil)", r.worked, r.err)
		}
	}
	chunks := h.listChunks()
	if len(chunks) != 1 {
		constituents := make([][]int64, len(chunks))
		for i, c := range chunks {
			constituents[i] = c.ConstituentItemIDs
		}
		t.Fatalf("chunks = %d (constituents %v), want 1 (concurrent claimers must not double-chunk)", len(chunks), constituents)
	}
	got := chunks[0].ConstituentItemIDs
	if len(got) != 2 || got[0] != items[0].ID || got[1] != items[1].ID {
		t.Fatalf("constituent ids = %v, want [%d,%d]", got, items[0].ID, items[1].ID)
	}
	c, err := h.store.CountPending(h.ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("CountPending: %v", err)
	}
	if c.Pending != 0 || c.InProgress != 0 || c.Done != 2 {
		t.Fatalf("pending counts = %+v, want {P:0,IP:0,D:2}", c)
	}
	assertSummaryEnqueuedForChunk(t, h)
}

// gatedEmbedder holds the first EmbedOne call until release closes or
// its ctx is cancelled, and signals the second call's arrival on
// entered2. Every other Embedder method, and every later EmbedOne
// call, passes through.
type gatedEmbedder struct {
	core.Embedder
	calls    atomic.Int32
	entered1 chan struct{}
	entered2 chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (g *gatedEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	switch g.calls.Add(1) {
	case 1:
		close(g.entered1)
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case 2:
		close(g.entered2)
	}
	return g.Embedder.EmbedOne(ctx, text)
}

// open closes release exactly once; safe from both the test body and
// its cleanup.
func (g *gatedEmbedder) open() { g.once.Do(func() { close(g.release) }) }

// -----------------------------------------------------------------------
// The embedder gate (SR-10.5). Shared gate helpers are in
// embed_worker_test.go; the rejection fakes in retry_test.go.
// -----------------------------------------------------------------------

// acceptAll is a slowEmbedder failure script that answers every text.
func acceptAll(string) error { return nil }

// TestChunkWorker_Gate_OneBatchPerChunk_ResolverNeverGated drains two
// conversations through the harness's real gate, with no Topic-side
// work: one whose boundaries go to the tier-2 Resolver (all merged) and
// one tier-1 span. Each written chunk is one stretch of the chunk
// producer, ended, holding one message batch of one input; the
// Resolver is called while no stretch is open, and EmbedOne calls equal
// the admitted batches, so no Resolver call is a batch. No batch waits
// at the gate. Chunks, rows and summary enqueues are as ungated.
func TestChunkWorker_Gate_OneBatchPerChunk_ResolverNeverGated(t *testing.T) {
	h := newChunkHarness(t)
	clk := newFakeClock()
	openAtResolve := 0
	res := &scriptedResolver{clock: clk, answer: func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
		rec := testkit.ReadGateRecord(t, h.gate)
		openAtResolve += len(rec.Stretches) - endedStretches(rec)
		return noSplit(bs), nil
	}}
	emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: acceptAll}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Resolver: res, Embedder: emb, Clock: clk})
	specs := alternatingSpecs(3)
	older := h.seedChunkSequence(specs)
	later := h.seedChunkSequence(laterConversation(specs[len(specs)-1].OffsetFromBase))

	if _, err := w.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	if len(res.Calls()) == 0 {
		t.Fatalf("Resolver calls = 0; the test needs at least one")
	}
	if openAtResolve != 0 {
		t.Fatalf("stretches open during Resolver calls = %d, want 0 (a tier-2 call is never in a stretch)", openAtResolve)
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(older)})
	assertScopeChunks(t, h, testkit.ChunkFixtureScopeAlt, [][]int64{itemIDs(later)})
	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(older) + len(later)}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
	}
	assertSummaryEnqueuedForChunk(t, h)
	rec := testkit.ReadGateRecord(t, h.gate)
	batches := assertGatedOneByOne(t, rec, embedgate.ProducerChunk, 2, true)
	if got := emb.calls(); got != len(batches) {
		t.Fatalf("EmbedOne calls = %d, admitted batches = %d; want equal", got, len(batches))
	}
	testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
}

// TestChunkWorker_Gate_RejectedSpan_HalvesAndResendGated covers chunk
// texts the embedder rejects (retry_test.go's rejection fakes): every
// halved piece's embed call and every embed-health re-send (the
// breaker's probe of the latest answered chunk text, answered or
// refused) is one message batch in a stretch of its own, so EmbedOne
// calls equal admitted batches, and every stretch has ended, whether
// pieces were given up and the row completed or the embedder refused
// every request and the rows stayed pending.
func TestChunkWorker_Gate_RejectedSpan_HalvesAndResendGated(t *testing.T) {
	a, b, cc := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC
	d, e, f := testkit.ChunkTextD, testkit.ChunkTextE, testkit.ChunkTextF
	cases := []struct {
		name        string
		answerFirst bool     // the embedder first answers laterConversation, so the breaker holds a probe
		refuseAll   bool     // after that it refuses every chunk text; otherwise only those holding ChunkTextA
		texts       []string // the rejected conversation's one span
		done        bool     // its rows complete (pieces given up); otherwise they stay pending
		wantCalls   int      // EmbedOne calls in all, when fixed
	}{
		{name: "halved_piece_given_up", texts: []string{a, b, cc, d, e, f}, done: true, wantCalls: 3},
		{name: "given_up_after_answered_resend", answerFirst: true, texts: []string{a, b}, done: true, wantCalls: 3},
		{name: "refusing_every_request_no_resend", refuseAll: true, texts: []string{a, b}},
		{name: "refusing_after_answer_resend_refused", answerFirst: true, refuseAll: true, texts: []string{a, b}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newChunkHarness(t)
			clk := newFakeClock()
			refusing := c.refuseAll && !c.answerFirst
			emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
				if refusing || strings.Contains(text, testkit.ChunkTextA) {
					return embedRejected(413)
				}
				return nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk})
			answered := 0
			if c.answerFirst {
				answered = len(h.seedChunkSequence(laterConversation(0)))
				drainClaims(t, h.ctx, w, answered)
				refusing = c.refuseAll
			}
			specs := make([]testkit.ChunkMsgSpec, len(c.texts))
			for i, text := range c.texts {
				specs[i] = testkit.ChunkMsgSpec{Author: testkit.ChunkAuthorAlpha, Text: text, OffsetFromBase: 10*time.Hour + time.Duration(i)*time.Minute}
			}
			conv := h.seedChunkSequence(specs)

			drainClaims(t, h.ctx, w, 10*len(conv))

			want := store.PendingCounts{Pending: len(conv), Done: answered}
			if c.done {
				want = store.PendingCounts{Done: answered + len(conv)}
			}
			if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != want {
				t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
			}
			if c.wantCalls > 0 && emb.calls() != c.wantCalls {
				t.Fatalf("EmbedOne calls = %d, want %d", emb.calls(), c.wantCalls)
			}
			if c.answerFirst {
				if got := emb.callsWith(testkit.ChunkTextD); got != 2 {
					t.Fatalf("sends of the answered chunk text = %d, want 2 (its own and the re-send)", got)
				}
			}
			rec := testkit.ReadGateRecord(t, h.gate)
			batches := assertGatedOneByOne(t, rec, embedgate.ProducerChunk, emb.calls(), true)
			if got := emb.calls(); got != len(batches) {
				t.Fatalf("EmbedOne calls = %d, admitted batches = %d; want equal", got, len(batches))
			}
		})
	}
}

// TestChunkWorker_Gate_HeldBehindTopicWork holds the chunk-text embed
// at the gate behind a synthetic Topic work batch in flight. While
// held: the row is claimed, the span's stretch is open, the embedder
// has not been called, nothing is written, and a second store handle's
// write commits, so the waiting worker holds no database lock. Once the
// Topic work batch completes, the embed is admitted and the chunk row,
// its embedding and its summary enqueue are written as before.
func TestChunkWorker_Gate_HeldBehindTopicWork(t *testing.T) {
	h := newChunkHarness(t)
	emb := &slowEmbedder{Embedder: h.emb, clock: newFakeClock(), fail: acceptAll}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: newFakeClock()})
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	topic := admitTopicWork(t, h.gate)
	drained := drainInBackground(t, w)

	testkit.WaitGateWaiting(t, h.gate, "the chunk-text embed waiting behind Topic work", func(c embedgate.WaitCounts) bool {
		return c.Message == 1
	})
	if got := emb.calls(); got != 0 {
		t.Fatalf("EmbedOne calls while held = %d, want 0", got)
	}
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks while held = %d, want 0", got)
	}
	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: 1, InProgress: 1}); got != want {
		t.Fatalf("pending_chunk counts while held = %+v, want %+v", got, want)
	}
	if rec := testkit.ReadGateRecord(t, h.gate); len(rec.Stretches) != 1 || !rec.Stretches[0].Open() {
		t.Fatalf("stretches while held = %+v, want the span's one, open", rec.Stretches)
	}
	assertSecondHandleWrites(t, h.dir, coretype.PendingEmbed)

	topic.Complete(t)
	r := waitDrained(t, drained)

	if r.err != nil || r.stats != (worker.Stats{Processed: len(items)}) {
		t.Fatalf("Drain = (%+v, %v), want ({Processed:%d}, nil)", r.stats, r.err, len(items))
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{itemIDs(items)})
	if has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindChunk, h.listChunks()[0].ID); err != nil || !has {
		t.Fatalf("chunk embedding after the gate admitted it: has=%v err=%v", has, err)
	}
	assertSummaryEnqueuedForChunk(t, h)
	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Done: len(items)}); got != want {
		t.Fatalf("pending_chunk counts = %+v, want %+v", got, want)
	}
	if got := emb.calls(); got != 1 {
		t.Fatalf("EmbedOne calls = %d, want 1", got)
	}
	assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerChunk, 1, true)
}

// TestChunkWorker_Gate_StopWhileHeld stops the started worker while a
// chunk-text embed is held at the gate, the way serve does: the run
// context is cancelled, then Stop is called. Stop returns within the
// package's stop bound, the span's stretch has ended with no batch
// admitted, the embedder was never called, nothing was written, and
// every row is pending again.
func TestChunkWorker_Gate_StopWhileHeld(t *testing.T) {
	h := newChunkHarness(t)
	topic := admitTopicWork(t, h.gate)
	defer topic.Complete(t)
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	emb := &slowEmbedder{Embedder: h.emb, clock: newFakeClock(), fail: acceptAll}
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{
		Embedder:     emb,
		Clock:        worker.RealClock{},
		PoolSize:     1,
		PollInterval: 10 * time.Millisecond,
	})
	ctx, cancelRun := context.WithCancel(h.ctx)
	if err := w.Start(ctx); err != nil {
		cancelRun()
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cancelRun()
		stopCtx, cancel := context.WithTimeout(context.Background(), gateStopBound)
		defer cancel()
		_ = w.Stop(stopCtx)
	})

	testkit.WaitGateWaiting(t, h.gate, "the chunk-text embed waiting behind Topic work", func(c embedgate.WaitCounts) bool {
		return c.Message == 1
	})
	cancelRun()
	stopCtx, cancel := context.WithTimeout(context.Background(), gateStopBound)
	defer cancel()
	if err := w.Stop(stopCtx); err != nil {
		t.Fatalf("Stop while held at the gate: %v", err)
	}

	if got, want := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk), (store.PendingCounts{Pending: len(items)}); got != want {
		t.Fatalf("pending_chunk counts after Stop = %+v, want %+v", got, want)
	}
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks = %d, want 0", got)
	}
	if got := emb.calls(); got != 0 {
		t.Fatalf("EmbedOne calls = %d, want 0", got)
	}
	if got := h.gate.Waiting(); got.Total() != 0 {
		t.Fatalf("gate waiting after Stop = %+v, want nothing", got)
	}
	assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerChunk, 1, false)
}
