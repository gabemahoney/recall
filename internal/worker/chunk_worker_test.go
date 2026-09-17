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
//
// Synchronization is entirely via testkit worker primitives and the
// ChunkWorker's Drain/DrainN calls — zero time.Sleep, zero polling
// (the ticket's "NO time.Sleep synchronization allowed" rule).
package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// chunkHarness bundles a store, fake embedder, fresh ChunkWorker, and a
// RecordingUnresolvedHandler for the seam-inspection sub-tests. The
// fake clock keeps backoff windows deterministic; every test drives
// the worker synchronously via Drain / DrainN so Sleep is never
// invoked in the happy path (SR-9 background-drain contract without a
// wall clock).
type chunkHarness struct {
	tb    testing.TB
	ctx   context.Context
	store *store.Store
	emb   core.Embedder
	wrk   *worker.ChunkWorker
	rec   *testkit.RecordingUnresolvedHandler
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
	rec := &testkit.RecordingUnresolvedHandler{}
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:       s,
		Embedder:    emb,
		Handler:     rec,
		Clock:       newFakeClock(),
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("worker.NewChunkWorker: %v", err)
	}
	return &chunkHarness{tb: tb, ctx: ctx, store: s, emb: emb, wrk: w, rec: rec}
}

// seedChunkSequence inserts every message in specs as a canonical item
// plus a pending_chunk row (payload: source+external_id, the shape
// core.IngestSink.handleNewItem writes). No pending_embed row — these
// tests never exercise the embed worker, so leaving that queue empty
// keeps the CountPending assertions focused. Returns the fully-
// populated items with store-assigned IDs.
func (h *chunkHarness) seedChunkSequence(specs []testkit.ChunkMsgSpec) []coretype.Item {
	h.tb.Helper()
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
		inserted, err := h.store.InsertItem(h.ctx, it, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: string(payload),
			EnqueuedAt:  it.Timestamp,
		})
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
func (h *chunkHarness) chunkEmbeddingModelID(chunkID int64) string {
	h.tb.Helper()
	var mid string
	if err := h.store.DB().QueryRowContext(h.ctx,
		`SELECT model_id FROM embeddings WHERE row_key = ? AND kind = ?`,
		"chunk:"+itoa64(chunkID), string(store.EmbeddingKindChunk),
	).Scan(&mid); err != nil {
		h.tb.Fatalf("chunk embedding model_id lookup: %v", err)
	}
	return mid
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
		t.Fatalf("recording handler saw %d unresolved boundaries, want 0", len(got))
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
	}, core.WithEmbedder(h.emb)); err != nil {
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
	}, core.WithEmbedder(h.emb)); err != nil {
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
// 'pending' via RetryPending — the terminal dead-letter contract.
func TestChunkWorker_MalformedPayload_DeadLetters(t *testing.T) {
	h := newChunkHarness(t)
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

// TestChunkWorker_UnresolvedBoundary_ReachesHandler couples the
// heuristic seam to the worker's actual invocation. A borderline
// sequence (sub-confident gap + author change + short preceding run)
// must surface as an UnresolvedBoundary the RecordingUnresolvedHandler
// captures — proving the seam is wired and the UnresolvedHandler
// interface is actually invoked on the tier-2 escalation path.
func TestChunkWorker_UnresolvedBoundary_ReachesHandler(t *testing.T) {
	h := newChunkHarness(t)
	items := h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorBeta, Text: testkit.ChunkTextB, OffsetFromBase: worker.ChunkBorderlineGapThreshold + 5*time.Minute},
	})
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// Both spans are length 1 → no chunk row written.
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks = %d, want 0 (borderline yields singletons)", got)
	}
	bs := h.rec.Boundaries()
	// Each drained pending_chunk row re-derives the batch and re-runs
	// partitionSpans, so an unresolved boundary is escalated once per
	// pending row until at least one confident decision covers a
	// constituent (never in this two-singleton fixture). The
	// seam-contract assertion is: the handler was CALLED (>= 1) and
	// every call carries the SAME expected pair — proving the seam is
	// wired and idempotent under re-drain, not merely absent from the
	// chunk output.
	if len(bs) == 0 {
		t.Fatalf("recorded boundaries = 0, want >= 1 (seam contract: unresolved must reach the handler)")
	}
	for i, b := range bs {
		if b.Left.ID != items[0].ID || b.Right.ID != items[1].ID {
			t.Fatalf("boundary[%d] IDs = (%d,%d), want (%d,%d)",
				i, b.Left.ID, b.Right.ID, items[0].ID, items[1].ID)
		}
	}
}

// TestChunkWorker_NilHandler_DefaultsToNoop guards the constructor
// contract: NewChunkWorker with a nil Handler defaults to
// NoopUnresolvedHandler and does not panic on an unresolved
// boundary. Constructs a fresh worker without going through the
// harness (which always wires a recording handler).
func TestChunkWorker_NilHandler_DefaultsToNoop(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	tbl, _ := fake.NewConceptTable(map[string][]string{"chunker": {"chunker"}})
	emb, _ := fake.New(tbl)
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    s,
		Embedder: emb,
		Handler:  nil, // explicit — defaults to NoopUnresolvedHandler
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
		payload, _ := json.Marshal(map[string]string{
			"source":      items[0].Source,
			"external_id": items[0].ExternalID,
		})
		it := items[0]
		it.ID = 0
		// Rewrite ExternalID so the two seeds don't collide via the
		// position-derived default.
		it.ExternalID = "chunker-nil-handler-" + itoa64(int64(i))
		payload, _ = json.Marshal(map[string]string{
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
	// Two singletons, no chunk row. The point of the test is that
	// the nil-handler path does not panic; the count assertion is
	// belt-and-braces.
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks`).Scan(&n); err != nil {
		t.Fatalf("count chunks: %v", err)
	}
	if n != 0 {
		t.Fatalf("chunks = %d, want 0", n)
	}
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

// TestChunkWorker_ProbeMismatch_ReturnsTypedError guards the SR-1.4
// active-model gate on the chunker path: with a pre-populated active
// model ID that disagrees with the fake's probe result, Drain returns
// core.ProbeMismatchError and writes nothing.
func TestChunkWorker_ProbeMismatch_ReturnsTypedError(t *testing.T) {
	h := newChunkHarness(t)
	if err := h.store.SetActiveModelID(h.ctx, "some-other-model-v9"); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	h.seedChunkSequence([]testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
	})
	_, err := h.wrk.Drain(h.ctx)
	if err == nil {
		t.Fatalf("Drain: want ProbeMismatchError, got nil")
	}
	var pme *core.ProbeMismatchError
	if !errors.As(err, &pme) {
		t.Fatalf("Drain: want ProbeMismatchError, got %T: %v", err, err)
	}
	if got := h.countChunks(); got != 0 {
		t.Fatalf("chunks = %d, want 0 (mismatch aborts before write)", got)
	}
}
