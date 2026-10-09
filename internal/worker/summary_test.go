// SummaryGenerator + SummaryWorker unit tests (E8 Task 3,
// t3.o7w.fq.t8.6u). Every test drives the worker synchronously via
// Drain / DrainN / ProcessOne (zero time.Sleep, matching the chunker /
// embed workers' discipline). The llm fake in internal/llm/fake stands
// in for the production llama-server so no HTTP or GPU is required.
//
// Coverage matrix (per ticket):
//
//   - Happy path: a 2-item chunk's Generate produces a one-line summary
//     that lands on the chunk row through the SummaryWorker's Drain and
//     is immediately readable via LookupChunkForSummary + ChunksForItems.
//   - One Complete call per successful summary (Recorded() length).
//   - Rebuild replacement: a re-enqueued pending_summary row for the
//     same chunk id, backed by a counter-closured summary function,
//     replaces (not appends) the persisted summary — the OLD value is
//     GONE.
//   - Singleton refusal: the generator returns ErrSingletonSummary when
//     the target chunk's constituent count is < 2. Because WriteChunk
//     structurally rejects <2, the singleton row is fabricated via a
//     raw SQL rewrite of constituent_item_ids on an already-written
//     chunk row; the worker treats the sentinel as a complete-no-op
//     (row → done, no write).
//   - No in-line retry on malformed LLM response:
//     llmfake.WithMalformedResponse causes ProcessOne to observe EXACTLY
//     ONE Complete call, put the row back to pending, and write
//     nothing. When such rejections count and fail the row is pinned in
//     retry_test.go (TestSummaryWorker_RowFailurePolicy,
//     TestSummaryWorker_RejectionCountsOnlyOnceConfirmed).
//   - Malformed pending payload → FailPending (terminal), with one log
//     line per row.
//   - Missing chunk (deleted between enqueue and drain) → complete-no-op.
package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/llm"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// summaryTestHarness is the per-test container for the SummaryWorker
// suite. It reuses newChunkHarness (chunk_worker_test.go) to seed items
// and drain them into chunk rows — the summariser cannot exist without
// chunk rows, and standing up the chunker path from scratch here would
// re-derive machinery the chunker tests already exercise.
type summaryTestHarness struct {
	tb    testing.TB
	ctx   context.Context
	store *store.Store
	llm   *llmfake.Client
	gen   *worker.LLMSummaryGenerator
	wrk   *worker.SummaryWorker
	log   bytes.Buffer // wrk's log
}

// newSummaryHarness builds the store + chunk worker + summary worker
// stack. LLM options let a test inject failure or a custom summary
// closure without re-constructing the harness. The chunk worker is
// wired but NOT run yet — tests seed and drain chunks explicitly.
func newSummaryHarness(tb testing.TB, llmOpts ...llmfake.Option) *summaryTestHarness {
	tb.Helper()
	// Reuse the chunker harness so the item-seed + chunk-write machinery
	// stays in one place. The chunkHarness's ChunkWorker is left
	// untouched by the summary worker.
	ch := newChunkHarness(tb)

	client := llmfake.New(llmOpts...)
	gen, err := worker.NewLLMSummaryGenerator(ch.store, client)
	if err != nil {
		tb.Fatalf("NewLLMSummaryGenerator: %v", err)
	}
	// Attach the chunk-drain helper by exposing the whole chunkHarness
	// via composition: return a summary harness whose fields include
	// pointers back to the chunker's store + worker. The chunker is
	// invoked directly from tests below.
	h := &summaryTestHarness{
		tb:    tb,
		ctx:   ch.ctx,
		store: ch.store,
		llm:   client,
		gen:   gen,
	}
	h.wrk, err = worker.NewSummaryWorker(worker.SummaryOptions{
		Store:       ch.store,
		Generator:   gen,
		Clock:       newFakeClock(),
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
		Log:         &h.log,
	})
	if err != nil {
		tb.Fatalf("NewSummaryWorker: %v", err)
	}
	return h
}

// seedAndChunk seeds `specs` through the chunk-worker pipeline and
// returns the resulting chunk rows plus their constituent item IDs.
// Every returned chunk carries a pending_summary row (SR-3.2 same-tx
// enqueue); callers Drain the summary worker separately.
func (h *summaryTestHarness) seedAndChunk(specs []testkit.ChunkMsgSpec) []int64 {
	h.tb.Helper()
	// Drive the chunker path through a locally-constructed
	// ChunkWorker (avoiding the summary-harness's own SummaryWorker so
	// the tests below observe pending_summary rows explicitly).
	tbl, err := fake.NewConceptTable(map[string][]string{"chunker": {"chunker"}})
	if err != nil {
		h.tb.Fatalf("NewConceptTable: %v", err)
	}
	emb, err := fake.New(tbl)
	if err != nil {
		h.tb.Fatalf("fake.New: %v", err)
	}
	cw, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    h.store,
		Embedder: emb,
	})
	if err != nil {
		h.tb.Fatalf("NewChunkWorker: %v", err)
	}
	items := testkit.BuildChunkSequence(specs)
	for _, it := range items {
		it.ID = 0
		payload, err := json.Marshal(map[string]string{
			"source":      it.Source,
			"external_id": it.ExternalID,
		})
		if err != nil {
			h.tb.Fatalf("marshal payload: %v", err)
		}
		if _, err := h.store.InsertItem(h.ctx, it, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: string(payload),
			EnqueuedAt:  it.Timestamp,
		}); err != nil {
			h.tb.Fatalf("InsertItem: %v", err)
		}
	}
	if _, err := cw.Drain(h.ctx); err != nil {
		h.tb.Fatalf("chunk Drain: %v", err)
	}
	// Return the chunk ids present after chunker drain.
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT id FROM chunks ORDER BY id ASC`)
	if err != nil {
		h.tb.Fatalf("select chunks: %v", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			h.tb.Fatalf("scan chunk id: %v", err)
		}
		out = append(out, id)
	}
	return out
}

// readTopicSummary returns the current topic_summary bytes for a chunk
// id via the store's read paths (which is what production consumers
// see). Uses LookupChunkForSummary + ChunksForItems to prove both
// surfaces agree.
func (h *summaryTestHarness) readTopicSummary(chunkID int64) string {
	h.tb.Helper()
	// LookupChunkForSummary does not expose TopicSummary directly (it's
	// the summariser projection), so fall through to ChunksForItems
	// which reads topic_summary from the row.
	itemIDs := h.constituentIDs(chunkID)
	m, err := h.store.ChunksForItems(h.ctx, itemIDs)
	if err != nil {
		h.tb.Fatalf("ChunksForItems: %v", err)
	}
	ch, ok := m[itemIDs[0]]
	if !ok {
		h.tb.Fatalf("chunk %d not attributed via ChunksForItems", chunkID)
	}
	return ch.TopicSummary
}

// constituentIDs returns the JSON-encoded constituent_item_ids list on
// the chunk row. Raw SQL because the store has no exported reader for
// the full list (LookupChunkForSummary reports only the count).
func (h *summaryTestHarness) constituentIDs(chunkID int64) []int64 {
	h.tb.Helper()
	var raw string
	if err := h.store.DB().QueryRowContext(h.ctx,
		`SELECT constituent_item_ids FROM chunks WHERE id = ?`, chunkID,
	).Scan(&raw); err != nil {
		h.tb.Fatalf("select constituent_item_ids: %v", err)
	}
	var ids []int64
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		h.tb.Fatalf("unmarshal constituent_item_ids: %v", err)
	}
	return ids
}

// enqueueSummary enqueues one pending_summary row for the given chunk
// id — used to simulate a rebuild path (the chunker's WriteChunk already
// enqueues one; a second enqueue drives a fresh summary generation).
func (h *summaryTestHarness) enqueueSummary(chunkID int64) {
	h.tb.Helper()
	payload, err := json.Marshal(map[string]int64{"chunk_id": chunkID})
	if err != nil {
		h.tb.Fatalf("marshal summary payload: %v", err)
	}
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingSummary,
		PayloadJSON: string(payload),
	}); err != nil {
		h.tb.Fatalf("EnqueuePending(summary): %v", err)
	}
}

// forceSingletonConstituents rewrites the chunk row's
// constituent_item_ids to a 1-element JSON array so the generator's
// ConstituentCount < 2 branch fires. WriteChunk structurally refuses
// this path so a raw UPDATE is the only way to construct a doctored
// singleton row.
func (h *summaryTestHarness) forceSingletonConstituents(chunkID int64) {
	h.tb.Helper()
	if _, err := h.store.DB().ExecContext(h.ctx,
		`UPDATE chunks SET constituent_item_ids = ? WHERE id = ?`,
		"[1]", chunkID,
	); err != nil {
		h.tb.Fatalf("force singleton: %v", err)
	}
}

// pendingSummaryCounts returns (Pending, Failed, Done) counts for the
// summary kind. Wraps the store helper into a friendlier tuple for the
// assertion sites below.
func (h *summaryTestHarness) pendingSummaryCounts() (int, int, int) {
	h.tb.Helper()
	c, err := h.store.CountPending(h.ctx, coretype.PendingSummary)
	if err != nil {
		h.tb.Fatalf("CountPending(summary): %v", err)
	}
	return c.Pending, c.Failed, c.Done
}

// twoChunkSpecs is the standard multi-item sequence used by every
// happy-path test: three same-author messages with sub-borderline gaps
// so partitionSpans yields ONE span → ONE chunk of length 3.
func twoChunkSpecs() []testkit.ChunkMsgSpec {
	return []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 4 * time.Minute},
	}
}

// -----------------------------------------------------------------------
// Tests.
// -----------------------------------------------------------------------

// TestSummaryWorker_HappyPath_OneLineSummaryPersistsAndReadsBack pins
// the wire-visible round trip: a multi-item chunk enters the summary
// pipeline, one Complete call flows through the fake, the resulting
// one-line summary lands on the chunk row and is immediately visible
// through ChunksForItems.
func TestSummaryWorker_HappyPath_OneLineSummaryPersistsAndReadsBack(t *testing.T) {
	h := newSummaryHarness(t)
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	if len(chunkIDs) != 1 {
		t.Fatalf("chunk ids after chunker drain = %d, want 1", len(chunkIDs))
	}
	chunkID := chunkIDs[0]

	// Pre-drain: pending_summary is queued, topic_summary is empty.
	if got := h.readTopicSummary(chunkID); got != "" {
		t.Fatalf("pre-drain TopicSummary = %q, want empty", got)
	}
	if p, _, _ := h.pendingSummaryCounts(); p != 1 {
		t.Fatalf("pre-drain pending summary = %d, want 1", p)
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("summary Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("summary Drain stats = %+v, want {1,0}", stats)
	}

	// Post-drain: TopicSummary is non-empty and one-line.
	got := h.readTopicSummary(chunkID)
	if got == "" {
		t.Fatalf("post-drain TopicSummary is empty; want non-empty deterministic value")
	}
	if strings.ContainsAny(got, "\r\n") {
		t.Fatalf("TopicSummary contains newline: %q (one-line invariant)", got)
	}

	// EXACTLY one Complete call per successful summary.
	rec := h.llm.Recorded()
	if len(rec) != 1 {
		t.Fatalf("llm Recorded calls = %d, want 1 (one Complete per Generate)", len(rec))
	}
	if rec[0].Mode != llmfake.ModeSummary {
		t.Fatalf("recorded call mode = %v, want ModeSummary", rec[0].Mode)
	}

	// pending_summary is now Done.
	p, f, d := h.pendingSummaryCounts()
	if p != 0 || f != 0 || d != 1 {
		t.Fatalf("post-drain counts = (P:%d,F:%d,D:%d), want (0,0,1)", p, f, d)
	}
}

// TestSummaryWorker_MultilineFakeResponse_CollapsesToOneLine proves the
// generator's newline-collapse normalisation: a fake summaryFunc that
// returns a deliberately multi-line string still lands as a single-line
// value on the chunk row (per generator.normalizeSummaryLine).
func TestSummaryWorker_MultilineFakeResponse_CollapsesToOneLine(t *testing.T) {
	// Custom summaryFunc that always returns a 3-line string — the
	// generator must collapse newlines to spaces and fold runs.
	multi := func(_ string) string { return "line one\nline two\r\nline three" }
	h := newSummaryHarness(t, llmfake.WithSummaryFunc(multi))
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("summary Drain: %v", err)
	}
	got := h.readTopicSummary(chunkIDs[0])
	if strings.ContainsAny(got, "\r\n") {
		t.Fatalf("TopicSummary contains newline: %q (collapse invariant violated)", got)
	}
	if got != "line one line two line three" {
		t.Fatalf("TopicSummary = %q, want collapsed multi-line", got)
	}
}

// TestSummaryWorker_RebuildReplacement_SecondValueGone drives the
// rebuild path: after a first Drain persists summary A, a re-enqueued
// pending_summary row for the SAME chunk id must overwrite it with
// summary B. The old value must be GONE — a rebuild is upsert, not
// append.
func TestSummaryWorker_RebuildReplacement_SecondValueGone(t *testing.T) {
	var counter atomic.Int32
	// Closure-driven summary function so successive calls return
	// distinct values while staying deterministic per-call.
	fn := func(_ string) string {
		n := counter.Add(1)
		return fmt.Sprintf("topic: rebuild pass %d", n)
	}
	h := newSummaryHarness(t, llmfake.WithSummaryFunc(fn))
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	// First drain → summary A.
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain 1: %v", err)
	}
	first := h.readTopicSummary(chunkID)
	if first == "" {
		t.Fatalf("first-pass summary is empty")
	}
	if first != "topic: rebuild pass 1" {
		t.Fatalf("first-pass summary = %q, want %q", first, "topic: rebuild pass 1")
	}

	// Simulate a rebuild by re-enqueueing pending_summary for the same
	// chunk id. Second drain → summary B replaces A.
	h.enqueueSummary(chunkID)
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain 2: %v", err)
	}
	second := h.readTopicSummary(chunkID)
	if second == first {
		t.Fatalf("post-rebuild summary = %q, unchanged (first still present)", second)
	}
	if second != "topic: rebuild pass 2" {
		t.Fatalf("post-rebuild summary = %q, want %q", second, "topic: rebuild pass 2")
	}

	// The old value must be gone from every read path.
	if strings.Contains(second, "pass 1") {
		t.Fatalf("post-rebuild summary %q still carries pass-1 fragment (append, not replace)", second)
	}
}

// TestSummaryWorker_MalformedLLMResponse_OneCall_BackToPending is the
// no-in-line-retry proof: with WithMalformedResponse installed, a
// single ProcessOne must observe EXACTLY ONE Complete call, put the
// pending row back to pending, and leave topic_summary empty. A
// malformed response is a rejection (retry.go): one attempt never
// fails the row; MaxRejectedAttempts confirmed ones do
// (TestSummaryWorker_RowFailurePolicy).
func TestSummaryWorker_MalformedLLMResponse_OneCall_BackToPending(t *testing.T) {
	h := newSummaryHarness(t, llmfake.WithMalformedResponse())
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	worked, err := h.wrk.ProcessOne(h.ctx)
	if err != nil {
		t.Fatalf("ProcessOne: %v", err)
	}
	if !worked {
		t.Fatalf("ProcessOne worked=false, want true (row was claimable)")
	}

	// One Complete call — no in-line retry. This is the key
	// no-retry-on-parse-failure assertion.
	rec := h.llm.Recorded()
	if len(rec) != 1 {
		t.Fatalf("llm Recorded calls = %d, want 1 (no in-line retry on malformed response)", len(rec))
	}

	// Row back to pending, not failed: one rejected attempt never
	// fails a row.
	p, f, d := h.pendingSummaryCounts()
	if f != 0 {
		t.Fatalf("Failed = %d, want 0 (one malformed response never fails the row)", f)
	}
	if p == 0 {
		t.Fatalf("Pending = 0, want >= 1 (row must be back on the queue for retry)")
	}
	if d != 0 {
		t.Fatalf("Done = %d, want 0 (no successful completion)", d)
	}

	// No partial write on the chunk row.
	if got := h.readTopicSummary(chunkID); got != "" {
		t.Fatalf("TopicSummary after malformed drain = %q, want empty (no partial write)", got)
	}
}

// TestSummaryWorker_LLMTransportError_BackToPending_NoWrite mirrors the
// malformed-response test for a transport-class error: an injected
// *llm.UnreachableError must also put the row back to pending with no
// partial write. Same one-Complete-call bound as the malformed path.
func TestSummaryWorker_LLMTransportError_BackToPending_NoWrite(t *testing.T) {
	inj := &llm.UnreachableError{Op: "complete", Err: errors.New("synthetic outage")}
	h := newSummaryHarness(t, llmfake.WithCompleteError(inj))
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	if _, err := h.wrk.ProcessOne(h.ctx); err != nil {
		t.Fatalf("ProcessOne: %v", err)
	}
	if got := len(h.llm.Recorded()); got != 1 {
		t.Fatalf("llm Recorded calls = %d, want 1 (one Complete per drain attempt)", got)
	}
	p, f, _ := h.pendingSummaryCounts()
	if f != 0 {
		t.Fatalf("Failed = %d, want 0 (transport error is retryable)", f)
	}
	if p == 0 {
		t.Fatalf("Pending = 0, want >= 1 (row must be requeued)")
	}
	if got := h.readTopicSummary(chunkID); got != "" {
		t.Fatalf("TopicSummary after transport error = %q, want empty", got)
	}
}

// TestSummaryGenerator_Singleton_ErrSingletonSummary proves the
// generator's constituent_count<2 refusal directly. WriteChunk
// structurally rejects a <2 constituent list, so the singleton state
// is fabricated via a raw UPDATE of constituent_item_ids on a
// legitimately-written chunk row. The generator sentinel is exposed
// so callers (a future CLI regenerate path) can errors.Is on it
// without string matching.
func TestSummaryGenerator_Singleton_ErrSingletonSummary(t *testing.T) {
	h := newSummaryHarness(t)
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	// Rewrite the chunk row's constituent list to a singleton. The 003
	// migration trigger enforces the invariant only on INSERT so an
	// UPDATE is the correct fabrication surface.
	h.forceSingletonConstituents(chunkID)

	// Direct call: generator returns ErrSingletonSummary; no LLM call
	// happens (the generator returns before Complete).
	_, err := h.gen.Generate(h.ctx, chunkID)
	if !errors.Is(err, worker.ErrSingletonSummary) {
		t.Fatalf("Generate on singleton chunk: err = %v, want ErrSingletonSummary", err)
	}
	if got := len(h.llm.Recorded()); got != 0 {
		t.Fatalf("llm Recorded = %d after singleton refusal, want 0 (generator must not call Complete)", got)
	}
}

// TestSummaryWorker_Singleton_CompleteNoOp_NoWrite pairs the singleton
// refusal with the worker's complete-no-op treatment: the pending row
// transitions to done, no llm.Complete call happens, no summary lands.
// Uses the same singleton fabrication as the generator-level test but
// exercises the full SummaryWorker.processRow path.
func TestSummaryWorker_Singleton_CompleteNoOp_NoWrite(t *testing.T) {
	h := newSummaryHarness(t)
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	h.forceSingletonConstituents(chunkID)

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Failed != 0 {
		t.Fatalf("Drain stats.Failed = %d, want 0 (singleton is complete-no-op, not fail)", stats.Failed)
	}
	// No LLM invocation.
	if got := len(h.llm.Recorded()); got != 0 {
		t.Fatalf("llm Recorded = %d, want 0 (generator refuses singleton before Complete)", got)
	}
	// pending_summary is Done (complete-no-op).
	p, f, d := h.pendingSummaryCounts()
	if p != 0 || f != 0 || d != 1 {
		t.Fatalf("post-drain counts = (P:%d,F:%d,D:%d), want (0,0,1)", p, f, d)
	}
	// No summary landed.
	if got := h.readTopicSummary(chunkID); got != "" {
		t.Fatalf("TopicSummary after singleton refusal = %q, want empty", got)
	}
}

// TestSummaryWorker_MalformedPayload_FailPending covers the terminal
// dead-letter path: a pending_summary row whose payload is not valid
// JSON, or which is missing chunk_id, transitions to Failed via
// FailPending, and each one gets a line in the worker's log. Not
// retryable — a bad payload cannot ever succeed. No llm.Complete call
// happens.
func TestSummaryWorker_MalformedPayload_FailPending(t *testing.T) {
	h := newSummaryHarness(t)

	// Three malformed payloads: invalid JSON, wrong-shape (no chunk_id),
	// and negative chunk_id (fails the payload.ChunkID <= 0 guard).
	for _, bad := range []string{
		`{not json`,
		`{"nope": 1}`,
		`{"chunk_id": 0}`,
	} {
		if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
			Kind:        coretype.PendingSummary,
			PayloadJSON: bad,
		}); err != nil {
			t.Fatalf("EnqueuePending(bad): %v", err)
		}
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Failed != 3 {
		t.Fatalf("Drain stats.Failed = %d, want 3", stats.Failed)
	}
	if got := len(h.llm.Recorded()); got != 0 {
		t.Fatalf("llm Recorded = %d after malformed payloads, want 0 (worker never reaches generator)", got)
	}
	if got := linesWith(h.log.String(), "recall summary worker: row ", ": malformed payload, marked failed"); len(got) != 3 {
		t.Fatalf("malformed-payload lines = %d, want 3; log:\n%s", len(got), h.log.String())
	}
	// A second Drain is a no-op — Failed rows are terminal.
	stats2, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain (second): %v", err)
	}
	if stats2.Processed != 0 || stats2.Failed != 0 {
		t.Fatalf("second Drain stats = %+v, want {0,0}", stats2)
	}
}

// TestSummaryWorker_MissingChunk_CompleteNoOp mirrors the embed / chunk
// workers' deleted-item path: a pending_summary row whose chunk row
// has been deleted between enqueue and drain completes as no-op (row
// → done, no write, no error).
func TestSummaryWorker_MissingChunk_CompleteNoOp(t *testing.T) {
	h := newSummaryHarness(t)
	chunkIDs := h.seedAndChunk(twoChunkSpecs())
	chunkID := chunkIDs[0]

	// Delete the chunk row via raw SQL to simulate a race between
	// enqueue and drain.
	if _, err := h.store.DB().ExecContext(h.ctx,
		`DELETE FROM chunks WHERE id = ?`, chunkID); err != nil {
		t.Fatalf("synthetic chunk delete: %v", err)
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Failed != 0 {
		t.Fatalf("Drain stats.Failed = %d, want 0 (missing chunk is complete-no-op)", stats.Failed)
	}
	// pending_summary is Done (complete-no-op).
	p, f, d := h.pendingSummaryCounts()
	if p != 0 || f != 0 || d != 1 {
		t.Fatalf("post-drain counts = (P:%d,F:%d,D:%d), want (0,0,1)", p, f, d)
	}
	// The chunk row is gone — there's nothing to read.
	if _, err := h.store.LookupChunkForSummary(h.ctx, chunkID); !errors.Is(err, store.ErrChunkNotFound) {
		t.Fatalf("LookupChunkForSummary post-delete: err = %v, want ErrChunkNotFound", err)
	}
}

// TestSummaryWorker_ExactlyOneCompletePerSuccessfulSummary is a
// standalone pin for the "one Complete per successful summary" rule,
// separated from the happy-path test so a regression in the recorded-
// call count is a distinct failure signal. Two chunks in two source
// batches produce exactly two Complete calls.
func TestSummaryWorker_ExactlyOneCompletePerSuccessfulSummary(t *testing.T) {
	h := newSummaryHarness(t)
	// Two independent source+scope batches, each producing one chunk.
	specs := []testkit.ChunkMsgSpec{
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextA, OffsetFromBase: 0, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextB, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSource},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextC, OffsetFromBase: 0, Source: testkit.ChunkFixtureSourceAlt},
		{Author: testkit.ChunkAuthorAlpha, Text: testkit.ChunkTextD, OffsetFromBase: 2 * time.Minute, Source: testkit.ChunkFixtureSourceAlt},
	}
	chunkIDs := h.seedAndChunk(specs)
	if len(chunkIDs) != 2 {
		t.Fatalf("chunk ids = %d, want 2", len(chunkIDs))
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 2 || stats.Failed != 0 {
		t.Fatalf("Drain stats = %+v, want {2,0}", stats)
	}
	rec := h.llm.Recorded()
	if len(rec) != 2 {
		t.Fatalf("llm Recorded calls = %d, want 2 (one Complete per successful summary)", len(rec))
	}
	for i, c := range rec {
		if c.Mode != llmfake.ModeSummary {
			t.Fatalf("recorded[%d].Mode = %v, want ModeSummary", i, c.Mode)
		}
	}
}
