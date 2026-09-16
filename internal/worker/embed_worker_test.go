// Package worker's embed-drain tests. These exercise the worker
// directly (no wall-clock sleeps, deterministic triggers) per
// t3.o7w.cc.ey.na. Focus areas:
//
//   - single-row drain: right vec0 row under active model ID; work
//     row consumed.
//   - N-row drain: N embeddings, queue empty, canonical rows
//     untouched; non-embed kinds (chunk) untouched.
//   - retry contract: embedder error on one item leaves that row
//     pending (not lost); other items drain.
//   - crash / restart idempotency: RequeueInProgress + re-drain
//     produces exactly one vec0 row per item (WriteEmbedding is
//     replace-not-duplicate).
//   - cold-start drain: rows enqueued while no worker is running
//     drain the moment one is created.
//   - synthetic delete no-op: an embed row whose item row has been
//     removed via raw SQL completes as no-op with no orphan vector.
//     (PM boundary clarification on t3.o7w.cc.ey.na: E3 has NO
//     delete-propagation path; deleted-item cases are seeded via
//     synthetic store-level deletion only.)
//   - active-ID bootstrap: unset → set from probe; mismatch →
//     core.ProbeMismatchError; every WriteEmbedding stamps the
//     current active ID.
package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// --- FakeClock ------------------------------------------------------
//
// The worker's Clock seam is used both for backoff not-before
// bookkeeping and (in background mode only) for empty-queue sleep.
// The tests here drive the worker exclusively through Drain / DrainN
// / ProcessOne, so Sleep is a no-op — but Now() must be controllable
// so we can advance past a backoff window without any wall-clock
// pause.

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1_700_000_000, 0).UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) {
	// No-op: synchronous tests never observe Sleep. If a test path
	// unexpectedly reached here we'd notice via a missed backoff
	// window in a later Now() read.
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// --- fake embedder wrappers ----------------------------------------

// scriptedEmbedder wraps a concept-basis fake with hooks that let a
// test inject failures or observe calls. The wrapper preserves the
// deterministic vector output for texts that are not "scripted",
// which keeps the assertion "the vec0 row exists under the right
// model ID" trivial.
type scriptedEmbedder struct {
	inner core.Embedder

	// failOnce is the set of texts for which the next Embed call
	// returns a typed BackendUnreachableError. Consumed on match so
	// the second call for the same text succeeds.
	mu       sync.Mutex
	failOnce map[string]int // remaining fails per text

	// callCount records the number of Embed calls made. Handy for
	// asserting "no dupe write" after a crash simulation.
	callCount int

	// probeErr, if non-nil, is returned by Probe (used for
	// bootstrap error tests). One-shot: cleared after the first
	// probe call.
	probeErr error

	// modelIDOverride, if non-empty, is returned by Probe as the
	// model ID. Used to simulate a mismatch against a pre-populated
	// active-model row.
	modelIDOverride string
}

func newScriptedEmbedder(inner core.Embedder) *scriptedEmbedder {
	return &scriptedEmbedder{inner: inner, failOnce: map[string]int{}}
}

func (s *scriptedEmbedder) failNextN(text string, n int) {
	s.mu.Lock()
	s.failOnce[text] += n
	s.mu.Unlock()
}

func (s *scriptedEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	s.mu.Lock()
	s.callCount++
	for _, t := range texts {
		if s.failOnce[t] > 0 {
			s.failOnce[t]--
			s.mu.Unlock()
			return nil, &core.BackendUnreachableError{
				Op:  "embed",
				Err: fmt.Errorf("scripted failure for %q", t),
			}
		}
	}
	s.mu.Unlock()
	return s.inner.Embed(ctx, texts)
}

func (s *scriptedEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	return s.inner.EmbedOne(ctx, text)
}

func (s *scriptedEmbedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	s.mu.Lock()
	err := s.probeErr
	s.probeErr = nil
	over := s.modelIDOverride
	s.mu.Unlock()
	if err != nil {
		return core.ProbeResult{}, err
	}
	pr, ierr := s.inner.Probe(ctx)
	if ierr != nil {
		return pr, ierr
	}
	if over != "" {
		pr.ModelID = over
	}
	return pr, nil
}

// --- shared setup --------------------------------------------------

type harness struct {
	tb    testing.TB
	ctx   context.Context
	store *store.Store
	emb   *scriptedEmbedder
	wrk   *worker.Worker
	clock *fakeClock
	dir   string
}

func newHarness(tb testing.TB) *harness {
	tb.Helper()
	ctx := context.Background()

	dir := tb.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		tb.Fatalf("store.Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	tbl, err := fake.NewConceptTable(map[string][]string{
		"greeting":       {"hello", "hi", "greetings"},
		"farewell":       {"bye", "goodbye"},
		"infrastructure": {"database", "cache", "server"},
	})
	if err != nil {
		tb.Fatalf("fake.NewConceptTable: %v", err)
	}
	inner, err := fake.New(tbl)
	if err != nil {
		tb.Fatalf("fake.New: %v", err)
	}
	emb := newScriptedEmbedder(inner)
	clock := newFakeClock()

	w, err := worker.New(worker.Options{
		Store:    s,
		Embedder: emb,
		Clock:    clock,
		// Snap backoff so a single clock advance clears it.
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("worker.New: %v", err)
	}
	return &harness{tb: tb, ctx: ctx, store: s, emb: emb, wrk: w, clock: clock, dir: dir}
}

// seedItem inserts one canonical item + one embed pending row (the
// same shape ingest produces). Text is the item body; the embed
// worker's LookupItemByExternalID resolves this via (source,
// external_id).
func (h *harness) seedItem(externalID, text string) coretype.Item {
	h.tb.Helper()
	payload, err := json.Marshal(map[string]string{
		"source":      "slackfake",
		"external_id": externalID,
	})
	if err != nil {
		h.tb.Fatalf("marshal payload: %v", err)
	}
	it, err := h.store.InsertItem(h.ctx, coretype.Item{
		Source:     "slackfake",
		ExternalID: externalID,
		Scope:      "test-scope",
		Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
		Author:     "tester",
		Text:       text,
	}, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: string(payload),
		EnqueuedAt:  time.Unix(1_700_000_000, 0).UTC(),
	})
	if err != nil {
		h.tb.Fatalf("InsertItem seed %q: %v", externalID, err)
	}
	return it
}

// enqueueEmbedForMissing enqueues an embed pending row that points
// at an external_id with no items row. Used for the "synthetic
// deleted item" branch after we DELETE the item via raw SQL.
func (h *harness) enqueueEmbedForMissing(externalID string) {
	h.tb.Helper()
	payload, _ := json.Marshal(map[string]string{
		"source":      "slackfake",
		"external_id": externalID,
	})
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: string(payload),
	}); err != nil {
		h.tb.Fatalf("EnqueuePending: %v", err)
	}
}

// enqueueChunk enqueues a chunk-kind pending row; used to verify
// the embed worker leaves other kinds untouched.
func (h *harness) enqueueChunk(externalID string) {
	h.tb.Helper()
	payload, _ := json.Marshal(map[string]string{
		"source":      "slackfake",
		"external_id": externalID,
	})
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: string(payload),
	}); err != nil {
		h.tb.Fatalf("EnqueuePending(chunk): %v", err)
	}
}

func (h *harness) counts(kind coretype.PendingKind) store.PendingCounts {
	h.tb.Helper()
	c, err := h.store.CountPending(h.ctx, kind)
	if err != nil {
		h.tb.Fatalf("CountPending(%q): %v", kind, err)
	}
	return c
}

// countEmbeddings runs a raw COUNT(*) on the vec0 table. Only used
// to assert "no dupes" — direct SELECT avoids stubbing KNN.
func (h *harness) countEmbeddings() int {
	h.tb.Helper()
	var n int
	if err := h.store.DB().QueryRowContext(h.ctx,
		`SELECT COUNT(*) FROM embeddings`).Scan(&n); err != nil {
		h.tb.Fatalf("count embeddings: %v", err)
	}
	return n
}

// embeddingModelIDs returns the distinct model_id values recorded
// on the current embeddings rows. Used to assert every write is
// stamped with the active model ID.
func (h *harness) embeddingModelIDs() []string {
	h.tb.Helper()
	rows, err := h.store.DB().QueryContext(h.ctx,
		`SELECT DISTINCT model_id FROM embeddings ORDER BY model_id`)
	if err != nil {
		h.tb.Fatalf("select model_ids: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			h.tb.Fatalf("scan model_id: %v", err)
		}
		out = append(out, s)
	}
	return out
}

// activeModelIDMust wraps the store's GetActiveModelID with a
// Fatalf on error / unset — the caller expects it to be set at
// this point.
func (h *harness) activeModelIDMust() string {
	h.tb.Helper()
	id, ok, err := h.store.GetActiveModelID(h.ctx)
	if err != nil {
		h.tb.Fatalf("GetActiveModelID: %v", err)
	}
	if !ok {
		h.tb.Fatalf("active model ID unset")
	}
	return id
}

// deleteItemBySQL executes a raw DELETE against the items table.
// This is the "synthetic store-level deletion" the ticket's PM
// boundary calls for — the store has no public DeleteItem API in
// E3.
func (h *harness) deleteItemBySQL(id int64) {
	h.tb.Helper()
	if _, err := h.store.DB().ExecContext(h.ctx,
		`DELETE FROM items WHERE id = ?`, id); err != nil {
		h.tb.Fatalf("synthetic delete: %v", err)
	}
}

// --- tests ---------------------------------------------------------

// TestEmbedWorker_SingleDrain: one pending embed row → exactly one
// vec0 row for the right item under the active model ID; the work
// row is marked done. Zero to one, no ambiguity.
func TestEmbedWorker_SingleDrain(t *testing.T) {
	h := newHarness(t)
	it := h.seedItem("solo-1", "hello world")

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("Drain stats = %+v, want {1,0}", stats)
	}

	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, it.ID)
	if err != nil {
		t.Fatalf("HasEmbedding: %v", err)
	}
	if !has {
		t.Fatalf("vec0 row missing for item %d", it.ID)
	}

	if h.countEmbeddings() != 1 {
		t.Fatalf("embeddings count = %d, want 1", h.countEmbeddings())
	}

	// Active model ID was set from probe (fake reports fake.ModelID)
	// and every embedding row carries it (SR-1.4).
	active := h.activeModelIDMust()
	if active != fake.ModelID {
		t.Fatalf("active model ID = %q, want %q", active, fake.ModelID)
	}
	if got := h.embeddingModelIDs(); len(got) != 1 || got[0] != active {
		t.Fatalf("embedding model_ids = %v, want [%q]", got, active)
	}

	// Work row consumed: 0 pending, 1 done for embed kind.
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.InProgress != 0 || c.Done != 1 {
		t.Fatalf("pending counts = %+v, want {0,0,1,0}", c)
	}
}

// TestEmbedWorker_BatchN: N pending rows drain to N embeddings and
// leave the queue empty. Canonical (items) rows untouched.
func TestEmbedWorker_BatchN(t *testing.T) {
	h := newHarness(t)
	const N = 5
	ids := make([]int64, 0, N)
	for i := 0; i < N; i++ {
		it := h.seedItem(fmt.Sprintf("batch-%d", i), fmt.Sprintf("hello number %d", i))
		ids = append(ids, it.ID)
	}
	itemsBefore := listItemIDs(t, h)

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != N || stats.Failed != 0 {
		t.Fatalf("Drain stats = %+v, want {%d,0}", stats, N)
	}
	if got := h.countEmbeddings(); got != N {
		t.Fatalf("embeddings count = %d, want %d", got, N)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.InProgress != 0 || c.Done != N {
		t.Fatalf("pending counts = %+v, want {0,0,%d,0}", c, N)
	}
	// Canonical items untouched.
	if got := listItemIDs(t, h); !equalInt64s(got, itemsBefore) {
		t.Fatalf("items table changed: before=%v after=%v", itemsBefore, got)
	}
	for _, id := range ids {
		has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, id)
		if err != nil || !has {
			t.Fatalf("item %d missing embedding (err=%v)", id, err)
		}
	}
}

// TestEmbedWorker_EmbedderError_RetryContract: an embedder failure
// on one row leaves that row provably still pending (per implemented
// contract) while other rows drain. This is the "durable enqueue is
// the ack; slowness or failure never loses work" guarantee (SR-9).
func TestEmbedWorker_EmbedderError_RetryContract(t *testing.T) {
	h := newHarness(t)
	h.seedItem("ok-1", "hello alpha")
	failText := "hello broken"
	h.seedItem("bad", failText)
	h.seedItem("ok-2", "hello beta")

	// One-shot failure for the broken row. First attempt errors;
	// row must go back to pending, not be dropped.
	h.emb.failNextN(failText, 1)

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 2 || stats.Failed != 1 {
		t.Fatalf("stats = %+v, want {2,1}", stats)
	}
	// Failed row still present (backoff keeps it out of the same
	// drain; the row status is 'pending', NOT 'failed' — the
	// worker's retry contract keeps typed-unreachable retryable).
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 1 || c.Done != 2 || c.Failed != 0 || c.InProgress != 0 {
		t.Fatalf("counts after failed drain = %+v, want {P:1,D:2,F:0,IP:0}", c)
	}

	// Advance the clock past the backoff and drain again — the
	// row must now be claimable and succeed.
	h.clock.advance(time.Second)
	stats2, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain (retry): %v", err)
	}
	if stats2.Processed != 1 || stats2.Failed != 0 {
		t.Fatalf("retry stats = %+v, want {1,0}", stats2)
	}
	c = h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.Done != 3 {
		t.Fatalf("counts after retry = %+v, want {P:0,D:3}", c)
	}
	if h.countEmbeddings() != 3 {
		t.Fatalf("embeddings = %d, want 3", h.countEmbeddings())
	}
}

// TestEmbedWorker_CrashBetweenEmbedAndComplete_Idempotent simulates
// the SR-1.7 crash-window: the vec0 row was written but the pending
// row never reached 'done'. On restart, RequeueInProgress moves the
// row back to 'pending' and re-drain reproduces the exact vec0 row
// count (WriteEmbedding is replace-not-duplicate on the vec0 primary
// key). No dupes; no lost work.
func TestEmbedWorker_CrashBetweenEmbedAndComplete_Idempotent(t *testing.T) {
	h := newHarness(t)
	it := h.seedItem("crash-1", "hello crash")

	// Simulate the crash window: the worker's happy path calls
	// WriteEmbedding, then CompletePending. Simulate by writing the
	// vector directly and leaving the pending row in 'in_progress'
	// as if the process died between those two calls.
	//
	// The worker's bootstrap must run first so the active model ID
	// is set (WriteEmbedding refuses ErrActiveModelUnset otherwise).
	// Drive one ProcessOne on an EMPTY queue — nope, queue has our
	// row. Instead, bootstrap through a direct SetActiveModelID via
	// the probe path: run Drain on an empty queue first? Simpler:
	// use the worker to process the row once cleanly, then treat
	// the "crash" as a manual RetryPending after we've observed the
	// vector. That's mechanically identical to the crash window on
	// the second attempt: the first attempt succeeds, but before
	// CompletePending is observed by the outside world, the row is
	// forced back to 'in_progress' → 'pending', and the second
	// attempt must not create a duplicate vec0 row.
	//
	// Concretely: we drive one successful drain (which cleans up
	// the pending row), then simulate the "crash before complete"
	// by manually restoring the pending row to in_progress and
	// running RequeueInProgress + Drain again. The vec0 row must
	// stay at count=1.

	// First drain — happy path.
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("initial drain: %v", err)
	}
	if h.countEmbeddings() != 1 {
		t.Fatalf("after first drain: embeddings=%d, want 1", h.countEmbeddings())
	}
	preCalls := h.emb.callCount

	// Simulate crash between embed and complete: reset the
	// pending_work row to in_progress (as if the process died
	// after WriteEmbedding but before CompletePending), then let
	// the recovery path (RequeueInProgress) restore it to pending.
	if _, err := h.store.DB().ExecContext(h.ctx,
		`UPDATE pending_work SET status = 'in_progress' WHERE kind = ? AND status = 'done'`,
		string(coretype.PendingEmbed),
	); err != nil {
		t.Fatalf("simulate crash: %v", err)
	}
	if n, err := h.store.RequeueInProgress(h.ctx, coretype.PendingEmbed); err != nil {
		t.Fatalf("RequeueInProgress: %v", err)
	} else if n != 1 {
		t.Fatalf("RequeueInProgress moved %d rows, want 1", n)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 1 || c.Done != 0 {
		t.Fatalf("after simulated crash+requeue: counts=%+v, want {P:1,D:0}", c)
	}

	// Re-drain. The item is embedded a second time; WriteEmbedding
	// is DELETE-then-INSERT on the vec0 primary key, so the vec0
	// row count MUST remain 1 (no dupes) and the work row lands in
	// 'done' again (no lost work).
	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("re-drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("re-drain stats = %+v, want {1,0}", stats)
	}
	if h.countEmbeddings() != 1 {
		t.Fatalf("after re-drain: embeddings=%d, want 1 (no dupes)", h.countEmbeddings())
	}
	if h.emb.callCount != preCalls+1 {
		t.Fatalf("embedder calls = %d, want %d (one re-embed)", h.emb.callCount, preCalls+1)
	}
	c = h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.Done != 1 {
		t.Fatalf("after re-drain: counts=%+v, want {P:0,D:1}", c)
	}
	// vec0 row still points at the same item.
	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, it.ID)
	if err != nil || !has {
		t.Fatalf("item %d embedding missing after crash+recover (err=%v)", it.ID, err)
	}
}

// TestEmbedWorker_ColdStartDrainsPreexistingRows: rows enqueued
// before the worker exists must drain on the very first Drain call,
// with no timing assumptions.
func TestEmbedWorker_ColdStartDrainsPreexistingRows(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// Enqueue three item+embed pairs BEFORE any worker exists.
	for i := 0; i < 3; i++ {
		payload, _ := json.Marshal(map[string]string{
			"source":      "slackfake",
			"external_id": fmt.Sprintf("cold-%d", i),
		})
		if _, err := s.InsertItem(ctx, coretype.Item{
			Source:     "slackfake",
			ExternalID: fmt.Sprintf("cold-%d", i),
			Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
			Text:       fmt.Sprintf("hello cold %d", i),
		}, store.PendingWork{
			Kind:        coretype.PendingEmbed,
			PayloadJSON: string(payload),
		}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	// Only now build the embedder + worker.
	tbl, _ := fake.NewConceptTable(map[string][]string{"g": {"hello"}})
	inner, _ := fake.New(tbl)
	w, err := worker.New(worker.Options{Store: s, Embedder: inner, Clock: newFakeClock()})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}
	stats, err := w.Drain(ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 3 || stats.Failed != 0 {
		t.Fatalf("cold-start stats = %+v, want {3,0}", stats)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM embeddings`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 3 {
		t.Fatalf("embeddings = %d, want 3", n)
	}
}

// TestEmbedWorker_SyntheticallyDeletedItem_NoOp: an embed pending
// row whose item row has been removed via raw SQL completes as a
// no-op — the row moves to 'done', no vec0 row is written, and
// nothing surfaces as an error. PM boundary: E3 has NO delete
// propagation path; the state is seeded synthetically here.
func TestEmbedWorker_SyntheticallyDeletedItem_NoOp(t *testing.T) {
	h := newHarness(t)

	// A live item that WILL be embedded, to prove the drain does
	// not fatal on the deleted sibling.
	live := h.seedItem("alive", "hello alive")
	dead := h.seedItem("doomed", "hello doomed")
	// Synthetic store-level deletion of the doomed item BEFORE
	// the worker sees its pending row.
	h.deleteItemBySQL(dead.ID)

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// Deleted-item no-op counts as Processed (row moved to done).
	if stats.Processed != 2 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want {2,0}", stats)
	}
	// Live item has an embedding; deleted one has none (no orphan
	// vector).
	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, live.ID)
	if err != nil || !has {
		t.Fatalf("live embedding missing (err=%v)", err)
	}
	orphan, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, dead.ID)
	if err != nil {
		t.Fatalf("HasEmbedding(dead): %v", err)
	}
	if orphan {
		t.Fatalf("orphan vec0 row written for synthetically-deleted item %d", dead.ID)
	}
	if h.countEmbeddings() != 1 {
		t.Fatalf("embeddings = %d, want 1 (only the live item)", h.countEmbeddings())
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.Done != 2 || c.Failed != 0 {
		t.Fatalf("pending counts = %+v, want {P:0,D:2,F:0} (deleted-item is a no-op done, NOT a dead-letter failed)", c)
	}
}

// TestEmbedWorker_SyntheticallyDeletedItem_StandaloneQueue verifies
// the same no-op semantics via a pending row whose payload never
// had a matching item row (equivalent to the "item deleted before
// the worker got there" state, without going through a live-then-
// deleted lifecycle).
func TestEmbedWorker_SyntheticallyDeletedItem_StandaloneQueue(t *testing.T) {
	h := newHarness(t)
	h.enqueueEmbedForMissing("never-existed")

	// Bootstrap-safety: an empty active-model row + a queue of one
	// deleted-item row must NOT prevent bootstrap — the worker
	// probes the embedder regardless of the row shape.
	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want {1,0}", stats)
	}
	if h.countEmbeddings() != 0 {
		t.Fatalf("embeddings = %d, want 0", h.countEmbeddings())
	}
	// Bootstrap still set the active model ID even though no
	// vector was written.
	if got := h.activeModelIDMust(); got != fake.ModelID {
		t.Fatalf("active model ID = %q, want %q", got, fake.ModelID)
	}
	// Deleted-item lands in 'done', NOT 'failed'.
	c := h.counts(coretype.PendingEmbed)
	if c.Done != 1 || c.Failed != 0 {
		t.Fatalf("pending counts = %+v, want {D:1,F:0} (never-existed is no-op done)", c)
	}
}

// TestEmbedWorker_MalformedPayload_DeadLetters covers the PM contract
// (post-review): a pending row whose payload is undecodable JSON, or
// decodes to a shape missing `source`/`external_id`, transitions to
// pending_work.status='failed' via FailPending — dead-letter, not
// 'done'. Semantically distinct from the deleted-item / empty-text
// no-ops which remain 'done' (nothing to embed, no error).
func TestEmbedWorker_MalformedPayload_DeadLetters(t *testing.T) {
	h := newHarness(t)

	// Case A: payload is not valid JSON.
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: `{not json`,
	}); err != nil {
		t.Fatalf("enqueue malformed json: %v", err)
	}
	// Case B: valid JSON but missing external_id.
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: `{"source":"slackfake"}`,
	}); err != nil {
		t.Fatalf("enqueue missing external_id: %v", err)
	}
	// Case C: valid JSON but missing source.
	if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: `{"external_id":"orphan-1"}`,
	}); err != nil {
		t.Fatalf("enqueue missing source: %v", err)
	}
	// One well-formed row alongside to prove the dead-letter path
	// does not poison the drain — the good row still lands in 'done'.
	good := h.seedItem("good-1", "hello good")

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// Stats: 1 processed (good row), 3 failed (dead-letters).
	if stats.Processed != 1 || stats.Failed != 3 {
		t.Fatalf("stats = %+v, want {1,3}", stats)
	}

	// The three malformed rows are 'failed' (terminal), NOT 'pending'
	// or 'done'. The retry contract does NOT bring them back — they
	// stay out of ClaimPending's selection because status != 'pending'.
	c := h.counts(coretype.PendingEmbed)
	if c.Failed != 3 {
		t.Fatalf("Failed = %d, want 3 (malformed dead-letter)", c.Failed)
	}
	if c.Done != 1 {
		t.Fatalf("Done = %d, want 1 (only the good row)", c.Done)
	}
	if c.Pending != 0 || c.InProgress != 0 {
		t.Fatalf("Pending/InProgress = %d/%d, want 0/0", c.Pending, c.InProgress)
	}

	// A second Drain is a no-op — the failed rows are terminal, not
	// re-claimable, and there's nothing else pending.
	stats2, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain (second): %v", err)
	}
	if stats2.Processed != 0 || stats2.Failed != 0 {
		t.Fatalf("second Drain stats = %+v, want {0,0} (failed rows are terminal)", stats2)
	}

	// Only the good row wrote a vec0 row; the three dead-lettered
	// rows produced no vectors.
	if n := h.countEmbeddings(); n != 1 {
		t.Fatalf("embeddings = %d, want 1", n)
	}
	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, good.ID)
	if err != nil || !has {
		t.Fatalf("good item embedding missing (err=%v)", err)
	}
}

// TestEmbedWorker_EmptyText_NoOpDone: an item with empty Text is a
// no-op that lands in 'done', NOT 'failed' — the row was well-formed,
// there is simply nothing to embed. Distinguishes empty-text (done)
// from malformed-payload (failed) per the PM contract.
func TestEmbedWorker_EmptyText_NoOpDone(t *testing.T) {
	h := newHarness(t)
	// Seed one item with empty text and enqueue the matching embed
	// row.
	payload, _ := json.Marshal(map[string]string{
		"source":      "slackfake",
		"external_id": "empty-1",
	})
	if _, err := h.store.InsertItem(h.ctx, coretype.Item{
		Source:     "slackfake",
		ExternalID: "empty-1",
		Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
		Text:       "",
	}, store.PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: string(payload),
	}); err != nil {
		t.Fatalf("InsertItem: %v", err)
	}

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	// Empty-text no-op counts as Processed (row moved to 'done').
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want {1,0}", stats)
	}
	if n := h.countEmbeddings(); n != 0 {
		t.Fatalf("embeddings = %d, want 0 (nothing to embed)", n)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Done != 1 || c.Failed != 0 {
		t.Fatalf("pending counts = %+v, want {D:1,F:0} (empty-text is no-op done, NOT dead-letter failed)", c)
	}
}

// TestEmbedWorker_NonEmbedKindsUntouched: the embed worker must
// leave rows of other kinds alone. Enqueue a chunk row alongside
// two embed rows; after a full drain the chunk row is still
// 'pending'.
func TestEmbedWorker_NonEmbedKindsUntouched(t *testing.T) {
	h := newHarness(t)
	h.seedItem("e1", "hello e1")
	h.seedItem("e2", "hello e2")
	h.enqueueChunk("some-item")

	stats, err := h.wrk.Drain(h.ctx)
	if err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if stats.Processed != 2 {
		t.Fatalf("stats.Processed = %d, want 2", stats.Processed)
	}
	// Embed drained.
	if c := h.counts(coretype.PendingEmbed); c.Pending != 0 || c.Done != 2 {
		t.Fatalf("embed counts = %+v, want {P:0,D:2}", c)
	}
	// Chunk untouched.
	if c := h.counts(coretype.PendingChunk); c.Pending != 1 || c.Done != 0 || c.InProgress != 0 {
		t.Fatalf("chunk counts = %+v, want {P:1,D:0,IP:0}", c)
	}
}

// TestEmbedWorker_Bootstrap_UnsetSetsFromProbe: with no active
// model ID recorded, the first drain probes the embedder and
// SetActiveModelID(probed). Subsequent writes stamp that same ID.
func TestEmbedWorker_Bootstrap_UnsetSetsFromProbe(t *testing.T) {
	h := newHarness(t)
	// Pre-condition: fresh DB has no active ID.
	if _, ok, err := h.store.GetActiveModelID(h.ctx); err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	} else if ok {
		t.Fatalf("expected active model ID unset on fresh DB")
	}
	h.seedItem("boot-1", "hello boot")
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	got := h.activeModelIDMust()
	if got != fake.ModelID {
		t.Fatalf("active model ID = %q, want %q (probe result)", got, fake.ModelID)
	}
	if ids := h.embeddingModelIDs(); len(ids) != 1 || ids[0] != got {
		t.Fatalf("embedding model_ids = %v, want [%q]", ids, got)
	}
}

// TestEmbedWorker_Bootstrap_MismatchReturnsProbeMismatchError: with
// a pre-existing active ID that DOES NOT match the probe, the first
// drain returns core.ProbeMismatchError and writes NOTHING.
func TestEmbedWorker_Bootstrap_MismatchReturnsProbeMismatchError(t *testing.T) {
	h := newHarness(t)
	// Pin the DB's active ID to something different from what the
	// fake probe reports.
	if err := h.store.SetActiveModelID(h.ctx, "some-other-model-v9"); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	h.seedItem("mismatch-1", "hello mismatch")
	_, err := h.wrk.Drain(h.ctx)
	if err == nil {
		t.Fatalf("Drain: want ProbeMismatchError, got nil")
	}
	if !core.IsProbeMismatch(err) {
		t.Fatalf("Drain: want ProbeMismatchError, got %T: %v", err, err)
	}
	var pme *core.ProbeMismatchError
	if !errors.As(err, &pme) {
		t.Fatalf("errors.As ProbeMismatchError failed: %v", err)
	}
	if pme.ActiveModelID != "some-other-model-v9" || pme.ProbedModelID != fake.ModelID {
		t.Fatalf("ProbeMismatchError fields = %+v", pme)
	}
	// No embedding was written, and the pending row is still
	// pending (bootstrap failed BEFORE claim).
	if n := h.countEmbeddings(); n != 0 {
		t.Fatalf("embeddings = %d, want 0", n)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 1 || c.Done != 0 || c.InProgress != 0 {
		t.Fatalf("pending counts = %+v, want {P:1,D:0,IP:0}", c)
	}
}

// TestEmbedWorker_AllWritesStampActiveModelID: after a mixed-item
// drain, every embeddings row carries exactly the active model ID —
// no stray writes escape the SR-1.4 gate.
func TestEmbedWorker_AllWritesStampActiveModelID(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < 4; i++ {
		h.seedItem(fmt.Sprintf("stamp-%d", i), fmt.Sprintf("hello stamp %d", i))
	}
	if _, err := h.wrk.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	active := h.activeModelIDMust()
	if ids := h.embeddingModelIDs(); len(ids) != 1 || ids[0] != active {
		t.Fatalf("embedding model_ids = %v, want [%q]", ids, active)
	}
}

// TestEmbedWorker_Start_RequeuesPriorInProgress: rows left in
// 'in_progress' by a crashed predecessor must be requeued by
// Start's RequeueInProgress call, then drained by the pool.
// Deterministic trigger: drive Drain synchronously after Start (the
// requeue happens at Start, not on a timer) and then Stop.
func TestEmbedWorker_Start_RequeuesPriorInProgress(t *testing.T) {
	h := newHarness(t)
	it := h.seedItem("start-1", "hello start")

	// Force the row into 'in_progress' as if a prior process died
	// mid-claim.
	if _, err := h.store.DB().ExecContext(h.ctx,
		`UPDATE pending_work SET status = 'in_progress' WHERE kind = ?`,
		string(coretype.PendingEmbed),
	); err != nil {
		t.Fatalf("force in_progress: %v", err)
	}
	if c := h.counts(coretype.PendingEmbed); c.InProgress != 1 || c.Pending != 0 {
		t.Fatalf("pre-Start counts = %+v, want IP:1,P:0", c)
	}

	// Build a NEW worker (simulating restart) so Start runs
	// bootstrap-once against a fresh Worker.
	w2, err := worker.New(worker.Options{Store: h.store, Embedder: h.emb, Clock: h.clock})
	if err != nil {
		t.Fatalf("worker.New (restart): %v", err)
	}
	startCtx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	if err := w2.Start(startCtx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Start requeues in_progress → pending inline. Assert we can
	// observe that BEFORE stopping.
	if c := h.counts(coretype.PendingEmbed); c.Pending != 1 && c.Done != 1 {
		// One of the two: the pool goroutine may have already
		// drained the row by the time we check. Both are valid
		// "requeued" outcomes; failing only if we still see
		// 'in_progress' from before.
		if c.InProgress != 0 {
			t.Fatalf("post-Start counts = %+v, want IP:0", c)
		}
	}
	// Drive a synchronous drain to guarantee the row lands in
	// 'done' regardless of pool scheduling.
	if _, err := w2.Drain(h.ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	if err := w2.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != 0 || c.InProgress != 0 || c.Done != 1 {
		t.Fatalf("final counts = %+v, want {P:0,IP:0,D:1}", c)
	}
	has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, it.ID)
	if err != nil || !has {
		t.Fatalf("embedding missing after Start-recovery (err=%v)", err)
	}
}

// TestEmbedWorker_StopWithoutStart: Stop is a no-op on a
// never-started worker (idempotency contract).
func TestEmbedWorker_StopWithoutStart(t *testing.T) {
	h := newHarness(t)
	if err := h.wrk.Stop(h.ctx); err != nil {
		t.Fatalf("Stop on unstarted worker: %v", err)
	}
}

// TestEmbedWorker_DrainNBounded: DrainN(k) processes at most k rows
// and leaves the rest pending. Deterministic partial-drain state
// used by testkit's DrainPartial mode.
func TestEmbedWorker_DrainNBounded(t *testing.T) {
	h := newHarness(t)
	const total = 5
	for i := 0; i < total; i++ {
		h.seedItem(fmt.Sprintf("dn-%d", i), fmt.Sprintf("hello dn %d", i))
	}
	stats, err := h.wrk.DrainN(h.ctx, 2)
	if err != nil {
		t.Fatalf("DrainN: %v", err)
	}
	if stats.Processed != 2 {
		t.Fatalf("DrainN(2) processed = %d, want 2", stats.Processed)
	}
	c := h.counts(coretype.PendingEmbed)
	if c.Pending != total-2 || c.Done != 2 {
		t.Fatalf("counts after DrainN(2) = %+v, want {P:%d,D:2}", c, total-2)
	}
	// DrainN(0) is a no-op that must not error.
	if s, err := h.wrk.DrainN(h.ctx, 0); err != nil || s.Processed != 0 {
		t.Fatalf("DrainN(0) = (%+v,%v), want ({0,0},nil)", s, err)
	}
}

// TestEmbedWorker_DoubleStart_Errors: Start twice is a caller bug;
// the worker rejects it rather than silently overlaying a second
// pool.
func TestEmbedWorker_DoubleStart_Errors(t *testing.T) {
	h := newHarness(t)
	if err := h.wrk.Start(h.ctx); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = h.wrk.Stop(stopCtx)
	}()
	if err := h.wrk.Start(h.ctx); err == nil {
		t.Fatalf("second Start returned nil, want error")
	}
}

// TestEmbedWorker_CrashSurvivesReopen: the same idempotency claim
// as the crash test above, but crossing a Close/Open boundary so
// no in-memory state is preserved. The vec0 row count stays at 1.
func TestEmbedWorker_CrashSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// First open: seed, drain, force pending row back to in_progress
	// (simulate the crash window), then close.
	{
		s, err := store.Open(dir)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		tbl, _ := fake.NewConceptTable(map[string][]string{"g": {"hello"}})
		inner, _ := fake.New(tbl)
		w, err := worker.New(worker.Options{Store: s, Embedder: inner, Clock: newFakeClock()})
		if err != nil {
			t.Fatalf("worker.New: %v", err)
		}
		payload, _ := json.Marshal(map[string]string{"source": "slackfake", "external_id": "reopen-1"})
		if _, err := s.InsertItem(ctx, coretype.Item{
			Source:     "slackfake",
			ExternalID: "reopen-1",
			Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
			Text:       "hello reopen",
		}, store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: string(payload)}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if _, err := w.Drain(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		// Force the done row back to in_progress, simulating a
		// process death after WriteEmbedding but before
		// CompletePending was durably observed.
		if _, err := s.DB().ExecContext(ctx,
			`UPDATE pending_work SET status = 'in_progress' WHERE kind = ?`,
			string(coretype.PendingEmbed),
		); err != nil {
			t.Fatalf("crash sim: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	// Second open: fresh worker, Start runs RequeueInProgress; the
	// row is re-processed. The vec0 primary key REPLACE guarantees
	// exactly one row.
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	tbl, _ := fake.NewConceptTable(map[string][]string{"g": {"hello"}})
	inner, _ := fake.New(tbl)
	w, err := worker.New(worker.Options{Store: s, Embedder: inner, Clock: newFakeClock()})
	if err != nil {
		t.Fatalf("worker.New (reopen): %v", err)
	}
	startCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := w.Start(startCtx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := w.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	if err := w.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM embeddings`).Scan(&n); err != nil {
		t.Fatalf("count embeddings: %v", err)
	}
	if n != 1 {
		t.Fatalf("embeddings after reopen+recover = %d, want 1", n)
	}
	var pending, done int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT
		   COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0),
		   COALESCE(SUM(CASE WHEN status='done' THEN 1 ELSE 0 END),0)
		 FROM pending_work WHERE kind = ?`,
		string(coretype.PendingEmbed),
	).Scan(&pending, &done); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if pending != 0 || done != 1 {
		t.Fatalf("pending=%d done=%d, want 0/1", pending, done)
	}
}

// --- misc helpers ---------------------------------------------------

func listItemIDs(t *testing.T, h *harness) []int64 {
	t.Helper()
	rows, err := h.store.DB().QueryContext(h.ctx, `SELECT id FROM items ORDER BY id`)
	if err != nil {
		t.Fatalf("select items: %v", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, id)
	}
	return out
}

func equalInt64s(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
