// Package worker's embed-drain tests. These exercise the worker
// directly (no wall-clock sleeps, deterministic triggers). Focus areas:
//
//   - single-row drain: right vec0 row under active model ID; work
//     row consumed.
//   - N-row drain: N embeddings, queue empty, canonical rows
//     untouched; non-embed kinds (chunk) untouched.
//   - retry contract: embedder error on one item leaves that row
//     pending (not lost); other items drain.
//   - confirmed input refusals finish Catch-Up without losing searchable
//     data; cancellation, malformed answers and store faults remain retryable.
//   - crash / restart idempotency: RequeueInProgress + re-drain
//     produces exactly one vec0 row per item (WriteEmbedding is
//     replace-not-duplicate).
//   - cold-start drain: rows enqueued while no worker is running
//     drain the moment one is created.
//   - synthetic delete no-op: an embed row whose item row has been
//     removed via raw SQL completes as no-op with no orphan vector.
//     (the embed worker has NO
//     delete-propagation path; deleted-item cases are seeded via
//     synthetic store-level deletion only.)
//   - active model stamping: every WriteEmbedding stamps the DB's
//     recorded active model ID (set once by startup routing; the harness seeds it before the worker runs).
//   - the embedder gate: the harness builds its
//     worker with a real gate (harness.gate), so every test here runs
//     through one; the tests that build a worker with no harness run
//     ungated, as every construction outside serve does. The
//     TestEmbedWorker_Gate_* tests assert the worker as a gate
//     producer: one stretch per actual nonempty input, ended on every outcome;
//     one message batch of one input per embed call, inside the row's
//     stretch, so Embed calls equal admitted batches and Start makes
//     none; no wait behind Topic work when there is none; held at the
//     gate behind a synthetic Topic work batch (testkit/embed_gate.go)
//     with no database lock held, then embedded as before; and stopped
//     while held, the row left pending and no stretch open. The gate's
//     admission rules themselves are internal/embedgate's tests; the
//     upgrade re-embed loop's gate use is internal/upgrade's.
//
// The gate tests that hold a batch wait by polling the gate's waiting
// count or record under testkit.GatePollDeadline, never by sleeping.
package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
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

// --- FakeClock ------------------------------------------------------
//
// The worker's Clock seam is used both for backoff not-before
// bookkeeping and (in background mode only) for empty-queue sleep.
// The tests here drive the worker exclusively through Drain / DrainN
// ProcessOne, so Sleep is a no-op — but Now() must be controllable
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

	// One-shot scripts run outside the lock, after recording the call.
	// Nil preserves the existing fake and failOnce behavior.
	embedNext func(context.Context, []string) ([][]float32, error)
	probeNext func(context.Context) (core.ProbeResult, error)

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
	if next := s.embedNext; next != nil {
		s.embedNext = nil
		s.mu.Unlock()
		return next(ctx, texts)
	}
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

// calls returns the number of Embed calls made so far; safe while a
// drain runs on another goroutine.
func (s *scriptedEmbedder) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.callCount
}

func (s *scriptedEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	return s.inner.EmbedOne(ctx, text)
}

func (s *scriptedEmbedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	s.mu.Lock()
	if next := s.probeNext; next != nil {
		s.probeNext = nil
		s.mu.Unlock()
		return next(ctx)
	}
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
	// gate is the real embedder gate wrk passes; nothing else uses it
	// unless a test submits synthetic batches to it.
	gate *embedgate.Gate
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

	// The worker no longer bootstraps the active
	// model ID from a first-drain probe. Startup routing owns that row
	// (first-run initialization). Seed it here so the workers can
	// run in isolation without a full startup routing pass.
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		tb.Fatalf("SetActiveModelID: %v", err)
	}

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
	gate := embedgate.New(embedgate.Options{})

	w, err := worker.New(worker.Options{
		Store:    s,
		Embedder: emb,
		Clock:    clock,
		Gate:     gate,
		// Snap backoff so a single clock advance clears it.
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		tb.Fatalf("worker.New: %v", err)
	}
	return &harness{tb: tb, ctx: ctx, store: s, emb: emb, wrk: w, clock: clock, dir: dir, gate: gate}
}

// gateStopBound is the bound the package's Start/Stop tests give Stop.
const gateStopBound = 5 * time.Second

// startWorker builds a second worker over h's store, embedder and gate,
// one pool goroutine on the real clock (so its idle poll is a real,
// cancellable sleep rather than a spin), and starts it on the returned
// context. The cleanup, which runs before the harness closes the store,
// cancels that context and stops the worker.
func (h *harness) startWorker(t *testing.T) (*worker.Worker, context.CancelFunc) {
	t.Helper()
	w, err := worker.New(worker.Options{
		Store:        h.store,
		Embedder:     h.emb,
		Gate:         h.gate,
		Clock:        worker.RealClock{},
		PoolSize:     1,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	if err := w.Start(ctx); err != nil {
		cancel()
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), gateStopBound)
		defer cancelStop()
		_ = w.Stop(stopCtx)
	})
	return w, cancel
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
// Synthetic store-level deletion isolates the embed worker: the store
// has no public DeleteItem API.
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
	// and every embedding row carries it.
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
// the ack; slowness or failure never loses work" guarantee.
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

// A held clock keeps more rows in backoff than a claim may bind. Even an
// omitted row must step behind untried work rather than monopolize the head.
func TestEmbedWorker_BackoffExclusionsBoundedAndRetriesStepAside(t *testing.T) {
	h := newHarness(t)
	n := worker.MaxBackoffExclusionsForTest + 2
	for i := 0; i < n; i++ {
		text := fmt.Sprintf("hello unavailable %d", i)
		h.seedItem(fmt.Sprintf("unavailable-%d", i), text)
		h.emb.failNextN(text, n+2)
	}
	h.seedItem("healthy-tail", "hello healthy")

	stats, err := h.wrk.DrainN(h.ctx, n)
	if err != nil || stats.Processed != 0 || stats.Failed != n {
		t.Fatalf("outage attempts: stats=%+v err=%v, want {0,%d}", stats, err, n)
	}
	if got := len(worker.EmbedBackoffExclusionsForTest(h.wrk)); got != worker.MaxBackoffExclusionsForTest {
		t.Errorf("claim backoff exclusions = %d, want %d", got, worker.MaxBackoffExclusionsForTest)
	}

	// With all n rows still backed off, at least two are omitted from
	// the capped list. They must be behind this never-attempted row.
	stats, err = h.wrk.DrainN(h.ctx, 1)
	if err != nil || stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("healthy tail starved by early retry: stats=%+v err=%v", stats, err)
	}
	if c := h.counts(coretype.PendingEmbed); c.Pending != n || c.Done != 1 || c.Failed != 0 || c.InProgress != 0 {
		t.Fatalf("counts after healthy tail = %+v, want {P:%d,D:1,F:0,IP:0}", c, n)
	}
}

func TestEmbedWorker_ConfirmedRefusal_RetainsDataAndEndsCatchUp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
		catchUp bool
	}{
		{"bad_request", embedRejected(400), true},
		{"wrapped_too_large", fmt.Errorf("embed request: %w", embedRejected(413)), true},
		{"unprocessable", embedRejected(422), true},
		{"without_catch_up", embedRejected(422), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			companion := h.seedItem("retained-companion", "hello companion")
			if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{Processed: 1}) {
				t.Fatalf("prepare companion: stats=%+v err=%v", stats, err)
			}
			it := h.seedItem("refused", "hello refusalneedle")
			it.MetadataJSON = "{}" // InsertItem normalizes absent metadata on disk.
			vector, err := h.emb.inner.EmbedOne(h.ctx, it.Text)
			if err != nil {
				t.Fatal(err)
			}
			if skipped, err := h.store.WriteEmbedding(h.ctx, store.Embedding{
				ID: it.ID, Kind: store.EmbeddingKindItem, Source: it.Source,
				Scope: it.Scope, ModelID: fake.ModelID, Text: it.Text, Vector: vector,
			}); err != nil || skipped {
				t.Fatalf("seed retained item vector: skipped=%v err=%v", skipped, err)
			}
			chunkText := it.Text + "\n" + companion.Text
			chunkVector, err := h.emb.inner.EmbedOne(h.ctx, chunkText)
			if err != nil {
				t.Fatal(err)
			}
			chunk, skipped, err := h.store.WriteChunk(h.ctx, store.ChunkWrite{
				Source: it.Source, Scope: it.Scope, ChunkText: chunkText,
				ConstituentItemIDs:  []int64{it.ID, companion.ID},
				ConstituentTexts:    []string{it.Text, companion.Text},
				ConstituentMetadata: []string{it.MetadataJSON, companion.MetadataJSON},
				TSStart:             it.Timestamp, TSEnd: companion.Timestamp,
				ModelID: fake.ModelID, Vector: chunkVector,
			})
			if err != nil || skipped {
				t.Fatalf("seed retained chunk: skipped=%v err=%v", skipped, err)
			}
			var failedID, workCap int64
			if err := h.store.DB().QueryRowContext(h.ctx,
				`SELECT id, (SELECT max(id) FROM pending_work) FROM pending_work
				 WHERE kind = 'embed' AND status = 'pending'`).Scan(&failedID, &workCap); err != nil {
				t.Fatal(err)
			}
			if tc.catchUp {
				if err := h.store.RecordSemanticOffStart(h.ctx); err != nil {
					t.Fatal(err)
				}
				if err := h.store.EnterSemanticCatchUp(h.ctx); err != nil {
					t.Fatal(err)
				}
			}
			before, err := h.store.ReadSemanticCatchUp(h.ctx)
			if err != nil {
				t.Fatal(err)
			}
			if tc.catchUp {
				if before.Record != (store.SemanticCatchUpRecord{CatchUp: true, WorkCap: workCap, Total: 1}) ||
					before.Remaining != (store.SemanticCatchUpCounts{MessageJobs: 1}) {
					t.Fatalf("only refused job should hold Catch-Up: %+v", before)
				}
			} else if before != (store.SemanticCatchUpSnapshot{}) {
				t.Fatalf("unexpected Catch-Up before refusal: %+v", before)
			}

			// Compare actual stored bytes, including vectors and constituent IDs,
			// and exercise the production lexical, chunk hydration and KNN reads.
			readRetained := func() testkit.StartupSnapshot {
				t.Helper()
				filter := store.ListFilter{Conversations: store.Unrestricted()}
				hits, err := h.store.LexicalSearch(h.ctx, "refusalneedle", filter, 10)
				if err != nil || len(hits) != 1 || !reflect.DeepEqual(hits[0].Item, it) {
					t.Fatalf("lexical message: got=%+v want=%+v err=%v", hits, it, err)
				}
				chunks, err := h.store.LexicalSearchChunks(h.ctx, "refusalneedle", filter, nil, 10, false)
				if err != nil || len(chunks) != 1 || chunks[0].ChunkID != chunk.ID {
					t.Fatalf("lexical chunk: got=%+v want ID=%d err=%v", chunks, chunk.ID, err)
				}
				hydrated, err := h.store.ChunksByIDsWithin(h.ctx, []int64{chunk.ID}, store.Unrestricted())
				if err != nil || len(hydrated) != 1 || !reflect.DeepEqual(hydrated[chunk.ID], &chunk) {
					t.Fatalf("hydrated chunk: got=%+v want=%+v err=%v", hydrated[chunk.ID], chunk, err)
				}
				for _, entry := range []struct {
					kind   store.EmbeddingKind
					id     int64
					vector []float32
				}{
					{store.EmbeddingKindItem, it.ID, vector},
					{store.EmbeddingKindChunk, chunk.ID, chunkVector},
				} {
					got, err := h.store.KNNSearch(h.ctx, store.KNNQuery{
						Kind: entry.kind, CandidateIDs: []int64{entry.id}, Vector: entry.vector, K: 1,
					})
					want := []store.KNNHit{{Kind: entry.kind, ID: entry.id, Distance: 0}}
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("retained %s vector retrieval: got=%+v want=%+v err=%v", entry.kind, got, want, err)
					}
				}
				return testkit.ReadStartupSnapshot(t, h.dir, "items", "chunks", "embeddings", "search_fts")
			}
			dataBefore := readRetained()
			for table, want := range map[string]int{"items": 2, "chunks": 1, "embeddings": 3, "search_fts": 3} {
				if got := len(dataBefore.Rows[table]); got != want {
					t.Fatalf("nonempty retention fixture %s: rows=%d want=%d", table, got, want)
				}
			}

			attempt, cancel := context.WithCancel(h.ctx)
			defer cancel()
			var calls []string
			h.emb.embedNext = func(ctx context.Context, texts []string) ([][]float32, error) {
				if ctx != attempt || !reflect.DeepEqual(texts, []string{it.Text}) {
					t.Fatalf("refused Embed has wrong context or text: %v", texts)
				}
				calls = append(calls, "embed")
				return nil, tc.refusal
			}
			h.emb.probeNext = func(ctx context.Context) (core.ProbeResult, error) {
				if ctx != attempt || !reflect.DeepEqual(calls, []string{"embed"}) ||
					h.counts(coretype.PendingEmbed) != (store.PendingCounts{Done: 1, InProgress: 1}) {
					t.Fatalf("probe must immediately follow refused Embed within its attempt: calls=%v", calls)
				}
				calls = append(calls, "probe")
				return h.emb.inner.Probe(ctx)
			}
			if stats, err := h.wrk.Drain(attempt); err != nil || stats != (worker.Stats{Failed: 1}) {
				t.Fatalf("refused drain: stats=%+v err=%v", stats, err)
			}
			if !reflect.DeepEqual(calls, []string{"embed", "probe"}) {
				t.Fatalf("refusal call sequence = %v", calls)
			}
			if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 1, Failed: 1}) {
				t.Fatalf("confirmed refusal counts = %+v", got)
			}
			rec := testkit.ReadGateRecord(t, h.gate)
			assertGatedOneByOne(t, rec, embedgate.ProducerItemEmbed, 2, true)
			testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
			after, err := h.store.ReadSemanticCatchUp(h.ctx)
			if err != nil || after.Record != before.Record || after.Remaining != (store.SemanticCatchUpCounts{}) {
				t.Fatalf("refusal should finish the only unit, preserving record: %+v err=%v", after, err)
			}
			if active, err := h.store.RecheckSemanticCatchUp(h.ctx); err != nil || active {
				t.Fatalf("zero recheck: active=%v err=%v", active, err)
			}
			ended, err := h.store.ReadSemanticCatchUp(h.ctx)
			wantEnded := after
			wantEnded.Record.CatchUp = false
			if err != nil || ended != wantEnded {
				t.Fatalf("ended Catch-Up = %+v want=%+v err=%v", ended, wantEnded, err)
			}
			h.clock.advance(time.Hour)
			if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{}) || h.emb.calls() != 2 {
				t.Fatalf("terminal row retried: stats=%+v calls=%d err=%v", stats, h.emb.calls(), err)
			}
			if got := readRetained(); !reflect.DeepEqual(got, dataBefore) {
				t.Fatal("refusal changed retained message, chunks, constituents, vectors or lexical data")
			}

			// Ordinary edit propagation must create new executable work; the
			// previous failed job remains terminal rather than being resurrected.
			const edited = "goodbye editedneedle"
			if err := h.store.PropagateEdit(h.ctx, store.EditPropagation{
				ItemID: it.ID, NewText: edited, EnqueuedAt: h.clock.Now(),
			}); err != nil {
				t.Fatal(err)
			}
			if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 1, Failed: 1, Pending: 1}) {
				t.Fatalf("edit did not enqueue a fresh embed: %+v", got)
			}
			var freshID int64
			if err := h.store.DB().QueryRowContext(h.ctx,
				`SELECT id FROM pending_work WHERE kind = 'embed' AND status = 'pending'`).Scan(&freshID); err != nil || freshID <= failedID {
				t.Fatalf("edit job ID=%d must follow failed ID=%d: %v", freshID, failedID, err)
			}
			h.emb.embedNext = func(ctx context.Context, texts []string) ([][]float32, error) {
				if !reflect.DeepEqual(texts, []string{edited}) {
					t.Fatalf("edit embedded stale text: %v", texts)
				}
				return h.emb.inner.Embed(ctx, texts)
			}
			if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{Processed: 1}) {
				t.Fatalf("edited drain: stats=%+v err=%v", stats, err)
			}
			if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 2, Failed: 1}) {
				t.Fatalf("edited work counts = %+v", got)
			}
			for id, want := range map[int64]string{failedID: "failed", freshID: "done"} {
				var got string
				if err := h.store.DB().QueryRowContext(h.ctx, `SELECT status FROM pending_work WHERE id = ?`, id).Scan(&got); err != nil || got != want {
					t.Fatalf("job %d status=%q want=%q err=%v", id, got, want, err)
				}
			}
			if has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, it.ID); err != nil || !has {
				t.Fatalf("edited item vector absent: %v", err)
			}
		})
	}
}

func TestEmbedWorker_RetryClasses_NeverChargeTerminalRefusal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		embedErr error
		probeErr error
		probe    bool
		cancelAt string
	}{
		{"refusal_probe_unreachable", embedRejected(413), &core.BackendUnreachableError{Op: "probe", Err: errors.New("offline")}, true, ""},
		{"refusal_probe_refused", embedRejected(413), embedRejected(422), true, ""},
		{"refusal_probe_cancelled", embedRejected(413), context.Canceled, true, ""},
		{"refusal_probe_deadline", embedRejected(413), context.DeadlineExceeded, true, ""},
		{"request_timeout", &core.BackendUnreachableError{Op: "embed", Err: context.DeadlineExceeded}, nil, false, ""},
		{"server_error", embedRejected(503), nil, false, ""},
		{"other_client_error", embedRejected(429), nil, false, ""},
		{"malformed_status_zero", embedUndecodable(), nil, false, ""},
		{"invalid_vector_count", nil, nil, false, ""},
		{"cancelled_before_probe", embedRejected(413), nil, false, "embed"},
		{"cancelled_during_successful_probe", embedRejected(413), nil, true, "probe"},
		{"refusal_wrapping_cancellation", &core.BackendRejectedInputError{StatusCode: 413, Err: context.Canceled}, nil, false, ""},
		{"refusal_wrapping_deadline", &core.BackendRejectedInputError{StatusCode: 413, Err: context.DeadlineExceeded}, nil, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			it := h.seedItem("retry", "hello retry")
			attempt, cancel := context.WithCancel(h.ctx)
			defer cancel()
			healthy, err := h.emb.inner.Probe(h.ctx)
			if err != nil {
				t.Fatal(err)
			}
			var calls []string
			h.emb.embedNext = func(ctx context.Context, texts []string) ([][]float32, error) {
				if ctx != attempt || !reflect.DeepEqual(texts, []string{it.Text}) {
					t.Fatalf("unexpected attempt context or text: %v", texts)
				}
				calls = append(calls, "embed")
				if tc.cancelAt == "embed" {
					cancel()
				}
				// nil,nil is a malformed zero-vector answer for a one-text call.
				return nil, tc.embedErr
			}
			h.emb.probeNext = func(ctx context.Context) (core.ProbeResult, error) {
				if ctx != attempt || !reflect.DeepEqual(calls, []string{"embed"}) {
					t.Fatalf("probe outside refused attempt: calls=%v", calls)
				}
				calls = append(calls, "probe")
				if tc.cancelAt == "probe" {
					cancel()
				}
				// Deliberately succeeds even on a cancelled context. The worker
				// must not charge shutdown to the input on that basis.
				return healthy, tc.probeErr
			}
			worked, err := h.wrk.ProcessOne(attempt)
			if !worked || (tc.cancelAt == "" && err != nil) || (tc.cancelAt != "" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("retry attempt: worked=%v err=%v", worked, err)
			}
			wantCalls := []string{"embed"}
			if tc.probe {
				wantCalls = append(wantCalls, "probe")
			}
			if !reflect.DeepEqual(calls, wantCalls) {
				t.Fatalf("calls=%v want=%v", calls, wantCalls)
			}
			if tc.cancelAt != "" {
				// Cancelled SQLite bookkeeping can leave the claim in progress.
				// Recover it exactly as startup/Stop does before judging pending.
				c := h.counts(coretype.PendingEmbed)
				if c.Done != 0 || c.Failed != 0 || c.Pending+c.InProgress != 1 {
					t.Fatalf("cancelled work was lost or terminally charged: %+v", c)
				}
				if n, err := h.store.RequeueInProgress(h.ctx, coretype.PendingEmbed); err != nil || n != c.InProgress {
					t.Fatalf("recover cancelled attempt: moved=%d want=%d err=%v", n, c.InProgress, err)
				}
			}
			if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Pending: 1}) {
				t.Fatalf("retryable outcome became terminal: %+v", got)
			}
			if h.countEmbeddings() != 0 {
				t.Fatal("failed attempt wrote a vector")
			}
			assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerItemEmbed, 1, true)
			h.emb.probeNext = nil
			if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{}) || h.emb.calls() != 1 {
				t.Fatalf("retry ignored backoff: stats=%+v calls=%d err=%v", stats, h.emb.calls(), err)
			}
			h.clock.advance(time.Second)
			if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{Processed: 1}) {
				t.Fatalf("recovery: stats=%+v err=%v", stats, err)
			}
			if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 1}) || h.countEmbeddings() != 1 || h.emb.calls() != 2 {
				t.Fatalf("recovered work: counts=%+v embeddings=%d calls=%d", got, h.countEmbeddings(), h.emb.calls())
			}
		})
	}
}

func TestEmbedWorker_StoreWriteFailure_RetriesWithoutTerminalCharge(t *testing.T) {
	h := newHarness(t)
	it := h.seedItem("store-fault", "hello stored")
	vector, err := h.emb.inner.EmbedOne(h.ctx, it.Text)
	if err != nil {
		t.Fatal(err)
	}
	if skipped, err := h.store.WriteEmbedding(h.ctx, store.Embedding{
		ID: it.ID, Kind: store.EmbeddingKindItem, Source: it.Source,
		Scope: it.Scope, ModelID: fake.ModelID, Text: it.Text, Vector: vector,
	}); err != nil || skipped {
		t.Fatalf("seed vector: skipped=%v err=%v", skipped, err)
	}
	before := testkit.ReadStartupSnapshot(t, h.dir, "embeddings")
	unblock := testkit.BlockVectorDeletes(t, h.store.DB())
	t.Cleanup(func() { unblock() })
	// Prove the real delete-before-insert write fails, then let the message
	// worker encounter the same database fault after a successful Embed.
	if _, err := h.store.WriteEmbedding(h.ctx, store.Embedding{
		ID: it.ID, Kind: store.EmbeddingKindItem, Source: it.Source,
		Scope: it.Scope, ModelID: fake.ModelID, Text: it.Text, Vector: vector,
	}); err == nil {
		t.Fatal("vector write fault did not fire")
	}
	if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{Failed: 1}) {
		t.Fatalf("store failure: stats=%+v err=%v", stats, err)
	}
	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Pending: 1}) || h.emb.calls() != 1 {
		t.Fatalf("store error terminally charged work: counts=%+v calls=%d", got, h.emb.calls())
	}
	assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerItemEmbed, 1, true)
	// Ignore the deliberately added trigger when comparing durable vectors.
	after := testkit.ReadStartupSnapshot(t, h.dir, "embeddings")
	if !reflect.DeepEqual(after.Rows, before.Rows) {
		t.Fatal("failed vector write changed existing vector data")
	}
	unblock()
	unblock = func() {} // cleanup has already been satisfied
	h.clock.advance(time.Second)
	if stats, err := h.wrk.Drain(h.ctx); err != nil || stats != (worker.Stats{Processed: 1}) {
		t.Fatalf("store recovery: stats=%+v err=%v", stats, err)
	}
	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 1}) || h.countEmbeddings() != 1 {
		t.Fatalf("store recovery counts=%+v embeddings=%d", got, h.countEmbeddings())
	}
}

// TestEmbedWorker_CrashBetweenEmbedAndComplete_Idempotent simulates
// the crash-window: the vec0 row was written but the pending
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
	// startup routing owns the active model ID.
	// Seed it directly so the worker can run in isolation.
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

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
// nothing surfaces as an error. Worker boundary: embedding has NO delete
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

// TestEmbedWorker_MalformedPayload_DeadLetters covers the worker contract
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
// from malformed-payload (failed) per the worker contract.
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

// TestEmbedWorker_AllWritesStampActiveModelID: after a mixed-item
// drain, every embeddings row carries exactly the active model ID —
// no stray writes escape the gate.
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
	w2, err := worker.New(worker.Options{Store: h.store, Embedder: h.emb, Clock: h.clock, Gate: h.gate})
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
		if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
			t.Fatalf("SetActiveModelID: %v", err)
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

// --- the embedder gate ------------------------------------

// TestEmbedWorker_Gate_OneBatchPerRow_EveryStretchEnded drains rows of
// each outcome through the harness's real gate, with no Topic-side
// work. Every row with nonempty embed input is one stretch of the item embed producer,
// ended once its outcome is recorded; a row that reaches the embedder
// is one message batch of one input inside its stretch, completed, and
// a row that never does (deleted item, empty text, malformed payload)
// opens no stretch. Embed calls equal admitted batches, and
// no batch waits at the gate. The rows end as they do ungated.
func TestEmbedWorker_Gate_OneBatchPerRow_EveryStretchEnded(t *testing.T) {
	cases := []struct {
		name    string
		seed    func(t *testing.T, h *harness)
		rows    int
		batched bool // each row's attempt calls the embedder
		want    store.PendingCounts
	}{
		{
			name: "success",
			seed: func(_ *testing.T, h *harness) {
				for i := 0; i < 3; i++ {
					h.seedItem(fmt.Sprintf("gate-ok-%d", i), fmt.Sprintf("hello gate %d", i))
				}
			},
			rows: 3, batched: true, want: store.PendingCounts{Done: 3},
		},
		{
			name: "embedder_error_left_for_retry",
			seed: func(_ *testing.T, h *harness) {
				h.seedItem("gate-err", "hello gate broken")
				h.emb.failNextN("hello gate broken", 1)
			},
			rows: 1, batched: true, want: store.PendingCounts{Pending: 1},
		},
		{
			name: "deleted_item",
			seed: func(_ *testing.T, h *harness) { h.deleteItemBySQL(h.seedItem("gate-gone", "hello gone").ID) },
			rows: 1, want: store.PendingCounts{Done: 1},
		},
		{
			name: "empty_text",
			seed: func(_ *testing.T, h *harness) { h.seedItem("gate-empty", "") },
			rows: 1, want: store.PendingCounts{Done: 1},
		},
		{
			name: "malformed_payload",
			seed: func(t *testing.T, h *harness) {
				if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
					Kind:        coretype.PendingEmbed,
					PayloadJSON: `{not json`,
				}); err != nil {
					t.Fatalf("enqueue malformed: %v", err)
				}
			},
			rows: 1, want: store.PendingCounts{Failed: 1},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			c.seed(t, h)

			if _, err := h.wrk.Drain(h.ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}

			if got := h.counts(coretype.PendingEmbed); got != c.want {
				t.Fatalf("embed counts = %+v, want %+v", got, c.want)
			}
			rec := testkit.ReadGateRecord(t, h.gate)
			stretches := 0
			if c.batched {
				stretches = c.rows
			}
			batches := assertGatedOneByOne(t, rec, embedgate.ProducerItemEmbed, stretches, c.batched)
			if got := h.emb.calls(); got != len(batches) {
				t.Fatalf("Embed calls = %d, admitted batches = %d; want equal", got, len(batches))
			}
			testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
			for _, b := range batches {
				if w := testkit.GateWaitBehindTopic(rec, b); w != 0 {
					t.Errorf("batch %d waited %s behind Topic work, want 0 (there is none)", b.Seq, w)
				}
			}
		})
	}
}

// TestEmbedWorker_Gate_StartedPool_BatchPerEmbedCall runs the started
// worker's pool over three rows. Start (the worker's bootstrap) admits
// no batch and calls no embedder, its idle polls open no stretch, and
// the admitted batches are exactly the Embed calls, one per row.
func TestEmbedWorker_Gate_StartedPool_BatchPerEmbedCall(t *testing.T) {
	h := newHarness(t)
	const rows = 3
	for i := 0; i < rows; i++ {
		h.seedItem(fmt.Sprintf("gate-pool-%d", i), fmt.Sprintf("hello pool %d", i))
	}
	w, _ := h.startWorker(t)
	testkit.WaitGateRecord(t, h.gate, "every row's item embed stretch ended", func(rec testkit.GateRecord) bool {
		return endedStretches(rec) == rows
	})
	stopCtx, cancel := context.WithTimeout(context.Background(), gateStopBound)
	defer cancel()
	if err := w.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: rows}) {
		t.Fatalf("embed counts = %+v, want {Done:%d}", got, rows)
	}
	rec := testkit.ReadGateRecord(t, h.gate)
	batches := assertGatedOneByOne(t, rec, embedgate.ProducerItemEmbed, rows, true)
	if got := h.emb.calls(); got != len(batches) {
		t.Fatalf("Embed calls = %d, admitted batches = %d; want equal", got, len(batches))
	}
	testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
}

// TestEmbedWorker_Gate_HeldBehindTopicWork holds the worker's embed
// call at the gate behind a synthetic Topic work batch in flight. While
// held: the row is claimed, its stretch is open, the embedder has not
// been called, and a second store handle's write commits, so the
// waiting worker holds no database lock. Once the Topic work batch
// completes, the row's batch is admitted and the row is embedded and
// completed as before, its one batch inside its stretch.
func TestEmbedWorker_Gate_HeldBehindTopicWork(t *testing.T) {
	h := newHarness(t)
	it := h.seedItem("gate-held", "hello held")
	topic := admitTopicWork(t, h.gate)
	drained := drainInBackground(t, h.wrk)

	testkit.WaitGateWaiting(t, h.gate, "the item embed batch waiting behind Topic work", func(c embedgate.WaitCounts) bool {
		return c.Message == 1
	})
	if got := h.emb.calls(); got != 0 {
		t.Fatalf("Embed calls while held = %d, want 0", got)
	}
	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{InProgress: 1}) {
		t.Fatalf("embed counts while held = %+v, want {InProgress:1}", got)
	}
	if rec := testkit.ReadGateRecord(t, h.gate); len(rec.Stretches) != 1 || !rec.Stretches[0].Open() {
		t.Fatalf("stretches while held = %+v, want the row's one, open", rec.Stretches)
	}
	assertSecondHandleWrites(t, h.dir, coretype.PendingChunk)

	topic.Complete(t)
	r := waitDrained(t, drained)

	if r.err != nil || r.stats != (worker.Stats{Processed: 1}) {
		t.Fatalf("Drain = (%+v, %v), want ({Processed:1}, nil)", r.stats, r.err)
	}
	if has, err := h.store.HasEmbedding(h.ctx, store.EmbeddingKindItem, it.ID); err != nil || !has {
		t.Fatalf("item embedding after the gate admitted it: has=%v err=%v", has, err)
	}
	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: 1}) {
		t.Fatalf("embed counts = %+v, want {Done:1}", got)
	}
	if got := h.emb.calls(); got != 1 {
		t.Fatalf("Embed calls = %d, want 1", got)
	}
	assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerItemEmbed, 1, true)
}

// TestEmbedWorker_Gate_StopWhileHeld stops the started worker while
// its embed call is held at the gate, the way serve does: the run
// context is cancelled, then Stop is called. Stop returns within the
// package's stop bound; the row is pending again, as after an
// interrupted embed call; no batch was admitted, the embedder was never
// called, and the row's stretch has ended.
func TestEmbedWorker_Gate_StopWhileHeld(t *testing.T) {
	h := newHarness(t)
	topic := admitTopicWork(t, h.gate)
	defer topic.Complete(t)
	h.seedItem("gate-stop", "hello stop")
	w, cancelRun := h.startWorker(t)

	testkit.WaitGateWaiting(t, h.gate, "the item embed batch waiting behind Topic work", func(c embedgate.WaitCounts) bool {
		return c.Message == 1
	})
	cancelRun()
	stopCtx, cancel := context.WithTimeout(context.Background(), gateStopBound)
	defer cancel()
	if err := w.Stop(stopCtx); err != nil {
		t.Fatalf("Stop while held at the gate: %v", err)
	}

	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Pending: 1}) {
		t.Fatalf("embed counts after Stop = %+v, want {Pending:1}", got)
	}
	if got := h.emb.calls(); got != 0 {
		t.Fatalf("Embed calls = %d, want 0", got)
	}
	if got := h.gate.Waiting(); got.Total() != 0 {
		t.Fatalf("gate waiting after Stop = %+v, want nothing", got)
	}
	assertGatedOneByOne(t, testkit.ReadGateRecord(t, h.gate), embedgate.ProducerItemEmbed, 1, false)
}

// --- gate helpers (shared with chunk_worker_test.go) ----------------

// assertGatedOneByOne checks the gate record a producer leaves when it
// works one row or span at a time: stretches of producer, every one
// ended and none overlapping the next; and, when batched, exactly one
// message batch of one input inside each stretch, completed, so the
// message batches number the stretches (unbatched: none). Topic-side
// batches in rec are left out. It returns the message batches.
func assertGatedOneByOne(t *testing.T, rec testkit.GateRecord, producer embedgate.Producer, stretches int, batched bool) []embedgate.BatchRecord {
	t.Helper()
	if len(rec.Stretches) != stretches {
		t.Fatalf("gate stretches = %d, want %d: %+v", len(rec.Stretches), stretches, rec.Stretches)
	}
	for i, s := range rec.Stretches {
		if s.Producer != producer {
			t.Errorf("stretch %d is %q's, want %q's", s.ID, s.Producer, producer)
		}
		if s.Open() {
			t.Errorf("stretch %d never ended", s.ID)
		}
		if i > 0 && rec.Stretches[i-1].End.After(s.Start) {
			t.Errorf("stretch %d starts before stretch %d ends", s.ID, rec.Stretches[i-1].ID)
		}
	}
	var msgs []embedgate.BatchRecord
	for _, b := range rec.Batches {
		if b.Kind == embedgate.KindMessage {
			msgs = append(msgs, b)
		}
	}
	want := 0
	if batched {
		want = stretches
	}
	if len(msgs) != want {
		t.Fatalf("message batches = %d, want %d (one per stretch: %v): %+v", len(msgs), want, batched, msgs)
	}
	for i, b := range msgs {
		s := rec.Stretches[i]
		if b.Inputs != 1 {
			t.Errorf("message batch %d has %d inputs, want 1", b.Seq, b.Inputs)
		}
		if b.Completed.IsZero() {
			t.Errorf("message batch %d never completed", b.Seq)
			continue
		}
		if b.Reached.Before(s.Start) || b.Completed.After(s.End) {
			t.Errorf("message batch %d (reached %s, completed %s) lies outside stretch %d (%s to %s)",
				b.Seq, b.Reached, b.Completed, s.ID, s.Start, s.End)
		}
	}
	return msgs
}

// endedStretches counts rec's stretches that have ended.
func endedStretches(rec testkit.GateRecord) int {
	n := 0
	for _, s := range rec.Stretches {
		if !s.Open() {
			n++
		}
	}
	return n
}

// admitTopicWork submits a synthetic Topic work batch to g and waits
// for its admission. It stays in flight, holding every message batch
// that reaches the gate, until the test completes it.
func admitTopicWork(t *testing.T, g *embedgate.Gate) *testkit.GateSubmission {
	t.Helper()
	topic := testkit.SubmitTopicWork(context.Background(), g)
	topic.WaitReturned(t)
	if !topic.Admitted() {
		t.Fatalf("synthetic Topic work batch not admitted: %v", topic.Err())
	}
	return topic
}

// assertSecondHandleWrites commits a write through a second store
// handle on dir while a producer is held at the gate. The gate holds
// the producer until the test releases it, after this returns, so a
// producer holding the write lock across its wait would make this write
// wait out store.BusyTimeout and fail. kind is a pending kind the held
// worker does not drain.
func assertSecondHandleWrites(t *testing.T, dir string, kind coretype.PendingKind) {
	t.Helper()
	second, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open (second handle): %v", err)
	}
	defer second.Close()
	payload, err := json.Marshal(map[string]string{"source": "slackfake", "external_id": "gate-second-handle"})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	if err := second.EnqueuePending(context.Background(), store.PendingWork{Kind: kind, PayloadJSON: string(payload)}); err != nil {
		t.Fatalf("second store handle's write while a producer waits at the gate: %v (a lock held across the gate wait?)", err)
	}
}

// drainResult is one Drain call's return.
type drainResult struct {
	stats worker.Stats
	err   error
}

// drainInBackground runs d.Drain on its own goroutine and returns its
// result. The cleanup, which runs before the harness closes the store,
// cancels the drain's context and joins the goroutine, so a test that
// fails while the drain is held at the gate leaves nothing running.
func drainInBackground(t *testing.T, d interface {
	Drain(context.Context) (worker.Stats, error)
}) <-chan drainResult {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan drainResult, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		stats, err := d.Drain(ctx)
		out <- drainResult{stats, err}
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(testkit.GatePollDeadline):
			t.Errorf("drain still running %s after cleanup cancelled it", testkit.GatePollDeadline)
		}
	})
	return out
}

// waitDrained waits for a drainInBackground result under
// testkit.GatePollDeadline.
func waitDrained(t *testing.T, ch <-chan drainResult) drainResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(testkit.GatePollDeadline):
		t.Fatalf("drain did not return within %s of the gate releasing it", testkit.GatePollDeadline)
	}
	return drainResult{}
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

// Two real item producers process only rows with no embed input. Their
// overlapping work must not create a perpetual message turn: a real Topic
// worker drains alongside them. Zero stretches makes the starvation regression
// deterministic even when the scheduler happens to run the no-ops serially.
func TestEmbedWorker_Gate_TopicProgressDuringConcurrentNoops(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < testkit.TopicEmbedSmallPopulation; i++ {
		h.seedItem(fmt.Sprintf("noop-%d", i), "")
	}
	testkit.RecordTopicTx(t, h.store)
	if err := h.store.RecordTopicModelAtNormalStart(h.ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	_, err := h.store.TestOnlySeedTopicValues(h.ctx, store.TopicSeed{Owner: testkit.JSONLPosterID(testkit.JSONLBotOne), Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: []byte(testkit.TopicAddValueFirst)}}})
	if err != nil {
		t.Fatal(err)
	}
	other, err := worker.New(worker.Options{Store: h.store, Embedder: h.emb, Clock: h.clock, Gate: h.gate})
	if err != nil {
		t.Fatal(err)
	}
	topic, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{Store: h.store, Embedder: h.emb, Gate: h.gate})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 3)
	for _, item := range []*worker.Worker{h.wrk, other} {
		go func(w *worker.Worker) { <-start; _, err := w.Drain(h.ctx); results <- err }(item)
	}
	go func() {
		<-start
		got, err := topic.Round(h.ctx)
		if err == nil && got.Applied != 1 {
			err = fmt.Errorf("Topic progress=%+v", got)
		}
		results <- err
	}()
	close(start)
	for i := 0; i < 3; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(testkit.GatePollDeadline):
			t.Fatal("Topic or no-op producer starved")
		}
	}
	if got := h.counts(coretype.PendingEmbed); got != (store.PendingCounts{Done: testkit.TopicEmbedSmallPopulation}) {
		t.Fatalf("no-op outcomes=%+v", got)
	}
	rec := testkit.ReadGateRecord(t, h.gate)
	if len(rec.Stretches) != 0 {
		t.Fatalf("no-op producers opened %d message stretches", len(rec.Stretches))
	}
	if len(rec.Batches) != 1 || rec.Batches[0].Kind != embedgate.KindTopicWork {
		t.Fatalf("batches=%+v", rec.Batches)
	}
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
}
