// The embed and chunk workers through a model upgrade (b.i64). Until
// the upgrade's flip the active model is the old one, and the flip
// deletes every vector under it, so neither worker writes while the
// upgrade_state row marks an upgrade in progress: it claims nothing,
// spends no embedder or chunker call, fails nothing, and its rows stay
// pending. Each attempt reads the upgrade state and the active model
// afresh, so the same worker writes under the new model once the
// upgrade flips in this process, and under the old one once it is
// cancelled.
//
//   - Hold, then write under the active model: each worker, one that
//     wrote under the old model before the upgrade entered and one built
//     while the row is set (serve resuming an upgrade), through a flip
//     and through a cancel.
//   - An upgrade that enters, or enters and flips, while an attempt
//     waits on its embedder (embed worker) or chunker (chunk worker)
//     call: the store refuses the write, and the row goes back to
//     pending, not failed, with no backoff and no log line; the next
//     attempt writes under the new model (in the same drain when the
//     upgrade has already flipped), and the chunk worker uses the
//     chunker's verdicts again rather than asking a second time.
//   - End to end: rows ingested before and during the window, the
//     workers draining while upgrade.Run runs and again after its flip,
//     leave every item and chunk with exactly one vector, under the new
//     model.
//
// The rig's workers pass the chunk harness's real embedder gate
// (SR-10.5), as serve's do. A drain the upgrade holds opens no stretch
// and admits no batch. An attempt whose write the store refuses
// (heldWrite) admitted and completed its embed call's message batch and
// ends its stretch before the row goes back, so no stretch stays open
// through the hold.
//
// Every test drives the workers synchronously (Drain) on a fake clock
// that never moves, so a row put in backoff would stay unclaimed. The
// store's refusal is pinned in internal/store/upgrade_gate_test.go, and
// the upgrade entry's snapshot in internal/upgrade/enter_test.go.
package worker_test

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// The upgrade these tests run: from the model the chunk harness records
// as active to the Beta fake model.
const (
	upgradeOldModel = fake.ModelID
	upgradeNewModel = testkit.UpgradeFakeModelIDBeta
)

// windowWorker is one of the two workers that write vectors.
type windowWorker struct {
	name string
	kind coretype.PendingKind
	// vecsPerConv is how many vectors it writes for one ingested
	// conversation (two items, one pending row each): one per item, or
	// its one chunk.
	vecsPerConv int
	// producer labels its stretches at the embedder gate.
	producer embedgate.Producer
}

var windowWorkers = []windowWorker{
	{"embed worker", coretype.PendingEmbed, 2, embedgate.ProducerItemEmbed},
	{"chunk worker", coretype.PendingChunk, 1, embedgate.ProducerChunk},
}

// windowRig is a windowWorker over the chunk harness's store, with an
// embedder and (for the chunk worker) a chunker that count their calls.
type windowRig struct {
	windowWorker
	t   *testing.T
	h   *chunkHarness
	emb *windowEmbedder
	res *scriptedResolver
	log bytes.Buffer
	w   interface {
		Drain(context.Context) (worker.Stats, error)
	}
}

func newWindowRig(t *testing.T, ww windowWorker) *windowRig {
	h := newChunkHarness(t)
	return &windowRig{
		windowWorker: ww, t: t, h: h,
		emb: &windowEmbedder{Embedder: h.emb},
		res: &scriptedResolver{answer: mergeAll},
	}
}

// build builds a new worker over the rig's store, as serve does at
// start. Either worker passes the chunk harness's real gate (the chunk
// worker through newPolicyChunkWorker).
func (r *windowRig) build() {
	r.t.Helper()
	if r.kind == coretype.PendingChunk {
		r.w = newPolicyChunkWorker(r.t, r.h, worker.ChunkOptions{
			Embedder: r.emb, Resolver: r.res, Clock: newFakeClock(), Log: &r.log,
		})
		return
	}
	w, err := worker.New(worker.Options{
		Store: r.h.store, Embedder: r.emb, Clock: newFakeClock(), Gate: r.h.gate,
		BaseBackoff: policyBackoff, MaxBackoff: policyBackoff,
	})
	if err != nil {
		r.t.Fatalf("worker.New: %v", err)
	}
	r.w = w
}

// ingest stores conversation conv (windowConv) with a pending row of the
// worker's kind for each item.
func (r *windowRig) ingest(conv int) {
	r.t.Helper()
	r.h.seedChunkSequence(windowConv(conv), r.kind)
}

func (r *windowRig) drain() worker.Stats {
	r.t.Helper()
	stats, err := r.w.Drain(r.h.ctx)
	if err != nil {
		r.t.Fatalf("Drain: %v", err)
	}
	return stats
}

// gateRecord reads the record of the gate the rig's worker passes.
func (r *windowRig) gateRecord() testkit.GateRecord {
	r.t.Helper()
	return testkit.ReadGateRecord(r.t, r.h.gate)
}

// vectors counts the store's vectors by model. The rig's worker is the
// only writer, so every one is of the kind it writes.
func (r *windowRig) vectors() map[string]int {
	r.t.Helper()
	return testkit.CountEmbeddingsByModel(r.t, r.h.store.DB())
}

// TestWorkers_HoldThroughUpgrade_ThenWriteUnderActiveModel covers each
// worker through an upgrade window. While the row is set a drain claims
// nothing: no row leaves pending, no embedder or chunker call is made,
// no vector is written. Once the window ends, the same worker writes the
// held rows under the active model of that moment: the new model after
// a flip in this process, the old one after a cancel. A warm worker
// wrote under the old model before the upgrade entered; the resume case
// builds the worker while the row is already set.
func TestWorkers_HoldThroughUpgrade_ThenWriteUnderActiveModel(t *testing.T) {
	for _, ww := range windowWorkers {
		for _, tc := range []struct {
			name string
			warm bool
			end  func(*testing.T, *store.Store)
			want string // the model the held rows are written under
		}{
			{"warm worker, flip", true, flipUpgrade, upgradeNewModel},
			{"worker built during the window, flip", false, flipUpgrade, upgradeNewModel},
			{"warm worker, cancel", true, cancelUpgrade, upgradeOldModel},
		} {
			t.Run(ww.name+"/"+tc.name, func(t *testing.T) {
				r := newWindowRig(t, ww)
				done := 0
				if tc.warm {
					r.build()
					r.ingest(0)
					if st := r.drain(); st != (worker.Stats{Processed: 2}) {
						t.Fatalf("drain before the upgrade = %+v; want {Processed:2}", st)
					}
					done = 2
				}
				enterUpgrade(t, r.h.store)
				if !tc.warm {
					r.build()
				}
				r.ingest(1)
				embeds, asks, before := r.emb.calls(), len(r.res.Calls()), r.vectors()
				gateBefore := r.gateRecord()

				if st := r.drain(); st != (worker.Stats{}) {
					t.Fatalf("drain during the upgrade = %+v; want nothing processed or failed", st)
				}
				if rec := r.gateRecord(); len(rec.Stretches) != len(gateBefore.Stretches) || len(rec.Batches) != len(gateBefore.Batches) {
					t.Errorf("drain during the upgrade left %d stretches and %d batches at the gate; want unchanged %d and %d (a held queue opens no stretch)",
						len(rec.Stretches), len(rec.Batches), len(gateBefore.Stretches), len(gateBefore.Batches))
				}
				if c := pendingCounts(t, r.h.ctx, r.h.store, r.kind); c != (store.PendingCounts{Pending: 2, Done: done}) {
					t.Errorf("queue during the upgrade = %+v; want the window's 2 rows pending", c)
				}
				if n, m := r.emb.calls()-embeds, len(r.res.Calls())-asks; n != 0 || m != 0 {
					t.Errorf("drain during the upgrade made %d embedder and %d chunker calls; want none", n, m)
				}
				if got := r.vectors(); !maps.Equal(got, before) {
					t.Errorf("vectors during the upgrade = %v; want unchanged %v", got, before)
				}

				tc.end(t, r.h.store)
				if st := r.drain(); st != (worker.Stats{Processed: 2}) {
					t.Fatalf("drain after the upgrade = %+v; want {Processed:2}", st)
				}
				want := maps.Clone(before)
				want[tc.want] += ww.vecsPerConv
				if got := r.vectors(); !maps.Equal(got, want) {
					t.Errorf("vectors by model after the upgrade = %v; want %v (the held rows under %q)", got, want, tc.want)
				}
				if c := pendingCounts(t, r.h.ctx, r.h.store, r.kind); c != (store.PendingCounts{Done: done + 2}) {
					t.Errorf("queue after the upgrade = %+v; want every row done", c)
				}
				// One stretch per vector written, before and after the window.
				rec := r.gateRecord()
				assertGatedOneByOne(t, rec, ww.producer, ww.vecsPerConv*(done/2+1), true)
				testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
			})
		}
	}
}

// TestWorkers_UpgradeDuringAttempt_RowWaitsInPlace covers an upgrade that
// moves on while an attempt waits on its backend: the embed worker's
// embedder, the chunk worker's chunker. The attempt read the old model
// before the upgrade entered, so the store refuses its write, as an
// upgrade in progress or, once the upgrade has also flipped, as a write
// under a model no longer active. Either way the row goes back to
// pending in place, not failed, and the drain goes round again. While
// the upgrade is in progress that next round holds the queue: the drain
// ends with both rows pending and nothing written, and the first drain
// after the flip writes them. Once the upgrade has flipped, the next
// round reads the new model and the same drain writes both rows under
// it. Nothing is logged, and no backoff holds the row: the fake clock
// never moves. The chunk worker uses the verdict the chunker gave the
// refused attempt: one chunker call in all.
//
// At the embedder gate the refused attempt is one stretch of the
// worker's producer holding one message batch: admitted for the embed
// call (in flight while the embed worker's embedder answers), completed
// when the call returns, before the write, and the stretch ended before
// the drain returns. While the upgrade holds the queue no stretch is
// open, and each later attempt has its own stretch: one more per vector
// written.
func TestWorkers_UpgradeDuringAttempt_RowWaitsInPlace(t *testing.T) {
	for _, ww := range windowWorkers {
		for _, tc := range []struct {
			name  string
			flips bool // the upgrade also flips before the attempt writes
			// first is what the drain of the refused attempt reports.
			first worker.Stats
		}{
			{"upgrade enters", false, worker.Stats{}},
			{"upgrade enters and flips", true, worker.Stats{Processed: 2}},
		} {
			t.Run(ww.name+"/"+tc.name, func(t *testing.T) {
				r := newWindowRig(t, ww)
				r.build()
				r.ingest(1)
				var once sync.Once
				var atCall testkit.GateRecord // the gate's record as the upgrade moves on
				during := func() {
					once.Do(func() {
						atCall = r.gateRecord()
						enterUpgrade(t, r.h.store)
						if tc.flips {
							flipUpgrade(t, r.h.store)
						}
					})
				}
				if ww.kind == coretype.PendingChunk {
					r.res.answer = func(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
						during()
						return mergeAll(bs)
					}
				} else {
					r.emb.setDuring(during)
				}

				if st := r.drain(); st != tc.first {
					t.Fatalf("drain of the refused attempt = %+v; want %+v, nothing failed and, with the clock unmoved, no row held by a backoff", st, tc.first)
				}
				if ww.kind == coretype.PendingEmbed {
					// Inside the embed call: its stretch open, its batch in flight.
					if len(atCall.Stretches) != 1 || !atCall.Stretches[0].Open() ||
						len(atCall.Batches) != 1 || atCall.Batches[0].Kind != embedgate.KindMessage || !atCall.Batches[0].Completed.IsZero() {
						t.Errorf("gate record during the embed call = %+v; want one open stretch and one message batch in flight", atCall)
					}
				}
				if !tc.flips {
					if c := pendingCounts(t, r.h.ctx, r.h.store, r.kind); c != (store.PendingCounts{Pending: 2}) {
						t.Errorf("queue after the refused attempt = %+v; want both rows pending", c)
					}
					if got := r.vectors(); len(got) != 0 {
						t.Errorf("vectors after the refused attempt = %v; want none", got)
					}
					// The refused attempt's stretch ended, its embed batch
					// completed inside it; nothing stays open through the hold.
					assertGatedOneByOne(t, r.gateRecord(), ww.producer, 1, true)
					flipUpgrade(t, r.h.store)
					if st := r.drain(); st != (worker.Stats{Processed: 2}) {
						t.Fatalf("drain after the flip = %+v; want {Processed:2} with the clock unmoved (no backoff)", st)
					}
				}

				if c := pendingCounts(t, r.h.ctx, r.h.store, r.kind); c != (store.PendingCounts{Done: 2}) {
					t.Errorf("queue after the flip = %+v; want both rows done, none failed", c)
				}
				if got, want := r.vectors(), map[string]int{upgradeNewModel: ww.vecsPerConv}; !maps.Equal(got, want) {
					t.Errorf("vectors by model after the flip = %v; want %v", got, want)
				}
				if r.log.Len() != 0 {
					t.Errorf("worker log:\n%s\nwant nothing logged (a refused write is not a failure)", r.log.String())
				}
				if ww.kind == coretype.PendingChunk {
					if n := len(r.res.Calls()); n != 1 {
						t.Errorf("chunker calls = %d; want 1 (the refused attempt's verdict is used again)", n)
					}
				}
				// The refused attempt's stretch, then one per vector written.
				rec := r.gateRecord()
				assertGatedOneByOne(t, rec, ww.producer, 1+ww.vecsPerConv, true)
				testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
			})
		}
	}
}

// TestUpgradeRun_WorkersDrainingThroughIt_OneVectorPerEntryUnderNewModel
// is the b.i64 end-to-end case. Conversation 0 is drained under the old
// model before the upgrade; conversation 1 is ingested with pending
// embed and chunk rows; upgrade.Run enters, and while its re-embed waits
// on its embedder, conversation 2 arrives and both workers drain. Once
// Run has flipped and deleted the old model's vectors, both workers
// drain again. Every item and every chunk then has exactly one vector,
// under the new model, and every queued row is done: the chunks created
// after the upgrade's snapshot included.
func TestUpgradeRun_WorkersDrainingThroughIt_OneVectorPerEntryUnderNewModel(t *testing.T) {
	h := newChunkHarness(t)
	s, ctx := h.store, h.ctx
	embedWorker, err := worker.New(worker.Options{
		Store: s, Embedder: h.emb, Clock: newFakeClock(),
		BaseBackoff: policyBackoff, MaxBackoff: policyBackoff,
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}
	chunkWorker := newPolicyChunkWorker(t, h, worker.ChunkOptions{
		Resolver: &scriptedResolver{answer: mergeAll}, Clock: newFakeClock(),
	})
	drainBoth := func(when string) {
		t.Helper()
		for _, w := range []interface {
			Drain(context.Context) (worker.Stats, error)
		}{embedWorker, chunkWorker} {
			if _, err := w.Drain(ctx); err != nil {
				t.Fatalf("Drain %s: %v", when, err)
			}
		}
	}

	ingest := func(conv int) {
		t.Helper()
		h.seedChunkSequence(windowConv(conv), coretype.PendingEmbed, coretype.PendingChunk)
	}

	ingest(0)
	drainBoth("before the upgrade")
	ingest(1)

	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	newEmb, err := testkit.NewUpgradeFakeEmbedder(upgradeNewModel, concepts)
	if err != nil {
		t.Fatalf("NewUpgradeFakeEmbedder: %v", err)
	}
	parked := &parkedEmbedder{Embedder: newEmb, entered: make(chan struct{}), release: make(chan struct{})}
	var runLog bytes.Buffer
	runErr := make(chan error, 1)
	go func() {
		runErr <- upgrade.Run(ctx, upgrade.EngineDeps{
			DB: s.DB(), Store: s, Embedder: parked,
			StateReader: availability.NewUpgradeStateReader(s.DB()),
			StateWriter: availability.NewUpgradeStateWriter(s.DB()),
			Log:         &runLog,
		}, upgrade.Params{OldModelID: upgradeOldModel, NewModelID: upgradeNewModel})
	}()
	// Registered after the harness's store Close, so it runs first: Run
	// is never left running against a closed store.
	var runResult error
	runReturned := false
	t.Cleanup(func() {
		parked.open()
		if runReturned {
			return
		}
		select {
		case <-runErr:
		case <-time.After(time.Minute):
			t.Errorf("upgrade.Run still running at cleanup; the store closes under it")
		}
	})

	select {
	case <-parked.entered:
	case err := <-runErr:
		runReturned = true
		t.Fatalf("upgrade.Run returned before its re-embed began: %v\n%s", err, runLog.String())
	case <-time.After(time.Minute):
		t.Fatal("upgrade.Run never reached its re-embed")
	}
	ingest(2)
	drainBoth("during the upgrade")

	parked.open()
	select {
	case runResult = <-runErr:
		runReturned = true
	case <-time.After(time.Minute):
		t.Fatal("upgrade.Run did not return within a minute of its embedder's release")
	}
	if runResult != nil {
		t.Fatalf("upgrade.Run: %v\n%s", runResult, runLog.String())
	}
	drainBoth("after the flip")

	byEntry := vectorModelsByEntry(t, s)
	for _, e := range []struct {
		kind  store.EmbeddingKind
		table string
		n     int // two items and one chunk per conversation
	}{
		{store.EmbeddingKindItem, "items", 6},
		{store.EmbeddingKindChunk, "chunks", 3},
	} {
		ids := tableIDs(t, s, e.table)
		if len(ids) != e.n {
			t.Fatalf("%s rows = %d; want %d", e.table, len(ids), e.n)
		}
		for _, id := range ids {
			key := string(e.kind) + ":" + strconv.FormatInt(id, 10)
			if got := byEntry[key]; len(got) != 1 || got[0] != upgradeNewModel {
				t.Errorf("%s %d has vectors under %q; want exactly one, under %q", e.kind, id, got, upgradeNewModel)
			}
		}
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
		if c := pendingCounts(t, ctx, s, kind); c != (store.PendingCounts{Done: 6}) {
			t.Errorf("%s queue = %+v; want all 6 rows done", kind, c)
		}
	}
}

// mergeAll is a chunker's answer that merges at every boundary.
func mergeAll(bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
	return noSplit(bs), nil
}

// enterUpgrade writes the upgrade_state row as the upgrade's entry does:
// an upgrade to upgradeNewModel is in progress.
func enterUpgrade(t *testing.T, s *store.Store) {
	t.Helper()
	testkit.SeedUpgradeStateFor(t, s.DB(), upgradeNewModel, 0, 1)
}

// flipUpgrade runs the upgrade's flip: upgradeNewModel becomes active
// and the row is cleared, in one transaction.
func flipUpgrade(t *testing.T, s *store.Store) {
	t.Helper()
	if err := upgrade.Flip(context.Background(), s.DB(), upgradeOldModel, upgradeNewModel); err != nil {
		t.Fatalf("upgrade.Flip: %v", err)
	}
}

// cancelUpgrade cancels the upgrade, as serve does when model_config.yaml
// names the active model again: the row is cleared and the old model
// stays active.
func cancelUpgrade(t *testing.T, s *store.Store) {
	t.Helper()
	if _, err := upgrade.CancelPendingUpgrade(context.Background(), s, availability.NewUpgradeStateWriter(s.DB())); err != nil {
		t.Fatalf("upgrade.CancelPendingUpgrade: %v", err)
	}
}

// windowConv is conversation conv, in its own scope and with its own IDs:
// two messages by alternating authors a borderline gap apart, so the
// chunk worker asks its chunker about the one boundary.
func windowConv(conv int) []testkit.ChunkMsgSpec {
	return alternatingConv("", fmt.Sprintf("upgrade-window-conv-%d", conv), 0, int64(10*conv+1), 2)
}

// vectorModelsByEntry maps each "<kind>:<id>" with a vector to the
// models of its vectors.
func vectorModelsByEntry(t *testing.T, s *store.Store) map[string][]string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(), `SELECT row_key, model_id FROM embeddings`)
	if err != nil {
		t.Fatalf("list vectors: %v", err)
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var key, model string
		if err := rows.Scan(&key, &model); err != nil {
			t.Fatalf("scan vector: %v", err)
		}
		entry := strings.TrimSuffix(key, ":"+model)
		out[entry] = append(out[entry], model)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("vectors: %v", err)
	}
	return out
}

// tableIDs lists the IDs of every row of table (items or chunks).
func tableIDs(t *testing.T, s *store.Store, table string) []int64 {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(), `SELECT id FROM `+table+` ORDER BY id`)
	if err != nil {
		t.Fatalf("list %s: %v", table, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan %s id: %v", table, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s ids: %v", table, err)
	}
	return out
}

// windowEmbedder wraps the fake embedder: it counts every Embed and
// EmbedOne call, and runs the hook setDuring arms inside the next call,
// before answering it: the upgrade moving on while an attempt waits on
// its embedder.
type windowEmbedder struct {
	core.Embedder
	mu     sync.Mutex
	n      int
	during func()
}

func (e *windowEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	e.call()
	return e.Embedder.Embed(ctx, texts)
}

func (e *windowEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	e.call()
	return e.Embedder.EmbedOne(ctx, text)
}

func (e *windowEmbedder) call() {
	e.mu.Lock()
	e.n++
	during := e.during
	e.during = nil
	e.mu.Unlock()
	if during != nil {
		during()
	}
}

func (e *windowEmbedder) setDuring(f func()) {
	e.mu.Lock()
	e.during = f
	e.mu.Unlock()
}

func (e *windowEmbedder) calls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.n
}

// parkedEmbedder is the upgrade's embedder: its first Embed call closes
// entered and waits for open (or its context), so the test acts inside
// the upgrade window, after the entry has written its row and before the
// re-embed writes anything.
type parkedEmbedder struct {
	upgrade.Embedder
	entered, release chan struct{}
	enterOnce        sync.Once
	releaseOnce      sync.Once
}

func (p *parkedEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	first := false
	p.enterOnce.Do(func() {
		first = true
		close(p.entered)
	})
	if first {
		select {
		case <-p.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return p.Embedder.Embed(ctx, texts)
}

// open releases the parked call; safe to call more than once.
func (p *parkedEmbedder) open() { p.releaseOnce.Do(func() { close(p.release) }) }
