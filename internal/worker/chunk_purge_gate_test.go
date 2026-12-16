// Scope: purge/worker interleavings, including B1's 33-chunk replenishment
// trace and a total embedder outage. Manual clocks control retries and polls;
// condition waits have only a hang backstop. No real backend or served process.
package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// prepareWorkerPurge captures two conversations and records a listing keeping
// only the second. The returned closure fixes the purge at a chosen boundary.
func prepareWorkerPurge(t *testing.T, h *chunkHarness, clk *fakeClock) func() {
	t.Helper()
	h.store.SetClock(clk.Now)
	h.store.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		clk.advance(d)
		return ctx.Err()
	})
	testkit.RecordTopicTx(t, h.store)
	for _, scope := range []string{testkit.ChunkFixtureScope, testkit.ChunkFixtureScopeAlt} {
		if err := h.store.UpsertConversation(h.ctx, store.ConversationDescriptor{
			Instance: testkit.ChunkFixtureSource, NativeID: scope, Kind: testkit.ChunkConnectorKind,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.store.EnsureConnectorPurge(h.ctx, testkit.ChunkFixtureSource); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SyncIncludedConversations(h.ctx, testkit.ChunkFixtureSource, []store.ConversationDescriptor{{
		Instance: testkit.ChunkFixtureSource, NativeID: testkit.ChunkFixtureScopeAlt, Kind: testkit.ChunkConnectorKind,
	}}); err != nil {
		t.Fatal(err)
	}
	return func() {
		p, err := h.store.FixConnectorPurge(h.ctx, testkit.ChunkFixtureSource,
			[]string{testkit.ChunkFixtureSource + ":" + testkit.ChunkFixtureScopeAlt}, clk.Now())
		if err != nil || p.State != store.ConnectorPurgeStateRunning || p.ConversationCount != 1 {
			t.Fatalf("fix purge = %+v, %v; want running with one conversation", p, err)
		}
	}
}

func purgeWorkerCount(t *testing.T, h *chunkHarness, query string, args ...any) int {
	t.Helper()
	var n int
	if err := h.store.DB().QueryRowContext(h.ctx, query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestChunkWorker_PurgeGate_33Chunks(t *testing.T) {
	for _, outage := range []bool{false, true} {
		name := "last_span_always_fails"
		if outage {
			name = "every_embed_call_fails"
		}
		t.Run(name, func(t *testing.T) {
			h := newChunkHarness(t)
			h.ctx = t.Context()
			clk := newFakeClock()
			fix := prepareWorkerPurge(t, h, clk)
			// 33 stored spans plus one uncovered span that never embeds.
			// Before the gate, every attempt rebuilds the 32 deleted spans,
			// then fails on the uncovered tail; the next batch starts at 33.
			const stored = 33
			var specs []testkit.ChunkMsgSpec
			for i := 0; i <= stored; i++ {
				texts := []string{testkit.ChunkTextA, testkit.ChunkTextB}
				if i == stored {
					texts = []string{testkit.ChunkTextC, testkit.ChunkTextD}
				}
				specs = append(specs, sameAuthorSpecs(time.Duration(i)*2*time.Hour, texts...)...)
			}
			items := h.seedChunkSequence(specs)
			vec := testkit.TopicStoreVector(1)
			for i := range stored {
				a, b := items[2*i], items[2*i+1]
				_, skipped, err := h.store.WriteChunk(h.ctx, store.ChunkWrite{
					Source: a.Source, Scope: a.Scope, ConstituentItemIDs: []int64{a.ID, b.ID},
					ConstituentTexts: []string{a.Text, b.Text}, ConstituentMetadata: []string{a.MetadataJSON, b.MetadataJSON},
					ChunkText: a.Text + "\n" + b.Text, TSStart: a.Timestamp, TSEnd: b.Timestamp,
					ModelID: fake.ModelID, Vector: vec,
				})
				if err != nil || skipped {
					t.Fatalf("seed chunk: skipped=%v, %v", skipped, err)
				}
			}
			fix()
			emb := &slowEmbedder{Embedder: h.emb, clock: clk, fail: func(text string) error {
				if outage || strings.Contains(text, testkit.ChunkTextC) {
					return errors.New("embedding unavailable") // non-rejection: retry forever
				}
				return nil
			}}
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk})
			// An operation bound, not a scheduling timeout: one chunk-only
			// batch, three item batches (68 items at <=32), and a tail batch.
			const maxBatches = 5
			done, replenishments, deletedItems, failures := false, 0, 0, 0
			for batchNo := 1; batchNo <= maxBatches; batchNo++ {
				beforeChunks := h.countChunks()
				beforeItems := purgeWorkerCount(t, h, `SELECT COUNT(*) FROM items`)
				batch, err := h.store.RunConnectorPurgeBatch(h.ctx, testkit.ChunkFixtureSource)
				if err != nil || !batch.Tx.Committed {
					t.Fatalf("batch %d = %+v, %v", batchNo, batch, err)
				}
				afterChunks := h.countChunks()
				afterItems := purgeWorkerCount(t, h, `SELECT COUNT(*) FROM items`)
				deletedItems += beforeItems - afterItems
				if batchNo == 1 && (beforeChunks != 33 || afterChunks != 1 || afterItems != len(items)) {
					t.Fatalf("first batch: chunks %d -> %d, items %d -> %d; want exactly 32 chunks and zero items deleted",
						beforeChunks, afterChunks, beforeItems, afterItems)
				}
				stats := drainClaims(t, h.ctx, w, 1)
				failures += stats.Failed
				rebuilt := h.countChunks() - afterChunks
				replenishments += rebuilt
				t.Logf("batch %d: chunks %d -> %d -> %d; items %d -> %d; rebuilt=%d; embed calls=%d",
					batchNo, beforeChunks, afterChunks, h.countChunks(), beforeItems, afterItems, rebuilt, emb.calls())
				if !batch.Remaining {
					p, err := h.store.CompleteConnectorPurge(h.ctx, testkit.ChunkFixtureSource, clk.Now())
					if err != nil || p.State != store.ConnectorPurgeStateDone {
						t.Fatalf("complete = %+v, %v", p, err)
					}
					done = true
					break
				}
				clk.advance(policyBackoff)
			}
			if !done {
				t.Fatalf("purge did not finish in %d batches: rebuilt=%d, deleted items=%d, chunks=%d, embed calls=%d",
					maxBatches, replenishments, deletedItems, h.countChunks(), emb.calls())
			}
			if emb.calls() != 0 || replenishments != 0 || failures != 0 {
				t.Errorf("running-purge work: embed calls=%d, rebuilt chunks=%d, failures=%d; want all zero", emb.calls(), replenishments, failures)
			}
			for _, table := range []string{"items", "chunks", "embeddings", "search_fts", "connector_purge_conversations"} {
				if n := purgeWorkerCount(t, h, "SELECT COUNT(*) FROM "+table); n != 0 {
					t.Errorf("%s has %d rows after purge", table, n)
				}
			}
			if stats := drainToEnd(t, w); stats.Failed != 0 {
				t.Fatalf("missing-item drain: %+v", stats)
			}
			if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Done: len(items)}) {
				t.Fatalf("queue after deletion = %+v", got)
			}
		})
	}
}

func TestWorkers_PurgeGate_InFlightDefersAndOtherConversationDrains(t *testing.T) {
	for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		t.Run(string(kind), func(t *testing.T) {
			h := newChunkHarness(t)
			h.ctx = t.Context()
			fix := prepareWorkerPurge(t, h, newFakeClock())
			specs := append(sameAuthorSpecs(0, testkit.ChunkTextA, testkit.ChunkTextB), laterConversation(0)...)
			items := h.seedChunkSequence(specs, kind)
			emb := &raceEmbedder{Embedder: h.emb, on: items[0].Text, during: fix}
			clk := newFakeClock() // stays fixed, independently of purge spacing
			var log bytes.Buffer
			var w interface {
				DrainN(context.Context, int) (worker.Stats, error)
				Drain(context.Context) (worker.Stats, error)
			}
			if kind == coretype.PendingChunk {
				w = newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
			} else {
				var err error
				w, err = worker.New(worker.Options{Store: h.store, Embedder: emb, Clock: clk,
					BaseBackoff: policyBackoff, MaxBackoff: policyBackoff})
				if err != nil {
					t.Fatal(err)
				}
			}
			if stats := drainClaims(t, h.ctx, w, 1); stats != (worker.Stats{}) {
				t.Fatalf("in-flight gated attempt = %+v; want deferred without failure", stats)
			}
			if texts, fired := emb.embedded(); !fired || len(texts) != 1 {
				t.Fatalf("fix during embed: fired=%v, calls=%d", fired, len(texts))
			}
			for _, table := range []string{"chunks", "embeddings"} {
				if n := purgeWorkerCount(t, h, "SELECT COUNT(*) FROM "+table); n != 0 {
					t.Fatalf("in-flight write left %d %s rows", n, table)
				}
			}
			if got := pendingCounts(t, h.ctx, h.store, kind); got != (store.PendingCounts{Pending: len(items)}) {
				t.Fatalf("deferred queue = %+v", got)
			}
			// The next poll encounters the other purging row and yields;
			// only the following poll reaches the retained conversation.
			if stats := drainToEnd(t, w); stats != (worker.Stats{}) {
				t.Fatalf("second purging row = %+v; want one zero-failure deferral", stats)
			}
			if texts, _ := emb.embedded(); len(texts) != 1 {
				t.Fatalf("purging poll reached embedder: calls=%d; want only the original in-flight call", len(texts))
			}
			if stats := drainToEnd(t, w); stats != (worker.Stats{Processed: 2}) {
				t.Fatalf("retained conversation drain = %+v; want two rows done", stats)
			}
			texts, _ := emb.embedded()
			wantCalls := 2 // failed in-flight chunk write, then retained span
			if kind == coretype.PendingEmbed {
				wantCalls = 3 // failed in-flight item write, then two retained items
			}
			if len(texts) != wantCalls {
				t.Fatalf("embed calls=%d; want %d (purging jobs defer before embedding)", len(texts), wantCalls)
			}
			if got := pendingCounts(t, h.ctx, h.store, kind); got != (store.PendingCounts{Pending: 2, Done: 2}) {
				t.Fatalf("running purge queue = %+v", got)
			}
			batch, err := h.store.RunConnectorPurgeBatch(h.ctx, testkit.ChunkFixtureSource)
			if err != nil || batch.Remaining {
				t.Fatalf("purge = %+v, %v", batch, err)
			}
			if _, err := h.store.CompleteConnectorPurge(h.ctx, testkit.ChunkFixtureSource, clk.Now()); err != nil {
				t.Fatal(err)
			}
			// No worker-clock advance: a bumped backoff would leave the
			// raced row pending, even though its target is now missing.
			if stats := drainToEnd(t, w); stats != (worker.Stats{Processed: 2}) {
				t.Fatalf("missing-target drain at unchanged time = %+v; want two done, no backoff", stats)
			}
			if got := pendingCounts(t, h.ctx, h.store, kind); got != (store.PendingCounts{Done: len(items)}) {
				t.Fatalf("final queue = %+v", got)
			}
			if after, _ := emb.embedded(); len(after) != wantCalls {
				t.Fatalf("missing targets reached embedder: calls=%d, want %d", len(after), wantCalls)
			}
			if log.Len() != 0 {
				t.Fatalf("purge deferral logged a retry/failure: %s", log.String())
			}
		})
	}
}

// Audit committed queue transitions while the existing controllable clock
// holds the background worker asleep. Counts and order, not elapsed time,
// prove a long purging prefix costs one claimed/deferred job per poll.
func TestWorkers_PurgeGate_OneDeferralPerPoll(t *testing.T) {
	for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		t.Run(string(kind), func(t *testing.T) {
			h := newChunkHarness(t)
			h.ctx = t.Context()
			fix := prepareWorkerPurge(t, h, newFakeClock())
			var items []coretype.Item
			for _, input := range testkit.BuildChunkSequence(append(
				sameAuthorSpecs(0, testkit.ChunkTextA, testkit.ChunkTextB), laterConversation(0)...)) {
				input.ID = 0
				it, err := h.store.InsertItem(h.ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				items = append(items, it)
			}
			fix()
			enqueue := func(it coretype.Item) {
				t.Helper()
				payload, err := json.Marshal(map[string]string{"source": it.Source, "external_id": it.ExternalID})
				if err != nil {
					t.Fatal(err)
				}
				if err := h.store.EnqueuePending(h.ctx, store.PendingWork{
					Kind: kind, PayloadJSON: string(payload), EnqueuedAt: items[0].Timestamp,
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Longer than the workers' capped 256-entry retry exclusions.
			const prefix = 257
			for range prefix {
				enqueue(items[0])
			}
			enqueue(items[2])
			enqueue(items[1]) // another purging job separates the retained jobs
			enqueue(items[3])
			rows, err := h.store.DB().QueryContext(h.ctx,
				`SELECT id FROM pending_work WHERE kind = ? ORDER BY enqueued_at, id`, kind)
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
			if len(ids) != prefix+3 {
				t.Fatalf("queue has %d jobs; want %d", len(ids), prefix+3)
			}
			for _, stmt := range []string{
				`CREATE TABLE purge_gate_queue_events (job_id INTEGER, status TEXT)`,
				`CREATE TRIGGER purge_gate_queue_event AFTER UPDATE OF status ON pending_work
				 WHEN OLD.status <> NEW.status BEGIN
				 INSERT INTO purge_gate_queue_events VALUES (NEW.id, NEW.status); END`,
			} {
				if _, err := h.store.DB().ExecContext(h.ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			clk := &tcwClock{now: items[0].Timestamp, waiters: make(map[*tcwWaiter]struct{})}
			emb := &raceEmbedder{Embedder: h.emb, on: items[0].Text, during: func() {
				t.Error("purging conversation reached the embedder")
			}}
			log := &tcwLog{}
			var w interface {
				Start(context.Context) error
				Stop(context.Context) error
			}
			const poll = worker.DefaultPollInterval
			if kind == coretype.PendingChunk {
				w = newPolicyChunkWorker(t, h, worker.ChunkOptions{
					Embedder: emb, Clock: clk, Log: log, PoolSize: 1, PollInterval: poll,
				})
			} else {
				w, err = worker.New(worker.Options{
					Store: h.store, Embedder: emb, Clock: clk, Gate: h.gate, PoolSize: 1, PollInterval: poll,
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(h.ctx)
			t.Cleanup(func() {
				cancel()
				stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Minute)
				defer stopCancel()
				if err := w.Stop(stopCtx); err != nil {
					t.Errorf("Stop: %v", err)
				}
			})
			if err := w.Start(ctx); err != nil {
				t.Fatal(err)
			}
			type event struct {
				id     int64
				status string
			}
			var cursor int64
			checkPoll := func(number int, want []event, wantTexts []string, wantDone int) {
				t.Helper()
				testkit.WaitTopicCondition(t, "worker waiting after this poll", func() (bool, string) {
					sleeps, sleeping := clk.Sleeps(), clk.Sleeping()
					return len(sleeps) >= number && sleeping == 1, fmt.Sprintf("%d sleeps, %d waits open", len(sleeps), sleeping)
				})
				sleeps := clk.Sleeps()
				if len(sleeps) != number || sleeps[number-1] != poll {
					t.Fatalf("poll %d sleeps = %v; want exactly one PollInterval per yield", number, sleeps)
				}
				rows, err := h.store.DB().QueryContext(h.ctx,
					`SELECT rowid, job_id, status FROM purge_gate_queue_events WHERE rowid > ? ORDER BY rowid`, cursor)
				if err != nil {
					t.Fatal(err)
				}
				var got []event
				for rows.Next() {
					var e event
					if err := rows.Scan(&cursor, &e.id, &e.status); err != nil {
						t.Fatal(err)
					}
					got = append(got, e)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				rows.Close()
				if !slices.Equal(got, want) {
					t.Fatalf("poll %d queue transitions = %v; want %v", number, got, want)
				}
				if texts, _ := emb.embedded(); !slices.Equal(texts, wantTexts) {
					t.Fatalf("poll %d embeds = %q; want retained work only %q", number, texts, wantTexts)
				}
				if got := pendingCounts(t, h.ctx, h.store, kind); got != (store.PendingCounts{Pending: len(ids) - wantDone, Done: wantDone}) {
					t.Fatalf("poll %d queue = %+v; want %d done, all others pending", number, got, wantDone)
				}
			}
			for i := range prefix {
				checkPoll(i+1, []event{{ids[i], "in_progress"}, {ids[i], "pending"}}, nil, 0)
				clk.Advance(poll)
			}
			wantTexts := []string{items[2].Text}
			if kind == coretype.PendingChunk {
				wantTexts[0] += "\n" + items[3].Text
			}
			checkPoll(prefix+1, []event{
				{ids[prefix], "in_progress"}, {ids[prefix], "done"},
				{ids[prefix+1], "in_progress"}, {ids[prefix+1], "pending"},
			}, wantTexts, 1)
			clk.Advance(poll)
			if kind == coretype.PendingEmbed {
				wantTexts = append(wantTexts, items[3].Text)
			}
			checkPoll(prefix+2, []event{
				{ids[prefix+2], "in_progress"}, {ids[prefix+2], "done"},
				{ids[0], "in_progress"}, {ids[0], "pending"},
			}, wantTexts, 2)
			if lines := log.Lines(); len(lines) != 0 {
				t.Fatalf("purge deferral logged failures/retries: %v", lines)
			}
		})
	}
}
