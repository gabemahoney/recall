// The embed and chunk workers when an item is edited or deleted while an
// attempt waits on its embedder: after the worker read the
// item's text, or the texts of a span's items, and before its write. The
// store skips such a write (store.WriteEmbedding, store.WriteChunk,
// pinned in internal/store/write_text_check_test.go), and:
//
//   - the embed worker completes the row, as no failure: nothing failed
//     and no backoff. A deleted item is left with no vector, and an
//     edited one with none until the edit's own re-embed row writes a
//     vector of its new text, its only one.
//   - the chunk worker sends the row back in place, as no failure:
//     nothing failed, no backoff, nothing logged, and the same drain
//     derives the conversation again from the stored items. The chunk
//     then holds the edited text, or the survivors of a delete (also when
//     the row is the conversation's only one); a chunk the attempt wrote
//     before the skip stays as it was; and with a chunker (Resolver) the
//     verdicts the attempt was given serve the next attempt for the
//     unchanged boundaries, while a boundary of the edited item is asked
//     about again.
//
// The chunk worker meets a thread regroup the same way: a late
// root re-keyed by its first reply, or a root stored after its replies,
// while it waits on its embedder, or (the root) just after it read the
// conversation's items. The store skips the chunk (pinned in
// write_text_check_test.go), the row goes back in place as above, and the
// conversation is chunked by its threads as they are now: the root with
// its replies, the items outside the thread apart.
//
// A Cutover Purge during an attempt also removes its earlier committed
// chunk and rejects its late write. Old item/chunk work drains as missing,
// while retained conversations still get their chunks and vectors.
//
// Every test drives the worker synchronously with Drain, under a
// one-minute context as the backstop against a drain that never ends,
// on a fake clock that never moves, so a row put in backoff would stay
// unclaimed. The embedder fake names each text by its vector, so every
// stored vector says which text it was embedded from.
package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// raceEmbedder embeds each text as a vector that names it: a 1 at the
// coordinate given to the text the first time it is embedded (textOf
// reads it back). The first call that embeds a text containing on runs
// during, once, before it answers: an edit or a delete landing while the
// attempt waits on its embedder, after it read the texts. Probe is the
// wrapped embedder's.
type raceEmbedder struct {
	core.Embedder
	on     string
	during func()

	mu     sync.Mutex
	coords map[string]int
	texts  []string // every text embedded, in call order
	fired  bool
}

func (e *raceEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i] = e.vector(text)
	}
	e.fire(texts)
	return out, nil
}

func (e *raceEmbedder) EmbedOne(_ context.Context, text string) ([]float32, error) {
	v := e.vector(text)
	e.fire([]string{text})
	return v, nil
}

// vector records text and returns the vector that names it.
func (e *raceEmbedder) vector(text string) []float32 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.coords == nil {
		e.coords = map[string]int{}
	}
	c, ok := e.coords[text]
	if !ok {
		c = len(e.coords)
		e.coords[text] = c
	}
	e.texts = append(e.texts, text)
	v := make([]float32, store.EmbeddingDim)
	v[c] = 1
	return v
}

// fire runs during when one of texts contains on and it has not run.
func (e *raceEmbedder) fire(texts []string) {
	e.mu.Lock()
	run := !e.fired && slices.ContainsFunc(texts, func(s string) bool { return strings.Contains(s, e.on) })
	if run {
		e.fired = true
	}
	e.mu.Unlock()
	if run {
		e.during()
	}
}

// textOf is the text v was embedded from, or "?" for a vector this
// embedder did not make.
func (e *raceEmbedder) textOf(v []float32) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	c := slices.Index(v, 1)
	for text, at := range e.coords {
		if at == c {
			return text
		}
	}
	return "?"
}

// embedded returns every text embedded, in call order, and whether
// during ran.
func (e *raceEmbedder) embedded() ([]string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.texts), e.fired
}

// vectorTexts maps each "<kind>:<id>" with a vector to the texts its
// vectors were embedded from, one per vector.
func (e *raceEmbedder) vectorTexts(t *testing.T, s *store.Store) map[string][]string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(), `SELECT row_key, model_id, vec_to_json(embedding) FROM embeddings`)
	if err != nil {
		t.Fatalf("list vectors: %v", err)
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var key, model, raw string
		if err := rows.Scan(&key, &model, &raw); err != nil {
			t.Fatalf("scan vector: %v", err)
		}
		var v []float32
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			t.Fatalf("decode vector %q: %v", key, err)
		}
		entry := strings.TrimSuffix(key, ":"+model)
		out[entry] = append(out[entry], e.textOf(v))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("vectors: %v", err)
	}
	return out
}

// entryKey is the vectorTexts key of an entry.
func entryKey(kind store.EmbeddingKind, id int64) string {
	return fmt.Sprintf("%s:%d", kind, id)
}

// drainToEnd runs w.Drain under a one-minute context and fails the test
// when it errs or does not end by then.
func drainToEnd(t *testing.T, w interface {
	Drain(context.Context) (worker.Stats, error)
}) worker.Stats {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	stats, err := w.Drain(ctx)
	if err != nil {
		t.Fatalf("Drain = %+v, %v; want it to end with no error (a drain that keeps going round ends at the one-minute backstop)", stats, err)
	}
	return stats
}

// TestEmbedWorker_ItemChangedDuringEmbed_NoStaleOrOrphanVector covers an
// item edited or deleted while the embed worker waits on its embedder for
// the item's text. The store skips the vector, and the worker completes
// the row as processed, nothing failed: the item is left as the edit or
// delete left it, with no vector, so a deleted item gets no orphan vector
// under the active model and an edited one no vector of its old text.
// The same drain goes on to a bystander item and, after an edit, to the
// edit's own re-embed row, whose vector of the new text is then the
// item's only one.
func TestEmbedWorker_ItemChangedDuringEmbed_NoStaleOrOrphanVector(t *testing.T) {
	const (
		oldText = "ug1 race item before the change"
		newText = "ug1 race item after an edit"
		byText  = "ug1 race bystander"
	)
	cases := []struct {
		name   string
		change func(s *store.Store, id int64) error
		final  []string // the texts of the item's vectors after the drain
		rows   int      // embed rows in all: the item's, the bystander's and an edit's
	}{
		{"deleted", func(s *store.Store, id int64) error {
			return s.PropagateDelete(context.Background(), store.DeletePropagation{ItemID: id})
		}, nil, 2},
		{"edited", func(s *store.Store, id int64) error {
			return s.PropagateEdit(context.Background(), store.EditPropagation{ItemID: id, NewText: newText})
		}, []string{newText}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			it := h.seedItem("ug1-race-item", oldText)
			by := h.seedItem("ug1-race-bystander", byText)
			emb := &raceEmbedder{Embedder: h.emb, on: oldText}
			emb.during = func() {
				if err := tc.change(h.store, it.ID); err != nil {
					t.Errorf("%s the item during its embed: %v", tc.name, err)
				}
			}
			w, err := worker.New(worker.Options{
				Store: h.store, Embedder: emb, Clock: h.clock,
				BaseBackoff: policyBackoff, MaxBackoff: policyBackoff,
			})
			if err != nil {
				t.Fatalf("worker.New: %v", err)
			}

			// The item's row is claimed first (it was enqueued first).
			first, err := w.DrainN(context.Background(), 1)
			if err != nil || first != (worker.Stats{Processed: 1}) {
				t.Fatalf("first attempt = %+v, %v; want {Processed:1}: the skipped write completes the row", first, err)
			}
			if _, fired := emb.embedded(); !fired {
				t.Fatalf("premise: the %s never landed during the item's embed", tc.name)
			}
			if got := emb.vectorTexts(t, h.store)[entryKey(store.EmbeddingKindItem, it.ID)]; len(got) != 0 {
				t.Errorf("after the first attempt the item has vectors of %q; want none, as the %s left it", got, tc.name)
			}

			rest := drainToEnd(t, w)
			if want := (worker.Stats{Processed: tc.rows - 1}); rest != want {
				t.Errorf("rest of the drain = %+v; want %+v", rest, want)
			}
			if c := h.counts(coretype.PendingEmbed); c != (store.PendingCounts{Done: tc.rows}) {
				t.Errorf("embed queue = %+v; want all %d rows done, none failed", c, tc.rows)
			}
			want := map[string][]string{entryKey(store.EmbeddingKindItem, by.ID): {byText}}
			if tc.final != nil {
				want[entryKey(store.EmbeddingKindItem, it.ID)] = tc.final
			}
			if got := emb.vectorTexts(t, h.store); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("vectors by entry, as the texts they were embedded from = %v; want %v", got, want)
			}
		})
	}
}

// sameAuthorSpecs is a run of one author's messages two minutes apart,
// the first at offset at, with texts in order: one tier-1 span, with no
// boundary for a chunker to resolve.
func sameAuthorSpecs(at time.Duration, texts ...string) []testkit.ChunkMsgSpec {
	out := make([]testkit.ChunkMsgSpec, len(texts))
	for i, text := range texts {
		out[i] = testkit.ChunkMsgSpec{
			Author: testkit.ChunkAuthorGamma, Text: text,
			OffsetFromBase: at + time.Duration(i)*2*time.Minute,
		}
	}
	return out
}

// raceChunk is a chunk expected at the end: its items, by index, and
// its texts, joined into its chunk text.
type raceChunk struct {
	items []int
	texts []string
}

// TestChunkWorker_ItemChangedDuringEmbed_SpanDerivedAgain covers an item
// edited or deleted while the chunk worker waits on its embedder for a
// span's chunk text. The store skips the chunk, and the worker sends the
// row back in place; the same drain derives the conversation again and
// writes the chunk of the items as they are now. Every row, an edit's own
// included, is done and nothing failed or was logged; each chunk has one
// vector, of its own chunk text, and one summary job, so nothing was
// written twice; and the embedder got the skipped span's text once more
// than the chunks written, the one attempt sent back.
//
//   - edited / deleted: one span of three items, the middle one changed.
//   - deleted, the conversation's only row: the attempt sent back writes
//     the survivors' chunk itself. Completing the row instead would leave
//     them unchunked, since a delete re-chunks only for the chunks it
//     dissolves.
//   - a chunk written before the skip: two spans, an item of the second
//     changed during its embed; the first span's chunk, written by the
//     same attempt before the skip, stays as it was.
func TestChunkWorker_ItemChangedDuringEmbed_SpanDerivedAgain(t *testing.T) {
	const gap = 2 * time.Hour // past ChunkTimeGapThreshold: a confident boundary
	a, b, c, d, e := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC, testkit.ChunkTextD, testkit.ChunkTextE
	edited := testkit.ChunkTextG
	edit := func(s *store.Store, id int64) error {
		return s.PropagateEdit(context.Background(), store.EditPropagation{ItemID: id, NewText: edited})
	}
	del := func(s *store.Store, id int64) error {
		return s.PropagateDelete(context.Background(), store.DeletePropagation{ItemID: id})
	}
	cases := []struct {
		name    string
		specs   []testkit.ChunkMsgSpec
		oneRow  bool // only the last message has a pending row
		changed int  // the item changed while its span's chunk text is embedded
		change  func(s *store.Store, id int64) error
		want    []raceChunk
		rows    int // pending chunk rows in all, an edit's included
	}{
		{name: "edited", specs: sameAuthorSpecs(0, a, b, c), changed: 1, change: edit,
			want: []raceChunk{{[]int{0, 1, 2}, []string{a, edited, c}}}, rows: 4},
		{name: "deleted", specs: sameAuthorSpecs(0, a, b, c), changed: 1, change: del,
			want: []raceChunk{{[]int{0, 2}, []string{a, c}}}, rows: 3},
		{name: "deleted, the conversation's only row", specs: sameAuthorSpecs(0, a, b, c), oneRow: true, changed: 1, change: del,
			want: []raceChunk{{[]int{0, 2}, []string{a, c}}}, rows: 1},
		{name: "edited after a chunk written before the skip",
			specs: append(sameAuthorSpecs(0, a, b), sameAuthorSpecs(gap, c, d, e)...), changed: 3, change: edit,
			want: []raceChunk{{[]int{0, 1}, []string{a, b}}, {[]int{2, 3, 4}, []string{c, edited, e}}}, rows: 6},
		{name: "deleted after a chunk written before the skip",
			specs: append(sameAuthorSpecs(0, a, b), sameAuthorSpecs(gap, c, d, e)...), changed: 3, change: del,
			want: []raceChunk{{[]int{0, 1}, []string{a, b}}, {[]int{2, 4}, []string{c, e}}}, rows: 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newChunkHarness(t)
			items := h.seedChunkSequence(tc.specs)
			if tc.oneRow {
				if _, err := h.store.DB().ExecContext(h.ctx,
					`DELETE FROM pending_work WHERE kind = 'chunk' AND id <> (SELECT MAX(id) FROM pending_work WHERE kind = 'chunk')`); err != nil {
					t.Fatalf("delete the older pending rows: %v", err)
				}
			}
			target := items[tc.changed]
			emb := &raceEmbedder{Embedder: h.emb, on: target.Text}
			emb.during = func() {
				if err := tc.change(h.store, target.ID); err != nil {
					t.Errorf("change item %d during its span's embed: %v", target.ID, err)
				}
			}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: newFakeClock(), Log: &log})

			stats := drainToEnd(t, w)

			if texts, fired := emb.embedded(); !fired {
				t.Fatalf("premise: the change never landed during a span's embed; embedded %q", texts)
			}
			assertDerivedAgain(t, h, emb, stats, &log, items, tc.want, tc.rows)
		})
	}
}

// assertDerivedAgain checks the end of a drain in which the store
// skipped one chunk and its attempt was sent back: nothing failed or
// was logged; every one of the rows chunk rows is done; the chunks of
// the fixture conversation are want, of items by index, each holding
// its texts as they are now, with one vector, of its chunk text, and
// one summary job, so nothing was written twice; and the embedder got
// one text more than the chunks written, the skipped span's.
func assertDerivedAgain(t *testing.T, h *chunkHarness, emb *raceEmbedder, stats worker.Stats, log *bytes.Buffer, items []coretype.Item, want []raceChunk, rows int) {
	t.Helper()
	if stats.Failed != 0 {
		t.Errorf("drain = %+v; want nothing failed", stats)
	}
	if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Done: rows}) {
		t.Errorf("chunk queue = %+v; want all %d rows done, none failed", got, rows)
	}
	var wantIDs [][]int64
	var wantTexts []string
	for _, ch := range want {
		var ids []int64
		for _, i := range ch.items {
			ids = append(ids, items[i].ID)
		}
		wantIDs = append(wantIDs, ids)
		wantTexts = append(wantTexts, strings.Join(ch.texts, "\n"))
	}
	assertScopeChunks(t, h, testkit.ChunkFixtureScope, wantIDs)
	chunks := h.listChunks()
	vectors := emb.vectorTexts(t, h.store)
	for i, ch := range chunks {
		if ch.ChunkText != wantTexts[i] {
			t.Errorf("chunk %d text = %q; want %q, of the items as they are now", ch.ID, ch.ChunkText, wantTexts[i])
		}
		if got := vectors[entryKey(store.EmbeddingKindChunk, ch.ID)]; !slices.Equal(got, []string{ch.ChunkText}) {
			t.Errorf("chunk %d has vectors of %q; want one, of its chunk text", ch.ID, got)
		}
	}
	chunkVectors := 0
	for key := range vectors {
		if strings.HasPrefix(key, string(store.EmbeddingKindChunk)+":") {
			chunkVectors++
		}
	}
	summaries := pendingCounts(t, h.ctx, h.store, coretype.PendingSummary)
	if chunkVectors != len(chunks) || summaries.Pending != len(chunks) {
		t.Errorf("chunk vectors = %d, summary jobs = %+v; want %d each (nothing written twice, no vector of a skipped chunk)",
			chunkVectors, summaries, len(chunks))
	}
	texts, _ := emb.embedded()
	if want := len(chunks) + 1; len(texts) != want {
		t.Errorf("embedder calls = %d (%q); want %d: each chunk once, and the skipped span's text once", len(texts), texts, want)
	}
	if log.Len() != 0 {
		t.Errorf("worker log:\n%s\nwant nothing logged (a skipped chunk is not a failure)", log.String())
	}
}

// TestChunkWorker_ConnectorPurgeDuringEmbed_NoResurrection holds the second
// span's embed after this same attempt committed its first span. The purge
// removes both spans' items before the second write; inspect that late write
// before any further worker or purge call can hide an orphan. All workers
// then drain on a fixed clock, so a failed/backed-off row cannot look done.
func TestChunkWorker_ConnectorPurgeDuringEmbed_NoResurrection(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	h := newChunkHarness(t)
	recs := testkit.RecordTopicTx(t, h.store)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	h.ctx = ctx

	const gap = 2 * time.Hour // separates the doomed conversation's two spans
	specs := append(sameAuthorSpecs(0, testkit.ChunkTextA, testkit.ChunkTextB),
		sameAuthorSpecs(gap, testkit.ChunkTextC, testkit.ChunkTextD)...)
	for _, peer := range []struct{ source, scope string }{
		{testkit.ChunkFixtureSource, testkit.ChunkFixtureScopeAlt},
		{testkit.ChunkFixtureSourceAlt, testkit.ChunkFixtureScope},
	} {
		for _, spec := range sameAuthorSpecs(2*gap, testkit.ChunkTextE, testkit.ChunkTextF) {
			spec.Source, spec.Scope = peer.source, peer.scope
			specs = append(specs, spec)
		}
	}
	for i := range specs {
		specs[i].Connector = true
	}
	items := h.seedChunkSequence(specs, coretype.PendingChunk, coretype.PendingEmbed)
	doomed, retained := items[:4], items[4:]
	for _, it := range []coretype.Item{doomed[0], retained[0], retained[2]} {
		if err := h.store.UpsertConversation(ctx, store.ConversationDescriptor{
			Instance: it.Source, NativeID: it.Scope, Kind: testkit.ChunkConnectorKind,
		}); err != nil {
			t.Fatalf("UpsertConversation: %v", err)
		}
	}
	count := func(query string, want int, args ...any) {
		t.Helper()
		var got int
		if err := h.store.DB().QueryRowContext(ctx, query, args...).Scan(&got); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if got != want {
			t.Fatalf("%s = %d; want %d", query, got, want)
		}
	}
	emb := &raceEmbedder{Embedder: h.emb, on: doomed[2].Text}
	emb.during = func() {
		assertScopeChunks(t, h, doomed[0].Scope, [][]int64{itemIDs(doomed[:2])})
		chunks := h.listChunks()
		if len(chunks) != 1 {
			t.Fatalf("premise: %d chunks before purge; want the first span only", len(chunks))
		}
		first := chunks[0]
		if got := emb.vectorTexts(t, h.store)[entryKey(store.EmbeddingKindChunk, first.ID)]; !slices.Equal(got, []string{first.ChunkText}) {
			t.Fatalf("premise: first span's vector texts = %q; want %q", got, first.ChunkText)
		}
		count(`SELECT COUNT(*) FROM search_fts WHERE rowid = ? AND kind = 'chunk' AND ref_id = ?`, 1, -first.ID, first.ID)
		if got := pendingCounts(t, ctx, h.store, coretype.PendingSummary); got != (store.PendingCounts{Pending: 1}) {
			t.Fatalf("premise: summary queue = %+v; want the first chunk's pending work", got)
		}
		// Only the lifecycle records are seeded directly; Task r1 owns fixing
		// the set. Items, FTS, chunks, vectors and queues use their real writes.
		if _, err := h.store.DB().ExecContext(ctx,
			`INSERT INTO connector_purges (instance, state, fixed_at, conversation_count) VALUES (?, ?, 1, 1)`,
			doomed[0].Source, "running"); err != nil {
			t.Fatalf("seed running purge: %v", err)
		}
		if _, err := h.store.DB().ExecContext(ctx,
			`INSERT INTO connector_purge_conversations (instance, conversation_ref) VALUES (?, ?)`,
			doomed[0].Source, doomed[0].Source+":"+doomed[0].Scope); err != nil {
			t.Fatalf("seed unfinished conversation: %v", err)
		}
		batch, err := h.store.RunConnectorPurgeBatch(ctx, doomed[0].Source)
		if err != nil || batch.Remaining || !batch.Tx.Committed {
			t.Fatalf("small conversation purge = %+v, %v; want committed and empty unfinished set", batch, err)
		}
		count(`SELECT COUNT(*) FROM items WHERE source = ? AND scope = ?`, 0, doomed[0].Source, doomed[0].Scope)
		count(`SELECT COUNT(*) FROM chunks`, 0)
		count(`SELECT COUNT(*) FROM embeddings`, 0)
	}
	var log bytes.Buffer
	clk := newFakeClock()
	w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Clock: clk, Log: &log})
	first, err := w.DrainN(ctx, 1)
	if err != nil || first != (worker.Stats{}) {
		t.Fatalf("purged attempt = %+v, %v; want the stale write skipped without a failure", first, err)
	}
	if _, fired := emb.embedded(); !fired {
		t.Fatal("premise: purge never ran inside the second span's embed")
	}
	// There is no later purge to repair a resurrected row. Check immediately
	// after WriteChunk returned, including the shared FTS's negative rowids.
	count(`SELECT COUNT(*) FROM chunks`, 0)
	count(`SELECT COUNT(*) FROM embeddings`, 0)
	count(`SELECT COUNT(*) FROM search_fts WHERE kind = 'chunk' OR rowid < 0`, 0)
	count(`SELECT COUNT(*) FROM search_fts`, len(retained))
	count(`SELECT COUNT(*) FROM conversations WHERE ref = ?`, 0, doomed[0].Source+":"+doomed[0].Scope)
	count(`SELECT COUNT(*) FROM connector_purge_conversations`, 0)
	count(`SELECT COUNT(*) FROM connector_purges WHERE state = ? AND conversation_count = 1`, 1, "running")
	if got := pendingCounts(t, ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Pending: len(items)}) {
		t.Fatalf("after stale attempt, chunk queue = %+v; want original rows pending, no new work", got)
	}

	if stats := drainToEnd(t, w); stats != (worker.Stats{Processed: len(items)}) {
		t.Fatalf("chunk drain = %+v; want every original row done, including missing items", stats)
	}
	ew, err := worker.New(worker.Options{
		Store: h.store, Embedder: emb, Clock: clk,
		BaseBackoff: policyBackoff, MaxBackoff: policyBackoff,
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}
	if stats := drainToEnd(t, ew); stats != (worker.Stats{Processed: len(items)}) {
		t.Fatalf("embed drain = %+v; want every original row done, including missing items", stats)
	}
	gen, err := worker.NewLLMSummaryGenerator(h.store, llmfake.New())
	if err != nil {
		t.Fatalf("NewLLMSummaryGenerator: %v", err)
	}
	sw, err := worker.NewSummaryWorker(worker.SummaryOptions{
		Store: h.store, Generator: gen, Clock: clk, Log: &log,
		BaseBackoff: policyBackoff, MaxBackoff: policyBackoff,
	})
	if err != nil {
		t.Fatalf("NewSummaryWorker: %v", err)
	}
	if stats := drainToEnd(t, sw); stats != (worker.Stats{Processed: 3}) {
		t.Fatalf("summary drain = %+v; want the deleted chunk and two retained chunks done", stats)
	}
	for kind, want := range map[coretype.PendingKind]int{
		coretype.PendingChunk: len(items), coretype.PendingEmbed: len(items), coretype.PendingSummary: 3,
	} {
		if got := pendingCounts(t, ctx, h.store, kind); got != (store.PendingCounts{Done: want}) {
			t.Errorf("%s queue = %+v; want all %d rows done, none failed/backed off or added", kind, got, want)
		}
	}
	wantVectors := map[string][]string{}
	for i := 0; i < len(retained); i += 2 {
		pair := retained[i : i+2]
		got, err := h.store.ListItemsChronological(ctx, pair[0].Source, pair[0].Scope)
		if err != nil || !reflect.DeepEqual(got, pair) {
			t.Fatalf("retained conversation items = %+v, %v; want %+v", got, err, pair)
		}
		assertConvChunks(t, h, pair[0].Source, pair[0].Scope, [][]int64{itemIDs(pair)})
		for _, it := range pair {
			wantVectors[entryKey(store.EmbeddingKindItem, it.ID)] = []string{it.Text}
		}
	}
	chunks := h.listChunks()
	if len(chunks) != 2 {
		t.Fatalf("chunks after all drains = %d; want only the two retained conversations", len(chunks))
	}
	for _, ch := range chunks {
		wantVectors[entryKey(store.EmbeddingKindChunk, ch.ID)] = []string{ch.ChunkText}
	}
	if got := emb.vectorTexts(t, h.store); !reflect.DeepEqual(got, wantVectors) {
		t.Errorf("vectors after all drains = %v; want only retained entries %v", got, wantVectors)
	}
	count(`SELECT COUNT(*) FROM items`, len(retained))
	count(`SELECT COUNT(*) FROM search_fts`, len(retained)+len(chunks))
	count(`SELECT COUNT(*) FROM search_fts WHERE
		(kind = 'item' AND rowid = ref_id AND ref_id IN (SELECT id FROM items)) OR
		(kind = 'chunk' AND rowid = -ref_id AND ref_id IN (SELECT id FROM chunks))`, len(retained)+len(chunks))
	if log.Len() != 0 {
		t.Errorf("worker log:\n%s\nwant no failures or retries", log.String())
	}
	if got := recs.Records(); len(got) != 1 || got[0].Kind != store.TopicTxConnectorPurge {
		t.Fatalf("purge records = %+v; want exactly the one observed purge", got)
	}
	testkit.CheckTopicTxUntagged(t, recs.Records())
}

// TestChunkWorker_ItemChangedDuringEmbed_VerdictsServeUnchangedBoundaries
// covers a chunker (Resolver) in an attempt the store's skip sends back.
// Four alternating messages give three unresolved boundaries, which the
// chunker merges in one request; the fourth item is edited or deleted
// while the merged span's chunk text is embedded. The next attempt, in
// the same drain, uses the verdicts the first was given for the unchanged
// boundaries 0|1 and 1|2 without asking again. After an edit, 2|3 holds
// the edited text, a new boundary (its key holds its items' texts), so it
// alone is asked about; after a delete it is gone and nothing is asked.
// The chunk holds the items as they are now, every row is done, nothing
// is left carried, and nothing failed or was logged.
func TestChunkWorker_ItemChangedDuringEmbed_VerdictsServeUnchangedBoundaries(t *testing.T) {
	edited := testkit.ChunkTextG
	a, b, c := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC // alternatingSpecs' first texts
	cases := []struct {
		name   string
		change func(s *store.Store, id int64) error
		after  [][]int  // the requests after the first, by boundary
		chunk  []int    // the chunk's items
		texts  []string // their texts, as they are now
		rows   int      // pending chunk rows in all, an edit's included
	}{
		{"edited", func(s *store.Store, id int64) error {
			return s.PropagateEdit(context.Background(), store.EditPropagation{ItemID: id, NewText: edited})
		}, [][]int{{2}}, []int{0, 1, 2, 3}, []string{a, b, c, edited}, 5},
		{"deleted", func(s *store.Store, id int64) error {
			return s.PropagateDelete(context.Background(), store.DeletePropagation{ItemID: id})
		}, nil, []int{0, 1, 2}, []string{a, b, c}, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newChunkHarness(t)
			items := h.seedChunkSequence(alternatingSpecs(4))
			boundaries, _ := itemBoundaries(items)
			target := items[3]
			emb := &raceEmbedder{Embedder: h.emb, on: target.Text}
			emb.during = func() {
				if err := tc.change(h.store, target.ID); err != nil {
					t.Errorf("change item %d during its span's embed: %v", target.ID, err)
				}
			}
			res := &scriptedResolver{answer: mergeAll}
			var log bytes.Buffer
			w := newPolicyChunkWorker(t, h, worker.ChunkOptions{Embedder: emb, Resolver: res, Clock: newFakeClock(), Log: &log})

			stats := drainToEnd(t, w)

			if _, fired := emb.embedded(); !fired {
				t.Fatalf("premise: the change never landed during the span's embed")
			}
			calls := res.Calls()
			if len(calls) == 0 {
				t.Fatalf("no chunker request; want the first attempt's for every boundary")
			}
			assertCallBoundaries(t, calls, boundaries, append([][]int{{0, 1, 2}}, tc.after...))
			for _, call := range calls[1:] {
				for _, bd := range call {
					if bd.Right.ID == target.ID && bd.Right.Text != edited {
						t.Errorf("request after the edit carried item %d with text %q; want its edited text %q", target.ID, bd.Right.Text, edited)
					}
				}
			}
			var want []int64
			for _, i := range tc.chunk {
				want = append(want, items[i].ID)
			}
			assertScopeChunks(t, h, testkit.ChunkFixtureScope, [][]int64{want})
			if got, want := h.listChunks()[0].ChunkText, strings.Join(tc.texts, "\n"); got != want {
				t.Errorf("chunk text = %q; want %q, of the items as they are now", got, want)
			}
			if stats.Failed != 0 {
				t.Errorf("drain = %+v; want nothing failed", stats)
			}
			if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Done: tc.rows}) {
				t.Errorf("chunk queue = %+v; want all %d rows done, none failed", got, tc.rows)
			}
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Errorf("verdicts left carried = %d; want 0", got)
			}
			if log.Len() != 0 {
				t.Errorf("worker log:\n%s\nwant nothing logged", log.String())
			}
		})
	}
}

// threadSpecs is sameAuthorSpecs as connector messages with thread key
// key ("" for none).
func threadSpecs(at time.Duration, key string, texts ...string) []testkit.ChunkMsgSpec {
	out := sameAuthorSpecs(at, texts...)
	for i := range out {
		out[i].Connector, out[i].ThreadKey = true, key
	}
	return out
}

// storeThreadItem stores spec, a connector message of the fixture
// conversation, through the store call of the connector message path:
// root, when set, names the late root it is the first reply of, which
// the insert re-keys; regroup, when not "", is its own key as the root of
// stored replies, which the insert regroups. withRow enqueues its own
// chunk row, as ingest does.
func storeThreadItem(t *testing.T, h *chunkHarness, spec testkit.ChunkMsgSpec, root *store.ThreadRootRekey, regroup string, withRow bool) coretype.Item {
	t.Helper()
	it := testkit.BuildChunkSequence([]testkit.ChunkMsgSpec{spec})[0]
	it.ID = 0
	var pending []store.PendingWork
	if withRow {
		payload, err := json.Marshal(map[string]string{"source": it.Source, "external_id": it.ExternalID})
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
		pending = append(pending, store.PendingWork{Kind: coretype.PendingChunk, PayloadJSON: string(payload), EnqueuedAt: it.Timestamp})
	}
	out, err := h.store.InsertConnectorItem(h.ctx, store.ConnectorItemInsert{
		Item: it, ConversationRef: testkit.ChunkFixtureSource + ":" + testkit.ChunkFixtureScope,
		RawTextHash: core.RawTextHash(it.Text), Pending: pending,
		ThreadRoot: root, RegroupThreadKey: regroup,
	})
	if err != nil {
		t.Errorf("InsertConnectorItem(%s): %v", it.ExternalID, err)
	}
	return out
}

var (
	stmtTraceOnce sync.Once
	stmtHooks     sync.Map // database file path -> func(sql string)
)

// traceStatements makes every database connection opened from now on
// run the hook registered in stmtHooks for its file before each
// statement it starts, with the statement's SQL. A test calls it before
// it opens the store. (The SQL is read with ExpandedSQL: the driver
// version in go.mod leaves the trace's own SQL argument empty.)
func traceStatements() {
	stmtTraceOnce.Do(func() {
		sqlite3.AutoExtension(func(c *sqlite3.Conn) error {
			path := c.Filename("main").String()
			return c.Trace(sqlite3.TRACE_STMT, func(_ sqlite3.TraceEvent, stmt, _ any) error {
				hook, ok := stmtHooks.Load(path)
				if s, isStmt := stmt.(*sqlite3.Stmt); ok && isStmt {
					hook.(func(string))(s.ExpandedSQL())
				}
				return nil
			})
		})
	})
}

// afterItemsRead runs land once, on the goroutine of the code under
// test, just after the first read of a conversation's items in time
// order (store.ListItemsChronological) from h's database, before the
// next statement on it starts. That moment, between two reads of
// ChunkWorker.processRow, has no seam of its own: this hook is SQLite's
// statement trace (traceStatements, called before h's store was
// opened). The returned func reports whether land ran.
func afterItemsRead(t *testing.T, h *chunkHarness, land func()) (ran func() bool) {
	t.Helper()
	path, err := filepath.Abs(h.store.Path())
	if err != nil {
		t.Fatalf("database path: %v", err)
	}
	var mu sync.Mutex
	read, landed := false, false
	stmtHooks.Store(path, func(sql string) {
		mu.Lock()
		fire := read && !landed
		landed = landed || fire
		read = read || (strings.Contains(sql, "FROM items") && strings.Contains(sql, "ORDER BY timestamp"))
		mu.Unlock()
		if fire {
			land()
		}
	})
	t.Cleanup(func() { stmtHooks.Delete(path) })
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		return landed
	}
}

// TestChunkWorker_ThreadRegroupedDuringAttempt_ChunkedByItsThreads
// covers a thread regroup landing while the chunk worker derives a
// conversation: after it read the items and before it writes their
// chunk. The store skips the chunk, and the worker sends the row back in
// place; the same drain derives the conversation again and chunks it by
// its threads as they are now. Every row is done and nothing failed or
// was logged; each chunk has one vector, of its own chunk text, and one
// summary job; and the embedder got the skipped span's text once more
// than the chunks written.
//
//   - a root stored after its replies (its insert regroups them), while
//     the replies' chunk text is embedded: one chunk, the root with its
//     replies. The replies are unchanged, so only the conversation's
//     thread grouping generation tells the store.
//   - the same root stored just after the attempt read the items, before
//     its next read: the generation the attempt passes is the one it
//     read before the items, so the store skips the chunk too.
//   - the same, the conversation's only row (the root stored with none of
//     its own): the attempt sent back chunks the thread itself.
//     Completing the row instead would leave the replies unchunked.
//   - a late root re-keyed by its first reply, while the chunk text of a
//     span holding the root is embedded: the root with its reply, and
//     the items outside the thread apart.
//   - with a chunker (Resolver), the root of three alternating replies:
//     the next attempt uses the verdicts the first was given for the
//     replies' boundaries without asking again (the root's own boundary
//     is a confident one), and nothing is left carried.
func TestChunkWorker_ThreadRegroupedDuringAttempt_ChunkedByItsThreads(t *testing.T) {
	a, b, c, d := testkit.ChunkTextA, testkit.ChunkTextB, testkit.ChunkTextC, testkit.ChunkTextD
	rootA, rootB := testkit.ChunkConnectorRootA, testkit.ChunkConnectorRootB
	// lateMsg is the message a case stores during the attempt.
	lateMsg := func(at time.Duration, author, text, key string) testkit.ChunkMsgSpec {
		return testkit.ChunkMsgSpec{ID: 100, Author: author, Text: text, OffsetFromBase: at, ThreadKey: key}
	}
	gamma, alpha := testkit.ChunkAuthorGamma, testkit.ChunkAuthorAlpha
	alternatingReplies := alternatingConv("", "", borderlineStep, 0, 3)
	for i := range alternatingReplies {
		alternatingReplies[i].ThreadKey = rootA
	}
	cases := []struct {
		name   string
		stored []testkit.ChunkMsgSpec
		late   testkit.ChunkMsgSpec
		// rekeys: late is the first reply of the late root stored[0], and
		// re-keys it with late.ThreadKey; otherwise late is the root of
		// the stored replies of its key, and regroups them.
		rekeys    bool
		afterRead bool        // late lands just after the items are read, not during the first embed
		oneRow    bool        // only the last stored message has a chunk row, and late has none
		resolver  bool        // a chunker merging every boundary
		want      []raceChunk // items by index: stored, then late
		rows      int         // chunk rows in all
		calls     [][]int     // with resolver: the requests, by boundary of stored
	}{
		{name: "root stored after its replies, during their span's embed",
			stored: threadSpecs(2*time.Minute, rootA, b, c), late: lateMsg(0, gamma, a, rootA),
			want: []raceChunk{{[]int{2, 0, 1}, []string{a, b, c}}}, rows: 3},
		{name: "root stored after its replies, just after the items were read",
			stored: threadSpecs(2*time.Minute, rootA, b, c), late: lateMsg(0, gamma, a, rootA), afterRead: true,
			want: []raceChunk{{[]int{2, 0, 1}, []string{a, b, c}}}, rows: 3},
		{name: "root stored after its replies, the conversation's only row",
			stored: threadSpecs(2*time.Minute, rootA, b, c), late: lateMsg(0, gamma, a, rootA), oneRow: true,
			want: []raceChunk{{[]int{2, 0, 1}, []string{a, b, c}}}, rows: 1},
		{name: "late root re-keyed by its first reply, during its span's embed",
			stored: append(threadSpecs(0, "", a), threadSpecs(4*time.Minute, "", c, d)...),
			late:   lateMsg(2*time.Minute, gamma, b, rootB), rekeys: true,
			want: []raceChunk{{[]int{0, 3}, []string{a, b}}, {[]int{1, 2}, []string{c, d}}}, rows: 5},
		{name: "root stored after its alternating replies, with a chunker",
			stored: alternatingReplies, late: lateMsg(0, alpha, d, rootA), resolver: true,
			want: []raceChunk{{[]int{3, 0, 1, 2}, []string{d, a, b, c}}}, rows: 4, calls: [][]int{{0, 1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			traceStatements()
			h := newChunkHarness(t)
			if err := h.store.UpsertConversation(h.ctx, store.ConversationDescriptor{
				Instance: testkit.ChunkFixtureSource, NativeID: testkit.ChunkFixtureScope, Kind: testkit.ChunkConnectorKind,
			}); err != nil {
				t.Fatalf("UpsertConversation: %v", err)
			}
			items := h.seedChunkSequence(tc.stored)
			if tc.oneRow {
				if _, err := h.store.DB().ExecContext(h.ctx,
					`DELETE FROM pending_work WHERE kind = 'chunk' AND id <> (SELECT MAX(id) FROM pending_work WHERE kind = 'chunk')`); err != nil {
					t.Fatalf("delete the older pending rows: %v", err)
				}
			}
			land := func() {
				if tc.rekeys {
					root := &store.ThreadRootRekey{ExternalID: items[0].ExternalID, ThreadKey: tc.late.ThreadKey}
					items = append(items, storeThreadItem(t, h, tc.late, root, "", true))
					return
				}
				items = append(items, storeThreadItem(t, h, tc.late, nil, tc.late.ThreadKey, !tc.oneRow))
			}
			// The first span embedded ends with the last stored message.
			emb := &raceEmbedder{Embedder: h.emb, on: items[len(items)-1].Text, during: land}
			landed := func() bool { _, fired := emb.embedded(); return fired }
			if tc.afterRead {
				emb.on = "\x00" // never embedded
				landed = afterItemsRead(t, h, land)
			}
			opts := worker.ChunkOptions{Embedder: emb, Clock: newFakeClock()}
			var res *scriptedResolver
			if tc.resolver {
				res = &scriptedResolver{answer: mergeAll}
				opts.Resolver = res
			}
			var log bytes.Buffer
			opts.Log = &log
			w := newPolicyChunkWorker(t, h, opts)
			boundaries, _ := itemBoundaries(items)

			stats := drainToEnd(t, w)

			if !landed() || len(items) != len(tc.stored)+1 {
				t.Fatalf("premise: the late message never landed during the first attempt")
			}
			assertDerivedAgain(t, h, emb, stats, &log, items, tc.want, tc.rows)
			if tc.resolver {
				assertCallBoundaries(t, res.Calls(), boundaries, tc.calls)
			}
			if got := worker.CarriedLenForTest(w); got != 0 {
				t.Errorf("verdicts left carried = %d; want 0", got)
			}
		})
	}
}
