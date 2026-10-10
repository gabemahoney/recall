// The embed and chunk workers when an item is edited or deleted while an
// attempt waits on its embedder (b.ug1): after the worker read the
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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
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

			texts, fired := emb.embedded()
			if !fired {
				t.Fatalf("premise: the change never landed during a span's embed; embedded %q", texts)
			}
			if stats.Failed != 0 {
				t.Errorf("drain = %+v; want nothing failed", stats)
			}
			if got := pendingCounts(t, h.ctx, h.store, coretype.PendingChunk); got != (store.PendingCounts{Done: tc.rows}) {
				t.Errorf("chunk queue = %+v; want all %d rows done, none failed", got, tc.rows)
			}
			var wantIDs [][]int64
			var wantTexts []string
			for _, ch := range tc.want {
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
			if want := len(chunks) + 1; len(texts) != want {
				t.Errorf("embedder calls = %d (%q); want %d: each chunk once, and the skipped span's text once", len(texts), texts, want)
			}
			if log.Len() != 0 {
				t.Errorf("worker log:\n%s\nwant nothing logged (a skipped chunk is not a failure)", log.String())
			}
		})
	}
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
