package upgrade

// Unit tests for the pre-flip coverage check (coverage.go, b.7qq):
// CoverMissing on its own, and its stage in Run.
//
//   - Argument guards: a nil DB, Store or Embedder, or an empty
//     NewModelID, is refused before any Embed call.
//   - Nothing missing (every entry of the pass has a target vector, or
//     the pass is empty): no Embed call, nothing written, count 0.
//   - Only the missing entries are re-embedded: the items and chunks
//     within the snapshot caps that still exist and have no vector
//     under the target. Not an entry with one, not one created after
//     the caps, and a vector under another model does not count. They
//     go in the enumerator's order (items, then chunks, each
//     ascending), found across every page of IDs, in batches of at
//     most BatchSize that run across the item / chunk boundary, and
//     the count is returned.
//   - Failures: an Embed failure halts with a HaltError carrying the
//     configured Done / Total, a store write failure is a plain error;
//     the batches committed before either stay committed. The check
//     never writes the durable upgrade_state row.
//   - An item edited and an item deleted after the check read their
//     text and before their batch's write (b.kvg), in the batch being
//     embedded or a later one, get no target vector, nor do the chunks
//     the edit dissolves; the count is the vectors written, and the
//     check logs one line with how many it skipped.
//   - Run: the check runs after a resumed pass, whether the pass had
//     work left or not, and a halt in it flows out of Run verbatim
//     before the flip, carrying the progress the pass left; the old
//     model stays active with its vectors and the durable row stays as
//     the re-embed loop left it.
//
// The resumes that leave entries for the check to find (an edit below
// the resume key, a positional seek of a row saved without one) are
// pinned through Run in engine_test.go. Not covered: an entry deleted
// between the check's read of an ID page and its read of the missing
// entries' text (skipped by the code); CoverMissing reads both
// through cfg.DB with no seam between them.

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// seedTargetVectors writes a vector under the target (Beta) model for
// each of ids, of kind, through the upgrade write path, which writes an
// entry only while it holds the text passed with it (b.kvg): each
// entry's stored text is read first, and a skip fails the test.
func seedTargetVectors(t *testing.T, s *store.Store, kind store.EmbeddingKind, ids ...int64) {
	t.Helper()
	query := `SELECT text FROM items WHERE id = ?`
	if kind == store.EmbeddingKindChunk {
		query = `SELECT chunk_text FROM chunks WHERE id = ?`
	}
	var entries []store.UpgradeEmbedding
	for _, id := range ids {
		var text string
		if err := s.DB().QueryRowContext(context.Background(), query, id).Scan(&text); err != nil {
			t.Fatalf("read the text of %s %d: %v", kind, id, err)
		}
		vec := make([]float32, store.EmbeddingDim)
		vec[0] = 1
		entries = append(entries, store.UpgradeEmbedding{Kind: kind, ID: id, Source: tSource, Scope: tScope, Text: text, Vector: vec})
	}
	if skipped, err := s.WriteUpgradeEmbeddings(context.Background(), testkit.UpgradeFakeModelIDBeta, entries); err != nil || skipped != 0 {
		t.Fatalf("seed %s vectors under the target = (skipped %d, %v); want (0, nil)", kind, skipped, err)
	}
}

// coverageCaps returns the snapshot caps of s's corpus as it stands.
func coverageCaps(t *testing.T, s *store.Store) (maxItemID, maxChunkID int64) {
	t.Helper()
	ctx := context.Background()
	maxItemID, err := selectMaxID(ctx, s.DB(), "items")
	if err != nil {
		t.Fatalf("max item id: %v", err)
	}
	maxChunkID, err = selectMaxID(ctx, s.DB(), "chunks")
	if err != nil {
		t.Fatalf("max chunk id: %v", err)
	}
	return maxItemID, maxChunkID
}

// seedCoverageRow writes a keyed durable row the check must leave as it
// is, and returns it.
func seedCoverageRow(t *testing.T, s *store.Store) availability.UpgradeStateRow {
	t.Helper()
	key := availability.UpgradeResumeKey{ItemID: 3, ChunkID: 1}
	if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressAt(testkit.UpgradeFakeModelIDBeta, 5, 11, key); err != nil {
		t.Fatalf("seed upgrade_state: %v", err)
	}
	return readStateRow(t, s.DB())
}

// coverageStoreWith is a CoverageStore over a real store whose vector
// writes go through w instead.
type coverageStoreWith struct {
	*store.Store
	w UpgradeEmbeddingsWriter
}

func (c coverageStoreWith) WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []store.UpgradeEmbedding) (int, error) {
	return c.w.WriteUpgradeEmbeddings(ctx, modelID, entries)
}

// TestCoverMissing_ArgumentGuards pins the up-front validation: each
// required input missing is refused, before any Embed call.
func TestCoverMissing_ArgumentGuards(t *testing.T) {
	s := openReembedStore(t)
	seedItemDB(t, s.DB(), "it-a", "a")
	maxItem, maxChunk := coverageCaps(t, s)
	emb := newBetaEmbedder(t)
	base := CoverageConfig{
		DB: s.DB(), Store: s, Embedder: emb, NewModelID: testkit.UpgradeFakeModelIDBeta,
		MaxItemID: maxItem, MaxChunkID: maxChunk,
	}
	for _, tc := range []struct {
		name string
		mut  func(*CoverageConfig)
	}{
		{"nil DB", func(c *CoverageConfig) { c.DB = nil }},
		{"nil Store", func(c *CoverageConfig) { c.Store = nil }},
		{"nil Embedder", func(c *CoverageConfig) { c.Embedder = nil }},
		{"empty NewModelID", func(c *CoverageConfig) { c.NewModelID = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mut(&cfg)
			if n, err := CoverMissing(context.Background(), cfg); err == nil {
				t.Fatalf("CoverMissing accepted a config with %s (count=%d)", tc.name, n)
			}
			if c := emb.EmbedCalls(); c != 0 {
				t.Fatalf("Embed calls = %d; want 0 on a refused config", c)
			}
		})
	}
}

// TestCoverMissing_NothingMissing_NoEmbed pins the cost of a complete
// pass: when every entry within the caps has a target vector, or the
// pass is empty, the check makes no Embed call and writes nothing.
func TestCoverMissing_NothingMissing_NoEmbed(t *testing.T) {
	for _, tc := range []struct {
		name            string
		nItems, nChunks int
	}{
		{"every entry has a target vector", 3, 2},
		{"empty pass", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			c := seedEngineCorpus(t, s, tc.nItems, tc.nChunks)
			seedTargetVectors(t, s, store.EmbeddingKindItem, c.items...)
			seedTargetVectors(t, s, store.EmbeddingKindChunk, c.chunks...)
			maxItem, maxChunk := coverageCaps(t, s)
			row := seedCoverageRow(t, s)
			before := betaRowKeys(t, s)
			emb := newBetaEmbedder(t)

			n, err := CoverMissing(context.Background(), CoverageConfig{
				DB: s.DB(), Store: s, Embedder: emb, NewModelID: testkit.UpgradeFakeModelIDBeta,
				MaxItemID: maxItem, MaxChunkID: maxChunk, Done: row.Done, Total: row.Total,
			})
			if err != nil || n != 0 {
				t.Fatalf("CoverMissing = (%d, %v); want (0, nil)", n, err)
			}
			if calls := emb.EmbedCalls(); calls != 0 {
				t.Errorf("Embed calls = %d; want 0", calls)
			}
			if after := betaRowKeys(t, s); !slices.Equal(after, before) {
				t.Errorf("target rows changed: before=%q after=%q", before, after)
			}
			if got := readStateRow(t, s.DB()); got != row {
				t.Errorf("upgrade_state = %+v; want %+v (untouched)", got, row)
			}
		})
	}
}

// TestCoverMissing_ReembedsOnlyMissingEntriesWithinCaps pins what the
// check re-embeds: exactly the entries within the snapshot caps that
// still exist and have no target vector, kind by kind. An entry with
// only an old-model vector, or a third model's beside it, is missing;
// an entry with a target vector, a deleted one, and entries created
// after the caps are not touched. The missing entries go in the
// enumerator's order (items, then chunks), in batches of at most
// BatchSize that run across the item / chunk boundary.
func TestCoverMissing_ReembedsOnlyMissingEntriesWithinCaps(t *testing.T) {
	s := openReembedStore(t) // active Alpha
	c := seedEngineCorpus(t, s, 5, 3)
	items, chunks := c.items, c.chunks
	seedTargetVectors(t, s, store.EmbeddingKindItem, items[0], items[2], items[4])
	seedTargetVectors(t, s, store.EmbeddingKindChunk, chunks[1])
	seedVecUnderModel(t, s, tModelGamma, items[1], 1)
	c.deleteItem(t, s, 3)
	maxItem, maxChunk := coverageCaps(t, s)
	// Created after the caps: outside the pass, left alone.
	seedItemDB(t, s.DB(), "it-after-caps", "cover-item-after-caps")
	seedChunkDB(t, s.DB(), "cover-chunk-after-caps")
	row := seedCoverageRow(t, s)
	emb := newBetaEmbedder(t)
	sniff := &sizeSniffer{delegate: emb}

	n, err := CoverMissing(context.Background(), CoverageConfig{
		DB: s.DB(), Store: s, Embedder: sniff, NewModelID: testkit.UpgradeFakeModelIDBeta,
		MaxItemID: maxItem, MaxChunkID: maxChunk, Done: row.Done, Total: row.Total,
		BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("CoverMissing: %v", err)
	}
	if n != 3 {
		t.Errorf("count = %d; want 3 (item 1, chunks 0 and 2)", n)
	}
	want := []string{c.itemTexts[1], c.chunkTexts[0], c.chunkTexts[2]}
	if got := emb.CallLog(); !slices.Equal(got, want) {
		t.Errorf("embedded %q; want %q, in this order", got, want)
	}
	if !slices.Equal(sniff.sizes, []int{2, 1}) {
		t.Errorf("Embed batch sizes = %v; want [2 1] (item 1 and chunk 0 in one batch)", sniff.sizes)
	}
	gotItems, gotChunks := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta)
	wantItems := []int64{items[0], items[1], items[2], items[4]}
	if !slices.Equal(gotItems, wantItems) || !slices.Equal(gotChunks, chunks) {
		t.Errorf("target vectors = items %v chunks %v; want items %v chunks %v", gotItems, gotChunks, wantItems, chunks)
	}
	if got := readStateRow(t, s.DB()); got != row {
		t.Errorf("upgrade_state = %+v; want %+v (the check writes no progress)", got, row)
	}
}

// TestCoverMissing_WalksEveryIDPage pins the check's keyset walk over
// more than one page of IDs (DefaultPageSize each): the item entries
// with no target vector at the start of the pass, plus chunk 0, are
// each re-embedded once, in the enumerator's order, and every entry of
// the pass ends with a target vector. A fully covered page does not end
// the walk: the pages after it are still read.
func TestCoverMissing_WalksEveryIDPage(t *testing.T) {
	const nItems = DefaultPageSize + 2 // page 1: indexes 0..DefaultPageSize-1; page 2: the last two
	for _, tc := range []struct {
		name    string
		missing []int // item indexes with no target vector, ascending
	}{
		{"missing on both sides of a page boundary and at the ends", []int{0, DefaultPageSize - 1, DefaultPageSize, nItems - 1}},
		{"first page fully covered, missing only on the second", []int{DefaultPageSize, nItems - 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			c := seedEngineCorpus(t, s, nItems, 2)
			var have []int64
			for i, id := range c.items {
				if !slices.Contains(tc.missing, i) {
					have = append(have, id)
				}
			}
			seedTargetVectors(t, s, store.EmbeddingKindItem, have...)
			seedTargetVectors(t, s, store.EmbeddingKindChunk, c.chunks[1])
			maxItem, maxChunk := coverageCaps(t, s)
			emb := newBetaEmbedder(t)

			n, err := CoverMissing(context.Background(), CoverageConfig{
				DB: s.DB(), Store: s, Embedder: emb, NewModelID: testkit.UpgradeFakeModelIDBeta,
				MaxItemID: maxItem, MaxChunkID: maxChunk, BatchSize: 3,
			})
			if err != nil || n != len(tc.missing)+1 {
				t.Fatalf("CoverMissing = (%d, %v); want (%d, nil)", n, err, len(tc.missing)+1)
			}
			var want []string
			for _, i := range tc.missing {
				want = append(want, c.itemTexts[i])
			}
			want = append(want, c.chunkTexts[0])
			if got := emb.CallLog(); !slices.Equal(got, want) {
				t.Errorf("embedded %q; want %q, each once, in this order", got, want)
			}
			if gotItems, gotChunks := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta); !slices.Equal(gotItems, c.items) || !slices.Equal(gotChunks, c.chunks) {
				t.Errorf("target vectors = %d items, chunks %v; want all %d items, chunks %v", len(gotItems), gotChunks, len(c.items), c.chunks)
			}
		})
	}
}

// TestCoverMissing_Failures pins the check's failure classes, as the
// re-embed loop's: an Embed failure halts with a HaltError carrying the
// configured Done / Total (the durable progress, which the check never
// advances); a store write failure is a plain error. Either way the
// batches committed before it keep their vectors, the count says how
// many entries those were, and the durable row is untouched.
func TestCoverMissing_Failures(t *testing.T) {
	errWrite := errors.New("simulated commit error")
	for _, tc := range []struct {
		name        string
		embedPasses int // Embed calls that succeed; -1 = all
		writePasses int // batch writes that succeed; -1 = all
		wantHalt    bool
		wantCovered int
	}{
		{"Embed fails at the first batch", 0, -1, true, 0},
		{"Embed fails at the second batch", 1, -1, true, 1},
		{"write fails at the second batch", -1, 1, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			items := seedEngineCorpus(t, s, 3, 0).items
			maxItem, maxChunk := coverageCaps(t, s)
			row := seedCoverageRow(t, s)
			var cs CoverageStore = s
			if tc.writePasses >= 0 {
				cs = coverageStoreWith{Store: s, w: &failingWriter{delegate: s, passes: tc.writePasses, err: errWrite}}
			}

			n, err := CoverMissing(context.Background(), CoverageConfig{
				DB: s.DB(), Store: cs,
				Embedder:   &controlledEmbedder{delegate: newBetaEmbedder(t), failAt: tc.embedPasses},
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				MaxItemID:  maxItem, MaxChunkID: maxChunk, Done: row.Done, Total: row.Total,
				BatchSize: 1,
			})
			var h *HaltError
			switch {
			case err == nil:
				t.Fatalf("CoverMissing returned nil; want the failure")
			case tc.wantHalt && !errors.As(err, &h):
				t.Fatalf("err = %v; want a HaltError", err)
			case tc.wantHalt && (h.Done != row.Done || h.Total != row.Total || !errors.Is(err, errBackendDown)):
				t.Errorf("HaltError = (Done=%d, Total=%d, %v); want (Done=%d, Total=%d) wrapping the Embed failure",
					h.Done, h.Total, h.Cause, row.Done, row.Total)
			case !tc.wantHalt && (IsHalt(err) || !errors.Is(err, errWrite)):
				t.Errorf("err = %v; want the write failure, not a HaltError", err)
			}
			if n != tc.wantCovered {
				t.Errorf("count = %d; want %d (the batches committed before the failure)", n, tc.wantCovered)
			}
			if gotItems, _ := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta); !slices.Equal(gotItems, items[:tc.wantCovered]) {
				t.Errorf("items with a target vector = %v; want %v", gotItems, items[:tc.wantCovered])
			}
			if got := readStateRow(t, s.DB()); got != row {
				t.Errorf("upgrade_state = %+v; want %+v (untouched)", got, row)
			}
		})
	}
}

// TestCoverMissing_EntryEditedOrDeletedBeforeItsWrite_Skipped pins b.kvg
// in the coverage check, which has the re-embed loop's window for its own
// batches. The race embedder's first call edits the second item and
// deletes the third after the check has read their text. The write
// skips both, and the chunks the edit dissolves, so none has a target
// vector. Without that check the edited item would get a vector of its
// old text, which the flip would leave as its only one, and the deleted
// entries orphan vectors. The window is wider than the batch being
// embedded: the check reads a whole page of texts before its first
// batch. The count is the vectors written, and the check logs one line
// with how many it skipped. The edited item is left with no target
// vector, never one of its old text (a known gap coverage.go documents).
func TestCoverMissing_EntryEditedOrDeletedBeforeItsWrite_Skipped(t *testing.T) {
	const edit, del = 1, 2 // indexes of the items the race edits and deletes
	for _, tc := range []struct {
		name        string
		nChunks     int
		batchSize   int
		wantSkipped int
	}{
		// One batch holds the pass. The edit dissolves both chunks (each
		// holds the first two items).
		{"both items and the chunks the edit dissolves in the batch being embedded", 2, 0, 4},
		// Batches of 2: the deleted item's text was read with the first
		// batch's and is written in the second batch.
		{"the deleted item read with the batch being embedded and written in the next", 0, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			c := seedEngineCorpus(t, s, 4, tc.nChunks)
			preEdit := c.itemTexts[edit]
			maxItem, maxChunk := coverageCaps(t, s)
			emb := &raceEmbedder{race: editAndDeleteRace(t, s, c, edit, del)}
			var log bytes.Buffer

			n, err := CoverMissing(context.Background(), CoverageConfig{
				DB: s.DB(), Store: s, Embedder: emb, NewModelID: tTarget,
				MaxItemID: maxItem, MaxChunkID: maxChunk, BatchSize: tc.batchSize, Log: &log,
			})
			if err != nil {
				t.Fatalf("CoverMissing: %v", err)
			}
			if len(emb.calls) == 0 || !slices.Contains(emb.calls[0], preEdit) {
				t.Fatalf("premise: the first Embed call got %q; want the edited item's text from before the edit, %q", emb.calls, preEdit)
			}
			if n != 2 {
				t.Errorf("count = %d; want 2, the vectors written (the first and last items)", n)
			}
			gotItems, gotChunks := vectorIDsByModel(t, s, tTarget)
			if want := []int64{c.items[0], c.items[3]}; !slices.Equal(gotItems, want) || len(gotChunks) > 0 {
				t.Errorf("target vectors = items %v chunks %v; want items %v and no chunk (none for the edited item, the deleted one or a dissolved chunk)",
					gotItems, gotChunks, want)
			}
			if line := raceSkipLine("coverage check", tc.wantSkipped); !strings.Contains(log.String(), line) || strings.Count(log.String(), "skipped") != 1 {
				t.Errorf("log = %q; want the one line %q", log.String(), line)
			}
		})
	}
}

// TestRun_CoverageCheckHalt_StopsBeforeFlip pins stage 2b's place in
// Run, on a resume of six items whose second item, below the saved key,
// has no target vector (as an edit propagated in the window leaves
// one). The check runs after the resumed pass, whether the pass had
// nothing left (Done = Total at the key) or re-embedded the two items
// above the key in one batch, saving 6 of 6 and the key at the last
// item; either way it re-embeds the second item before the flip. When
// that Embed fails, Run returns the HaltError verbatim with the durable
// progress as the pass left it (6 of 6, re-read after the pass, not the
// 4 of 6 the second case entered with), and nothing past the check
// runs: the old model stays active with its vectors, the durable row
// is the pass's last write (6 of 6, key at the last item), and no flip
// is logged.
func TestRun_CoverageCheckHalt_StopsBeforeFlip(t *testing.T) {
	for _, tc := range []struct {
		name       string
		keyAt      int   // index of the saved key's item
		passEmbeds []int // items the resumed pass embeds, in one batch, before the check
		wantLog    string
	}{
		{"a complete pass", 5, nil, "nothing to re-embed (done=6/6)"},
		{"a pass that re-embeds the items above the key", 3, []int{4, 5}, "re-embed complete (done=6)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t) // active Alpha
			c := seedEngineCorpus(t, s, 6, 0)
			// Every item at or below the key has a target vector but the
			// second.
			seedTargetVectors(t, s, store.EmbeddingKindItem, slices.Delete(slices.Clone(c.items[:tc.keyAt+1]), 1, 2)...)
			key := availability.UpgradeResumeKey{ItemID: c.items[tc.keyAt]}
			if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressAt(
				testkit.UpgradeFakeModelIDBeta, tc.keyAt+1, 6, key); err != nil {
				t.Fatalf("seed upgrade_state: %v", err)
			}
			alphaBefore := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha)
			beta := newBetaEmbedder(t)
			// The pass's batch, if any, passes; the check's Embed fails.
			failAt := 0
			if len(tc.passEmbeds) > 0 {
				failAt = 1
			}
			var log bytes.Buffer

			err := Run(context.Background(), engineDeps(s, &controlledEmbedder{delegate: beta, failAt: failAt}, &log), Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				BatchSize:  2,
			})
			var h *HaltError
			if !errors.As(err, &h) || h.Done != 6 || h.Total != 6 {
				t.Fatalf("Run = %v; want a HaltError at done=6/6 from the coverage check\n--- engine log ---\n%s", err, log.String())
			}
			if !strings.Contains(log.String(), tc.wantLog) || strings.Contains(log.String(), "flipped") {
				t.Errorf("engine log lacks %q before a halt with no flip\n--- engine log ---\n%s", tc.wantLog, log.String())
			}
			if got, want := slices.Sorted(slices.Values(beta.CallLog())), c.texts(tc.passEmbeds, nil); !slices.Equal(got, want) {
				t.Errorf("embedded before the halt %q; want the pass's %q", got, want)
			}
			if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDAlpha {
				t.Errorf("active = %q; want %q (no flip)", got, testkit.UpgradeFakeModelIDAlpha)
			}
			if after := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha); !slices.Equal(after, alphaBefore) {
				t.Errorf("old-model vectors changed: before=%q after=%q", alphaBefore, after)
			}
			want := availability.UpgradeStateRow{
				InProgress: true, Done: 6, Total: 6, TargetModelID: testkit.UpgradeFakeModelIDBeta,
				HasResumeKey: true, ResumeKey: availability.UpgradeResumeKey{ItemID: c.items[5]},
			}
			if row := readStateRow(t, s.DB()); row != want {
				t.Errorf("upgrade_state = %+v; want %+v", row, want)
			}
		})
	}
}
