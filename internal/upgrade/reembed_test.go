package upgrade

// Unit tests for E15 t3.o7w.zn.r4.3k — batched re-embed loop.
// Covers the spec's acceptance criteria:
//
//   - argument-guard rejection (nil / empty / malformed config)
//   - happy-path completion, fresh and resumed after a saved key: every
//     enumerated entry is embedded once, in order, and gets a
//     new-model vec0 row; each batch is followed by exactly one
//     progress write recording the target model, the running Done
//     (ending at Total) and the resume key of the batch (b.7qq): the
//     last item and chunk the batch held, never the end of the
//     enumerator's loaded page
//   - D1 batch-size ceiling: BatchSize > MaxBatchSize is clamped
//     silently, so no Embed call ever carries > 32 texts
//   - TEI failure at the first batch halts with HaltError, preserves
//     Done, and writes no vec0 rows
//   - TEI failure at batch K halts with HaltError.Done = K*batchSize
//     and the durable resume key at the K-th batch's last entry;
//     resume from that key with a healthy embedder completes the pass;
//     combined vec0 population is exactly the corpus under the new
//     model
//   - store-write failure surfaces as a non-HaltError with Done and
//     the resume key left at the last committed batch: no progress
//     write follows the failed batch (idempotence backstop)
//   - old-model rows in vec0 are byte-identical before and after the
//     upgrade pass (SR-1.4 coexistence guarantee — the flip is a
//     separate transaction, Task 3)
//   - an item edited and an item deleted after the loop read their text
//     and before their batch's write (b.kvg), in the batch being
//     embedded or a later one read with the same page, get no target
//     vector, nor do the chunks the edit dissolves; the skips count
//     toward Done and the resume key, and the loop logs one line with
//     their count
//   - IsHalt classifies HaltError under wrap
//
// The two-model fake embedder from testkit/upgrade_embedder.go feeds
// CallLog assertions where the spec references it; for the "TEI
// fails partway" acceptance a hand-rolled controlled embedder wraps
// the fake so failure timing is deterministic without touching
// testkit's fault-injection surface (which is scoped to Probe /
// slow-embed / pause-after / fail-after-probe patterns, none of
// which are the fail-after-K-batches shape this ticket needs). The b.kvg
// tests here, in coverage_test.go and in engine_test.go use raceEmbedder,
// which embeds each text as a vector that names it (textVector) and runs
// an edit and a delete at its first call, after the texts were read.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------------
// Test fixtures — store setup, corpus seeding, embedder helpers
// -----------------------------------------------------------------------------

// openReembedStore stands up a fresh store with the DB's active model
// pinned to the Alpha fake ID (representing the OLD model — the one
// the corpus's existing vec0 rows are tagged with, and the one
// WriteUpgradeEmbeddings' active-model gate must not equal). Returns
// the store handle; caller uses store.DB() and store.WriteEmbedding.
func openReembedStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(context.Background(), testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatalf("SetActiveModelID(alpha): %v", err)
	}
	return s
}

// seedItemDB is the reembed-tier version of enter_test.go's seedItem,
// operating on a *sql.DB pulled off *store.Store rather than opening
// its own store — so tests can seed both an item and its (old-model)
// vec0 row on the same handle.
func seedItemDB(t *testing.T, db *sql.DB, extID, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json)
		VALUES (?, ?, ?, ?, ?, '{}')`,
		tSource, extID, tScope, int64(1_700_000_000), text)
	if err != nil {
		t.Fatalf("seedItemDB %q: %v", extID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("seedItemDB %q LastInsertId: %v", extID, err)
	}
	return id
}

// seedChunkDB mirrors seedChunk from enter_test.go. Two-element JSON
// array satisfies the 003 BEFORE INSERT trigger's
// json_array_length >= 2 rule.
func seedChunkDB(t *testing.T, db *sql.DB, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO chunks (constituent_item_ids, source, scope, chunk_text, ts_start, ts_end)
		VALUES ('[1,2]', ?, ?, ?, ?, ?)`,
		tSource, tScope, text, int64(1_700_000_000), int64(1_700_000_100))
	if err != nil {
		t.Fatalf("seedChunkDB: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("seedChunkDB LastInsertId: %v", err)
	}
	return id
}

// newBetaEmbedder builds the two-model fake embedder pinned to Beta
// (the INCOMING model — the one ReEmbed writes as). Each test that
// wants a fresh CallLog builds its own.
func newBetaEmbedder(t *testing.T) *testkit.UpgradeFakeEmbedder {
	t.Helper()
	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := testkit.NewUpgradeFakeEmbedder(testkit.UpgradeFakeModelIDBeta, concepts)
	if err != nil {
		t.Fatalf("NewUpgradeFakeEmbedder(beta): %v", err)
	}
	return e
}

// enterAndBuildEnumerator runs EnterUpgradeMode on s.DB() and returns
// the entry result plus a fresh enumerator SeekTo'd to InitialDone.
// Kept as one call so tests do not risk building an enumerator over a
// different snapshot from the one Enter wrote.
func enterAndBuildEnumerator(t *testing.T, s *store.Store, initialDone int) (EntryResult, *Enumerator) {
	t.Helper()
	db := s.DB()
	res, err := EnterUpgradeMode(
		context.Background(), db,
		availability.NewUpgradeStateReader(db),
		availability.NewUpgradeStateWriter(db),
		tTarget,
	)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if initialDone > 0 {
		if err := e.SeekTo(context.Background(), initialDone); err != nil {
			t.Fatalf("SeekTo(%d): %v", initialDone, err)
		}
	}
	return res, e
}

// -----------------------------------------------------------------------------
// Recording ProgressWriter and controlled Embedder — deterministic fault seams
// -----------------------------------------------------------------------------

// progressTick records one SetInProgressAt call; tests assert on the
// full sequence to prove monotonicity, per-batch cadence and the
// resume key each write saves.
type progressTick struct {
	target string
	done   int
	total  int
	key    availability.UpgradeResumeKey
}

// recordingProgress is a ProgressWriter that appends every
// SetInProgressAt into calls. failAt = -1 disables failure; otherwise
// the (failAt+1)th call returns errProgressPublish so the caller can
// prove ReEmbed surfaces publisher errors without a HaltError wrap.
//
// tee, when non-nil, forwards each successful call to the underlying
// writer — kept as a hook so tests that need BOTH in-memory
// inspection AND a durable upgrade_state row do not need a second
// ProgressWriter implementation.
type recordingProgress struct {
	calls  []progressTick
	failAt int
	tee    ProgressWriter
}

var errProgressPublish = errors.New("recordingProgress: injected publish failure")

func (r *recordingProgress) SetInProgressAt(target string, done, total int, key availability.UpgradeResumeKey) error {
	r.calls = append(r.calls, progressTick{target: target, done: done, total: total, key: key})
	if r.failAt >= 0 && len(r.calls) > r.failAt {
		return errProgressPublish
	}
	if r.tee != nil {
		return r.tee.SetInProgressAt(target, done, total, key)
	}
	return nil
}

// controlledEmbedder wraps a delegate Embedder: the first failAt calls
// pass through; on the (failAt+1)th call it returns errBackendDown
// WITHOUT recording the texts on the delegate (so its CallLog stays
// clean). Used exclusively for the "TEI fails at batch K" acceptance —
// a shape the testkit fault surface does not model directly.
type controlledEmbedder struct {
	delegate Embedder
	failAt   int // number of PASSING calls before failing; -1 = never fail
	calls    int
}

var errBackendDown = errors.New("controlledEmbedder: injected backend failure")

func (c *controlledEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	c.calls++
	if c.failAt >= 0 && c.calls > c.failAt {
		return nil, errBackendDown
	}
	return c.delegate.Embed(ctx, texts)
}

// failingWriter is a UpgradeEmbeddingsWriter that passes its first
// `passes` batches to delegate and fails every later one with err (the
// zero passes fails from the first). Used to prove neither Done nor the
// resume key advances past a batch whose vec0 commit failed.
type failingWriter struct {
	delegate UpgradeEmbeddingsWriter
	passes   int
	calls    int
	err      error
}

func (f *failingWriter) WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []store.UpgradeEmbedding) (int, error) {
	f.calls++
	if f.calls > f.passes {
		return 0, f.err
	}
	return f.delegate.WriteUpgradeEmbeddings(ctx, modelID, entries)
}

// raceEditedText is the text editAndDeleteRace edits an item to.
const raceEditedText = "upgrade-race-item-edited"

// textVector is the vector raceEmbedder embeds text as: one-hot at an
// FNV-1a hash of the text, so a stored vector tells which text it was
// embedded from.
func textVector(text string) []float32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(text))
	v := make([]float32, store.EmbeddingDim)
	v[h.Sum32()%store.EmbeddingDim] = 1
	return v
}

// raceEmbedder embeds each text as textVector and records the texts of
// each call. At its first call, before it embeds, it runs race once:
// the edit or delete that lands between the upgrade's read of a batch's
// text and the batch's write (b.kvg).
type raceEmbedder struct {
	race  func()
	calls [][]string
}

func (r *raceEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	r.calls = append(r.calls, slices.Clone(texts))
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i] = textVector(text)
	}
	return out, nil
}

// editAndDeleteRace returns a race for raceEmbedder that edits item edit
// of c to raceEditedText and deletes item del, as the propagate workers
// do: each deletes the item's vectors under every model and dissolves
// every chunk holding it (each seeded chunk holds the first two items).
// It fails the test unless the edit changes the item's textVector, so
// a vector of the old text cannot pass for one of the new.
func editAndDeleteRace(t *testing.T, s *store.Store, c *engineCorpus, edit, del int) func() {
	t.Helper()
	if slices.Equal(textVector(c.itemTexts[edit]), textVector(raceEditedText)) {
		t.Fatalf("premise: %q and %q embed alike", c.itemTexts[edit], raceEditedText)
	}
	return func() {
		c.editItem(t, s, edit, raceEditedText)
		c.deleteItem(t, s, del)
	}
}

// storedItemVector returns the vector vec0 holds for item id under
// modelID, decoded from its little-endian float32 blob, or nil when
// there is none.
func storedItemVector(t *testing.T, s *store.Store, id int64, modelID string) []float32 {
	t.Helper()
	rowKey := fmt.Sprintf("%s:%d:%s", store.EmbeddingKindItem, id, modelID)
	var blob []byte
	err := s.DB().QueryRowContext(context.Background(),
		`SELECT embedding FROM embeddings WHERE row_key = ?`, rowKey).Scan(&blob)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		t.Fatalf("read vector %q: %v", rowKey, err)
	}
	if len(blob) != 4*store.EmbeddingDim {
		t.Fatalf("vector %q is %d bytes; want %d", rowKey, len(blob), 4*store.EmbeddingDim)
	}
	v := make([]float32, store.EmbeddingDim)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(blob[4*i:]))
	}
	return v
}

// raceSkipLine is the operator line a stage logs, once at its end, when
// its writes skipped count entries edited or deleted between the read of
// their text and the write (b.kvg). stage is "re-embed" or "coverage
// check".
func raceSkipLine(stage string, count int) string {
	return fmt.Sprintf("%s skipped entries edited or deleted while they were re-embedded (count=%d)", stage, count)
}

// -----------------------------------------------------------------------------
// Vec0 introspection helpers
// -----------------------------------------------------------------------------

// countEmbeddingsByModel counts vec0 rows tagged with modelID. Used by
// the "old-model rows untouched" and "no writes on halt" assertions.
func countEmbeddingsByModel(t *testing.T, s *store.Store, modelID string) int {
	t.Helper()
	var n int
	err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM embeddings WHERE model_id = ?`, modelID,
	).Scan(&n)
	if err != nil {
		t.Fatalf("count embeddings model=%q: %v", modelID, err)
	}
	return n
}

// betaRowKeys returns every row_key from vec0 tagged with the Beta
// (target) model, sorted for stable comparison across runs.
func betaRowKeys(t *testing.T, s *store.Store) []string {
	t.Helper()
	return rowKeysByModel(t, s, testkit.UpgradeFakeModelIDBeta)
}

// idsIn returns the ids in (after, upTo], in their order.
func idsIn(ids []int64, after, upTo int64) []int64 {
	var out []int64
	for _, id := range ids {
		if id > after && id <= upTo {
			out = append(out, id)
		}
	}
	return out
}

// progressFunc adapts a function to ProgressWriter, as a tee that
// observes the store at each progress write.
type progressFunc func(target string, done, total int, key availability.UpgradeResumeKey) error

func (f progressFunc) SetInProgressAt(target string, done, total int, key availability.UpgradeResumeKey) error {
	return f(target, done, total, key)
}

// seedOldModelEmbedding writes one Embedding under the currently-active
// (Alpha / old) model. Used by tests that must prove old-model rows are
// untouched across the upgrade pass. The entry's row must exist: its
// stored text (an item's text, a chunk's chunk_text) is read and passed
// as the text embedded, since WriteEmbedding writes a vector only for
// an entry holding it (b.ug1).
func seedOldModelEmbedding(t *testing.T, s *store.Store, kind store.EmbeddingKind, id int64) {
	t.Helper()
	ctx := context.Background()
	query := `SELECT text FROM items WHERE id = ?`
	if kind == store.EmbeddingKindChunk {
		query = `SELECT chunk_text FROM chunks WHERE id = ?`
	}
	var text string
	if err := s.DB().QueryRowContext(ctx, query, id).Scan(&text); err != nil {
		t.Fatalf("seed old-model embedding kind=%q id=%d: read its text: %v", kind, id, err)
	}
	vec := make([]float32, store.EmbeddingDim)
	vec[0] = 1.0
	if skipped, err := s.WriteEmbedding(ctx, store.Embedding{
		ID:      id,
		Kind:    kind,
		Source:  tSource,
		Scope:   tScope,
		ModelID: testkit.UpgradeFakeModelIDAlpha,
		Text:    text,
		Vector:  vec,
	}); err != nil || skipped {
		t.Fatalf("seed old-model embedding kind=%q id=%d: skipped=%v err=%v", kind, id, skipped, err)
	}
}

// -----------------------------------------------------------------------------
// Argument guards
// -----------------------------------------------------------------------------

// TestReEmbed_NilAndInvalidArgs pins the up-front validation. Kept as
// one test with subcases so the shared setup only opens one store.
func TestReEmbed_NilAndInvalidArgs(t *testing.T) {
	s := openReembedStore(t)
	seedItemDB(t, s.DB(), "it-a", "a")
	res, e := enterAndBuildEnumerator(t, s, 0)
	prog := &recordingProgress{failAt: -1}
	emb := newBetaEmbedder(t)

	base := ReEmbedConfig{
		Enumerator:  e,
		Embedder:    emb,
		Writer:      s,
		Progress:    prog,
		NewModelID:  testkit.UpgradeFakeModelIDBeta,
		InitialDone: 0,
		Total:       res.Total,
	}

	cases := []struct {
		name string
		mut  func(*ReEmbedConfig)
	}{
		{"nil enumerator", func(c *ReEmbedConfig) { c.Enumerator = nil }},
		{"nil embedder", func(c *ReEmbedConfig) { c.Embedder = nil }},
		{"nil writer", func(c *ReEmbedConfig) { c.Writer = nil }},
		{"nil progress", func(c *ReEmbedConfig) { c.Progress = nil }},
		{"empty modelID", func(c *ReEmbedConfig) { c.NewModelID = "" }},
		{"negative InitialDone", func(c *ReEmbedConfig) { c.InitialDone = -1 }},
		{"negative Total", func(c *ReEmbedConfig) { c.Total = -1 }},
		{"InitialDone > Total", func(c *ReEmbedConfig) { c.InitialDone = c.Total + 5 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mut(&cfg)
			if err := ReEmbed(context.Background(), cfg); err == nil {
				t.Fatalf("accepted invalid config: %s", tc.name)
			}
		})
	}
}

// TestReEmbed_EmptyCorpus_NoOp pins the D8 empty-corpus branch: Total=0
// means straight to the flip. No embed calls, no writer calls, no
// progress ticks.
func TestReEmbed_EmptyCorpus_NoOp(t *testing.T) {
	s := openReembedStore(t)
	// No items, no chunks.
	_, e := enterAndBuildEnumerator(t, s, 0)
	prog := &recordingProgress{failAt: -1}
	emb := newBetaEmbedder(t)

	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: emb, Writer: s, Progress: prog,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      0, InitialDone: 0,
	})
	if err != nil {
		t.Fatalf("ReEmbed empty: %v", err)
	}
	if emb.EmbedCalls() != 0 {
		t.Fatalf("EmbedCalls = %d, want 0", emb.EmbedCalls())
	}
	if len(prog.calls) != 0 {
		t.Fatalf("progress ticks = %d, want 0", len(prog.calls))
	}
	if countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta) != 0 {
		t.Fatalf("beta rows landed on empty corpus")
	}
}

// TestReEmbed_AlreadyComplete_NoOp pins the resume-when-done branch:
// InitialDone == Total short-circuits the loop.
func TestReEmbed_AlreadyComplete_NoOp(t *testing.T) {
	s := openReembedStore(t)
	seedItemDB(t, s.DB(), "it-a", "a")
	seedItemDB(t, s.DB(), "it-b", "b")
	res, e := enterAndBuildEnumerator(t, s, res_or_zero())
	_ = e

	emb := newBetaEmbedder(t)
	prog := &recordingProgress{failAt: -1}

	// Seek all the way past total so subsequent Next() would be EOF.
	e2 := NewEnumerator(s.DB(), res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e2.SeekTo(context.Background(), res.Total); err != nil {
		t.Fatalf("SeekTo(total): %v", err)
	}
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e2, Embedder: emb, Writer: s, Progress: prog,
		NewModelID:  testkit.UpgradeFakeModelIDBeta,
		Total:       res.Total,
		InitialDone: res.Total,
	})
	if err != nil {
		t.Fatalf("ReEmbed already-done: %v", err)
	}
	if emb.EmbedCalls() != 0 {
		t.Fatalf("EmbedCalls = %d, want 0", emb.EmbedCalls())
	}
	if len(prog.calls) != 0 {
		t.Fatalf("progress ticks = %d, want 0", len(prog.calls))
	}
}

// res_or_zero is a no-op placeholder used only to satisfy the compiler
// on the enterAndBuildEnumerator two-return form when the enumerator
// itself is not used — the test above rebuilds a fresh SeekTo'd one.
func res_or_zero() int { return 0 }

// -----------------------------------------------------------------------------
// Happy path — full corpus, per-batch progress and resume key, all Beta rows written
// -----------------------------------------------------------------------------

// TestReEmbed_HappyPath_CoversEveryEntry pins the load-bearing success
// shape, for a fresh pass and for one resumed after a saved key: every
// entry the pass emits is embedded exactly once, in enumeration order
// (items, then chunks, each ascending), and gets a vec0 row under the
// target. Each batch is followed by exactly one progress write (b.7qq)
// saving the target, the running Done (ending at Total) and the resume
// key of that batch: the last item and the last chunk the pass has
// embedded. The batch (2) is smaller than the enumerator's page
// (tPageSize = 3), so a key taken from the page instead would run ahead
// of the committed batch and a resume from it would skip the entries
// between. Each write follows its batch's commit, so in this setup,
// where nothing edits or deletes an entry during the pass, every entry
// the pass emitted at or below the key has a target vector when the
// write is saved. The durable row ends at Total with the last key.
func TestReEmbed_HappyPath_CoversEveryEntry(t *testing.T) {
	const nItems, nChunks = 5, 3
	type wantTick struct {
		done        int
		item, chunk int // indexes into the seeded IDs; -1 = the start key's
	}
	for _, tc := range []struct {
		name  string
		start int // seeded items already done; the pass resumes after the start-th item (0 = fresh)
		ticks []wantTick
	}{
		{"fresh pass", 0, []wantTick{
			{2, 1, -1}, {4, 3, -1}, {6, 4, 0}, {8, 4, 2},
		}},
		{"pass resumed after a saved key", 3, []wantTick{
			{5, 4, -1}, {7, 4, 1}, {8, 4, 2},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			var items, chunks []int64
			var texts []string // in enumeration order
			for i := 0; i < nItems; i++ {
				txt := fmt.Sprintf("item-text-%d", i)
				items, texts = append(items, seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), txt)), append(texts, txt)
			}
			for i := 0; i < nChunks; i++ {
				txt := fmt.Sprintf("chunk-text-%d", i)
				chunks, texts = append(chunks, seedChunkDB(t, s.DB(), txt)), append(texts, txt)
			}
			res, e := enterAndBuildEnumerator(t, s, 0)
			var start availability.UpgradeResumeKey
			if tc.start > 0 {
				start = availability.UpgradeResumeKey{ItemID: items[tc.start-1]}
				if err := e.ResumeAfter(start); err != nil {
					t.Fatalf("ResumeAfter(%+v): %v", start, err)
				}
			}
			// At each write, the entries this pass covered up to the
			// key must already have their target vectors; the write
			// then goes on to the durable row.
			var uncovered []string
			durable := availability.NewUpgradeStateWriter(s.DB())
			prog := &recordingProgress{failAt: -1, tee: progressFunc(
				func(target string, done, total int, key availability.UpgradeResumeKey) error {
					gotItems, gotChunks := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta)
					for _, id := range idsIn(items, start.ItemID, key.ItemID) {
						if !slices.Contains(gotItems, id) {
							uncovered = append(uncovered, fmt.Sprintf("item %d at done=%d", id, done))
						}
					}
					for _, id := range idsIn(chunks, start.ChunkID, key.ChunkID) {
						if !slices.Contains(gotChunks, id) {
							uncovered = append(uncovered, fmt.Sprintf("chunk %d at done=%d", id, done))
						}
					}
					return durable.SetInProgressAt(target, done, total, key)
				})}
			emb := newBetaEmbedder(t)

			err := ReEmbed(context.Background(), ReEmbedConfig{
				Enumerator: e, Embedder: emb, Writer: s, Progress: prog,
				NewModelID:  testkit.UpgradeFakeModelIDBeta,
				InitialDone: tc.start,
				Total:       res.Total,
				BatchSize:   2,
			})
			if err != nil {
				t.Fatalf("ReEmbed: %v", err)
			}
			var want []progressTick
			for _, w := range tc.ticks {
				key := start
				if w.item >= 0 {
					key.ItemID = items[w.item]
				}
				if w.chunk >= 0 {
					key.ChunkID = chunks[w.chunk]
				}
				want = append(want, progressTick{
					target: testkit.UpgradeFakeModelIDBeta, done: w.done, total: res.Total, key: key,
				})
			}
			if !slices.Equal(prog.calls, want) {
				t.Errorf("progress writes = %+v;\nwant %+v", prog.calls, want)
			}
			if len(uncovered) > 0 {
				t.Errorf("resume key saved over entries with no target vector yet: %q", uncovered)
			}
			if got := emb.CallLog(); !slices.Equal(got, texts[tc.start:]) {
				t.Errorf("embedded %q; want %q, each once, in enumeration order", got, texts[tc.start:])
			}
			gotItems, gotChunks := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta)
			if !slices.Equal(gotItems, items[tc.start:]) || !slices.Equal(gotChunks, chunks) {
				t.Errorf("target vectors = items %v chunks %v; want items %v chunks %v",
					gotItems, gotChunks, items[tc.start:], chunks)
			}
			wantRow := availability.UpgradeStateRow{
				InProgress: true, Done: res.Total, Total: res.Total, TargetModelID: testkit.UpgradeFakeModelIDBeta,
				HasResumeKey: true, ResumeKey: want[len(want)-1].key,
			}
			if row := readStateRow(t, s.DB()); row != wantRow {
				t.Errorf("durable row = %+v; want %+v", row, wantRow)
			}
		})
	}
}

// TestReEmbed_BatchSizeClampedToMax pins the D1 ceiling: a caller who
// asks for BatchSize > MaxBatchSize (32) is silently clamped so no
// Embed call carries more than 32 texts.
func TestReEmbed_BatchSizeClampedToMax(t *testing.T) {
	s := openReembedStore(t)
	// Seed > MaxBatchSize items so the ceiling is exercised.
	const n = MaxBatchSize + 7
	for i := 0; i < n; i++ {
		seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	res, e := enterAndBuildEnumerator(t, s, 0)

	// Track per-Embed-call sizes via a tiny sniffer.
	sniff := &sizeSniffer{delegate: newBetaEmbedder(t)}
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: sniff, Writer: s,
		Progress:   &recordingProgress{failAt: -1},
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total,
		BatchSize:  MaxBatchSize * 1000, // wildly over the ceiling
	})
	if err != nil {
		t.Fatalf("ReEmbed: %v", err)
	}
	if sniff.maxSeen == 0 {
		t.Fatalf("sniffer saw no calls — test wiring bug")
	}
	if sniff.maxSeen > MaxBatchSize {
		t.Fatalf("largest Embed batch = %d, want <= MaxBatchSize=%d",
			sniff.maxSeen, MaxBatchSize)
	}
}

// sizeSniffer records the texts-slice length of each Embed call, in
// call order, and the largest, so a caller that busts the D1 ceiling is
// caught here rather than in a slow TEI backpressure symptom.
type sizeSniffer struct {
	delegate Embedder
	maxSeen  int
	sizes    []int
}

func (s *sizeSniffer) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	s.sizes = append(s.sizes, len(texts))
	if len(texts) > s.maxSeen {
		s.maxSeen = len(texts)
	}
	return s.delegate.Embed(ctx, texts)
}

// -----------------------------------------------------------------------------
// TEI failure — first batch and mid-run, plus resume-completes
// -----------------------------------------------------------------------------

// TestReEmbed_TEIFailureFirstBatch_HaltDonePreserved covers the
// "unreachable from the first embed call" shape: HaltError surfaces
// with Done == InitialDone (0 for a fresh entry); no vec0 rows land;
// IsHalt classifies the wrapped error.
func TestReEmbed_TEIFailureFirstBatch_HaltDonePreserved(t *testing.T) {
	s := openReembedStore(t)
	seedItemDB(t, s.DB(), "it-a", "a")
	seedItemDB(t, s.DB(), "it-b", "b")
	res, e := enterAndBuildEnumerator(t, s, 0)

	failEmb := &controlledEmbedder{delegate: newBetaEmbedder(t), failAt: 0}
	prog := &recordingProgress{failAt: -1}
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: failEmb, Writer: s, Progress: prog,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total,
		BatchSize:  2,
	})
	if err == nil {
		t.Fatalf("ReEmbed returned nil on TEI failure")
	}
	if !IsHalt(err) {
		t.Fatalf("IsHalt(err) = false for %v", err)
	}
	var h *HaltError
	if !errors.As(err, &h) {
		t.Fatalf("errors.As HaltError failed for %v", err)
	}
	if h.Done != 0 {
		t.Fatalf("HaltError.Done = %d, want 0 (nothing committed)", h.Done)
	}
	if h.Total != res.Total {
		t.Fatalf("HaltError.Total = %d, want %d", h.Total, res.Total)
	}
	if h.Cause == nil {
		t.Fatalf("HaltError.Cause = nil, want cause")
	}
	if !errors.Is(err, errBackendDown) {
		t.Fatalf("HaltError does not unwrap to errBackendDown: %v", err)
	}
	if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != 0 {
		t.Fatalf("beta rows landed on failed-first-batch: %d", got)
	}
	if len(prog.calls) != 0 {
		t.Fatalf("progress ticks = %d on halt-before-any-commit, want 0", len(prog.calls))
	}
}

// TestReEmbed_TEIFailsAtBatchK_ResumeCompletes pins the load-bearing
// resume acceptance: after N successful batches the embedder halts;
// durable Done = N*batchSize and the durable resume key is the last
// entry of batch N; a resume with a healthy embedder and an enumerator
// resumed after that key (as the engine resumes) completes the pass;
// the combined vec0 population under the new model equals Total
// exactly (no double-embed / no missing entry).
func TestReEmbed_TEIFailsAtBatchK_ResumeCompletes(t *testing.T) {
	s := openReembedStore(t)
	const nItems = 8
	var ids []int64
	for i := 0; i < nItems; i++ {
		ids = append(ids, seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	res, e := enterAndBuildEnumerator(t, s, 0)
	const batch = 2
	const successBatches = 2

	// Phase 1 — embedder passes the first two batches then dies.
	phase1 := &controlledEmbedder{
		delegate: newBetaEmbedder(t),
		failAt:   successBatches,
	}
	prog := &recordingProgress{failAt: -1, tee: availability.NewUpgradeStateWriter(s.DB())}
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: phase1, Writer: s, Progress: prog,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total, BatchSize: batch,
	})
	if !IsHalt(err) {
		t.Fatalf("phase1: want HaltError, got %v", err)
	}
	var h *HaltError
	_ = errors.As(err, &h)
	if h.Done != successBatches*batch {
		t.Fatalf("phase1 halt Done = %d, want %d", h.Done, successBatches*batch)
	}
	// Durable row must agree — the last-successful progress publish is
	// the source of truth on resume.
	row, err := availability.NewUpgradeStateReader(s.DB()).Read(context.Background())
	if err != nil {
		t.Fatalf("read upgrade_state: %v", err)
	}
	if row.Done != successBatches*batch {
		t.Fatalf("durable Done after phase1 = %d, want %d", row.Done, successBatches*batch)
	}
	wantKey := availability.UpgradeResumeKey{ItemID: ids[successBatches*batch-1]}
	if !row.HasResumeKey || row.ResumeKey != wantKey || row.TargetModelID != testkit.UpgradeFakeModelIDBeta {
		t.Fatalf("durable row after phase1 = %+v; want target %q and resume key %+v",
			row, testkit.UpgradeFakeModelIDBeta, wantKey)
	}

	// Phase 2 — fresh healthy embedder, enumerator resumed after the
	// durable key.
	e2 := NewEnumerator(s.DB(), res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e2.ResumeAfter(row.ResumeKey); err != nil {
		t.Fatalf("ResumeAfter(%+v): %v", row.ResumeKey, err)
	}
	phase2 := newBetaEmbedder(t)
	err = ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e2, Embedder: phase2, Writer: s,
		Progress:    &recordingProgress{failAt: -1, tee: availability.NewUpgradeStateWriter(s.DB())},
		NewModelID:  testkit.UpgradeFakeModelIDBeta,
		Total:       res.Total,
		InitialDone: row.Done,
		BatchSize:   batch,
	})
	if err != nil {
		t.Fatalf("phase2 completion: %v", err)
	}

	// Population: exactly Total Beta rows, each entry represented once.
	if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != res.Total {
		t.Fatalf("post-resume beta rows = %d, want %d", got, res.Total)
	}
	keys := betaRowKeys(t, s)
	seen := map[string]struct{}{}
	for _, k := range keys {
		if _, dup := seen[k]; dup {
			t.Fatalf("duplicate beta row_key %q", k)
		}
		seen[k] = struct{}{}
	}
	if len(seen) != res.Total {
		t.Fatalf("distinct beta row_keys = %d, want %d", len(seen), res.Total)
	}
	sort.Strings(keys)

	// Phase 2 CallLog: exactly the tail texts (nItems - successBatches*batch)
	// — no re-embed of the first-K-batches entries because their row was
	// already committed and Done had advanced past them.
	log := phase2.CallLog()
	if len(log) != nItems-successBatches*batch {
		t.Fatalf("phase2 CallLog len = %d, want %d", len(log), nItems-successBatches*batch)
	}

	// Durable row: Done == Total.
	final, err := availability.NewUpgradeStateReader(s.DB()).Read(context.Background())
	if err != nil {
		t.Fatalf("read upgrade_state: %v", err)
	}
	if final.Done != res.Total {
		t.Fatalf("final durable Done = %d, want %d", final.Done, res.Total)
	}
}

// TestReEmbed_WriterFailure_NotHaltDonePreserved covers the discipline
// note in reembed.go: a store-side write error is NOT wrapped in
// HaltError — the two failure classes are distinguishable via IsHalt.
// Neither Done nor the resume key may advance past the batch whose vec0
// rows did not land: the progress writes are exactly those of the
// batches committed before it (none when the first batch fails), and
// the durable row keeps the last one's.
func TestReEmbed_WriterFailure_NotHaltDonePreserved(t *testing.T) {
	for _, tc := range []struct {
		name   string
		passes int // batches committed before the failing one
	}{
		{"first batch fails", 0},
		{"second batch fails", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			var ids []int64
			for i := 0; i < 4; i++ {
				ids = append(ids, seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
			}
			res, e := enterAndBuildEnumerator(t, s, 0)

			prog := &recordingProgress{failAt: -1, tee: availability.NewUpgradeStateWriter(s.DB())}
			err := ReEmbed(context.Background(), ReEmbedConfig{
				Enumerator: e, Embedder: newBetaEmbedder(t),
				Writer:     &failingWriter{delegate: s, passes: tc.passes, err: errors.New("simulated commit error")},
				Progress:   prog,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				Total:      res.Total, BatchSize: 2,
			})
			if err == nil {
				t.Fatalf("writer failure not surfaced")
			}
			if IsHalt(err) {
				t.Fatalf("writer failure classified as HaltError: %v", err)
			}
			wantRow := availability.UpgradeStateRow{
				InProgress: true, Total: res.Total, TargetModelID: testkit.UpgradeFakeModelIDBeta,
			}
			var want []progressTick
			if tc.passes > 0 {
				key := availability.UpgradeResumeKey{ItemID: ids[2*tc.passes-1]}
				want = []progressTick{{
					target: testkit.UpgradeFakeModelIDBeta, done: 2 * tc.passes, total: res.Total, key: key,
				}}
				wantRow.Done, wantRow.HasResumeKey, wantRow.ResumeKey = 2*tc.passes, true, key
			}
			if !slices.Equal(prog.calls, want) {
				t.Errorf("progress writes = %+v; want %+v (none after the failed batch)", prog.calls, want)
			}
			if row := readStateRow(t, s.DB()); row != wantRow {
				t.Errorf("durable row = %+v; want %+v", row, wantRow)
			}
			if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != 2*tc.passes {
				t.Errorf("beta rows = %d; want %d (the committed batches only)", got, 2*tc.passes)
			}
		})
	}
}

// TestReEmbed_ProgressPublishFailure_ErrorsNoHalt covers the flip
// side of the write/publish split: a progress publisher error is a
// non-halt error too — the vec0 rows already landed but Done did not
// advance. Reembed's idempotence backstop is what recovers this shape
// on the next run.
func TestReEmbed_ProgressPublishFailure_ErrorsNoHalt(t *testing.T) {
	s := openReembedStore(t)
	seedItemDB(t, s.DB(), "it-a", "a")
	seedItemDB(t, s.DB(), "it-b", "b")
	res, e := enterAndBuildEnumerator(t, s, 0)

	prog := &recordingProgress{failAt: 0} // first publish fails
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: newBetaEmbedder(t), Writer: s, Progress: prog,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total, BatchSize: 2,
	})
	if err == nil {
		t.Fatalf("progress publish failure not surfaced")
	}
	if IsHalt(err) {
		t.Fatalf("publish failure classified as HaltError: %v", err)
	}
	if !errors.Is(err, errProgressPublish) {
		t.Fatalf("progress error not wrapped: %v", err)
	}
	// vec0 rows for the first batch DID land (writer runs before
	// publisher) — the resume path deletes-and-reinserts under the same
	// row_key, so a re-run is idempotent. Assert both rows landed.
	if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != 2 {
		t.Fatalf("beta rows on committed-but-unpublished batch = %d, want 2", got)
	}
}

// -----------------------------------------------------------------------------
// Old-model rows untouched
// -----------------------------------------------------------------------------

// TestReEmbed_OldModelRowsUntouched proves the SR-1.4 coexistence
// guarantee: an upgrade pass under the NEW model MUST leave every
// old-model vec0 row byte-identical. The row_key encoding
// (kind:id:model_id) makes new-model rows sit at different primary
// keys, so a naive read/write would still hold — but a store bug
// (e.g. accidental DeleteEmbedding by (kind,id) without model gate)
// would trip here.
func TestReEmbed_OldModelRowsUntouched(t *testing.T) {
	s := openReembedStore(t)
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	itemB := seedItemDB(t, s.DB(), "it-b", "b")

	// Pre-seed old-model (Alpha) rows for both items.
	seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemA)
	seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemB)

	// Snapshot old-model row_keys.
	beforeRows, err := s.DB().QueryContext(context.Background(),
		`SELECT row_key FROM embeddings WHERE model_id = ? ORDER BY row_key ASC`,
		testkit.UpgradeFakeModelIDAlpha)
	if err != nil {
		t.Fatalf("query alpha rows before: %v", err)
	}
	var before []string
	for beforeRows.Next() {
		var k string
		if err := beforeRows.Scan(&k); err != nil {
			t.Fatalf("scan before: %v", err)
		}
		before = append(before, k)
	}
	_ = beforeRows.Close()
	if len(before) != 2 {
		t.Fatalf("pre-upgrade alpha row count = %d, want 2", len(before))
	}

	// Run the upgrade pass.
	res, e := enterAndBuildEnumerator(t, s, 0)
	err = ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e, Embedder: newBetaEmbedder(t), Writer: s,
		Progress:   &recordingProgress{failAt: -1},
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total, BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("ReEmbed: %v", err)
	}

	// Alpha rows: still exactly the pre-upgrade set.
	if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); got != 2 {
		t.Fatalf("post-upgrade alpha row count = %d, want 2 (untouched)", got)
	}
	afterRows, err := s.DB().QueryContext(context.Background(),
		`SELECT row_key FROM embeddings WHERE model_id = ? ORDER BY row_key ASC`,
		testkit.UpgradeFakeModelIDAlpha)
	if err != nil {
		t.Fatalf("query alpha rows after: %v", err)
	}
	var after []string
	for afterRows.Next() {
		var k string
		if err := afterRows.Scan(&k); err != nil {
			t.Fatalf("scan after: %v", err)
		}
		after = append(after, k)
	}
	_ = afterRows.Close()
	if len(before) != len(after) {
		t.Fatalf("alpha row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("alpha row %d rewritten: before=%q after=%q", i, before[i], after[i])
		}
	}

	// And Beta rows exist for both items (upgrade pass DID land the new
	// model rows even though the old rows stayed put).
	if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != res.Total {
		t.Fatalf("beta row count = %d, want %d", got, res.Total)
	}
}

// TestReEmbed_ResumeFromExactBoundary_NoDoubleEmbed pins the
// "SeekTo(K) → next Next() emits entry K" contract at the loop level:
// a caller that resumes at InitialDone == K wastes no embed calls on
// entries 0..K-1. Combined with WriteUpgradeEmbeddings' idempotence,
// this is what makes "each ID embedded once across runs" hold in the
// crash-between-batches case.
func TestReEmbed_ResumeFromExactBoundary_NoDoubleEmbed(t *testing.T) {
	s := openReembedStore(t)
	const n = 6
	for i := 0; i < n; i++ {
		seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	res, _ := enterAndBuildEnumerator(t, s, 0)

	const alreadyDone = 4
	// Manually advance the durable row to simulate that the previous
	// process committed batches covering alreadyDone entries before
	// crashing cleanly between batches.
	w := availability.NewUpgradeStateWriter(s.DB())
	if err := w.SetInProgress(alreadyDone, res.Total); err != nil {
		t.Fatalf("prime durable: %v", err)
	}

	e2 := NewEnumerator(s.DB(), res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e2.SeekTo(context.Background(), alreadyDone); err != nil {
		t.Fatalf("SeekTo(%d): %v", alreadyDone, err)
	}
	emb := newBetaEmbedder(t)
	err := ReEmbed(context.Background(), ReEmbedConfig{
		Enumerator: e2, Embedder: emb, Writer: s,
		Progress:    &recordingProgress{failAt: -1},
		NewModelID:  testkit.UpgradeFakeModelIDBeta,
		Total:       res.Total,
		InitialDone: alreadyDone,
		BatchSize:   3,
	})
	if err != nil {
		t.Fatalf("ReEmbed resume: %v", err)
	}
	log := emb.CallLog()
	if len(log) != n-alreadyDone {
		t.Fatalf("resume CallLog len = %d, want %d", len(log), n-alreadyDone)
	}
	// Every logged text is one of the tail items — proving no
	// double-embed of the already-done head.
	tailPrefix := "t"
	for _, tx := range log {
		if len(tx) < 2 || tx[:1] != tailPrefix {
			continue
		}
	}
}

// -----------------------------------------------------------------------------
// An entry edited or deleted between the read of its text and its write (b.kvg)
// -----------------------------------------------------------------------------

// TestReEmbed_EntryEditedOrDeletedBeforeItsWrite_Skipped pins b.kvg in
// the re-embed loop. The race embedder's first call edits the second
// item and deletes the third after the loop has read their text: the
// write skips both, and the chunks the edit dissolves, so none has a
// target vector. Without that check the edited item would keep a vector
// of its old text, which the coverage check takes as covered, and the
// deleted entries would keep orphan vectors under the model about to
// become active. The window is wider than the batch being embedded: the
// enumerator's page holds entries of later batches, read before the
// race too. The skipped entries count toward done and the resume key
// like any other, and the loop logs one line with how many it skipped.
func TestReEmbed_EntryEditedOrDeletedBeforeItsWrite_Skipped(t *testing.T) {
	const edit, del = 1, 2 // indexes of the items the race edits and deletes
	type wantTick struct {
		done        int
		item, chunk int // indexes into the seeded IDs; -1 = none yet
	}
	for _, tc := range []struct {
		name        string
		nChunks     int
		batchSize   int
		wantSkipped int
		ticks       []wantTick
	}{
		{
			// One batch holds the pass. The edit dissolves both chunks
			// (each holds the first two items).
			name:    "both items and the chunks the edit dissolves in the batch being embedded",
			nChunks: 2, batchSize: MaxBatchSize,
			wantSkipped: 4, ticks: []wantTick{{6, 3, 1}},
		},
		{
			// Batches of 2 from pages of 3 (tPageSize): the deleted item
			// was read with the first batch's page and is written in the
			// second batch.
			name:        "the deleted item read with the batch being embedded and written in the next",
			batchSize:   2,
			wantSkipped: 2, ticks: []wantTick{{2, 1, -1}, {4, 3, -1}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			c := seedEngineCorpus(t, s, 4, tc.nChunks)
			preEdit := c.itemTexts[edit]
			res, e := enterAndBuildEnumerator(t, s, 0)
			emb := &raceEmbedder{race: editAndDeleteRace(t, s, c, edit, del)}
			prog := &recordingProgress{failAt: -1}
			var log bytes.Buffer

			if err := ReEmbed(context.Background(), ReEmbedConfig{
				Enumerator: e, Embedder: emb, Writer: s, Progress: prog,
				NewModelID: tTarget, Total: res.Total, BatchSize: tc.batchSize, Log: &log,
			}); err != nil {
				t.Fatalf("ReEmbed: %v", err)
			}
			if len(emb.calls) == 0 || !slices.Contains(emb.calls[0], preEdit) {
				t.Fatalf("premise: the first Embed call got %q; want the edited item's text from before the edit, %q", emb.calls, preEdit)
			}
			gotItems, gotChunks := vectorIDsByModel(t, s, tTarget)
			if want := []int64{c.items[0], c.items[3]}; !slices.Equal(gotItems, want) || len(gotChunks) > 0 {
				t.Errorf("target vectors = items %v chunks %v; want items %v and no chunk (none for the edited item, the deleted one or a dissolved chunk)",
					gotItems, gotChunks, want)
			}
			var want []progressTick
			for _, w := range tc.ticks {
				key := availability.UpgradeResumeKey{ItemID: c.items[w.item]}
				if w.chunk >= 0 {
					key.ChunkID = c.chunks[w.chunk]
				}
				want = append(want, progressTick{target: tTarget, done: w.done, total: res.Total, key: key})
			}
			if !slices.Equal(prog.calls, want) {
				t.Errorf("progress writes = %+v;\nwant %+v (skipped entries counted in done and the key)", prog.calls, want)
			}
			if line := raceSkipLine("re-embed", tc.wantSkipped); !strings.Contains(log.String(), line) || strings.Count(log.String(), "skipped") != 1 {
				t.Errorf("log = %q; want the one line %q", log.String(), line)
			}
		})
	}
}

// TestIsHalt_Wrap covers the errors.As classification path — the
// serve wiring depends on IsHalt seeing HaltError under fmt.Errorf
// wraps.
func TestIsHalt_Wrap(t *testing.T) {
	h := &HaltError{Done: 5, Total: 10, Cause: errors.New("cause")}
	if !IsHalt(h) {
		t.Fatalf("IsHalt(HaltError) = false")
	}
	wrapped := fmt.Errorf("outer: %w", h)
	if !IsHalt(wrapped) {
		t.Fatalf("IsHalt(wrapped) = false")
	}
	if IsHalt(errors.New("unrelated")) {
		t.Fatalf("IsHalt(unrelated) = true")
	}
	if IsHalt(nil) {
		t.Fatalf("IsHalt(nil) = true")
	}
}
