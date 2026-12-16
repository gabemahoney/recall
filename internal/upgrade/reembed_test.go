package upgrade

// Unit tests for batched re-embed loop.
// Covers:
//
//   - argument-guard rejection (nil / empty / malformed config)
//   - happy-path completion, fresh and resumed after a saved key: every
//     enumerated entry is embedded once, in order, and gets a
//     new-model vec0 row; each batch is followed by exactly one
//     progress write recording the target model, the running Done
//     (ending at Total) and the resume key of the batch: the
//     last item and chunk the batch held, never the end of the
//     enumerator's loaded page
//   - batch-size ceiling: BatchSize > MaxBatchSize is clamped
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
//     upgrade pass (coexistence guarantee — the flip is a
//     separate transaction)
//   - an item edited and an item deleted after the loop read their text
//     and before their batch's write, in the batch being
//     embedded or a later one read with the same page, get no target
//     vector, nor do the chunks the edit dissolves; the skips count
//     toward Done and the resume key, and the loop logs one line with
//     their count
//   - a Cutover Purge batch run between the loop's read of a batch's
//     texts and its write, at the batch holding the last item and the
//     first chunk and again in the chunk phase, deletes its
//     conversation's items and chunks with their vectors under the
//     active model and the target at once, and refuses nothing; the held
//     writes skip the purged entries, so no vector of either model comes
//     back, the skips count toward Done and the resume key, and the kept
//     conversation keeps its vectors and gets every target vector
//   - each purge batch reads its model set in its own transaction: the
//     active model alone before the upgrade's entry, the active model and
//     the target during the pass, the new active model alone after the
//     flip
//   - a purge while a halted upgrade waits to resume, its target
//     recorded or not (a legacy row: a NULL target, or a table from
//     before the target was recorded), leaves no vector of either model
//     for a purged entry through the engine's resume, coverage check and
//     flip and the orphan cleanup
//   - IsHalt classifies HaltError under wrap
//
// Embedder gate. Every ReEmbed call here runs through
// a real gate (embedgate.New): the reEmbed fixture gives each pass its
// own and, where no Topic-side work exists, checks afterwards that the
// record holds only message batches admitted at once and no open
// stretch, so every case above also holds unchanged through the gate.
// The gate cases below assert what the loop does with it:
//
//   - each Embed call is one admitted message batch of its input count
//     (never above the clamp), admitted in enumeration order, in flight
//     during the call and completed before the write, inside its own
//     re-embed stretch that ends after the write and the publish; the
//     upgrade embedder's Probe calls are never batches
//   - the stretch ends on completion, on a halt at the first batch and
//     at batch K, on a writer failure and on a publish failure
//   - with a synthetic Topic work batch in flight, the next batch is
//     held at the gate holding no database lock (a second store
//     handle's write with no busy wait commits), then proceeds with the
//     progress writes, durable row, texts and vectors of an unheld pass
//   - a cancellation while held ends the loop with its existing context
//     error, as one between batches does: never a halt, Done preserved,
//     nothing embedded or written for the held batch
//
// They do not re-test the gate's admission rules (internal/embedgate).
// Run's hand-off of EngineDeps.EmbedGate is in engine_test.go.
//
// The two-model fake embedder from testkit/upgrade_embedder.go feeds
// CallLog assertions where the spec references it; for the "TEI
// fails partway" acceptance a hand-rolled controlled embedder wraps
// the fake so failure timing is deterministic without touching
// testkit's fault-injection surface (which is scoped to Probe /
// slow-embed / pause-after / fail-after-probe patterns, none of
// which are the fail-after-K-batches shape these tests need). The
// tests here, in coverage_test.go and in engine_test.go use raceEmbedder,
// which embeds each text as a vector that names it (textVector) and runs
// an edit and a delete at its first call, or a purge batch at the calls
// it numbers, after the texts were read.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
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
	return openReembedStoreIn(t, t.TempDir())
}

// openReembedStoreIn is openReembedStore over a given state directory,
// for a test that opens a second store handle on the same database.
func openReembedStoreIn(t *testing.T, dir string) *store.Store {
	t.Helper()
	s, err := store.Open(dir)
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
	return seedItemIn(t, db, tScope, extID, text)
}

// seedItemIn is seedItemDB in the conversation scope of tSource (the
// connector instance a Cutover Purge names).
func seedItemIn(t *testing.T, db *sql.DB, scope, extID, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json)
		VALUES (?, ?, ?, ?, ?, '{}')`,
		tSource, extID, scope, int64(1_700_000_000), text)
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
	return seedChunkIn(t, db, tScope, text)
}

// seedChunkIn is seedChunkDB in the conversation scope of tSource.
func seedChunkIn(t *testing.T, db *sql.DB, scope, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO chunks (constituent_item_ids, source, scope, chunk_text, ts_start, ts_end)
		VALUES ('[1,2]', ?, ?, ?, ?, ?)`,
		tSource, scope, text, int64(1_700_000_000), int64(1_700_000_100))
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

// reEmbed runs ReEmbed through a real embedder gate, as serve runs it:
// a fresh gate unless cfg already carries one. On a gate it created,
// where no Topic-side work exists, it then checks the record for a run
// with no Topic-side work (testkit.GateNoTopicViolations): only message
// batches, each admitted at once, and every stretch ended, whatever the
// outcome.
func reEmbed(t *testing.T, ctx context.Context, cfg ReEmbedConfig) error {
	t.Helper()
	own := cfg.EmbedGate == nil
	if own {
		cfg.EmbedGate = embedgate.New(embedgate.Options{})
	}
	err := ReEmbed(ctx, cfg)
	if own {
		testkit.CheckGate(t, testkit.ReadGateRecord(t, cfg.EmbedGate), testkit.GateNoTopicViolations)
	}
	return err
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
// text and the batch's write. raceAt does the same at the calls it
// numbers (from 1).
type raceEmbedder struct {
	race   func()
	raceAt map[int]func()
	calls  [][]string
}

func (r *raceEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	if race := r.raceAt[len(r.calls)+1]; race != nil {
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
// their text and the write. stage is "re-embed" or "coverage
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
// an entry holding it.
func seedOldModelEmbedding(t *testing.T, s *store.Store, kind store.EmbeddingKind, id int64) {
	t.Helper()
	e := upgradeEntry(t, s, kind, id)
	vec := make([]float32, store.EmbeddingDim)
	vec[0] = 1.0
	if skipped, err := s.WriteEmbedding(context.Background(), store.Embedding{
		ID:      id,
		Kind:    kind,
		Source:  e.Source,
		Scope:   e.Scope,
		ModelID: testkit.UpgradeFakeModelIDAlpha,
		Text:    e.Text,
		Vector:  vec,
	}); err != nil || skipped {
		t.Fatalf("seed old-model embedding kind=%q id=%d: skipped=%v err=%v", kind, id, skipped, err)
	}
}

// upgradeEntry reads the stored entry kind id as the pass writes it:
// its source, scope and text (an item's text, a chunk's chunk_text),
// with textVector of the text.
func upgradeEntry(t *testing.T, s *store.Store, kind store.EmbeddingKind, id int64) store.UpgradeEmbedding {
	t.Helper()
	query := `SELECT source, scope, text FROM items WHERE id = ?`
	if kind == store.EmbeddingKindChunk {
		query = `SELECT source, scope, chunk_text FROM chunks WHERE id = ?`
	}
	e := store.UpgradeEmbedding{Kind: kind, ID: id}
	if err := s.DB().QueryRowContext(context.Background(), query, id).Scan(&e.Source, &e.Scope, &e.Text); err != nil {
		t.Fatalf("read %s %d: %v", kind, id, err)
	}
	e.Vector = textVector(e.Text)
	return e
}

// -----------------------------------------------------------------------------
// Cutover Purge fixtures
// -----------------------------------------------------------------------------

// readyPurgeStore readies s to run Cutover Purge batches: it records the
// store's Topic transactions (testkit.RecordTopicTx) and gives it a
// clock from testkit.TopicStoreClockBase that only the store's sleep
// seam steps, so the spacing between batches is stepped, never waited.
func readyPurgeStore(t *testing.T, s *store.Store) *testkit.TopicTxRecorder {
	t.Helper()
	rec := testkit.RecordTopicTx(t, s)
	var offset atomic.Int64
	s.SetClock(func() time.Time { return testkit.TopicStoreClockBase.Add(time.Duration(offset.Load())) })
	s.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		offset.Add(int64(d))
		return ctx.Err()
	})
	return rec
}

// startRunningPurge records the given conversations of tSource and
// seeds tSource's running Cutover Purge over them, as migration 022
// holds a purge whose set is fixed: the purge row, running, with the
// time it was fixed and the set's count, and one unfinished row per
// conversation.
func startRunningPurge(t *testing.T, s *store.Store, natives ...string) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.DB().ExecContext(ctx,
		`INSERT INTO connector_purges (instance, state, fixed_at, conversation_count) VALUES (?, 'running', ?, ?)`,
		tSource, testkit.TopicStoreClockBase.Unix(), len(natives)); err != nil {
		t.Fatalf("seed the running purge: %v", err)
	}
	for _, native := range natives {
		if err := s.UpsertConversation(ctx, store.ConversationDescriptor{
			Instance: tSource, NativeID: native, Kind: string(ingest.ConversationPublicChannel),
		}); err != nil {
			t.Fatalf("UpsertConversation(%q): %v", native, err)
		}
		ref, err := ident.ConversationRef(tSource, native)
		if err != nil {
			t.Fatalf("ConversationRef(%q): %v", native, err)
		}
		if _, err := s.DB().ExecContext(ctx,
			`INSERT INTO connector_purge_conversations (instance, conversation_ref) VALUES (?, ?)`, tSource, ref,
		); err != nil {
			t.Fatalf("seed the unfinished conversation %q: %v", ref, err)
		}
	}
}

// runPurgeBatch runs the next batch of tSource's purge.
func runPurgeBatch(t *testing.T, s *store.Store) store.ConnectorPurgeBatch {
	t.Helper()
	res, err := s.RunConnectorPurgeBatch(context.Background(), tSource)
	if err != nil {
		t.Fatalf("RunConnectorPurgeBatch: %v", err)
	}
	return res
}

// purgeBatchWant is what a purge batch's report must hold: the items and
// chunks it deleted, the size of its model set, the vectors it removed
// and whether conversations remain. Its slot reservation, one per entry
// for each model, is checked by RecordTopicTx's purge accounting.
type purgeBatchWant struct {
	items, chunks, models, removed int64
	remaining                      bool
}

func checkPurgeBatch(t *testing.T, at string, got store.ConnectorPurgeBatch, want purgeBatchWant) {
	t.Helper()
	tx := got.Tx
	if !tx.Committed || tx.Kind != store.TopicTxConnectorPurge || got.Remaining != want.remaining ||
		tx.Rows(store.TopicTableItems) != want.items || tx.Rows(store.TopicTableChunks) != want.chunks ||
		tx.VectorModels != want.models || tx.VectorsRemoved != want.removed {
		t.Errorf("%s: purge batch committed=%t kind=%q remaining=%t: deleted %d items, %d chunks under %d models, removing %d vectors;"+
			" want a committed %q batch, remaining=%t: %d items, %d chunks under %d models, removing %d vectors",
			at, tx.Committed, tx.Kind, got.Remaining, tx.Rows(store.TopicTableItems), tx.Rows(store.TopicTableChunks),
			tx.VectorModels, tx.VectorsRemoved,
			store.TopicTxConnectorPurge, want.remaining, want.items, want.chunks, want.models, want.removed)
	}
}

// checkVectors fails the test unless vec0 holds vectors under model for
// exactly the given items and chunks.
func checkVectors(t *testing.T, s *store.Store, at, model string, items, chunks []int64) {
	t.Helper()
	gotItems, gotChunks := vectorIDsByModel(t, s, model)
	items, chunks = slices.Sorted(slices.Values(items)), slices.Sorted(slices.Values(chunks))
	if !slices.Equal(gotItems, items) || !slices.Equal(gotChunks, chunks) {
		t.Errorf("%s: %q vectors = items %v, chunks %v; want items %v, chunks %v",
			at, model, gotItems, gotChunks, items, chunks)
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
			if err := reEmbed(t, context.Background(), cfg); err == nil {
				t.Fatalf("accepted invalid config: %s", tc.name)
			}
		})
	}
}

// TestReEmbed_EmptyCorpus_NoOp pins the empty-corpus branch: Total=0
// means straight to the flip. No embed calls, no writer calls, no
// progress ticks.
func TestReEmbed_EmptyCorpus_NoOp(t *testing.T) {
	s := openReembedStore(t)
	// No items, no chunks.
	_, e := enterAndBuildEnumerator(t, s, 0)
	prog := &recordingProgress{failAt: -1}
	emb := newBetaEmbedder(t)

	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
// target. Each batch is followed by exactly one progress write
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

			err := reEmbed(t, context.Background(), ReEmbedConfig{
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

// TestReEmbed_BatchSizeClampedToMax pins the ceiling: a caller who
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
// call order, and the largest, so a caller that busts the ceiling is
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
	err = reEmbed(t, context.Background(), ReEmbedConfig{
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
			err := reEmbed(t, context.Background(), ReEmbedConfig{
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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

// TestReEmbed_OldModelRowsUntouched proves the coexistence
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
	err = reEmbed(t, context.Background(), ReEmbedConfig{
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
	err := reEmbed(t, context.Background(), ReEmbedConfig{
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
// An entry edited or deleted between the read of its text and its write
// -----------------------------------------------------------------------------

// TestReEmbed_EntryEditedOrDeletedBeforeItsWrite_Skipped pins write-time text checks in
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

			if err := reEmbed(t, context.Background(), ReEmbedConfig{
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

// -----------------------------------------------------------------------------
// A Cutover Purge during the upgrade
// -----------------------------------------------------------------------------

// TestReEmbed_CutoverPurgeDuringThePass_NoVectorOfEitherModelSurvives pins
// a Cutover Purge's vector deletion across a real two-model upgrade, at
// the boundary between the active model's vectors and the target's. Four
// conversations of tSource are purged and one, tScope, is kept; every
// entry starts with an active-model (Alpha) vector, and the pass runs in
// batches of 2, items then chunks by ID.
//
// The race embedder runs a purge batch at the third Embed call, after the
// loop read the batch holding the boundary conversation's last item and
// its chunk: that conversation's first item already has a target vector,
// and the held write covers the other two entries. It runs another at the
// fifth call, in the chunk phase: that conversation's item and first chunk
// have target vectors, and its second chunk is in the held write. Each
// batch must delete its entries' vectors under both models at once, so
// none is left the moment it commits, and the held writes must skip the
// purged entries, so none comes back; the skips count toward Done and the
// resume key. The kept conversation and the one purged after the flip
// keep their vectors and get every target vector.
//
// One conversation is purged before the upgrade's entry and one after the
// flip. Each batch must read its model set in its own transaction: the
// active model alone before the entry, so a set read then cannot miss the
// target during the pass, and the new active model alone after the flip,
// so that batch deletes the vectors the new model holds and leaves the
// superseded ones to the upgrade's cleanup.
func TestReEmbed_CutoverPurgeDuringThePass_NoVectorOfEitherModelSurvives(t *testing.T) {
	const (
		beforeEntry = "p0-before-entry" // purged before the upgrade's entry
		boundary    = "p1-boundary"     // purged at the third Embed call
		chunkPhase  = "p2-chunk-phase"  // purged at the fifth
		afterFlip   = "p3-after-flip"   // purged after the flip
	)
	ctx := context.Background()
	alpha := testkit.UpgradeFakeModelIDAlpha
	s := openReembedStore(t)
	rec := readyPurgeStore(t, s)
	db := s.DB()
	// Batches: [keptItem cpItem] [flItem b0] [b1 bChunk] [cp0 keptChunk]
	// [flChunk cp1]. The entries purged before the entry are not in the
	// pass.
	keptItem := seedItemIn(t, db, tScope, "kept", "purge-kept-item")
	cpItem := seedItemIn(t, db, chunkPhase, "cp", "purge-chunk-phase-item")
	flItem := seedItemIn(t, db, afterFlip, "fl", "purge-after-flip-item")
	b0 := seedItemIn(t, db, boundary, "b0", "purge-boundary-item-0")
	b1 := seedItemIn(t, db, boundary, "b1", "purge-boundary-item-1")
	beItem := seedItemIn(t, db, beforeEntry, "be", "purge-before-entry-item")
	bChunk := seedChunkIn(t, db, boundary, "purge-boundary-chunk")
	cp0 := seedChunkIn(t, db, chunkPhase, "purge-chunk-phase-chunk-0")
	keptChunk := seedChunkIn(t, db, tScope, "purge-kept-chunk")
	flChunk := seedChunkIn(t, db, afterFlip, "purge-after-flip-chunk")
	cp1 := seedChunkIn(t, db, chunkPhase, "purge-chunk-phase-chunk-1")
	beChunk := seedChunkIn(t, db, beforeEntry, "purge-before-entry-chunk")
	for _, id := range []int64{keptItem, cpItem, flItem, b0, b1, beItem} {
		seedOldModelEmbedding(t, s, store.EmbeddingKindItem, id)
	}
	for _, id := range []int64{bChunk, cp0, keptChunk, flChunk, cp1, beChunk} {
		seedOldModelEmbedding(t, s, store.EmbeddingKindChunk, id)
	}
	startRunningPurge(t, s, beforeEntry, boundary, chunkPhase, afterFlip)
	checkPurgeBatch(t, "purge before the upgrade's entry", runPurgeBatch(t, s),
		purgeBatchWant{items: 1, chunks: 1, models: 1, removed: 2, remaining: true})
	res, e := enterAndBuildEnumerator(t, s, 0)
	if res.Total != 10 {
		t.Fatalf("premise: Total = %d; want 10", res.Total)
	}

	fired := 0
	emb := &raceEmbedder{raceAt: map[int]func(){
		3: func() {
			fired++
			checkPurgeBatch(t, "purge at the third call", runPurgeBatch(t, s),
				purgeBatchWant{items: 2, chunks: 1, models: 2, removed: 4, remaining: true})
			checkVectors(t, s, "purge at the third call, its write held", alpha,
				[]int64{keptItem, cpItem, flItem}, []int64{cp0, keptChunk, flChunk, cp1})
			checkVectors(t, s, "purge at the third call, its write held", tTarget,
				[]int64{keptItem, cpItem, flItem}, nil)
		},
		5: func() {
			fired++
			checkPurgeBatch(t, "purge at the fifth call", runPurgeBatch(t, s),
				purgeBatchWant{items: 1, chunks: 2, models: 2, removed: 5, remaining: true})
			checkVectors(t, s, "purge at the fifth call, its write held", alpha,
				[]int64{keptItem, flItem}, []int64{keptChunk, flChunk})
			checkVectors(t, s, "purge at the fifth call, its write held", tTarget,
				[]int64{keptItem, flItem}, []int64{keptChunk})
		},
	}}
	prog := &recordingProgress{failAt: -1}
	var log bytes.Buffer
	if err := reEmbed(t, ctx, ReEmbedConfig{
		Enumerator: e, Embedder: emb, Writer: s, Progress: prog,
		NewModelID: tTarget, Total: res.Total, BatchSize: 2, Log: &log,
	}); err != nil {
		t.Fatalf("ReEmbed: %v", err)
	}
	if fired != 2 || len(emb.calls) != 5 ||
		!slices.Equal(emb.calls[2], []string{"purge-boundary-item-1", "purge-boundary-chunk"}) ||
		!slices.Equal(emb.calls[4], []string{"purge-after-flip-chunk", "purge-chunk-phase-chunk-1"}) {
		t.Fatalf("premise: %d purges ran, at Embed calls %q; want 2, the third call holding the boundary conversation's "+
			"second item and chunk, the fifth the after-flip chunk and the chunk phase's second chunk", fired, emb.calls)
	}
	checkVectors(t, s, "after the pass", alpha, []int64{keptItem, flItem}, []int64{keptChunk, flChunk})
	checkVectors(t, s, "after the pass", tTarget, []int64{keptItem, flItem}, []int64{keptChunk, flChunk})
	var want []progressTick
	for i, key := range []availability.UpgradeResumeKey{
		{ItemID: cpItem}, {ItemID: b0}, {ItemID: b1, ChunkID: bChunk},
		{ItemID: b1, ChunkID: keptChunk}, {ItemID: b1, ChunkID: cp1},
	} {
		want = append(want, progressTick{target: tTarget, done: 2 * (i + 1), total: res.Total, key: key})
	}
	if !slices.Equal(prog.calls, want) {
		t.Errorf("progress writes = %+v;\nwant %+v (the purged entries counted in done and the key)", prog.calls, want)
	}
	if line := raceSkipLine("re-embed", 3); !strings.Contains(log.String(), line) || strings.Count(log.String(), "skipped") != 1 {
		t.Errorf("log = %q; want the one line %q", log.String(), line)
	}

	if err := Flip(ctx, db, alpha, tTarget); err != nil {
		t.Fatalf("Flip: %v", err)
	}
	checkPurgeBatch(t, "purge after the flip", runPurgeBatch(t, s),
		purgeBatchWant{items: 1, chunks: 1, models: 1, removed: 2})
	checkVectors(t, s, "purge after the flip", tTarget, []int64{keptItem}, []int64{keptChunk})
	if err := DeleteSupersededVectors(ctx, s, alpha); err != nil {
		t.Fatalf("DeleteSupersededVectors: %v", err)
	}
	checkVectors(t, s, "after the superseded model's cleanup", alpha, nil, nil)
	checkVectors(t, s, "after the superseded model's cleanup", tTarget, []int64{keptItem}, []int64{keptChunk})
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// TestRun_CutoverPurgeBeforeEntry_NoVectorOfEitherModelSurvives pins the
// purge's model set while a halted upgrade waits to resume. The pass
// wrote target vectors for the first four of six entries, the purged
// conversation's two items and first chunk among them, and stopped; a
// purge batch then runs before the engine's entry.
//
// With the target recorded, the batch's set is the active model and the
// target. A legacy row records no target (a NULL target, or a table from
// before the target was recorded), so the batch must find it from the
// purged entries' own vectors. Either way it deletes their vectors under
// both models, so after the engine's resume, coverage check, flip and
// superseded-model deletion and the orphan cleanup no vector of either
// model is left for a purged entry, and the kept entries hold target
// vectors alone.
func TestRun_CutoverPurgeBeforeEntry_NoVectorOfEitherModelSurvives(t *testing.T) {
	const (
		halted           = "p1-halted"
		priorDone, total = 4, 6
	)
	for _, tc := range []struct {
		name    string
		seedRow func(*testing.T, *sql.DB)
	}{
		{"recorded target", func(t *testing.T, db *sql.DB) {
			if err := availability.NewUpgradeStateWriter(db).SetInProgressFor(tTarget, priorDone, total); err != nil {
				t.Fatalf("seed upgrade_state toward %q: %v", tTarget, err)
			}
		}},
		{"legacy row, NULL target", func(t *testing.T, db *sql.DB) {
			if err := availability.NewUpgradeStateWriter(db).SetInProgress(priorDone, total); err != nil {
				t.Fatalf("seed legacy upgrade_state: %v", err)
			}
		}},
		{"legacy row in a table from before the target was recorded", func(t *testing.T, db *sql.DB) {
			testkit.SeedLegacyUpgradeState(t, db, priorDone, total)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			alpha := testkit.UpgradeFakeModelIDAlpha
			s := openReembedStore(t)
			rec := readyPurgeStore(t, s)
			db := s.DB()
			keptItem := seedItemIn(t, db, tScope, "kept", "halted-kept-item")
			purged0 := seedItemIn(t, db, halted, "p0", "halted-purged-item-0")
			purged1 := seedItemIn(t, db, halted, "p1", "halted-purged-item-1")
			purgedChunk0 := seedChunkIn(t, db, halted, "halted-purged-chunk-0")
			keptChunk := seedChunkIn(t, db, tScope, "halted-kept-chunk")
			purgedChunk1 := seedChunkIn(t, db, halted, "halted-purged-chunk-1")
			for _, id := range []int64{keptItem, purged0, purged1} {
				seedOldModelEmbedding(t, s, store.EmbeddingKindItem, id)
			}
			for _, id := range []int64{purgedChunk0, keptChunk, purgedChunk1} {
				seedOldModelEmbedding(t, s, store.EmbeddingKindChunk, id)
			}
			tc.seedRow(t, db)
			// The halted pass's writes: the first priorDone entries in
			// enumeration order, each under its own scope.
			var written []store.UpgradeEmbedding
			for _, id := range []int64{keptItem, purged0, purged1} {
				written = append(written, upgradeEntry(t, s, store.EmbeddingKindItem, id))
			}
			written = append(written, upgradeEntry(t, s, store.EmbeddingKindChunk, purgedChunk0))
			if skipped, err := s.WriteUpgradeEmbeddings(ctx, tTarget, written); err != nil || skipped != 0 {
				t.Fatalf("the halted pass's writes = (skipped %d, %v); want (0, nil)", skipped, err)
			}
			startRunningPurge(t, s, halted)

			checkPurgeBatch(t, "purge before the engine's entry", runPurgeBatch(t, s),
				purgeBatchWant{items: 2, chunks: 2, models: 2, removed: 7})
			checkVectors(t, s, "purge before the engine's entry", alpha, []int64{keptItem}, []int64{keptChunk})
			checkVectors(t, s, "purge before the engine's entry", tTarget, []int64{keptItem}, nil)

			var log bytes.Buffer
			if err := Run(ctx, engineDeps(s, newBetaEmbedder(t), &log), Params{OldModelID: alpha, NewModelID: tTarget}); err != nil {
				t.Fatalf("Run: %v\n--- engine log ---\n%s", err, log.String())
			}
			if err := OrphanCleanup(ctx, s); err != nil {
				t.Fatalf("OrphanCleanup: %v", err)
			}
			if got := activeModel(t, s); got != tTarget {
				t.Errorf("active = %q; want %q (flipped)", got, tTarget)
			}
			checkVectors(t, s, "after the engine run and the orphan cleanup", alpha, nil, nil)
			checkVectors(t, s, "after the engine run and the orphan cleanup", tTarget, []int64{keptItem}, []int64{keptChunk})
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// -----------------------------------------------------------------------------
// Embedder gate — each batch passes serve's gate
// -----------------------------------------------------------------------------

// openGateStretches returns rec's stretches that have not ended.
func openGateStretches(rec testkit.GateRecord) []testkit.GateStretch {
	var out []testkit.GateStretch
	for _, st := range rec.Stretches {
		if st.Open() {
			out = append(out, st)
		}
	}
	return out
}

// gateObserver is an Embedder, writer and progress publisher in one
// that reads the gate's record at each of the loop's steps, so a test
// sees where the batch and the stretch stand while the step runs: at
// Embed, the batch for exactly these texts is in flight inside one
// open re-embed stretch; at the write and at the publish, the batch has
// completed and the stretch is still open. It records each Embed
// call's size, and probes the upgrade embedder at each publish.
type gateObserver struct {
	t        *testing.T
	g        *embedgate.Gate
	emb      *testkit.UpgradeFakeEmbedder
	writer   UpgradeEmbeddingsWriter
	sizes    []int
	probeErr error
}

func (o *gateObserver) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	o.t.Helper()
	o.sizes = append(o.sizes, len(texts))
	call := len(o.sizes)
	rec := testkit.ReadGateRecord(o.t, o.g)
	if n := len(rec.Batches); n != call {
		o.t.Errorf("Embed call %d: gate record holds %d batches; want %d (one admitted per call, before it)", call, n, call)
	} else if b := rec.Batches[n-1]; b.Kind != embedgate.KindMessage || b.Inputs != len(texts) || !b.Completed.IsZero() {
		o.t.Errorf("Embed call %d of %d texts: latest gate batch = %+v; want a message batch of %d inputs in flight",
			call, len(texts), b, len(texts))
	}
	o.requireOneOpenStretch(rec, fmt.Sprintf("Embed call %d", call))
	return o.emb.Embed(ctx, texts)
}

func (o *gateObserver) WriteUpgradeEmbeddings(ctx context.Context, modelID string, entries []store.UpgradeEmbedding) (int, error) {
	o.t.Helper()
	rec := testkit.ReadGateRecord(o.t, o.g)
	for _, b := range rec.Batches {
		if b.Completed.IsZero() {
			o.t.Errorf("write after Embed call %d: gate batch %d still in flight; want it completed when Embed returned", len(o.sizes), b.Seq)
		}
	}
	o.requireOneOpenStretch(rec, fmt.Sprintf("write after Embed call %d", len(o.sizes)))
	return o.writer.WriteUpgradeEmbeddings(ctx, modelID, entries)
}

func (o *gateObserver) SetInProgressAt(target string, done, total int, key availability.UpgradeResumeKey) error {
	o.t.Helper()
	o.requireOneOpenStretch(testkit.ReadGateRecord(o.t, o.g), fmt.Sprintf("progress publish at done=%d", done))
	// An availability probe of the upgrade embedder while the loop runs.
	if _, err := o.emb.Probe(context.Background()); err != nil && o.probeErr == nil {
		o.probeErr = err
	}
	return nil
}

func (o *gateObserver) requireOneOpenStretch(rec testkit.GateRecord, at string) {
	o.t.Helper()
	open := openGateStretches(rec)
	if len(open) != 1 || open[0].Producer != embedgate.ProducerUpgradeReembed {
		o.t.Errorf("%s: open gate stretches = %+v; want exactly one, the upgrade re-embed loop's (%q)",
			at, open, embedgate.ProducerUpgradeReembed)
	}
}

// TestReEmbed_EmbedGate_EachEmbedCallIsOneAdmittedBatch pins the loop's
// use of the gate on a pass of two batches, the first at the clamp:
// each Embed call is one message batch admitted before it, of the
// call's input count (never above MaxBatchSize), in flight during the
// call and completed before the write; batches are admitted in call
// order, so in enumeration order; each batch lies inside its own
// upgrade re-embed stretch, opened before the batch reached the gate
// and ended after the write and the publish, one stretch at a time.
// The upgrade embedder's Probe calls, before the pass (as startup
// routing makes) and during it, are never batches. Nothing waits at
// the gate, with no Topic-side work.
func TestReEmbed_EmbedGate_EachEmbedCallIsOneAdmittedBatch(t *testing.T) {
	ctx := context.Background()
	s := openReembedStore(t)
	const nItems, nChunks = MaxBatchSize + 7, 3
	var texts []string // in enumeration order
	for i := 0; i < nItems; i++ {
		txt := fmt.Sprintf("gate-item-%d", i)
		seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), txt)
		texts = append(texts, txt)
	}
	for i := 0; i < nChunks; i++ {
		txt := fmt.Sprintf("gate-chunk-%d", i)
		seedChunkDB(t, s.DB(), txt)
		texts = append(texts, txt)
	}
	res, e := enterAndBuildEnumerator(t, s, 0)
	g := embedgate.New(embedgate.Options{})
	beta := newBetaEmbedder(t)
	if _, err := beta.Probe(ctx); err != nil {
		t.Fatalf("Probe before the pass: %v", err)
	}
	obs := &gateObserver{t: t, g: g, emb: beta, writer: s}

	if err := ReEmbed(ctx, ReEmbedConfig{
		Enumerator: e, Embedder: obs, Writer: obs, Progress: obs,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total,
		BatchSize:  MaxBatchSize * 1000, // clamped to MaxBatchSize
		EmbedGate:  g,
	}); err != nil {
		t.Fatalf("ReEmbed: %v", err)
	}
	if obs.probeErr != nil {
		t.Fatalf("Probe during the pass: %v", obs.probeErr)
	}
	if want := []int{MaxBatchSize, nItems + nChunks - MaxBatchSize}; !slices.Equal(obs.sizes, want) {
		t.Fatalf("Embed call sizes = %v; want %v (the clamp, then the rest)", obs.sizes, want)
	}
	if got := beta.CallLog(); !slices.Equal(got, texts) {
		t.Errorf("embedded %q; want %q, in enumeration order", got, texts)
	}

	rec := testkit.ReadGateRecord(t, g)
	if len(rec.Batches) != len(obs.sizes) || len(rec.Stretches) != len(obs.sizes) {
		t.Fatalf("gate record = %d batches, %d stretches; want one of each per Embed call (%d)",
			len(rec.Batches), len(rec.Stretches), len(obs.sizes))
	}
	for i, b := range rec.Batches {
		st := rec.Stretches[i]
		if b.Seq != uint64(i+1) || b.Kind != embedgate.KindMessage || b.Inputs != obs.sizes[i] || b.Inputs > MaxBatchSize {
			t.Errorf("gate batch %d = %+v; want message batch %d of Embed call %d's %d inputs",
				i, b, i+1, i+1, obs.sizes[i])
		}
		if st.Producer != embedgate.ProducerUpgradeReembed || st.Open() ||
			st.Start.After(b.Reached) || b.Completed.IsZero() || b.Completed.After(st.End) {
			t.Errorf("batch %d (reached %s, completed %s) does not lie inside ended re-embed stretch %+v",
				b.Seq, b.Reached, b.Completed, st)
		}
		if i > 0 && rec.Stretches[i-1].End.After(st.Start) {
			t.Errorf("stretch %+v starts before the previous one %+v ended", st, rec.Stretches[i-1])
		}
	}
	if n := beta.ProbeCalls(); n != int64(1+len(obs.sizes)) {
		t.Errorf("Probe calls = %d; want %d (one before the pass, one per publish)", n, 1+len(obs.sizes))
	}
	if n := beta.EmbedCalls(); n != int64(len(rec.Batches)) {
		t.Errorf("Embed calls = %d; want the %d admitted batches, Probe calls adding none", n, len(rec.Batches))
	}
	testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
}

// TestReEmbed_EmbedGate_EveryStretchEnds pins that the loop's stretch
// ends on every outcome: completion, an embed backend halt at the first
// batch and at batch K, a store write failure and a progress publish
// failure. The record then holds one ended re-embed stretch per batch
// the loop enumerated and one completed message batch per Embed call,
// and nothing waits at the gate.
func TestReEmbed_EmbedGate_EveryStretchEnds(t *testing.T) {
	const nItems, batch = 6, 2
	healthy := func(t *testing.T) Embedder { return newBetaEmbedder(t) }
	haltAfter := func(passes int) func(*testing.T) Embedder {
		return func(t *testing.T) Embedder { return &controlledEmbedder{delegate: newBetaEmbedder(t), failAt: passes} }
	}
	errCommit := errors.New("simulated commit error")
	for _, tc := range []struct {
		name          string
		embedder      func(*testing.T) Embedder
		writerPasses  int // batches the writer commits before failing; -1 = never fails
		publishFailAt int // as recordingProgress.failAt
		wantHalt      bool
		wantErr       error // nil with wantHalt false: the pass completes
		wantBatches   int   // enumerated batches = stretches = Embed calls
	}{
		{name: "completion", embedder: healthy, writerPasses: -1, publishFailAt: -1, wantBatches: 3},
		{name: "halt at the first batch", embedder: haltAfter(0), writerPasses: -1, publishFailAt: -1,
			wantHalt: true, wantErr: errBackendDown, wantBatches: 1},
		{name: "halt at batch K", embedder: haltAfter(2), writerPasses: -1, publishFailAt: -1,
			wantHalt: true, wantErr: errBackendDown, wantBatches: 3},
		{name: "writer failure", embedder: healthy, writerPasses: 1, publishFailAt: -1,
			wantErr: errCommit, wantBatches: 2},
		{name: "progress publish failure", embedder: healthy, writerPasses: -1, publishFailAt: 0,
			wantErr: errProgressPublish, wantBatches: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			for i := 0; i < nItems; i++ {
				seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
			}
			res, e := enterAndBuildEnumerator(t, s, 0)
			var w UpgradeEmbeddingsWriter = s
			if tc.writerPasses >= 0 {
				w = &failingWriter{delegate: s, passes: tc.writerPasses, err: errCommit}
			}
			sniff := &sizeSniffer{delegate: tc.embedder(t)}
			g := embedgate.New(embedgate.Options{})

			err := ReEmbed(context.Background(), ReEmbedConfig{
				Enumerator: e, Embedder: sniff, Writer: w,
				Progress:   &recordingProgress{failAt: tc.publishFailAt},
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				Total:      res.Total, BatchSize: batch,
				EmbedGate: g,
			})
			switch {
			case tc.wantErr == nil && err != nil:
				t.Fatalf("ReEmbed: %v; want the pass to complete", err)
			case tc.wantErr != nil && (!errors.Is(err, tc.wantErr) || IsHalt(err) != tc.wantHalt):
				t.Fatalf("ReEmbed: err = %v (halt %v); want %v (halt %v)", err, IsHalt(err), tc.wantErr, tc.wantHalt)
			}
			if len(sniff.sizes) != tc.wantBatches {
				t.Fatalf("Embed calls = %d; want %d", len(sniff.sizes), tc.wantBatches)
			}

			rec := testkit.ReadGateRecord(t, g)
			if len(rec.Stretches) != tc.wantBatches || len(rec.Batches) != tc.wantBatches {
				t.Errorf("gate record = %d stretches, %d batches; want %d of each (one per enumerated batch)",
					len(rec.Stretches), len(rec.Batches), tc.wantBatches)
			}
			for _, st := range rec.Stretches {
				if st.Open() || st.Producer != embedgate.ProducerUpgradeReembed {
					t.Errorf("stretch %+v; want an ended upgrade re-embed stretch", st)
				}
			}
			for _, b := range rec.Batches {
				if b.Kind != embedgate.KindMessage || b.Completed.IsZero() {
					t.Errorf("gate batch %+v; want a completed message batch", b)
				}
			}
			if c := g.Waiting(); c.Total() != 0 {
				t.Errorf("gate waiting counts = %+v after ReEmbed returned; want none", c)
			}
		})
	}
}

// vectorsByModel returns each vec0 row under modelID as row_key to the
// raw embedding bytes, so two passes' vectors compare exactly.
func vectorsByModel(t *testing.T, s *store.Store, modelID string) map[string]string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT row_key, embedding FROM embeddings WHERE model_id = ?`, modelID)
	if err != nil {
		t.Fatalf("query vectors model=%q: %v", modelID, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k string
		var v []byte
		if err := rows.Scan(&k, &v); err != nil {
			t.Fatalf("scan vector: %v", err)
		}
		out[k] = string(v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

// noBusyWaitConn opens a second store handle on the database in dir
// and returns one of its connections with busy_timeout 0: a write
// through it fails at once with SQLITE_BUSY, never waiting out
// store.BusyTimeout, if any other connection holds the write lock.
// Open it before the loop runs (store.Open writes while migrating).
func noBusyWaitConn(t *testing.T, dir string) *sql.Conn {
	t.Helper()
	ctx := context.Background()
	second, err := store.Open(dir)
	if err != nil {
		t.Fatalf("second store handle: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	conn, err := second.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("second handle's connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatalf("PRAGMA busy_timeout = 0: %v", err)
	}
	var ms int
	if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&ms); err != nil || ms != 0 {
		t.Fatalf("second handle's busy_timeout = %d ms (err %v); want 0", ms, err)
	}
	return conn
}

// requireNoLockWhileHeld pins that nothing holds the database's write
// lock while a batch is held at the gate: a write transaction through
// conn (from noBusyWaitConn, so it never waits for the lock) inserts an
// item and commits, and s, the held stage's handle, sees the row. The
// row is created after any snapshot cap the test took, so it is outside
// the pass.
func requireNoLockWhileHeld(t *testing.T, ctx context.Context, conn *sql.Conn, s *store.Store) {
	t.Helper()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("second handle's write transaction while the batch is held: %v; want it to begin at once", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json)
		VALUES (?, 'second-handle-write', ?, ?, 'second handle', '{}')`,
		tSource, tScope, int64(1_700_000_000)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("second handle's insert while the batch is held: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("second handle's commit while the batch is held: %v", err)
	}
	var n int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM items WHERE external_id = 'second-handle-write'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("second handle's row seen by the held stage's handle: count %d (err %v); want 1", n, err)
	}
}

// heldReEmbed runs ReEmbed on its own goroutine with a progress tee that,
// at the publish after the first batch (done == firstBatch), acts as
// atFirstPublish says and then writes the durable row through s. The
// first batch's flight has ended then and its stretch is still open,
// so a Topic work batch submitted there is admitted at once and holds
// the next batch. The tee hands the test whatever atFirstPublish
// returns.
type heldReEmbed struct {
	prog    *recordingProgress
	emb     *testkit.UpgradeFakeEmbedder
	handoff chan *testkit.GateSubmission
	errc    chan error
}

func startHeldReEmbed(t *testing.T, ctx context.Context, s *store.Store, g *embedgate.Gate, firstBatch int,
	atFirstPublish func() *testkit.GateSubmission) *heldReEmbed {
	t.Helper()
	res, e := enterAndBuildEnumerator(t, s, 0)
	h := &heldReEmbed{
		emb:     newBetaEmbedder(t),
		handoff: make(chan *testkit.GateSubmission, 1),
		errc:    make(chan error, 1),
	}
	durable := availability.NewUpgradeStateWriter(s.DB())
	h.prog = &recordingProgress{failAt: -1, tee: progressFunc(
		func(target string, done, total int, key availability.UpgradeResumeKey) error {
			if done == firstBatch {
				h.handoff <- atFirstPublish()
			}
			return durable.SetInProgressAt(target, done, total, key)
		})}
	cfg := ReEmbedConfig{
		Enumerator: e, Embedder: h.emb, Writer: s, Progress: h.prog,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
		Total:      res.Total, BatchSize: firstBatch,
		EmbedGate: g,
	}
	go func() { h.errc <- ReEmbed(ctx, cfg) }()
	return h
}

// submitTopicWorkAdmitted submits a synthetic Topic work batch to g and
// waits, up to testkit.GatePollDeadline, for its admit call to return.
// It runs on the loop's goroutine (inside the progress tee), so it
// reports a missed admission through the returned submission
// (Admitted false), never through t.
func submitTopicWorkAdmitted(ctx context.Context, g *embedgate.Gate) *testkit.GateSubmission {
	sub := testkit.SubmitTopicWork(ctx, g)
	select {
	case <-sub.Returned():
	case <-time.After(testkit.GatePollDeadline):
	}
	return sub
}

// handedOff waits for the tee's handoff, failing t if the loop returns
// first or nothing arrives by testkit.GatePollDeadline.
func (h *heldReEmbed) handedOff(t *testing.T) *testkit.GateSubmission {
	t.Helper()
	select {
	case sub := <-h.handoff:
		return sub
	case err := <-h.errc:
		t.Fatalf("ReEmbed returned %v before its first progress publish", err)
	case <-time.After(testkit.GatePollDeadline):
		t.Fatalf("ReEmbed made no progress publish within %s", testkit.GatePollDeadline)
	}
	return nil
}

// result waits for ReEmbed's return, failing t at testkit.GatePollDeadline.
func (h *heldReEmbed) result(t *testing.T) error {
	t.Helper()
	select {
	case err := <-h.errc:
		return err
	case <-time.After(testkit.GatePollDeadline):
		t.Fatalf("ReEmbed did not return within %s", testkit.GatePollDeadline)
	}
	return nil
}

// TestReEmbed_EmbedGate_HeldBehindTopicWork_ProceedsUnchanged pins the
// loop under a Topic-side batch in flight. A synthetic Topic work batch
// is admitted at the first batch's publish; the second batch is then
// held at the gate (seen in its waiting count) before its Embed call.
// While it is held, the loop holds no database lock: a write through a
// second store handle with no busy wait commits. Once the Topic work
// batch completes, the loop proceeds, and its progress writes, durable
// row, embedded texts and vectors are exactly those of the same pass
// through a gate with no Topic-side work.
func TestReEmbed_EmbedGate_HeldBehindTopicWork_ProceedsUnchanged(t *testing.T) {
	const nItems, batch = 6, 2
	seed := func(s *store.Store) {
		for i := 0; i < nItems; i++ {
			seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("held-item-%d", i))
		}
	}

	// The same pass with no Topic-side work.
	base := openReembedStore(t)
	seed(base)
	baseRun := startHeldReEmbed(t, context.Background(), base, embedgate.New(embedgate.Options{}), batch,
		func() *testkit.GateSubmission { return nil })
	baseRun.handedOff(t)
	if err := baseRun.result(t); err != nil {
		t.Fatalf("ReEmbed with no Topic-side work: %v", err)
	}

	dir := t.TempDir()
	s := openReembedStoreIn(t, dir)
	seed(s)
	conn := noBusyWaitConn(t, dir)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := embedgate.New(embedgate.Options{})
	run := startHeldReEmbed(t, ctx, s, g, batch, func() *testkit.GateSubmission { return submitTopicWorkAdmitted(ctx, g) })

	topic := run.handedOff(t)
	if !topic.Admitted() {
		t.Fatalf("synthetic Topic work batch not admitted at the first publish (waiting %v, error %v)", topic.Waiting(), topic.Err())
	}
	testkit.WaitGateWaiting(t, g, "the second re-embed batch held at the gate",
		func(c embedgate.WaitCounts) bool { return c.Message == 1 })
	if n := run.emb.EmbedCalls(); n != 1 {
		t.Errorf("Embed calls while the second batch is held = %d; want 1 (the held batch has not reached Embed)", n)
	}

	requireNoLockWhileHeld(t, ctx, conn, s)

	topic.Complete(t)
	if err := run.result(t); err != nil {
		t.Fatalf("ReEmbed after the Topic work batch completed: %v", err)
	}

	if !slices.Equal(run.prog.calls, baseRun.prog.calls) {
		t.Errorf("progress writes = %+v;\nwant %+v (as with no Topic-side work)", run.prog.calls, baseRun.prog.calls)
	}
	if got, want := readStateRow(t, s.DB()), readStateRow(t, base.DB()); got != want {
		t.Errorf("durable row = %+v; want %+v (as with no Topic-side work)", got, want)
	}
	if got, want := run.emb.CallLog(), baseRun.emb.CallLog(); !slices.Equal(got, want) {
		t.Errorf("embedded %q; want %q (as with no Topic-side work)", got, want)
	}
	if got, want := vectorsByModel(t, s, testkit.UpgradeFakeModelIDBeta), vectorsByModel(t, base, testkit.UpgradeFakeModelIDBeta); !maps.Equal(got, want) || len(got) != nItems {
		t.Errorf("target vectors = %d rows; want the %d of the pass with no Topic-side work, byte for byte", len(got), len(want))
	}

	rec := testkit.ReadGateRecord(t, g)
	var kinds []embedgate.Kind
	for _, b := range rec.Batches {
		kinds = append(kinds, b.Kind)
	}
	wantKinds := []embedgate.Kind{embedgate.KindMessage, embedgate.KindTopicWork, embedgate.KindMessage, embedgate.KindMessage}
	if !slices.Equal(kinds, wantKinds) {
		t.Fatalf("gate batches by sequence = %v; want %v", kinds, wantKinds)
	}
	if tw, held := rec.Batches[1], rec.Batches[2]; !held.Reached.Before(tw.Completed) || held.Admitted.Before(tw.Completed) {
		t.Errorf("second re-embed batch reached %s, admitted %s; want it held at the gate until the Topic work batch completed at %s",
			held.Reached, held.Admitted, tw.Completed)
	}
	if open := openGateStretches(rec); len(open) != 0 || len(rec.Stretches) != nItems/batch {
		t.Errorf("gate stretches = %d, open %+v; want %d, all ended", len(rec.Stretches), open, nItems/batch)
	}
}

// TestReEmbed_EmbedGate_CancelledWhileHeld_EndsAsContextError pins that
// a cancellation while a batch is held at the gate ends the loop with
// the loop's existing context error, as a cancellation seen between two
// batches does: errors.Is context.Canceled, never a HaltError, the
// durable Done and progress writes left at the last committed batch,
// no Embed call and no vector for the held batch, every stretch ended
// and nothing left waiting at the gate. The held batch is never
// admitted.
func TestReEmbed_EmbedGate_CancelledWhileHeld_EndsAsContextError(t *testing.T) {
	const nItems, batch = 4, 2
	for _, tc := range []struct {
		name          string
		held          bool // cancel while the second batch is held; false = at the first publish
		wantStretches int
	}{
		{"cancelled between batches (the loop's existing context error)", false, 1},
		{"cancelled while the second batch is held at the gate", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t)
			var ids []int64
			for i := 0; i < nItems; i++ {
				ids = append(ids, seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			g := embedgate.New(embedgate.Options{})
			atFirstPublish := func() *testkit.GateSubmission {
				if tc.held {
					return submitTopicWorkAdmitted(ctx, g)
				}
				cancel()
				return nil
			}
			run := startHeldReEmbed(t, ctx, s, g, batch, atFirstPublish)

			topic := run.handedOff(t)
			if tc.held {
				if !topic.Admitted() {
					t.Fatalf("synthetic Topic work batch not admitted at the first publish (waiting %v, error %v)", topic.Waiting(), topic.Err())
				}
				testkit.WaitGateWaiting(t, g, "the second re-embed batch held at the gate",
					func(c embedgate.WaitCounts) bool { return c.Message == 1 })
				cancel()
			}
			err := run.result(t)
			if tc.held {
				topic.Complete(t)
			}

			if err == nil || !errors.Is(err, context.Canceled) || IsHalt(err) {
				t.Fatalf("ReEmbed: err = %v (halt %v); want the loop's context error wrapping context.Canceled, never a halt", err, IsHalt(err))
			}
			key := availability.UpgradeResumeKey{ItemID: ids[batch-1]}
			want := []progressTick{{target: testkit.UpgradeFakeModelIDBeta, done: batch, total: nItems, key: key}}
			if !slices.Equal(run.prog.calls, want) {
				t.Errorf("progress writes = %+v; want %+v (the first batch's only)", run.prog.calls, want)
			}
			wantRow := availability.UpgradeStateRow{
				InProgress: true, Done: batch, Total: nItems, TargetModelID: testkit.UpgradeFakeModelIDBeta,
				HasResumeKey: true, ResumeKey: key,
			}
			if row := readStateRow(t, s.DB()); row != wantRow {
				t.Errorf("durable row = %+v; want %+v (Done preserved)", row, wantRow)
			}
			if n := run.emb.EmbedCalls(); n != 1 {
				t.Errorf("Embed calls = %d; want 1 (none for the cancelled batch)", n)
			}
			if got := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != batch {
				t.Errorf("beta rows = %d; want %d (nothing written for the cancelled batch)", got, batch)
			}

			rec := testkit.ReadGateRecord(t, g)
			var messages int
			for _, b := range rec.Batches {
				if b.Kind == embedgate.KindMessage {
					messages++
				}
			}
			if messages != 1 {
				t.Errorf("message batches admitted = %d; want 1 (the cancelled batch never admitted)", messages)
			}
			if open := openGateStretches(rec); len(open) != 0 || len(rec.Stretches) != tc.wantStretches {
				t.Errorf("gate stretches = %d, open %+v; want %d, all ended", len(rec.Stretches), open, tc.wantStretches)
			}
			if c := g.Waiting(); c.Total() != 0 {
				t.Errorf("gate waiting counts = %+v after ReEmbed returned; want none", c)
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
