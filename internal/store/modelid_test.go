package store

// Active-model refusal tests (t3.o7w.cc.gg.pc).
//
// SR-1.4's sharpest correctness edge: retrieval must NEVER score a
// vector that was written under a model ID other than the DB's
// currently-recorded active model — and the enforcement is
// structural (baked into the single KNN SQL constructor), not
// conventional. These tests seed hostile data via the store API and
// prove:
//
//   (1) KNN never returns a stale row EVEN when that stale row is
//       geometrically the nearest neighbour to the query vector — a
//       positive coincidence result would not prove refusal.
//   (2) A DB whose entire population is stale returns per the
//       implemented contract (empty result, no error). This pins the
//       ticket's "all-stale contract" so a future refactor can't
//       silently switch to erroring.
//   (3) Flipping the active model ID changes which rows are
//       retrievable WITHOUT rewriting any vec0 row — the row_keys and
//       the total count in the vec0 table are unchanged before/after
//       the flip.
//
// The file also holds the single KNN constructor's other guards: input
// validation, the kind partition, and (4) the CandidateIDs pre-filter
// (SR-5.2): the candidate set constrains vec0 BEFORE its top-k, so a
// candidate outside the unfiltered top-k is still returned, and a
// candidate with no active-model vector (b.xtx) drops out of the ranking
// without emptying it; a set of only such candidates yields no hits
// rather than an unconstrained KNN. (5) K past vec0's k limit (b.e4t):
// a candidate-set KNN returns its exact top-K for any K, and one without a
// candidate set errors rather than truncating or panicking.
//
// Helpers are file-local and suffixed `MID`.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

const (
	modelActiveMID = "test-model/active"
	modelStaleMID  = "test-model/stale"
	sourceMID      = "mid-src"
	scopeMID       = "mid-scope"
)

// openMIDStore opens a fresh store with modelActiveMID set as the
// active model ID.
func openMIDStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	if err := s.SetActiveModelID(ctx, modelActiveMID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	return s, ctx
}

// seedItemMID inserts a canonical item. External ID is caller-supplied
// so each test can produce distinct rows.
func seedItemMID(t *testing.T, s *Store, ctx context.Context, extID string) coretype.Item {
	t.Helper()
	it, err := s.InsertItem(ctx, coretype.Item{
		Source:     sourceMID,
		ExternalID: extID,
		Scope:      scopeMID,
		Timestamp:  time.Unix(1_700_000_100, 0).UTC(),
		Text:       "mid " + extID,
	})
	if err != nil {
		t.Fatalf("InsertItem(%q): %v", extID, err)
	}
	return it
}

// vecMID builds a 1024-dim vector with one loaded coordinate. Same
// helper as vec_test's mkVec but suffixed to keep the two files' fixture
// tables independent.
func vecMID(coord int, val float32) []float32 {
	v := make([]float32, EmbeddingDim)
	v[coord] = val
	return v
}

// seedUnderModel writes an embedding under an arbitrary model ID by
// temporarily flipping the active-model row to that ID. This is the
// legitimate route to seed a "stale" row via the public store API:
// the writer's active-model check passes because the ID is active AT
// THE TIME OF WRITE; after we flip active back, that row is stale.
// SR-1.4 refusal is about read-time enforcement, so this seeding
// method is faithful to real-world lifecycles (probe/write, then
// operator flips the active model).
func seedUnderModel(t *testing.T, s *Store, ctx context.Context, e Embedding, modelID string) {
	t.Helper()
	prev, hadPrev, err := s.GetActiveModelID(ctx)
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		t.Fatalf("SetActiveModelID(%q): %v", modelID, err)
	}
	e.ModelID = modelID
	if skipped, err := s.WriteEmbedding(ctx, e); err != nil || skipped {
		t.Fatalf("WriteEmbedding under %q = (skipped %v, %v); want written", modelID, skipped, err)
	}
	// Restore prior active-model row (may be unset — clear if so).
	restore := ""
	if hadPrev {
		restore = prev
	}
	if err := s.SetActiveModelID(ctx, restore); err != nil {
		t.Fatalf("restore SetActiveModelID(%q): %v", restore, err)
	}
}

// vecRowSnapshotMID captures (row_key, model_id) for every row in the
// vec0 table, sorted by row_key. Used to prove that flipping the
// active-model row does not rewrite embedding rows.
type vecRow struct {
	RowKey  string
	ModelID string
}

func vecRowSnapshotMID(t *testing.T, s *Store) []vecRow {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT row_key, model_id FROM embeddings`)
	if err != nil {
		t.Fatalf("snapshot embeddings: %v", err)
	}
	defer rows.Close()
	var out []vecRow
	for rows.Next() {
		var r vecRow
		if err := rows.Scan(&r.RowKey, &r.ModelID); err != nil {
			t.Fatalf("scan snapshot: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RowKey < out[j].RowKey })
	return out
}

// -----------------------------------------------------------------------------
// (1) Nearest-stale refusal — the load-bearing test
// -----------------------------------------------------------------------------

// TestKNN_RefusesStaleEvenWhenNearest constructs the adversarial
// geometry the ticket requires:
//
//   - Query vector q points along coord 0.
//   - The STALE row is the identity vector along coord 0 — its L2
//     distance to q is zero. It IS the geometric nearest.
//   - The ACTIVE row is far away along a different coord — an
//     honest ranker would rank it far below the stale row.
//
// If KNNSearch returned the geometric nearest, the stale row would
// come back first. The refusal is proven by asserting the ACTIVE row
// is the sole hit — even though it is not the nearest neighbour.
//
// This is the exact acceptance criterion from the ticket body:
// "A stale-model vector that is geometrically nearest is provably
// absent from KNN results."
func TestKNN_RefusesStaleEvenWhenNearest(t *testing.T) {
	s, ctx := openMIDStore(t)

	itStale := seedItemMID(t, s, ctx, "stale-nearest")
	itActive := seedItemMID(t, s, ctx, "active-far")

	// Stale row: identity along coord 0 — will be nearest to the
	// query vector q=e0.
	seedUnderModel(t, s, ctx, Embedding{
		ID: itStale.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID,
		Text: itStale.Text, Vector: vecMID(0, 1.0),
	}, modelStaleMID)

	// Active row: identity along a different coord — far from q.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: itActive.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID,
		ModelID: modelActiveMID, Text: itActive.Text, Vector: vecMID(500, 1.0),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding active-far: skipped=%v err=%v", skipped, err)
	}

	// Sanity: both rows landed in vec0.
	if n := countEmbeddings(t, s); n != 2 {
		t.Fatalf("pre-KNN row count = %d, want 2", n)
	}

	hits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0), // = the stale row's vector
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             5,
	})
	if err != nil {
		t.Fatalf("KNNSearch: %v", err)
	}

	if len(hits) != 1 {
		t.Fatalf("hit count = %d, want 1 (active only; stale must be refused despite being nearest)", len(hits))
	}
	if hits[0].ID != itActive.ID {
		t.Fatalf("hit ID = %d, want %d (stale row %d must not appear)", hits[0].ID, itActive.ID, itStale.ID)
	}
	if hits[0].Kind != EmbeddingKindItem {
		t.Fatalf("hit Kind = %q, want %q", hits[0].Kind, EmbeddingKindItem)
	}
	// The refused stale row must not appear anywhere in the result
	// set — belt-and-braces alongside the length assertion above.
	for _, h := range hits {
		if h.ID == itStale.ID {
			t.Fatalf("stale row %d appeared in KNN result: %+v", itStale.ID, h)
		}
	}
}

// -----------------------------------------------------------------------------
// (2) Entirely-stale population contract
// -----------------------------------------------------------------------------

// TestKNN_AllStalePopulationReturnsEmpty pins the ticket's
// "entirely-stale population" contract: when every row in vec0 is
// under a stale model ID, KNNSearch returns an EMPTY result with a
// nil error — not an error, not an "ignore active-model" fallback.
// A future refactor that decides to error must consciously flip this
// test.
func TestKNN_AllStalePopulationReturnsEmpty(t *testing.T) {
	s, ctx := openMIDStore(t)

	itA := seedItemMID(t, s, ctx, "all-stale-a")
	itB := seedItemMID(t, s, ctx, "all-stale-b")

	// Write two rows under stale model.
	seedUnderModel(t, s, ctx, Embedding{
		ID: itA.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID, Text: itA.Text, Vector: vecMID(0, 1.0),
	}, modelStaleMID)
	seedUnderModel(t, s, ctx, Embedding{
		ID: itB.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID, Text: itB.Text, Vector: vecMID(1, 1.0),
	}, modelStaleMID)

	// Sanity: rows really are present in vec0 (they should just be
	// unreachable via KNN because the active model is different).
	if n := countEmbeddings(t, s); n != 2 {
		t.Fatalf("pre-KNN row count = %d, want 2", n)
	}
	// And active model is not the one the rows were written under.
	active, ok, err := s.GetActiveModelID(ctx)
	if err != nil || !ok || active != modelActiveMID {
		t.Fatalf("active model = (%q, %v, %v), want (%q, true, nil)", active, ok, err, modelActiveMID)
	}

	hits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             10,
	})
	if err != nil {
		t.Fatalf("KNNSearch on all-stale population err = %v, want nil (pinned contract: empty, not error)", err)
	}
	if len(hits) != 0 {
		t.Fatalf("hit count = %d, want 0 on all-stale population (contract pin)", len(hits))
	}
}

// -----------------------------------------------------------------------------
// (3) Flip active model → reachability flips, rows unchanged
// -----------------------------------------------------------------------------

// TestKNN_FlipActiveIDFlipsReachabilityNoRowRewrites builds two
// populations — one under modelActiveMID, one under modelStaleMID —
// then asserts:
//
//   - With active=A, KNN returns ONLY the A-row (even if the B-row
//     were nearer we'd already have proved that above; here we just
//     confirm the flip semantics).
//   - Flipping active to B (SetActiveModelID) makes KNN return ONLY
//     the B-row.
//   - The vec0 table's (row_key, model_id) rows are byte-identical
//     before and after the flip — the flip was a metadata write, not
//     a vec0 row rewrite. This is the acceptance criterion "makes
//     previously-returned rows refused with no row rewrites".
func TestKNN_FlipActiveIDFlipsReachabilityNoRowRewrites(t *testing.T) {
	s, ctx := openMIDStore(t)

	itA := seedItemMID(t, s, ctx, "flip-a")
	itB := seedItemMID(t, s, ctx, "flip-b")

	// Row A under the currently-active model.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: itA.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID,
		ModelID: modelActiveMID, Text: itA.Text, Vector: vecMID(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("WriteEmbedding A: skipped=%v err=%v", skipped, err)
	}
	// Row B under the (initially) stale model.
	seedUnderModel(t, s, ctx, Embedding{
		ID: itB.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID,
		Text: itB.Text, Vector: vecMID(1, 1.0),
	}, modelStaleMID)

	// Snapshot vec0 before flipping.
	before := vecRowSnapshotMID(t, s)
	if len(before) != 2 {
		t.Fatalf("pre-flip snapshot len = %d, want 2", len(before))
	}

	// Phase 1: active = A. KNN reaches A, refuses B.
	hits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             5,
	})
	if err != nil {
		t.Fatalf("phase-1 KNNSearch: %v", err)
	}
	if len(hits) != 1 || hits[0].ID != itA.ID {
		t.Fatalf("phase-1 hits = %+v, want single hit for itA=%d", hits, itA.ID)
	}

	// Flip: active model is now B — no rewrites, just a metadata
	// swap on the service_metadata singleton.
	if err := s.SetActiveModelID(ctx, modelStaleMID); err != nil {
		t.Fatalf("SetActiveModelID(B): %v", err)
	}

	// Phase 2: same query, opposite reachability.
	hits, err = s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             5,
	})
	if err != nil {
		t.Fatalf("phase-2 KNNSearch: %v", err)
	}
	if len(hits) != 1 || hits[0].ID != itB.ID {
		t.Fatalf("phase-2 hits = %+v, want single hit for itB=%d", hits, itB.ID)
	}
	// Row A must have vanished from the result set — the "previously
	// returned rows refused" half of the acceptance criterion.
	for _, h := range hits {
		if h.ID == itA.ID {
			t.Fatalf("previously-returned row A=%d resurfaced under new active model: %+v", itA.ID, h)
		}
	}

	// Snapshot vec0 after the flip — byte-identical to before.
	after := vecRowSnapshotMID(t, s)
	if len(before) != len(after) {
		t.Fatalf("row count changed across flip: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("vec0 row %d rewritten across flip:\n before: %+v\n after:  %+v", i, before[i], after[i])
		}
	}
}

// TestKNN_RefusesWhenActiveUnset covers the read-side counterpart of
// WriteEmbedding_RefusesWhenActiveModelUnset: a KNN issued against a
// DB with no active model errors with ErrActiveModelUnset rather than
// returning empty. Unset is a "you didn't run the bootstrap" signal,
// not a legitimate steady state.
func TestKNN_RefusesWhenActiveUnset(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()

	_, err = s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Unconstrained: true,
		K:             5,
	})
	if !errors.Is(err, ErrActiveModelUnset) {
		t.Fatalf("KNNSearch on unset-active DB err = %v, want ErrActiveModelUnset", err)
	}
}

// TestKNN_RejectsInvalidQueryInputs sweeps the KNNSearch guard rails
// (K>0, valid Kind, correct vector dim) so a regression that drops one
// falls out here rather than at first ranking.
func TestKNN_RejectsInvalidQueryInputs(t *testing.T) {
	s, ctx := openMIDStore(t)

	good := KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             3,
	}

	// Sanity: baseline query succeeds (with an empty population, hit
	// count is zero, but no error).
	if _, err := s.KNNSearch(ctx, good); err != nil {
		t.Fatalf("baseline KNNSearch: %v", err)
	}

	cases := []struct {
		name string
		mut  func(*KNNQuery)
	}{
		{"k zero", func(q *KNNQuery) { q.K = 0 }},
		{"k negative", func(q *KNNQuery) { q.K = -1 }},
		{"empty kind", func(q *KNNQuery) { q.Kind = "" }},
		{"unknown kind", func(q *KNNQuery) { q.Kind = "bogus" }},
		{"short vector", func(q *KNNQuery) { q.Vector = make([]float32, EmbeddingDim-1) }},
		{"long vector", func(q *KNNQuery) { q.Vector = make([]float32, EmbeddingDim+1) }},
		{"nil vector", func(q *KNNQuery) { q.Vector = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := good
			q.Vector = append([]float32(nil), good.Vector...)
			tc.mut(&q)
			if _, err := s.KNNSearch(ctx, q); err == nil {
				t.Fatalf("KNNSearch accepted invalid %s", tc.name)
			}
		})
	}
}

// TestKNN_KindPartitionEnforced asserts that a KNN with Kind=item does
// NOT return chunk rows, and vice versa — the required kind constraint
// in the single KNN SQL constructor is doing its job. This is the
// forward-compat guarantee that when E7 begins writing chunk
// embeddings alongside item embeddings, an item-scoped scoring query
// cannot accidentally score a chunk vector.
func TestKNN_KindPartitionEnforced(t *testing.T) {
	s, ctx := openMIDStore(t)
	it := seedItemMID(t, s, ctx, "kind-partition-1")

	// Write one row under kind=item.
	if skipped, err := s.WriteEmbedding(ctx, Embedding{
		ID: it.ID, Kind: EmbeddingKindItem,
		Source: sourceMID, Scope: scopeMID,
		ModelID: modelActiveMID, Text: it.Text, Vector: vecMID(0, 1.0),
	}); err != nil || skipped {
		t.Fatalf("write item embedding: skipped=%v err=%v", skipped, err)
	}
	// Write another vec0 row under kind=chunk, with the same ID,
	// straight into vec0 (insertRawVectorsVec): no chunks table row is
	// needed, since KNN reads vec0 alone, and WriteEmbedding would skip
	// a chunk-kind vector with none (b.ug1).
	insertRawVectorsVec(t, s, modelActiveMID, []UpgradeEmbedding{{
		Kind: EmbeddingKindChunk, ID: it.ID, Source: sourceMID, Scope: scopeMID, Vector: vecMID(0, 1.0),
	}})

	itemHits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindItem,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             10,
	})
	if err != nil {
		t.Fatalf("KNNSearch item: %v", err)
	}
	if len(itemHits) != 1 || itemHits[0].Kind != EmbeddingKindItem {
		t.Fatalf("kind=item hits = %+v, want single item hit", itemHits)
	}

	chunkHits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:        vecMID(0, 1.0),
		Kind:          EmbeddingKindChunk,
		Source:        sourceMID,
		Scope:         scopeMID,
		Unconstrained: true,
		K:             10,
	})
	if err != nil {
		t.Fatalf("KNNSearch chunk: %v", err)
	}
	if len(chunkHits) != 1 || chunkHits[0].Kind != EmbeddingKindChunk {
		t.Fatalf("kind=chunk hits = %+v, want single chunk hit", chunkHits)
	}
}

// -----------------------------------------------------------------------------
// (4) CandidateIDs is a pre-filter
// -----------------------------------------------------------------------------

// TestKNN_CandidateIDsPreFilterBeforeTopK pins SR-5.2's filter-first
// pushdown in KNNSearch for both kinds. Two "near" rows fill the
// unfiltered top-2 and two "far" rows sit outside it; each candidate set
// must yield exactly its own embedded members. Every embedded row sits at
// a distinct distance from the query, so each case also pins rank order.
//
// The one-far-candidate row is the b.x4h regression: SQLite rewrites a
// one-element literal `row_key IN (?)` to `row_key = ?`, which vec0
// applies AFTER the top-k rather than as a KNN pre-filter, so a lone
// candidate outside the unfiltered top-k was silently dropped. That is
// exactly the shape a narrow --author filter produces. The fix binds the
// candidate keys as one JSON array, `row_key IN (SELECT value FROM
// json_each(?))`, which stays an IN for any set size. Binding one
// parameter also keeps a candidate set past SQLite's bind-variable limit
// legal, which the bind-limit row pins with one key repeated.
//
// The rows with a pending, superseded or deleted candidate are b.xtx.
// Callers pass their whole filtered population as candidates, so some
// candidates routinely have no vec0 row under the active model: a pending
// item (ingest lag), a row embedded only under the superseded model (an
// upgrade), or a vector an edit deleted ahead of its re-embed. Such a
// candidate must simply not rank. Under sqlite-vec v0.1.6 one of them
// used to empty the whole KNN with no error. The superseded row carries
// the query vector itself, so the no-candidate-set row fails if it leaks
// through the model filter, and the all-unembedded row fails if that set
// widens to an unconstrained KNN (near rows returned).
func TestKNN_CandidateIDsPreFilterBeforeTopK(t *testing.T) {
	for _, kind := range []EmbeddingKind{EmbeddingKindItem, EmbeddingKindChunk} {
		t.Run(string(kind), func(t *testing.T) {
			s, ctx := openMIDStore(t)
			// embed writes a vector of kind for it under model: an item-kind
			// vector through WriteEmbedding (seedUnderModel for another
			// model), and a chunk-kind one, whose ID has no chunks row,
			// straight into vec0 (insertRawVectorsVec), since KNN reads
			// vec0 alone and WriteEmbedding would skip it (b.ug1).
			embed := func(it coretype.Item, model string, v []float32) {
				t.Helper()
				e := Embedding{ID: it.ID, Kind: kind, Source: sourceMID, Scope: scopeMID, Text: it.Text, Vector: v}
				switch {
				case kind == EmbeddingKindChunk:
					insertRawVectorsVec(t, s, model, []UpgradeEmbedding{{Kind: kind, ID: it.ID, Source: sourceMID, Scope: scopeMID, Vector: v}})
				case model == modelActiveMID:
					e.ModelID = model
					if skipped, err := s.WriteEmbedding(ctx, e); err != nil || skipped {
						t.Fatalf("WriteEmbedding %s: skipped=%v err=%v", it.ExternalID, skipped, err)
					}
				default:
					seedUnderModel(t, s, ctx, e, model)
				}
			}
			// seed inserts an item and, unless v is nil, embeds it under
			// the active model.
			seed := func(extID string, v []float32) coretype.Item {
				it := seedItemMID(t, s, ctx, extID)
				if v != nil {
					embed(it, modelActiveMID, v)
				}
				return it
			}
			// Query vector is e0: near rows at distance 0 and 0.1, far1 at
			// sqrt(2), far2 at sqrt(5).
			near1 := seed("candidates-near-1", vecMID(0, 1.0)).ID
			near2 := seed("candidates-near-2", vecMID(0, 0.9)).ID
			far1 := seed("candidates-far-1", vecMID(1, 1.0)).ID
			far2 := seed("candidates-far-2", vecMID(2, 2.0)).ID
			pending := seed("candidates-pending", nil).ID
			supersededItem := seed("candidates-superseded", nil)
			embed(supersededItem, modelStaleMID, vecMID(0, 1.0))
			superseded := supersededItem.ID
			deleted := seed("candidates-deleted", vecMID(0, 1.0)).ID
			if err := s.DeleteEmbedding(ctx, kind, deleted); err != nil {
				t.Fatalf("DeleteEmbedding: %v", err)
			}
			// far1's key 40,001 times: past SQLite's default limit of
			// 32,766 bind variables. vec0 reads the set as membership only,
			// so the repeats add no row.
			beyondBindLimit := slices.Repeat([]int64{far1}, 40_001)

			cases := []struct {
				name       string
				candidates []int64
				want       []int64 // in rank order
			}{
				{"no candidate set ranks every active-model row (premise: near rows fill the top-k)", nil, []int64{near1, near2}},
				{"one candidate outside the unfiltered top-k", []int64{far1}, []int64{far1}},
				{"one candidate inside the unfiltered top-k is returned once", []int64{near2}, []int64{near2}},
				{"two candidates outside the unfiltered top-k", []int64{far2, far1}, []int64{far1, far2}},
				{"candidate set past the bind-variable limit", beyondBindLimit, []int64{far1}},
				{"a pending candidate among embedded ones", []int64{far2, pending, far1}, []int64{far1, far2}},
				{"a pending candidate beside one embedded candidate", []int64{pending, far1}, []int64{far1}},
				{"a candidate embedded only under the superseded model", []int64{superseded, far2, far1}, []int64{far1, far2}},
				{"a candidate whose vector was deleted", []int64{far1, deleted}, []int64{far1}},
				{"only unembedded candidates yield no hits, not the unconstrained top-k", []int64{pending, superseded, deleted}, []int64{}},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					hits, err := s.KNNSearch(ctx, KNNQuery{
						Vector:        vecMID(0, 1.0),
						Kind:          kind,
						Source:        sourceMID,
						Scope:         scopeMID,
						CandidateIDs:  tc.candidates,
						Unconstrained: tc.candidates == nil,
						K:             2,
					})
					if err != nil {
						t.Fatalf("KNNSearch err = %v, want nil (an unembedded candidate is not an error)", err)
					}
					got := make([]int64, 0, len(hits))
					for _, h := range hits {
						if h.Kind != kind {
							t.Errorf("hit %d has Kind %q, want %q", h.ID, h.Kind, kind)
						}
						got = append(got, h.ID)
					}
					if !slices.Equal(got, tc.want) {
						t.Fatalf("hit IDs = %v, want %v in rank order (near=%d,%d far=%d,%d pending=%d superseded=%d deleted=%d; "+
							"the candidate set must apply before the top-k, and an unembedded candidate must drop out without emptying it)",
							got, tc.want, near1, near2, far1, far2, pending, superseded, deleted)
					}
				})
			}
		})
	}
}

// -----------------------------------------------------------------------------
// (5) K past vec0's k limit
// -----------------------------------------------------------------------------

// vec0KMaxMID is the largest k a vec0 KNN accepts: SQLITE_VEC_VEC0_K_MAX in
// sqlite-vec.c v0.1.6, the version go.mod pins. vec0 rejects a larger k with
// "k value in knn query too large". It is hard-coded rather than read from
// the store, so a store-side limit that drifts from vec0's fails here instead
// of moving with the test.
const vec0KMaxMID = 4096

// TestKNN_KBeyondVec0Limit is b.e4t. max_total has no upper bound and
// QueryPage passes max_total+1 (saturating at math.MaxInt, b.im2) down as
// the KNN K, so K can pass vec0's cap. Before the fix that errored the
// whole query, and a huge K panicked while sizing the result slice. With a candidate set, KNNSearch must return the
// exact top-K of the embedded candidates for any K, with no duplicates and
// nothing dropped. Without one there is nothing to bound K by, so a K past
// the limit must be an error naming the limit, never a truncated top-K and
// never a panic. The K = limit+1 error row already held before the fix (as
// vec0's own error); it pins that the fix does not turn it into a silent
// truncation.
//
// Each kind gets its own population of embedded candidates, each at a
// distinct distance from the query, with rank scrambled against ID order.
// Candidate sets are passed in ID order, so neither ID nor input order
// passes for rank order. The chunk population passes the limit, so its
// big-K rows page through two statements. The item population passes twice
// the limit, so its big-K rows page through three. Only a third statement
// shows that every later statement still skips the hits of all the ones
// before it, not just the one before. Paging does not depend on kind, so
// only item pays for the larger population. A pending candidate with no
// vector rides along in every candidate set (b.xtx). Two decoys sit on the
// query vector itself but are never candidates, so a statement that lost
// the candidate constraint would return them first. The premise row, K
// exactly at the limit, held before the fix and shows the expected order is
// right.
//
// Seeding dominates the runtime, so each kind seeds its own store and the
// two run in parallel.
func TestKNN_KBeyondVec0Limit(t *testing.T) {
	type knnCase struct {
		name       string
		candidates []int64
		k          int
		want       []int64 // in rank order; ignored when wantErr
		wantErr    bool
	}
	for _, f := range []struct {
		kind EmbeddingKind
		pop  int
	}{
		{EmbeddingKindItem, 2*vec0KMaxMID + 100},
		{EmbeddingKindChunk, vec0KMaxMID + 104},
	} {
		kind, pop := f.kind, f.pop
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			s, ctx := openMIDStore(t)
			// IDs 1..pop; ranked[r] is the ID at rank r, which sits at
			// distance (r+1)/1000 from the query e0. 7919 is prime and
			// coprime to each pop, so i -> r is a permutation.
			byID := make([]int64, pop)
			ranked := make([]int64, pop)
			entries := make([]UpgradeEmbedding, 0, pop+2)
			for i := range pop {
				byID[i] = int64(i + 1)
				r := i * 7919 % pop
				ranked[r] = int64(i + 1)
				v := vecMID(0, 1.0)
				v[1] = float32(r+1) / 1000
				entries = append(entries, UpgradeEmbedding{Kind: kind, ID: int64(i + 1), Source: sourceMID, Scope: scopeMID, Vector: v})
			}
			for _, decoy := range []int64{int64(pop + 1), int64(pop + 2)} {
				entries = append(entries, UpgradeEmbedding{Kind: kind, ID: decoy, Source: sourceMID, Scope: scopeMID, Vector: vecMID(0, 1.0)})
			}
			pending := int64(pop + 3)
			// Seed straight into vec0 under the active model, in one
			// transaction (a WriteEmbedding each would cost thousands).
			// KNNSearch reads only vec0, so no item or chunk rows are
			// needed, and with none the upgrade write path would skip
			// every vector (b.kvg).
			insertRawVectorsVec(t, s, modelActiveMID, entries)

			population := slices.Concat(byID, []int64{pending})
			small := []int64{ranked[200], ranked[3], pending, ranked[50]}
			smallRanked := []int64{ranked[3], ranked[50], ranked[200]}

			cases := []knnCase{
				{"premise: k at the limit over the population returns its exact top-k", population, vec0KMaxMID, ranked[:vec0KMaxMID], false},
				{"k one past the limit over the population returns its exact top-k", population, vec0KMaxMID + 1, ranked[:vec0KMaxMID+1], false},
				{"k two short of a population past the limit returns its exact top-k", population, pop - 2, ranked[:pop-2], false},
				{"k equal to a population past the limit returns all of it", population, pop, ranked, false},
				{"huge k over a population past the limit returns all of it", population, 1 << 50, ranked, false},
				{"k one past the limit over a small candidate set returns every embedded candidate", small, vec0KMaxMID + 1, smallRanked, false},
				{"huge k over a small candidate set returns every embedded candidate", small, 1 << 50, smallRanked, false},
				{"no candidate set with k one past the limit is an error, not a truncated top-k", nil, vec0KMaxMID + 1, nil, true},
				{"no candidate set with a huge k is an error, not a panic", nil, 1 << 50, nil, true},
			}
			if extra := pop - 2*vec0KMaxMID; extra > 0 {
				// Drop IDs 1..extra, which the permutation scatters across
				// the ranks (ID 1 is rank 0), so exactly twice the limit
				// of embedded candidates remain. K one past them runs a
				// third statement whose candidate set holds only pending:
				// it must return nothing, not an unconstrained KNN.
				multiple := slices.Concat(byID[extra:], []int64{pending})
				multipleRanked := slices.DeleteFunc(slices.Clone(ranked), func(id int64) bool { return id <= int64(extra) })
				cases = append(cases, knnCase{
					"k past an embedded set of exactly twice the limit returns all of it", multiple, 2*vec0KMaxMID + 1, multipleRanked, false,
				})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					// A panic here would kill the whole package run; report
					// it as this row's failure instead.
					defer func() {
						if r := recover(); r != nil {
							t.Fatalf("KNNSearch(K=%d) panicked: %v", tc.k, r)
						}
					}()
					hits, err := s.KNNSearch(ctx, KNNQuery{
						Vector:        vecMID(0, 1.0),
						Kind:          kind,
						Source:        sourceMID,
						Scope:         scopeMID,
						CandidateIDs:  tc.candidates,
						Unconstrained: tc.candidates == nil,
						K:             tc.k,
					})
					if tc.wantErr {
						if err == nil || !strings.Contains(err.Error(), strconv.Itoa(vec0KMaxMID)) {
							t.Fatalf("KNNSearch(K=%d) with no candidate set: err = %v with %d hits, want an error naming the vec0 k limit %d",
								tc.k, err, len(hits), vec0KMaxMID)
						}
						return
					}
					if err != nil {
						t.Fatalf("KNNSearch(K=%d) err = %v, want nil (a candidate-set KNN has no k limit of its own)", tc.k, err)
					}
					got := make([]int64, 0, len(hits))
					for _, h := range hits {
						if h.Kind != kind {
							t.Errorf("hit %d has Kind %q, want %q", h.ID, h.Kind, kind)
						}
						got = append(got, h.ID)
					}
					if d := rankDiffMID(got, tc.want); d != "" {
						t.Fatalf("KNNSearch(K=%d): %s (decoys=%d,%d pending=%d)", tc.k, d, pop+1, pop+2, pending)
					}
				})
			}
		})
	}
}

// rankDiffMID describes how got departs from want, both in rank order,
// without printing thousands of IDs: the lengths, the first rank at which
// they differ, and how many hits repeat an earlier one. Empty when equal.
func rankDiffMID(got, want []int64) string {
	if slices.Equal(got, want) {
		return ""
	}
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	at := func(ids []int64) string {
		if i < len(ids) {
			return strconv.FormatInt(ids[i], 10)
		}
		return "none"
	}
	seen := make(map[int64]bool, len(got))
	dups := 0
	for _, id := range got {
		if seen[id] {
			dups++
		}
		seen[id] = true
	}
	return fmt.Sprintf("got %d hits, want %d; first divergence at rank %d (got ID %s, want ID %s); %d duplicate hits",
		len(got), len(want), i, at(got), at(want), dups)
}
