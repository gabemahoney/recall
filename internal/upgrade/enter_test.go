package upgrade

// Unit tests for E15 t3.o7w.zn.r4.sw — upgrade entry + resumable corpus
// enumerator. Covers the acceptance criteria on the spec:
//
//   - fresh entry: total = items + chunks (D8), done = 0, and the
//     entry's target model recorded on the durable row (b.uei)
//   - resume of a row without a resume key: done preserved (capped at
//     total), total recomputed
//   - resume of a row with a resume key (b.7qq): done recounted as the
//     surviving entries at or below the key, total recomputed, the key
//     kept on the row and returned, also when entries are deleted or
//     committed between the entry's count and its gate (b.i64), which
//     rewrites the row when done alone changed
//   - which prior progress resumes (b.uei): progress recorded toward
//     the entry's own target, or by a legacy row that records no
//     target, resumes; progress recorded toward another model starts
//     fresh, its resume key dropped; either way the row then records
//     the entry's target
//   - empty corpus: total = 0
//   - argument guards: nil handles and an empty target, nothing written
//   - enumerator paging correctness across multiple pages
//   - stable ID-ASC order across runs / across resumes
//   - skip-first-done: SeekTo(N) → first Next() emits entry N
//   - keyed resume (b.7qq): ResumeAfter(key) → first Next() emits the
//     first item above key.ItemID, then the chunks above key.ChunkID,
//     however many entries below the key were deleted; a key at or
//     above a cap leaves that phase empty; a negative key is refused
//   - ResumeKey: the key covering exactly the entries emitted so far
//     (or skipped by ResumeAfter / SeekTo), never the end of the loaded
//     page
//   - concurrent write during iteration is NOT blocked and mid-upgrade
//     arrivals are excluded by the entry snapshot caps
//   - an item or chunk committed after the entry counted the corpus but
//     before it wrote the row (the upgrade gate) is inside the snapshot
//     (b.i64)
//
// Whitebox package to keep helper table access one import short. All
// literals are test-local — no corpus fixtures reach this file (SR-10.1
// meta-lint is satisfied by construction).

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Test-local partition strings. Deliberately not corpus-derived — the
// enumerator does not care about the values, only that they round-trip
// item→CorpusEntry with the correct Kind/ID/Text/Source/Scope shape.
const (
	tSource = "upgrade-unit-src"
	tScope  = "upgrade-unit-scope"

	// tPageSize is well below DefaultPageSize (256) so a small
	// synthetic corpus still crosses the multi-page boundary.
	tPageSize = 3

	// tTarget is the model the entries in this package's tests upgrade
	// to: the Beta fake model, which the re-embed and engine tests'
	// embedder writes as.
	tTarget = testkit.UpgradeFakeModelIDBeta
)

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

// openUpgradeDB stands up a fresh store on a temp dir and returns its
// underlying *sql.DB. The migration runner in store.Open installs the
// items and chunks tables; availability.UpgradeStateSQLWriter installs
// the upgrade_state table lazily on first write, matching production.
func openUpgradeDB(t *testing.T) *sql.DB {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.DB()
}

// seedItem inserts one row into items via direct SQL (bypassing the
// SR-1.5 FTS+embed transaction is fine here — the enumerator scans
// items directly and does not care about FTS shadow rows). Returns the
// assigned autoincrement id.
func seedItem(t *testing.T, db *sql.DB, extID, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json)
		VALUES (?, ?, ?, ?, ?, '{}')`,
		tSource, extID, tScope, int64(1_700_000_000), text)
	if err != nil {
		t.Fatalf("seedItem %q: %v", extID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("seedItem %q LastInsertId: %v", extID, err)
	}
	return id
}

// seedChunk inserts one row into chunks via direct SQL. The chunks
// schema's 003 BEFORE INSERT trigger enforces json_array_length >= 2
// on constituent_item_ids — a two-element sentinel array satisfies it
// without our tests needing real items to point at. The enumerator
// reads only (id, chunk_text, source, scope) so the sentinel values
// are never observed downstream.
func seedChunk(t *testing.T, db *sql.DB, text string) int64 {
	t.Helper()
	res, err := db.ExecContext(context.Background(), `
		INSERT INTO chunks (constituent_item_ids, source, scope, chunk_text, ts_start, ts_end)
		VALUES ('[1,2]', ?, ?, ?, ?, ?)`,
		tSource, tScope, text, int64(1_700_000_000), int64(1_700_000_100))
	if err != nil {
		t.Fatalf("seedChunk: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("seedChunk LastInsertId: %v", err)
	}
	return id
}

// stateIO returns a matched reader/writer pair over db, both wired to
// the canonical availability schema. Kept as a single call so tests do
// not risk reader/writer wired to different DB handles.
func stateIO(db *sql.DB) (StateReader, StateWriter) {
	return availability.NewUpgradeStateReader(db),
		availability.NewUpgradeStateWriter(db)
}

// readStateRow returns the current upgrade_state row via the canonical
// reader — used by tests to assert Enter wrote what it claimed.
func readStateRow(t *testing.T, db *sql.DB) availability.UpgradeStateRow {
	t.Helper()
	r := availability.NewUpgradeStateReader(db)
	row, err := r.Read(context.Background())
	if err != nil {
		t.Fatalf("read upgrade_state: %v", err)
	}
	return row
}

// tableMaxID returns MAX(id) of table (items or chunks), 0 when it is
// empty: the cap an entry made now would take.
func tableMaxID(t *testing.T, db *sql.DB, table string) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(fmt.Sprintf("SELECT COALESCE(MAX(id), 0) FROM %s", table)).Scan(&n); err != nil {
		t.Fatalf("max(%s.id): %v", table, err)
	}
	return n
}

// drainEnumerator collects everything Next() emits until EOF.
func drainEnumerator(t *testing.T, e *Enumerator) []CorpusEntry {
	t.Helper()
	ctx := context.Background()
	var out []CorpusEntry
	for {
		ce, ok, err := e.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			return out
		}
		out = append(out, ce)
	}
}

// -----------------------------------------------------------------------------
// EnterUpgradeMode — fresh / empty / resume
// -----------------------------------------------------------------------------

// TestEnter_FreshEntry_TotalItemsPlusChunks_DoneZero pins D8: on a
// clean DB with no prior upgrade row, total = count(items) + count(chunks)
// and done = 0. Resumed must be false.
func TestEnter_FreshEntry_TotalItemsPlusChunks_DoneZero(t *testing.T) {
	db := openUpgradeDB(t)
	for i := 0; i < 4; i++ {
		seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("item text %d", i))
	}
	for i := 0; i < 2; i++ {
		seedChunk(t, db, fmt.Sprintf("chunk text %d", i))
	}
	r, w := stateIO(db)

	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Total != 6 {
		t.Fatalf("Total = %d, want 6 (4 items + 2 chunks, D8)", res.Total)
	}
	if res.Done != 0 {
		t.Fatalf("Done = %d, want 0 on fresh entry", res.Done)
	}
	if res.Resumed {
		t.Fatalf("Resumed = true on fresh entry")
	}
	if res.MaxItemID <= 0 || res.MaxChunkID <= 0 {
		t.Fatalf("snapshot caps = (item=%d, chunk=%d), both must be > 0", res.MaxItemID, res.MaxChunkID)
	}

	// The canonical durable row must reflect what we returned, and
	// record the upgrade's target.
	want := availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 6, TargetModelID: tTarget}
	if row := readStateRow(t, db); row != want {
		t.Fatalf("state row = %+v, want %+v", row, want)
	}
}

// TestEnter_EmptyCorpus_TotalZero pins the empty-corpus branch: the
// durable row is written with total=0, done=0 so the (future) re-embed
// loop proceeds straight to the flip without enumeration.
func TestEnter_EmptyCorpus_TotalZero(t *testing.T) {
	db := openUpgradeDB(t)
	r, w := stateIO(db)

	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Total != 0 || res.Done != 0 {
		t.Fatalf("empty corpus result = %+v, want Total=0 Done=0", res)
	}
	if res.MaxItemID != 0 || res.MaxChunkID != 0 {
		t.Fatalf("empty caps = (item=%d, chunk=%d), want both 0", res.MaxItemID, res.MaxChunkID)
	}
	row := readStateRow(t, db)
	if !row.InProgress || row.Total != 0 {
		t.Fatalf("state row = %+v, want in_progress=true total=0", row)
	}
}

// TestEnter_Resume_PreservesDoneAndRecomputesTotal pins the two resume
// contracts side-by-side:
//
//   - Done from the prior run survives verbatim (never restart-from-zero).
//   - Total is RE-computed against the current corpus so a resume that
//     observes new item arrivals updates the denominator visibly —
//     tests the "status surface reflects new arrivals immediately" note
//     on EntryResult.Total.
//
// The prior run's progress is recorded toward the entry's own target,
// as every entry since b.uei records it, and the durable row keeps that
// target.
func TestEnter_Resume_PreservesDoneAndRecomputesTotal(t *testing.T) {
	db := openUpgradeDB(t)
	// Prior run toward tTarget: 3 items + 1 chunk, done=2.
	for i := 0; i < 3; i++ {
		seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	seedChunk(t, db, "c0")

	writer := availability.NewUpgradeStateWriter(db)
	if err := writer.SetInProgressFor(tTarget, 2, 4); err != nil {
		t.Fatalf("prior SetInProgressFor: %v", err)
	}

	// Between runs: two more items land. Total on resume must recount.
	seedItem(t, db, "it-new-a", "new-a")
	seedItem(t, db, "it-new-b", "new-b")

	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Done != 2 {
		t.Fatalf("Done = %d, want 2 (preserved across resume)", res.Done)
	}
	if res.Total != 6 {
		t.Fatalf("Total = %d, want 6 (recomputed: 5 items + 1 chunk)", res.Total)
	}
	if !res.Resumed {
		t.Fatalf("Resumed = false, want true (durable row had done=2)")
	}
	want := availability.UpgradeStateRow{InProgress: true, Done: 2, Total: 6, TargetModelID: tTarget}
	if row := readStateRow(t, db); row != want {
		t.Fatalf("state row = %+v, want %+v (recomputed total, target kept)", row, want)
	}
}

// TestEnter_Resume_CapsDoneAtTotalWhenCorpusShrinks pins the defensive
// cap in enter.go: if the corpus shrank between runs (item deletes) so
// that stored done > new total, done is trimmed to total. Prevents a
// status renderer from ever seeing "3/2" nonsense.
func TestEnter_Resume_CapsDoneAtTotalWhenCorpusShrinks(t *testing.T) {
	db := openUpgradeDB(t)
	id1 := seedItem(t, db, "it-keep", "keep")
	id2 := seedItem(t, db, "it-drop-1", "drop1")
	id3 := seedItem(t, db, "it-drop-2", "drop2")
	_ = id1

	writer := availability.NewUpgradeStateWriter(db)
	if err := writer.SetInProgressFor(tTarget, 3, 3); err != nil {
		t.Fatalf("prior SetInProgressFor: %v", err)
	}

	// Delete two items. New total will be 1.
	if _, err := db.Exec(`DELETE FROM items WHERE id IN (?, ?)`, id2, id3); err != nil {
		t.Fatalf("delete items: %v", err)
	}

	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Total != 1 {
		t.Fatalf("Total = %d, want 1", res.Total)
	}
	if res.Done != 1 {
		t.Fatalf("Done = %d, want 1 (capped at Total when shrunk)", res.Done)
	}
	if !res.Resumed {
		t.Fatalf("Resumed = false, want true")
	}
}

// TestEnter_KeyedResume_RecountsDoneAndKeepsKey pins the entry of a
// resume whose row saved a resume key (b.7qq). Done is not the saved
// count but the entries within the caps at or below the key that still
// exist — the ones already re-embedded — so Total - Done is exactly what
// the enumerator emits after ResumeAfter(key), however many entries
// were deleted on either side of the key or created since. The key is
// kept, on the durable row and in the result, with the entry's target,
// and the caps take in every entry there is.
//
// The atGate cases make their change between the entry's first count
// and the row it writes, the upgrade gate (b.i64): gateLateWriter makes
// it just before that write, which a keyed resume makes through
// SetInProgressAt. The entry counts again behind the gate, so the
// result and the row still meet every claim above: the row, rewritten
// when done or the total changed, keeps the key. A delete below the key
// with an insert changes done alone, the total staying as it was.
func TestEnter_KeyedResume_RecountsDoneAndKeepsKey(t *testing.T) {
	type idx struct{ item, chunk int } // indexes into the seeded IDs; -1 = 0
	for _, tc := range []struct {
		name                string
		key                 idx
		deleteItems         []int // seeded items deleted
		deleteChunks        []int
		newItems, newChunks int  // entries created
		atGate              bool // the change lands before the gate, not between runs
		wantDone, wantTotal int
	}{
		{"key in the item part, nothing changed",
			idx{3, -1}, nil, nil, 0, 0, false, 4, 9},
		{"key in the item part, deletes on both sides of it and a new item",
			idx{3, -1}, []int{1, 3, 5}, nil, 1, 0, false, 2, 7},
		{"key in the chunk part, an item and a chunk deleted below it",
			idx{5, 1}, []int{0}, []int{0}, 0, 0, false, 6, 7},
		// The previous run's item cap was items[5]; the new item is
		// above it, inside this entry's caps, so the resume emits it
		// before the chunks above the key.
		{"key in the chunk part, a new item created since",
			idx{5, 1}, nil, nil, 1, 0, false, 8, 10},
		{"key above the item cap: the last items were deleted",
			idx{5, -1}, []int{4, 5}, nil, 0, 0, false, 4, 7},
		{"key in the chunk part, an item and a chunk committed before the gate",
			idx{5, 1}, nil, nil, 1, 1, true, 8, 11},
		{"before the gate, an item below the key deleted and an item committed: done drops, total does not",
			idx{3, -1}, []int{1}, nil, 1, 0, true, 3, 9},
		{"before the gate, a chunk below the key deleted and a chunk committed: done drops, total does not",
			idx{5, 1}, nil, []int{0}, 0, 1, true, 7, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openUpgradeDB(t)
			var items, chunks []int64
			for i := 0; i < 6; i++ {
				items = append(items, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
			}
			for i := 0; i < 3; i++ {
				chunks = append(chunks, seedChunk(t, db, fmt.Sprintf("c%d", i)))
			}
			var key availability.UpgradeResumeKey
			if tc.key.item >= 0 {
				key.ItemID = items[tc.key.item]
			}
			if tc.key.chunk >= 0 {
				key.ChunkID = chunks[tc.key.chunk]
			}
			// The saved Done is deliberately no case's recount: the entry
			// must not take it.
			if err := availability.NewUpgradeStateWriter(db).SetInProgressAt(tTarget, 1, 9, key); err != nil {
				t.Fatalf("seed keyed upgrade_state: %v", err)
			}
			changed := false
			change := func() {
				changed = true
				for _, i := range tc.deleteItems {
					if _, err := db.Exec(`DELETE FROM items WHERE id = ?`, items[i]); err != nil {
						t.Fatalf("delete item: %v", err)
					}
				}
				for _, i := range tc.deleteChunks {
					if _, err := db.Exec(`DELETE FROM chunks WHERE id = ?`, chunks[i]); err != nil {
						t.Fatalf("delete chunk: %v", err)
					}
				}
				for i := 0; i < tc.newItems; i++ {
					seedItem(t, db, fmt.Sprintf("it-new-%d", i), fmt.Sprintf("new%d", i))
				}
				for i := 0; i < tc.newChunks; i++ {
					seedChunk(t, db, fmt.Sprintf("c-new-%d", i))
				}
			}

			r, w := stateIO(db)
			if tc.atGate {
				w = &gateLateWriter{StateWriter: w, commit: change}
			} else {
				change()
			}
			res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
			if err != nil {
				t.Fatalf("EnterUpgradeMode: %v", err)
			}
			if !changed {
				t.Fatal("the entry never wrote its row; nothing changed before the gate")
			}
			if res.Done != tc.wantDone || res.Total != tc.wantTotal || !res.Resumed {
				t.Errorf("res = (Done=%d, Total=%d, Resumed=%v); want (Done=%d, Total=%d, Resumed=true)",
					res.Done, res.Total, res.Resumed, tc.wantDone, tc.wantTotal)
			}
			if mi, mc := tableMaxID(t, db, "items"), tableMaxID(t, db, "chunks"); res.MaxItemID != mi || res.MaxChunkID != mc {
				t.Errorf("caps = (item=%d, chunk=%d); want every entry there is (%d, %d)", res.MaxItemID, res.MaxChunkID, mi, mc)
			}
			if !res.HasResumeKey || res.ResumeKey != key {
				t.Errorf("result key = (%v, %+v); want (true, %+v)", res.HasResumeKey, res.ResumeKey, key)
			}
			want := availability.UpgradeStateRow{
				InProgress: true, Done: tc.wantDone, Total: tc.wantTotal, TargetModelID: tTarget,
				HasResumeKey: true, ResumeKey: key,
			}
			if row := readStateRow(t, db); row != want {
				t.Errorf("state row = %+v; want %+v", row, want)
			}
			// Done + what the enumerator emits after the key = Total.
			e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
			if err := e.ResumeAfter(res.ResumeKey); err != nil {
				t.Fatalf("ResumeAfter: %v", err)
			}
			if rest := len(drainEnumerator(t, e)); res.Done+rest != res.Total {
				t.Errorf("Done %d + %d entries after the key = %d; want Total %d", res.Done, rest, res.Done+rest, res.Total)
			}
		})
	}
}

// TestEnter_PriorInProgressWithZeroDone_IsFresh pins the exact
// condition guarding the Resumed flag in enter.go: an in_progress row
// with done==0 is treated as a fresh start (Resumed=false, Done=0). The
// re-embed loop uses Resumed only for logging — the observable state
// is what the flip cares about, and starting from zero is starting
// from zero regardless of whether the row already existed.
func TestEnter_PriorInProgressWithZeroDone_IsFresh(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-a", "a")
	seedItem(t, db, "it-b", "b")

	writer := availability.NewUpgradeStateWriter(db)
	if err := writer.SetInProgressFor(tTarget, 0, 2); err != nil {
		t.Fatalf("prior SetInProgressFor: %v", err)
	}

	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Resumed {
		t.Fatalf("Resumed = true, want false when prior done==0")
	}
	if res.Done != 0 || res.Total != 2 {
		t.Fatalf("res = %+v, want Done=0 Total=2", res)
	}
}

// TestEnter_PriorProgress_ResumesOnlyTowardItsOwnTarget pins which prior
// progress an entry resumes, by the target the row recorded (b.uei).
// Progress recorded toward another model counts entries re-embedded
// under that model: resuming from it would leave them without a vector
// under this entry's target after the flip, so the entry starts fresh.
// Progress recorded toward this entry's target resumes
// (TestEnter_Resume_* above). A legacy row, written before the target
// was recorded (an upgrade in flight across the version that added it),
// resumes as before; the engine's stage 0 has already reset it when the
// partial vectors say it belongs to another model. Every entry leaves
// the row recording its own target. Progress toward another model that
// saved a resume key (b.7qq) starts fresh the same way, and the key,
// made toward that model, is neither kept nor returned.
func TestEnter_PriorProgress_ResumesOnlyTowardItsOwnTarget(t *testing.T) {
	const priorDone, nItems = 2, 4
	for _, tc := range []struct {
		name        string
		prior       func(w *availability.UpgradeStateSQLWriter) error
		wantDone    int
		wantResumed bool
	}{
		{"progress recorded toward another model starts fresh",
			func(w *availability.UpgradeStateSQLWriter) error {
				return w.SetInProgressFor(tModelGamma, priorDone, nItems)
			}, 0, false},
		{"keyed progress recorded toward another model starts fresh, without its key",
			func(w *availability.UpgradeStateSQLWriter) error {
				return w.SetInProgressAt(tModelGamma, priorDone, nItems, availability.UpgradeResumeKey{ItemID: priorDone})
			}, 0, false},
		{"legacy row recording no target resumes",
			func(w *availability.UpgradeStateSQLWriter) error {
				return w.SetInProgress(priorDone, nItems)
			}, priorDone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openUpgradeDB(t)
			for i := 0; i < nItems; i++ {
				seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
			}
			if err := tc.prior(availability.NewUpgradeStateWriter(db)); err != nil {
				t.Fatalf("seed prior upgrade_state: %v", err)
			}

			r, w := stateIO(db)
			res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
			if err != nil {
				t.Fatalf("EnterUpgradeMode: %v", err)
			}
			if res.Done != tc.wantDone || res.Resumed != tc.wantResumed || res.Total != nItems || res.HasResumeKey {
				t.Fatalf("res = (Done=%d, Resumed=%v, Total=%d, HasResumeKey=%v); want (Done=%d, Resumed=%v, Total=%d, HasResumeKey=false)",
					res.Done, res.Resumed, res.Total, res.HasResumeKey, tc.wantDone, tc.wantResumed, nItems)
			}
			want := availability.UpgradeStateRow{
				InProgress: true, Done: tc.wantDone, Total: nItems, TargetModelID: tTarget,
			}
			if row := readStateRow(t, db); row != want {
				t.Fatalf("state row = %+v; want %+v", row, want)
			}
		})
	}
}

// TestEnter_NilArguments_Rejected pins the wiring guard: a caller who
// forgets to hand in the store handle or one of the state accessors, or
// names no target model, gets a clear error rather than a nil-pointer
// panic somewhere deep in the SELECT or a row that records no target —
// and nothing is written.
func TestEnter_NilArguments_Rejected(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-a", "a")
	r, w := stateIO(db)
	ctx := context.Background()

	if _, err := EnterUpgradeMode(ctx, nil, r, w, tTarget); err == nil {
		t.Fatalf("nil db accepted")
	}
	if _, err := EnterUpgradeMode(ctx, db, nil, w, tTarget); err == nil {
		t.Fatalf("nil reader accepted")
	}
	if _, err := EnterUpgradeMode(ctx, db, r, nil, tTarget); err == nil {
		t.Fatalf("nil writer accepted")
	}
	if _, err := EnterUpgradeMode(ctx, db, r, w, ""); err == nil {
		t.Fatalf("empty target model ID accepted")
	}
	if row := readStateRow(t, db); row != (availability.UpgradeStateRow{}) {
		t.Fatalf("state row = %+v after rejected entries; want none written", row)
	}
}

// -----------------------------------------------------------------------------
// Enumerator — order, paging, snapshot caps, resume via SeekTo
// -----------------------------------------------------------------------------

// TestEnumerator_ItemsThenChunks_StableIDOrder pins the traversal
// contract in the enumerator's file header: every item within the cap
// (id ASC) followed by every chunk within the cap (id ASC). The Kind
// discriminator flips exactly at the transition, and the emitted IDs
// match the seeded IDs in strict ASC order — the same enumerator built
// on the same DB emits the same sequence on a second run.
func TestEnumerator_ItemsThenChunks_StableIDOrder(t *testing.T) {
	db := openUpgradeDB(t)
	var itemIDs, chunkIDs []int64
	for i := 0; i < 5; i++ {
		itemIDs = append(itemIDs, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	for i := 0; i < 3; i++ {
		chunkIDs = append(chunkIDs, seedChunk(t, db, fmt.Sprintf("c%d", i)))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}

	// Run A.
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	gotA := drainEnumerator(t, e)
	// Run B — a distinct enumerator over the same snapshot.
	eB := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	gotB := drainEnumerator(t, eB)

	if len(gotA) != len(itemIDs)+len(chunkIDs) {
		t.Fatalf("run A len = %d, want %d", len(gotA), len(itemIDs)+len(chunkIDs))
	}
	if len(gotB) != len(gotA) {
		t.Fatalf("run B len = %d, want same as A %d", len(gotB), len(gotA))
	}
	for i, ce := range gotA {
		if gotB[i] != ce {
			t.Fatalf("run B[%d] = %+v, want %+v (order not stable across runs)", i, gotB[i], ce)
		}
	}

	// Items phase: first 5 entries are Kind=item with ASC ids.
	for i, id := range itemIDs {
		ce := gotA[i]
		if ce.Kind != EntryKindItem {
			t.Fatalf("entry %d Kind = %q, want %q", i, ce.Kind, EntryKindItem)
		}
		if ce.ID != id {
			t.Fatalf("items[%d] ID = %d, want %d (must be ASC by id)", i, ce.ID, id)
		}
		if ce.Text == "" || ce.Source != tSource || ce.Scope != tScope {
			t.Fatalf("items[%d] fields = %+v, want text set / source=%q / scope=%q",
				i, ce, tSource, tScope)
		}
	}
	// Chunks phase: next entries are Kind=chunk with ASC ids.
	for i, id := range chunkIDs {
		ce := gotA[len(itemIDs)+i]
		if ce.Kind != EntryKindChunk {
			t.Fatalf("chunk %d Kind = %q, want %q", i, ce.Kind, EntryKindChunk)
		}
		if ce.ID != id {
			t.Fatalf("chunks[%d] ID = %d, want %d", i, ce.ID, id)
		}
	}
}

// TestEnumerator_PagingCrossesMultiplePages exercises the keyset
// paging with a corpus larger than the page size. The emit order and
// the total count must be identical to a single-page traversal of the
// same corpus.
func TestEnumerator_PagingCrossesMultiplePages(t *testing.T) {
	db := openUpgradeDB(t)
	const nItems = 7  // > 2 pages at tPageSize=3
	const nChunks = 5 // > 1 page at tPageSize=3
	var wantIDs []int64
	for i := 0; i < nItems; i++ {
		wantIDs = append(wantIDs, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	var wantChunkIDs []int64
	for i := 0; i < nChunks; i++ {
		wantChunkIDs = append(wantChunkIDs, seedChunk(t, db, fmt.Sprintf("c%d", i)))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}

	// Multi-page traversal.
	small := drainEnumerator(t, NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize))
	// Single-page traversal (page size >= total).
	big := drainEnumerator(t, NewEnumerator(db, res.MaxItemID, res.MaxChunkID, nItems+nChunks+10))

	if len(small) != nItems+nChunks {
		t.Fatalf("small-page total = %d, want %d", len(small), nItems+nChunks)
	}
	if len(big) != len(small) {
		t.Fatalf("big-page total = %d, want same as small-page %d", len(big), len(small))
	}
	for i := range small {
		if small[i] != big[i] {
			t.Fatalf("entry %d differs across page sizes: small=%+v big=%+v", i, small[i], big[i])
		}
	}
}

// TestEnumerator_NextBatch_FillsAndShortsAtEOF pins NextBatch's
// documented contract: fills up to n; returns a short slice with nil
// error at EOF; the next call returns the empty slice.
func TestEnumerator_NextBatch_FillsAndShortsAtEOF(t *testing.T) {
	db := openUpgradeDB(t)
	for i := 0; i < 5; i++ {
		seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)

	batch, err := e.NextBatch(context.Background(), 3)
	if err != nil || len(batch) != 3 {
		t.Fatalf("batch#1 = (len=%d, err=%v), want (3, nil)", len(batch), err)
	}
	batch, err = e.NextBatch(context.Background(), 3)
	if err != nil || len(batch) != 2 {
		t.Fatalf("batch#2 = (len=%d, err=%v), want (2, nil) — short at EOF", len(batch), err)
	}
	batch, err = e.NextBatch(context.Background(), 3)
	if err != nil || len(batch) != 0 {
		t.Fatalf("batch#3 = (len=%d, err=%v), want (0, nil) — empty past EOF", len(batch), err)
	}
}

// TestEnumerator_NextAfterEOF_Idempotent pins the file-header note "EOF.
// Leave batch drained so subsequent Next() calls idempotently return
// EOF without issuing another SELECT."
func TestEnumerator_NextAfterEOF_Idempotent(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-only", "only")
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	_ = drainEnumerator(t, e)
	for i := 0; i < 3; i++ {
		ce, ok, err := e.Next(context.Background())
		if err != nil || ok {
			t.Fatalf("post-EOF Next#%d = (%+v, ok=%v, err=%v), want (zero, false, nil)", i, ce, ok, err)
		}
	}
}

// TestEnumerator_EmptySnapshot_ImmediateEOF pins the "phase skipped
// without a query" note on NewEnumerator: caps of 0 mean the
// corresponding table was empty at entry and enumeration ends
// immediately.
func TestEnumerator_EmptySnapshot_ImmediateEOF(t *testing.T) {
	db := openUpgradeDB(t)
	e := NewEnumerator(db, 0, 0, tPageSize)
	got := drainEnumerator(t, e)
	if len(got) != 0 {
		t.Fatalf("empty-snapshot emitted %d entries, want 0", len(got))
	}
}

// -----------------------------------------------------------------------------
// SeekTo — skip-first-done semantics for resume
// -----------------------------------------------------------------------------

// TestEnumerator_SeekTo_Zero_IsNoop pins SeekTo(0) as an explicit
// no-op: fresh entry (done=0) must not issue any offset SELECT.
func TestEnumerator_SeekTo_Zero_IsNoop(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-a", "a")
	seedItem(t, db, "it-b", "b")
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e.SeekTo(context.Background(), 0); err != nil {
		t.Fatalf("SeekTo(0): %v", err)
	}
	got := drainEnumerator(t, e)
	if len(got) != 2 {
		t.Fatalf("post-SeekTo(0) len = %d, want 2 (all entries)", len(got))
	}
}

// TestEnumerator_SeekTo_MidItems_YieldsRemainder is the load-bearing
// resume test for the items phase: skip K, next Next() emits entry K
// (0-based) — i.e. the item at index K in ASC-id order.
func TestEnumerator_SeekTo_MidItems_YieldsRemainder(t *testing.T) {
	db := openUpgradeDB(t)
	var ids []int64
	for i := 0; i < 5; i++ {
		ids = append(ids, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	seedChunk(t, db, "c-tail")
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}

	const skip = 2
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e.SeekTo(context.Background(), skip); err != nil {
		t.Fatalf("SeekTo(%d): %v", skip, err)
	}
	got := drainEnumerator(t, e)

	// Expect the last 3 items (ids[2..4]) then the single chunk.
	if len(got) != 4 {
		t.Fatalf("post-SeekTo(%d) len = %d, want 4", skip, len(got))
	}
	for i := 0; i < 3; i++ {
		want := ids[skip+i]
		if got[i].Kind != EntryKindItem || got[i].ID != want {
			t.Fatalf("entry %d = %+v, want item id=%d", i, got[i], want)
		}
	}
	if got[3].Kind != EntryKindChunk {
		t.Fatalf("entry 3 Kind = %q, want %q", got[3].Kind, EntryKindChunk)
	}
}

// TestEnumerator_SeekTo_AtItemsBoundary pins the boundary case
// documented in SeekTo: skip == itemCount → items phase is fully
// skipped, first Next() yields the first chunk.
func TestEnumerator_SeekTo_AtItemsBoundary(t *testing.T) {
	db := openUpgradeDB(t)
	const nItems = 3
	for i := 0; i < nItems; i++ {
		seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	firstChunkID := seedChunk(t, db, "c0")
	seedChunk(t, db, "c1")

	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e.SeekTo(context.Background(), nItems); err != nil {
		t.Fatalf("SeekTo(%d): %v", nItems, err)
	}
	got := drainEnumerator(t, e)
	if len(got) != 2 {
		t.Fatalf("post-boundary len = %d, want 2 (both chunks)", len(got))
	}
	if got[0].Kind != EntryKindChunk || got[0].ID != firstChunkID {
		t.Fatalf("entry 0 = %+v, want chunk id=%d", got[0], firstChunkID)
	}
}

// TestEnumerator_SeekTo_MidChunks covers the chunk-phase resume path.
func TestEnumerator_SeekTo_MidChunks(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-only", "only")
	var chunkIDs []int64
	for i := 0; i < 4; i++ {
		chunkIDs = append(chunkIDs, seedChunk(t, db, fmt.Sprintf("c%d", i)))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}

	// Skip past the single item + first two chunks: expect the last two
	// chunks in ASC order.
	const skip = 1 + 2
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e.SeekTo(context.Background(), skip); err != nil {
		t.Fatalf("SeekTo(%d): %v", skip, err)
	}
	got := drainEnumerator(t, e)
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0].ID != chunkIDs[2] || got[1].ID != chunkIDs[3] {
		t.Fatalf("chunk ids = [%d, %d], want [%d, %d]",
			got[0].ID, got[1].ID, chunkIDs[2], chunkIDs[3])
	}
}

// TestEnumerator_SeekTo_PastEOF pins the ">= total" branch: land at
// EOF without error so the (future) re-embed loop proceeds directly to
// the flip on a done==total resume.
func TestEnumerator_SeekTo_PastEOF(t *testing.T) {
	db := openUpgradeDB(t)
	seedItem(t, db, "it-a", "a")
	seedChunk(t, db, "c0")
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}

	// Total is 2 (1 item + 1 chunk); skip 2 lands exactly at EOF.
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e.SeekTo(context.Background(), res.Total); err != nil {
		t.Fatalf("SeekTo(total=%d): %v", res.Total, err)
	}
	got := drainEnumerator(t, e)
	if len(got) != 0 {
		t.Fatalf("SeekTo(total) drained %d entries, want 0 (EOF)", len(got))
	}

	// Beyond total is also EOF, not an error.
	e2 := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	if err := e2.SeekTo(context.Background(), res.Total+50); err != nil {
		t.Fatalf("SeekTo(total+50): %v", err)
	}
	if got := drainEnumerator(t, e2); len(got) != 0 {
		t.Fatalf("SeekTo(total+50) drained %d entries, want 0", len(got))
	}
}

// TestEnumerator_SeekTo_NegativeSkip pins the argument guard.
func TestEnumerator_SeekTo_NegativeSkip(t *testing.T) {
	db := openUpgradeDB(t)
	e := NewEnumerator(db, 0, 0, tPageSize)
	if err := e.SeekTo(context.Background(), -1); err == nil {
		t.Fatalf("SeekTo(-1) accepted")
	}
}

// -----------------------------------------------------------------------------
// ResumeAfter / ResumeKey — keyed resume (b.7qq)
// -----------------------------------------------------------------------------

// TestEnumerator_ResumeAfter_ContinuesAfterKey pins the keyed seek: the
// stream continues with the items above key.ItemID, then the chunks
// above key.ChunkID, within the caps. The corpus has had an item and a
// chunk deleted below every non-zero key, and one key names an item
// that no longer exists: deletions cannot shift a keyed seek, which is
// what the positional SeekTo got wrong. The zero key is the start of
// the stream; a key at or above a cap leaves that phase empty; a key in
// the chunk part whose item ID is below the item cap (items created
// since the run that saved it) emits those items before the chunks.
// After the drain, ResumeKey covers everything emitted.
func TestEnumerator_ResumeAfter_ContinuesAfterKey(t *testing.T) {
	db := openUpgradeDB(t)
	var items, chunks []int64
	for i := 0; i < 5; i++ {
		items = append(items, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	for i := 0; i < 3; i++ {
		chunks = append(chunks, seedChunk(t, db, fmt.Sprintf("c%d", i)))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM items WHERE id = ?`, items[1]); err != nil {
		t.Fatalf("delete item: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM chunks WHERE id = ?`, chunks[0]); err != nil {
		t.Fatalf("delete chunk: %v", err)
	}
	// An entry created after the caps is outside the pass whatever the key.
	seedItem(t, db, "it-after-caps", "after")
	seedChunk(t, db, "c-after-caps")

	type entry struct {
		kind EntryKind
		id   int64
	}
	it := func(i int) entry { return entry{EntryKindItem, items[i]} }
	ch := func(i int) entry { return entry{EntryKindChunk, chunks[i]} }
	key := func(item, chunk int64) availability.UpgradeResumeKey {
		return availability.UpgradeResumeKey{ItemID: item, ChunkID: chunk}
	}
	for _, tc := range []struct {
		name    string
		key     availability.UpgradeResumeKey
		want    []entry
		wantKey availability.UpgradeResumeKey // ResumeKey after the drain
	}{
		{"zero key: the whole surviving pass",
			key(0, 0), []entry{it(0), it(2), it(3), it(4), ch(1), ch(2)}, key(items[4], chunks[2])},
		{"key mid items",
			key(items[2], 0), []entry{it(3), it(4), ch(1), ch(2)}, key(items[4], chunks[2])},
		{"key on a deleted item",
			key(items[1], 0), []entry{it(2), it(3), it(4), ch(1), ch(2)}, key(items[4], chunks[2])},
		{"item key at the cap, chunk key mid chunks",
			key(res.MaxItemID, chunks[1]), []entry{ch(2)}, key(res.MaxItemID, chunks[2])},
		// A key saved in the chunk part by a run whose item cap was
		// items[2]: the items created since, above it, come first.
		{"chunk key mid chunks, item key below the cap",
			key(items[2], chunks[1]), []entry{it(3), it(4), ch(2)}, key(items[4], chunks[2])},
		{"item key above the cap, zero chunk key",
			key(res.MaxItemID+10, 0), []entry{ch(1), ch(2)}, key(res.MaxItemID+10, chunks[2])},
		{"both keys at the caps: EOF",
			key(res.MaxItemID, res.MaxChunkID), nil, key(res.MaxItemID, res.MaxChunkID)},
		{"both keys above the caps: EOF",
			key(res.MaxItemID+10, res.MaxChunkID+10), nil, key(res.MaxItemID+10, res.MaxChunkID+10)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
			if err := e.ResumeAfter(tc.key); err != nil {
				t.Fatalf("ResumeAfter(%+v): %v", tc.key, err)
			}
			if got := e.ResumeKey(); got != tc.key {
				t.Errorf("ResumeKey before any Next = %+v; want the resume key %+v", got, tc.key)
			}
			var got []entry
			for _, ce := range drainEnumerator(t, e) {
				got = append(got, entry{ce.Kind, ce.ID})
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("emitted %v; want %v", got, tc.want)
			}
			if k := e.ResumeKey(); k != tc.wantKey {
				t.Errorf("ResumeKey after the drain = %+v; want %+v", k, tc.wantKey)
			}
		})
	}
}

// TestEnumerator_ResumeAfter_RejectsNegativeKey pins the argument
// guards: a negative key ID, and a nil enumerator.
func TestEnumerator_ResumeAfter_RejectsNegativeKey(t *testing.T) {
	db := openUpgradeDB(t)
	for _, k := range []availability.UpgradeResumeKey{{ItemID: -1}, {ChunkID: -1}} {
		if err := NewEnumerator(db, 0, 0, tPageSize).ResumeAfter(k); err == nil {
			t.Errorf("ResumeAfter(%+v) accepted", k)
		}
	}
	var e *Enumerator
	if err := e.ResumeAfter(availability.UpgradeResumeKey{}); err == nil {
		t.Errorf("nil enumerator's ResumeAfter accepted")
	}
}

// TestEnumerator_ResumeKey_TracksEmittedEntries pins ResumeKey: the key
// covering exactly the entries handed out so far, the one the re-embed
// loop saves after a batch commits. It starts at zero, moves with each
// Next and NextBatch to the last item and the last chunk emitted, and
// never runs ahead to the end of the loaded page (tPageSize = 3, so the
// first Next loads three items and emits one). After SeekTo it starts
// below the first entry the seek left to emit.
func TestEnumerator_ResumeKey_TracksEmittedEntries(t *testing.T) {
	db := openUpgradeDB(t)
	var items, chunks []int64
	for i := 0; i < 5; i++ {
		items = append(items, seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i)))
	}
	for i := 0; i < 3; i++ {
		chunks = append(chunks, seedChunk(t, db, fmt.Sprintf("c%d", i)))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	ctx := context.Background()
	key := func(item, chunk int64) availability.UpgradeResumeKey {
		return availability.UpgradeResumeKey{ItemID: item, ChunkID: chunk}
	}

	t.Run("Next and NextBatch", func(t *testing.T) {
		e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
		if k := e.ResumeKey(); k != key(0, 0) {
			t.Fatalf("fresh ResumeKey = %+v; want zero", k)
		}
		steps := []struct {
			name string
			n    int // entries taken: 1 = Next, more = NextBatch(n)
			want availability.UpgradeResumeKey
		}{
			{"Next on a fresh page of 3", 1, key(items[0], 0)},
			{"NextBatch(2) to the page's end", 2, key(items[2], 0)},
			{"NextBatch(3) into the chunks", 3, key(items[4], chunks[0])},
			{"NextBatch(5) to EOF", 5, key(items[4], chunks[2])},
			{"Next past EOF", 1, key(items[4], chunks[2])},
		}
		for _, st := range steps {
			if st.n == 1 {
				if _, _, err := e.Next(ctx); err != nil {
					t.Fatalf("%s: %v", st.name, err)
				}
			} else if _, err := e.NextBatch(ctx, st.n); err != nil {
				t.Fatalf("%s: %v", st.name, err)
			}
			if k := e.ResumeKey(); k != st.want {
				t.Errorf("%s: ResumeKey = %+v; want %+v", st.name, k, st.want)
			}
		}
	})

	t.Run("SeekTo", func(t *testing.T) {
		for _, tc := range []struct {
			skip int
			want availability.UpgradeResumeKey
		}{
			{0, key(0, 0)},
			{2, key(items[1], 0)},
			{5, key(res.MaxItemID, 0)},
			{6, key(res.MaxItemID, chunks[0])},
			{res.Total + 3, key(res.MaxItemID, res.MaxChunkID)},
		} {
			e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
			if err := e.SeekTo(ctx, tc.skip); err != nil {
				t.Fatalf("SeekTo(%d): %v", tc.skip, err)
			}
			if k := e.ResumeKey(); k != tc.want {
				t.Errorf("ResumeKey after SeekTo(%d) = %+v; want %+v", tc.skip, k, tc.want)
			}
			// The key and the seek agree: a fresh enumerator resumed
			// after the key emits what the seeked one does.
			resumed := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
			if err := resumed.ResumeAfter(e.ResumeKey()); err != nil {
				t.Fatalf("ResumeAfter: %v", err)
			}
			if a, b := drainEnumerator(t, e), drainEnumerator(t, resumed); !slices.Equal(a, b) {
				t.Errorf("SeekTo(%d) emits %+v; ResumeAfter its key emits %+v", tc.skip, a, b)
			}
		}
	})

	t.Run("nil enumerator", func(t *testing.T) {
		var e *Enumerator
		if k := e.ResumeKey(); k != key(0, 0) {
			t.Errorf("nil enumerator's ResumeKey = %+v; want zero", k)
		}
	})
}

// TestEnumerator_NextBatch_NonPositive pins the argument guard.
func TestEnumerator_NextBatch_NonPositive(t *testing.T) {
	db := openUpgradeDB(t)
	e := NewEnumerator(db, 0, 0, tPageSize)
	if _, err := e.NextBatch(context.Background(), 0); err == nil {
		t.Fatalf("NextBatch(0) accepted")
	}
	if _, err := e.NextBatch(context.Background(), -1); err == nil {
		t.Fatalf("NextBatch(-1) accepted")
	}
}

// -----------------------------------------------------------------------------
// Snapshot caps + concurrent writes
// -----------------------------------------------------------------------------

// TestEnter_SnapshotCapsExcludeMidUpgradeArrivals proves the D8
// snapshot-cap discipline: items or chunks inserted AFTER
// EnterUpgradeMode captures the caps are excluded from that upgrade
// pass. They will be embedded on the normal post-upgrade write path.
func TestEnter_SnapshotCapsExcludeMidUpgradeArrivals(t *testing.T) {
	db := openUpgradeDB(t)
	preItems := []int64{
		seedItem(t, db, "it-pre-a", "pa"),
		seedItem(t, db, "it-pre-b", "pb"),
	}
	preChunk := seedChunk(t, db, "cpre")

	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if res.Total != 3 {
		t.Fatalf("Total = %d, want 3", res.Total)
	}

	// Mid-upgrade arrivals — must NOT appear in enumeration.
	postItem := seedItem(t, db, "it-post-a", "post")
	postChunk := seedChunk(t, db, "cpost")

	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)
	got := drainEnumerator(t, e)
	if len(got) != 3 {
		t.Fatalf("enumerated %d entries, want 3 (mid-upgrade arrivals must be excluded)", len(got))
	}
	// items and chunks live in separate autoincrement namespaces
	// (both start at 1), so the "seen" set is keyed by (kind, id).
	type key struct {
		kind EntryKind
		id   int64
	}
	seen := map[key]struct{}{}
	for _, ce := range got {
		seen[key{ce.Kind, ce.ID}] = struct{}{}
	}
	for _, id := range preItems {
		if _, ok := seen[key{EntryKindItem, id}]; !ok {
			t.Fatalf("pre-entry item id=%d missing from enumeration", id)
		}
	}
	if _, ok := seen[key{EntryKindChunk, preChunk}]; !ok {
		t.Fatalf("pre-entry chunk id=%d missing", preChunk)
	}
	if _, ok := seen[key{EntryKindItem, postItem}]; ok {
		t.Fatalf("post-entry item id=%d leaked into enumeration", postItem)
	}
	if _, ok := seen[key{EntryKindChunk, postChunk}]; ok {
		t.Fatalf("post-entry chunk id=%d leaked into enumeration", postChunk)
	}
}

// TestEnter_RowsCommittedBeforeTheGate_InSnapshot pins the b.i64 entry
// race. The row the entry writes is the upgrade gate: from its commit on
// the store gives no item or chunk a vector, so the embed and chunk
// workers write the rows created after it once the upgrade ends. A row
// committed before the gate may already have its vector, under the old
// model, which the flip deletes: unless the re-embed covers it, it ends
// with no vector under the new model. gateLateWriter commits one item and
// one chunk after the entry has counted the corpus, just before it
// writes the row; the returned caps and total, the row's total and the
// enumeration all take them in. The same race on a keyed resume is in
// TestEnter_KeyedResume_RecountsDoneAndKeepsKey.
func TestEnter_RowsCommittedBeforeTheGate_InSnapshot(t *testing.T) {
	db := openUpgradeDB(t)
	earlyItem := seedItem(t, db, "it-early", "early")
	earlyChunk := seedChunk(t, db, "c-early")
	r, w := stateIO(db)
	var lateItem, lateChunk int64
	late := &gateLateWriter{StateWriter: w, commit: func() {
		lateItem = seedItem(t, db, "it-late", "late")
		lateChunk = seedChunk(t, db, "c-late")
	}}

	res, err := EnterUpgradeMode(context.Background(), db, r, late, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	if lateItem == 0 {
		t.Fatal("the entry never wrote its row; nothing was committed before the gate")
	}
	if res.MaxItemID != lateItem || res.MaxChunkID != lateChunk || res.Total != 4 {
		t.Fatalf("entry = (MaxItemID=%d, MaxChunkID=%d, Total=%d); want (%d, %d, 4): the item and chunk committed before the gate are in the snapshot",
			res.MaxItemID, res.MaxChunkID, res.Total, lateItem, lateChunk)
	}
	want := availability.UpgradeStateRow{InProgress: true, Done: 0, Total: 4, TargetModelID: tTarget}
	if row := readStateRow(t, db); row != want {
		t.Fatalf("state row = %+v; want %+v", row, want)
	}

	type key struct {
		kind EntryKind
		id   int64
	}
	var got []key
	for _, ce := range drainEnumerator(t, NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)) {
		got = append(got, key{ce.Kind, ce.ID})
	}
	wantEntries := []key{
		{EntryKindItem, earlyItem}, {EntryKindItem, lateItem},
		{EntryKindChunk, earlyChunk}, {EntryKindChunk, lateChunk},
	}
	if !slices.Equal(got, wantEntries) {
		t.Fatalf("enumerated %v; want %v", got, wantEntries)
	}
}

// gateLateWriter is a StateWriter that runs commit once, just before its
// first write of the row (SetInProgressFor, or SetInProgressAt on a keyed
// resume): a change committed by another writer between the entry's
// count and its gate.
type gateLateWriter struct {
	StateWriter
	commit func()
	once   sync.Once
}

func (g *gateLateWriter) SetInProgressFor(targetModelID string, done, total int) error {
	g.once.Do(g.commit)
	return g.StateWriter.SetInProgressFor(targetModelID, done, total)
}

func (g *gateLateWriter) SetInProgressAt(targetModelID string, done, total int, resume availability.UpgradeResumeKey) error {
	g.once.Do(g.commit)
	return g.StateWriter.SetInProgressAt(targetModelID, done, total, resume)
}

// TestEnumerator_ConcurrentWriteNotBlocked pins the acceptance
// criterion "A concurrent write during enumeration is not blocked."
// The enumerator holds no long-lived read transaction between pages;
// SQLite WAL means readers never block writers; and its per-page
// SELECTs finish inside a single db.QueryContext round trip. This test
// drives an INSERT from a second goroutine while iteration is in
// progress and fails if the insert does not complete within a
// generous bound.
func TestEnumerator_ConcurrentWriteNotBlocked(t *testing.T) {
	db := openUpgradeDB(t)
	// Enough rows to force multi-page iteration.
	for i := 0; i < 3*tPageSize; i++ {
		seedItem(t, db, fmt.Sprintf("it-%d", i), fmt.Sprintf("t%d", i))
	}
	r, w := stateIO(db)
	res, err := EnterUpgradeMode(context.Background(), db, r, w, tTarget)
	if err != nil {
		t.Fatalf("EnterUpgradeMode: %v", err)
	}
	e := NewEnumerator(db, res.MaxItemID, res.MaxChunkID, tPageSize)

	// Get one entry so a page is loaded and we are mid-iteration.
	if _, ok, err := e.Next(context.Background()); err != nil || !ok {
		t.Fatalf("initial Next: ok=%v err=%v", ok, err)
	}

	writeDone := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := db.ExecContext(context.Background(), `
			INSERT INTO items (source, external_id, scope, timestamp, text, metadata_json)
			VALUES (?, ?, ?, ?, ?, '{}')`,
			tSource, "it-concurrent", tScope, int64(1_700_000_500), "concurrent")
		writeDone <- err
	}()

	// Continue iterating in this goroutine — the writer must complete
	// on its own well before iteration ends. The 3s bound is generous
	// versus the enumerator's per-page latency but tight enough to
	// catch a genuine block.
	iterDone := make(chan struct{})
	go func() {
		for {
			_, ok, err := e.Next(context.Background())
			if err != nil {
				t.Errorf("concurrent Next: %v", err)
				break
			}
			if !ok {
				break
			}
		}
		close(iterDone)
	}()

	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("concurrent INSERT: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("concurrent INSERT blocked > 3s during enumeration")
	}
	<-iterDone
	wg.Wait()
}
