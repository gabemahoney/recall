package upgrade

// Unit tests for E15 t3.o7w.zn.r4.af — atomic flip, deferred old-vector
// deletion, and startup orphan cleanup — and for the cancellation of an
// upgrade whose config was reverted mid-flight (b.8cm).
//
// Coverage:
//
//   - Flip happy path: active model becomes newModelID; the durable
//     upgrade_state singleton is cleared; the two writes land inside
//     ONE real-table transaction (D2).
//   - Nothing to flip (recorded active already equals newModelID,
//     whatever the expected old): a finished upgrade, not a failure — Flip
//     returns ErrNothingToFlip, clears upgrade_state and keeps the
//     active model.
//   - An upgrade_state table created before it recorded the target
//     (b.uei): Flip adds the column in its transaction and clears the
//     row, on both the flip and the nothing-to-flip path.
//   - Flip guardrail failures never yield a mixed state — active
//     model_id and upgrade_state row are BOTH byte-identical to their
//     pre-Flip values on any error path. The wrong-direction guardrail
//     (active is neither the expected old nor the new model) stays
//     fatal: its error is never ErrNothingToFlip.
//   - Argument guards: nil db, empty newModelID, expected-old
//     mismatch, absent active.
//   - Context cancellation before / during Flip is honoured; no
//     partial state on cancel.
//   - DeleteSupersededVectors removes exactly the target model's rows;
//     new-model rows are untouched; the pass is idempotent under
//     repeated invocation with no rows to delete.
//   - OrphanCleanup deletes every model_id != active on next startup;
//     no-op when there are no stale rows OR the active model is unset;
//     idempotent.
//   - CancelPendingUpgrade clears upgrade_state, then deletes every
//     vector not under the active model and names the models deleted;
//     the active model and its vectors are untouched; idempotent. A
//     failed clear deletes nothing and is not
//     ErrAbandonedVectorsNotDeleted; a failed delete surfaces after the
//     clear, wrapping both ErrAbandonedVectorsNotDeleted and its cause.
//   - PauseBeforeFlipEnvVar gate: no-op when unset, releases when the
//     file appears, ctx cancellation surfaces as an error.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------------
// Fixture helpers
// -----------------------------------------------------------------------------

// openFlipStore opens a fresh store with active model pinned to Alpha
// (the "old" side) and an in-progress upgrade_state row seeded so
// Flip has something concrete to clear. Returns the store handle.
func openFlipStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(context.Background(), testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatalf("SetActiveModelID(alpha): %v", err)
	}
	// Seed an in-progress upgrade row so a successful Flip has an
	// observable "cleared" transition; the guardrail failure tests
	// verify this row is left byte-identical.
	if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(3, 5); err != nil {
		t.Fatalf("seed upgrade_state: %v", err)
	}
	return s
}

// seedVecUnderModel writes one item embedding row under modelID, the
// active model or any other, with or without an upgrade in progress.
// openFlipStore's in-progress row makes WriteEmbedding refuse every
// write (store.ErrUpgradeInProgress, b.i64), so the row goes through the
// upgrade engine's write path, WriteUpgradeEmbeddings, which the upgrade
// does not gate and which writes the same row. That path refuses the
// active model, so the active model is pointed at seedPlaceholderModel
// for the write and restored after. That path also writes an entry only
// while its row still holds the text passed with it (b.kvg), so the
// item's stored text is read first, and a skip fails the test.
func seedVecUnderModel(t *testing.T, s *store.Store, modelID string, id int64, coord int) {
	t.Helper()
	ctx := context.Background()
	var text string
	if err := s.DB().QueryRowContext(ctx, `SELECT text FROM items WHERE id = ?`, id).Scan(&text); err != nil {
		t.Fatalf("read the text of item %d: %v", id, err)
	}
	prev, hadPrev, err := s.GetActiveModelID(ctx)
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	if err := s.SetActiveModelID(ctx, seedPlaceholderModel); err != nil {
		t.Fatalf("SetActiveModelID(%q): %v", seedPlaceholderModel, err)
	}
	vec := make([]float32, store.EmbeddingDim)
	vec[coord] = 1.0
	if skipped, err := s.WriteUpgradeEmbeddings(ctx, modelID, []store.UpgradeEmbedding{{
		ID: id, Kind: store.EmbeddingKindItem,
		Source: tSource, Scope: tScope, Text: text, Vector: vec,
	}}); err != nil || skipped != 0 {
		t.Fatalf("WriteUpgradeEmbeddings under %q = (skipped %d, %v); want (0, nil)", modelID, skipped, err)
	}
	restore := ""
	if hadPrev {
		restore = prev
	}
	if err := s.SetActiveModelID(ctx, restore); err != nil {
		t.Fatalf("restore SetActiveModelID: %v", err)
	}
}

// seedPlaceholderModel is the active model while seedVecUnderModel
// writes: a model no test seeds vectors under.
const seedPlaceholderModel = "upgrade-unit-seed-placeholder"

// countRowsByModel returns the vec0 row count filtered to modelID.
func countRowsByModel(t *testing.T, s *store.Store, modelID string) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM embeddings WHERE model_id = ?`, modelID,
	).Scan(&n); err != nil {
		t.Fatalf("count model=%q: %v", modelID, err)
	}
	return n
}

// activeSnapshot returns (activeID, upgradeRow) — the two pieces of
// state Flip touches. Used to prove the "either fully pre-flip or
// fully post-flip, never mixed" acceptance.
type flipSnap struct {
	active string
	ok     bool
	row    availability.UpgradeStateRow
	topic  string
}

func snapshotFlipState(t *testing.T, s *store.Store) flipSnap {
	t.Helper()
	ctx := context.Background()
	active, ok, err := s.GetActiveModelID(ctx)
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	row, err := availability.NewUpgradeStateReader(s.DB()).Read(ctx)
	if err != nil {
		t.Fatalf("read upgrade_state: %v", err)
	}
	topic, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(topic)
	if err != nil {
		t.Fatal(err)
	}
	return flipSnap{active: active, ok: ok, row: row, topic: string(encoded)}
}

// SR-2.4: model-switch fixtures use the real start writes and retain Topic
// vectors of both the active message model and its upgrade target.
func seedFlipTopicData(t *testing.T, s *store.Store) map[string]string {
	t.Helper()
	testkit.RecordTopicTx(t, s)
	ctx := context.Background()
	if err := s.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
		t.Fatal(err)
	}
	testkit.SeedTopicModelData(t, s)
	return testkit.ReadTopicDataSnapshot(t, s)
}

func requireFlipTopicData(t *testing.T, s *store.Store, want map[string]string) {
	t.Helper()
	if got := testkit.ReadTopicDataSnapshot(t, s); !reflect.DeepEqual(got, want) {
		t.Fatal("SR-2.4: message upgrade changed Topic values, indexes, vectors, leases or spacing")
	}
}

// -----------------------------------------------------------------------------
// Flip — happy path + atomicity
// -----------------------------------------------------------------------------

// TestFlip_HappyPath_ActiveSwitchedAndStateCleared pins the D2 flip:
// active model becomes newModelID AND upgrade_state singleton is
// cleared, both in one transaction.
func TestFlip_HappyPath_ActiveSwitchedAndStateCleared(t *testing.T) {
	s := openFlipStore(t)
	data := seedFlipTopicData(t, s)
	want, err := s.ReadTopicEmbeddingState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want.Phase, want.PhaseNumber = store.TopicPhaseReembed, want.PhaseNumber+1

	if err := Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta,
	); err != nil {
		t.Fatalf("Flip: %v", err)
	}
	got := snapshotFlipState(t, s)
	if !got.ok || got.active != testkit.UpgradeFakeModelIDBeta {
		t.Fatalf("post-flip active = (%q, ok=%v), want (%q, true)",
			got.active, got.ok, testkit.UpgradeFakeModelIDBeta)
	}
	if got.row.InProgress || got.row.Done != 0 || got.row.Total != 0 {
		t.Fatalf("post-flip upgrade_state = %+v, want zero row (cleared)", got.row)
	}
	after, err := s.ReadTopicEmbeddingState(context.Background())
	if err != nil || !reflect.DeepEqual(after, want) {
		t.Fatalf("SR-11.3: phase state=%+v, %v; want %+v", after, err, want)
	}
	requireFlipTopicData(t, s, data)
}

// TestFlip_ExpectedOldEmpty_SkipsGuardrail pins the documented
// behaviour: a caller passing "" for expectedOldModelID intentionally
// disables the mismatch guardrail — used by paths that trust the DB's
// recorded active without a caller-side echo.
func TestFlip_ExpectedOldEmpty_SkipsGuardrail(t *testing.T) {
	s := openFlipStore(t)
	if err := Flip(context.Background(), s.DB(),
		"", testkit.UpgradeFakeModelIDBeta,
	); err != nil {
		t.Fatalf("Flip with empty expectedOld: %v", err)
	}
	got := snapshotFlipState(t, s)
	if got.active != testkit.UpgradeFakeModelIDBeta {
		t.Fatalf("active = %q, want %q", got.active, testkit.UpgradeFakeModelIDBeta)
	}
}

// TestFlip_ArgumentGuards pins the up-front validation.
func TestFlip_ArgumentGuards(t *testing.T) {
	s := openFlipStore(t)
	ctx := context.Background()

	if err := Flip(ctx, nil, testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta); err == nil {
		t.Fatalf("nil db accepted")
	}
	if err := Flip(ctx, s.DB(), testkit.UpgradeFakeModelIDAlpha, ""); err == nil {
		t.Fatalf("empty newModelID accepted")
	}
}

// TestFlip_MismatchedExpectedOld_RollsBack pins the wrong-direction
// guardrail: recorded active is neither the expected old nor the new
// model. It stays fatal — the error is not the non-fatal
// ErrNothingToFlip — and neither the active row nor the upgrade_state
// singleton changes: the atomicity guarantee at the guardrail level.
func TestFlip_MismatchedExpectedOld_RollsBack(t *testing.T) {
	s := openFlipStore(t)
	data := seedFlipTopicData(t, s)
	before := snapshotFlipState(t, s)

	err := Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDGamma, testkit.UpgradeFakeModelIDBeta,
	)
	if err == nil {
		t.Fatalf("mismatch accepted")
	}
	if errors.Is(err, ErrNothingToFlip) {
		t.Fatalf("wrong-direction Flip returned ErrNothingToFlip (%v); want a fatal error", err)
	}
	after := snapshotFlipState(t, s)
	if before != after {
		t.Fatalf("state changed on rejected Flip: before=%+v after=%+v", before, after)
	}
	requireFlipTopicData(t, s, data)
}

// TestFlip_ActiveEqualsNew_NothingToFlip pins the "recorded active
// already equals newModelID" branch: nothing-to-flip is a finished
// (or cancelled) upgrade — Flip returns the non-fatal ErrNothingToFlip
// sentinel, clears the upgrade_state row, and leaves the active model
// untouched. The branch is checked before the expected-old guardrail,
// so a reached target never reads as a wrong direction whatever the
// caller passes as the old model.
func TestFlip_ActiveEqualsNew_NothingToFlip(t *testing.T) {
	for _, tc := range []struct {
		name        string
		expectedOld string
	}{
		{"expected old is the active model", testkit.UpgradeFakeModelIDAlpha},
		{"expected old is another model", testkit.UpgradeFakeModelIDGamma},
		{"expected old left empty", ""},
	} {
		for _, record := range []string{"matching message upgrade", "other message upgrade", "steady", "reembed"} {
			t.Run(tc.name+"/"+record, func(t *testing.T) {
				s := openFlipStore(t)
				data := seedFlipTopicData(t, s)
				ctx := context.Background()
				switch record {
				case "matching message upgrade":
					if err := s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
						t.Fatal(err)
					}
				case "steady":
					if err := s.AbandonTopicModelUpgrade(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
						t.Fatal(err)
					}
				case "reembed":
					if changed, err := s.StartTopicReembedPhase(ctx, testkit.UpgradeFakeModelIDBeta); err != nil || !changed {
						t.Fatalf("phase=%v, %v", changed, err)
					}
				}
				before := snapshotFlipState(t, s)
				want, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if record == "matching message upgrade" {
					want.Phase, want.PhaseNumber = store.TopicPhaseReembed, want.PhaseNumber+1
				}
				err = Flip(ctx, s.DB(), tc.expectedOld, testkit.UpgradeFakeModelIDAlpha)
				if !errors.Is(err, ErrNothingToFlip) {
					t.Fatalf("Flip active==new: %v; want ErrNothingToFlip", err)
				}
				after := snapshotFlipState(t, s)
				if after.active != before.active || after.ok != before.ok {
					t.Fatalf("active changed: before=%+v after=%+v", before, after)
				}
				if after.row != (availability.UpgradeStateRow{}) {
					t.Fatalf("upgrade_state=%+v; want cleared", after.row)
				}
				got, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("SR-11.3 nothing-to-flip state=%+v, %v; want %+v", got, err, want)
				}
				requireFlipTopicData(t, s, data)
			})
		}
	}
}

// SR-11.3: a completed message upgrade starts no unrelated Topic phase.
func TestFlip_OtherTopicStatesAreKept(t *testing.T) {
	for _, record := range []string{"steady", "different incoming model", "already reembedding"} {
		t.Run(record, func(t *testing.T) {
			s := openFlipStore(t)
			data := seedFlipTopicData(t, s)
			ctx := context.Background()
			switch record {
			case "steady":
				if err := s.AbandonTopicModelUpgrade(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
					t.Fatal(err)
				}
			case "different incoming model":
				if err := s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
					t.Fatal(err)
				}
			case "already reembedding":
				if changed, err := s.StartTopicReembedPhase(ctx, testkit.UpgradeFakeModelIDBeta); err != nil || !changed {
					t.Fatalf("phase=%v, %v", changed, err)
				}
			}
			before := snapshotFlipState(t, s).topic
			if err := Flip(ctx, s.DB(), testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta); err != nil {
				t.Fatal(err)
			}
			if got := snapshotFlipState(t, s); got.topic != before || got.active != testkit.UpgradeFakeModelIDBeta || got.row != (availability.UpgradeStateRow{}) {
				t.Fatalf("SR-11.3 unrelated state changed or message flip failed: %+v", got)
			}
			requireFlipTopicData(t, s, data)
		})
	}
}

// SR-11.3: fail after the phase UPDATE actually reaches SQLite, with a
// live context. Both flip branches must roll back the already executed
// message-row changes along with the attempted Topic phase write.
func TestFlip_TopicPhaseWriteFailureRollsBackSharedTransaction(t *testing.T) {
	for _, nothing := range []bool{false, true} {
		name := "normal flip"
		if nothing {
			name = "nothing to flip"
		}
		t.Run(name, func(t *testing.T) {
			s := openFlipStore(t)
			data := seedFlipTopicData(t, s)
			ctx := context.Background()
			target := testkit.UpgradeFakeModelIDBeta
			if nothing {
				target = testkit.UpgradeFakeModelIDAlpha
				if err := s.RecordTopicModelAtUpgradeStart(ctx, target); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshotFlipState(t, s)
			s.DB().SetMaxOpenConns(1)
			const message = "testkit: Topic phase update blocked"
			clear := testkit.InstallFault(t, s, testkit.FaultSpec{
				Table: "topic_embedding_state", Event: testkit.FaultEventUpdate,
				When: testkit.FaultAfter, Message: message, Name: "flip_topic_phase_fault",
			})
			err := Flip(ctx, s.DB(), testkit.UpgradeFakeModelIDAlpha, target)
			clear()
			if err == nil || errors.Is(err, ErrNothingToFlip) || !strings.Contains(err.Error(), message) || !strings.Contains(err.Error(), "start Topic re-embed phase") {
				t.Fatalf("phase write error=%v; want injected storage failure", err)
			}
			if after := snapshotFlipState(t, s); after != before {
				t.Fatalf("shared transaction partially committed: before=%+v after=%+v", before, after)
			}
			requireFlipTopicData(t, s, data)
			// Removing only the fault lets the same operation commit its complete
			// state, proving the failed attempt reached a matching phase UPDATE.
			err = Flip(ctx, s.DB(), testkit.UpgradeFakeModelIDAlpha, target)
			if (!nothing && err != nil) || (nothing && !errors.Is(err, ErrNothingToFlip)) {
				t.Fatalf("retry=%v", err)
			}
			state, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil || state.Phase != store.TopicPhaseReembed {
				t.Fatalf("retry phase=%+v, %v", state, err)
			}
			requireFlipTopicData(t, s, data)
		})
	}
}

// TestFlip_PreTargetUpgradeStateTable_MigratesAndClears pins Flip on an
// upgrade_state table created before it recorded the target (b.uei): the
// flip transaction adds the target_model column and clears the row, so
// a later write finds the current schema. Both clearing paths are
// covered: a real flip and nothing to flip.
func TestFlip_PreTargetUpgradeStateTable_MigratesAndClears(t *testing.T) {
	for _, tc := range []struct {
		name       string
		newModel   string
		wantErr    error // nil = a real flip
		wantActive string
	}{
		{"flip to the target", testkit.UpgradeFakeModelIDBeta, nil, testkit.UpgradeFakeModelIDBeta},
		{"nothing to flip", testkit.UpgradeFakeModelIDAlpha, ErrNothingToFlip, testkit.UpgradeFakeModelIDAlpha},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t) // active Alpha, no upgrade_state table yet
			testkit.SeedLegacyUpgradeState(t, s.DB(), 3, 5)

			err := Flip(context.Background(), s.DB(), testkit.UpgradeFakeModelIDAlpha, tc.newModel)
			if !errors.Is(err, tc.wantErr) { // errors.Is(err, nil) holds only for a nil err
				t.Fatalf("Flip on a pre-b.uei upgrade_state table: err = %v; want %v", err, tc.wantErr)
			}
			got := snapshotFlipState(t, s)
			if !got.ok || got.active != tc.wantActive {
				t.Errorf("active = (%q, ok=%v); want (%q, true)", got.active, got.ok, tc.wantActive)
			}
			if got.row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared", got.row)
			}
			if !testkit.UpgradeStateHasTargetModelColumn(t, s.DB()) {
				t.Errorf("upgrade_state has no %s column after Flip; want it added", availability.UpgradeStateColTargetModel)
			}
		})
	}
}

// TestFlip_ActiveUnset_Errors pins the startup-ordering-bug branch:
// Flip must not be called before the initial active-model row exists.
// A caller that does gets a descriptive error, not a mysterious NULL
// insert on the active row.
func TestFlip_ActiveUnset_Errors(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	data := seedFlipTopicData(t, s)
	before := snapshotFlipState(t, s)
	// Fresh DB: 002_embeddings seeded the row with a NULL value.
	err = Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta,
	)
	if err == nil {
		t.Fatalf("Flip on unset-active DB accepted")
	}
	got := snapshotFlipState(t, s)
	if got.ok {
		t.Fatalf("active model became set on failed Flip: %+v", got)
	}
	if got != before {
		t.Fatalf("SR-11.3: failed flip changed state: before=%+v after=%+v", before, got)
	}
	requireFlipTopicData(t, s, data)
}

// TestFlip_CanceledContext_NoPartialState covers the injected-failure
// variant the spec calls out. Passing a pre-canceled ctx aborts Flip
// either at BeginTx or the first ExecContext; either way the tx
// rolls back and neither the active model nor upgrade_state changes.
func TestFlip_CanceledContext_NoPartialState(t *testing.T) {
	s := openFlipStore(t)
	data := seedFlipTopicData(t, s)
	before := snapshotFlipState(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Flip(ctx, s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta,
	)
	if err == nil {
		t.Fatalf("canceled Flip accepted")
	}
	after := snapshotFlipState(t, s)
	if before != after {
		t.Fatalf("state changed on canceled Flip: before=%+v after=%+v", before, after)
	}
	requireFlipTopicData(t, s, data)
}

// TestFlip_ClosedDB_NoPartialState covers a second failure-injection
// surface: a caller who closes the underlying handle before Flip
// begins gets a BeginTx error and the DB (reopened on a fresh handle
// to observe) shows no partial state.
func TestFlip_ClosedDB_NoPartialState(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := s.SetActiveModelID(context.Background(), testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(3, 5); err != nil {
		t.Fatalf("seed upgrade_state: %v", err)
	}
	data := seedFlipTopicData(t, s)
	before := snapshotFlipState(t, s)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err = Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta,
	)
	if err == nil {
		t.Fatalf("Flip on closed DB accepted")
	}

	// Reopen on a fresh handle and confirm neither write landed.
	s2, err := store.Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close() })
	after := snapshotFlipState(t, s2)
	if before != after {
		t.Fatalf("state changed on closed-DB Flip: before=%+v after=%+v", before, after)
	}
	requireFlipTopicData(t, s2, data)
}

// -----------------------------------------------------------------------------
// DeleteSupersededVectors — deferred deletion
// -----------------------------------------------------------------------------

// TestDeleteSupersededVectors_RemovesExactlyTargetModel proves the D2
// deferred-deletion contract: rows tagged with the superseded model
// are removed; rows tagged with anything else (including the new
// active model) are byte-identical afterwards.
func TestDeleteSupersededVectors_RemovesExactlyTargetModel(t *testing.T) {
	s := openFlipStore(t)
	data := seedFlipTopicData(t, s)
	topicBefore := snapshotFlipState(t, s).topic
	// Two Alpha (old) rows and two Beta (new) rows, both under valid
	// items so the store's non-embedding invariants stay intact.
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	itemB := seedItemDB(t, s.DB(), "it-b", "b")
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemB, 1)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 2)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemB, 3)

	// Snapshot Beta rows so we can prove byte-identical afterwards.
	betaBefore := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDBeta)
	if len(betaBefore) != 2 {
		t.Fatalf("pre-delete beta count = %d, want 2", len(betaBefore))
	}

	if err := DeleteSupersededVectors(context.Background(), s,
		testkit.UpgradeFakeModelIDAlpha,
	); err != nil {
		t.Fatalf("DeleteSupersededVectors: %v", err)
	}
	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); got != 0 {
		t.Fatalf("post-delete alpha rows = %d, want 0", got)
	}
	betaAfter := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDBeta)
	if len(betaAfter) != len(betaBefore) {
		t.Fatalf("beta count changed: before=%d after=%d", len(betaBefore), len(betaAfter))
	}
	for i := range betaBefore {
		if betaBefore[i] != betaAfter[i] {
			t.Fatalf("beta row %d rewritten: before=%q after=%q",
				i, betaBefore[i], betaAfter[i])
		}
	}
	requireFlipTopicData(t, s, data)
	if got := snapshotFlipState(t, s).topic; got != topicBefore {
		t.Fatal("SR-2.4: cleanup changed Topic model state")
	}
}

// TestDeleteSupersededVectors_IdempotentEmpty pins idempotence: a
// second call with nothing left to delete is a no-op and no error.
func TestDeleteSupersededVectors_IdempotentEmpty(t *testing.T) {
	s := openFlipStore(t)
	ctx := context.Background()
	if err := DeleteSupersededVectors(ctx, s, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if err := DeleteSupersededVectors(ctx, s, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatalf("second call: %v", err)
	}
}

// TestDeleteSupersededVectors_Guards pins argument guards.
func TestDeleteSupersededVectors_Guards(t *testing.T) {
	s := openFlipStore(t)
	if err := DeleteSupersededVectors(context.Background(), nil, testkit.UpgradeFakeModelIDAlpha); err == nil {
		t.Fatalf("nil VectorDeleter accepted")
	}
	if err := DeleteSupersededVectors(context.Background(), s, ""); err == nil {
		t.Fatalf("empty supersededModelID accepted")
	}
}

// rowKeysByModel returns every row_key tagged with modelID sorted for
// stable equality comparison.
func rowKeysByModel(t *testing.T, s *store.Store, modelID string) []string {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT row_key FROM embeddings WHERE model_id = ? ORDER BY row_key ASC`,
		modelID)
	if err != nil {
		t.Fatalf("query rows model=%q: %v", modelID, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	sort.Strings(out)
	return out
}

// -----------------------------------------------------------------------------
// OrphanCleanup — startup path
// -----------------------------------------------------------------------------

// TestOrphanCleanup_RemovesEveryNonActiveModel proves the startup
// cleanup path: after a Flip crash between the active-swap and the
// deletion pass, the next boot sees active=Beta but Alpha rows still
// in vec0; OrphanCleanup removes them.
func TestOrphanCleanup_RemovesEveryNonActiveModel(t *testing.T) {
	s := openFlipStore(t)
	data := seedFlipTopicData(t, s)
	topicBefore := snapshotFlipState(t, s).topic
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	itemB := seedItemDB(t, s.DB(), "it-b", "b")
	// Under simulated post-flip state: active = Beta, but Alpha rows
	// still linger from the crash-window.
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemB, 1)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 2)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemB, 3)
	if err := s.SetActiveModelID(context.Background(), testkit.UpgradeFakeModelIDBeta); err != nil {
		t.Fatalf("SetActiveModelID(beta): %v", err)
	}

	if err := OrphanCleanup(context.Background(), s); err != nil {
		t.Fatalf("OrphanCleanup: %v", err)
	}
	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); got != 0 {
		t.Fatalf("post-cleanup alpha rows = %d, want 0", got)
	}
	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != 2 {
		t.Fatalf("post-cleanup beta rows = %d, want 2", got)
	}
	requireFlipTopicData(t, s, data)
	if got := snapshotFlipState(t, s).topic; got != topicBefore {
		t.Fatal("SR-2.4: cleanup changed Topic model state")
	}
}

// TestOrphanCleanup_NoOpWhenNoStaleRows pins the "clean state" branch:
// every vec0 row is under the active model → cleanup is a no-op and
// the population is byte-identical before/after.
func TestOrphanCleanup_NoOpWhenNoStaleRows(t *testing.T) {
	s := openFlipStore(t)
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
	// active is still Alpha (fresh openFlipStore).

	before := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	if err := OrphanCleanup(context.Background(), s); err != nil {
		t.Fatalf("OrphanCleanup: %v", err)
	}
	after := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha)
	if len(before) != len(after) {
		t.Fatalf("row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("row %d rewritten: before=%q after=%q", i, before[i], after[i])
		}
	}
}

// TestOrphanCleanup_NoOpWhenActiveUnset pins the absent-active branch
// documented on OrphanCleanup: a DB without a recorded active model
// (fresh install before startup routing initialised the row) means
// there is no reference against which to define "orphan" — return nil,
// touch no rows.
func TestOrphanCleanup_NoOpWhenActiveUnset(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	if err := OrphanCleanup(context.Background(), s); err != nil {
		t.Fatalf("OrphanCleanup on unset-active: %v", err)
	}
}

// TestOrphanCleanup_Idempotent pins the "safe to re-run" contract.
func TestOrphanCleanup_Idempotent(t *testing.T) {
	s := openFlipStore(t)
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 2)
	if err := s.SetActiveModelID(context.Background(), testkit.UpgradeFakeModelIDBeta); err != nil {
		t.Fatalf("SetActiveModelID(beta): %v", err)
	}

	for i := 0; i < 3; i++ {
		if err := OrphanCleanup(context.Background(), s); err != nil {
			t.Fatalf("OrphanCleanup #%d: %v", i, err)
		}
	}
	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); got != 0 {
		t.Fatalf("alpha rows after idempotent runs = %d, want 0", got)
	}
	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDBeta); got != 1 {
		t.Fatalf("beta rows disturbed: got %d, want 1", got)
	}
}

// TestOrphanCleanup_NilArg pins the guard.
func TestOrphanCleanup_NilArg(t *testing.T) {
	if err := OrphanCleanup(context.Background(), nil); err == nil {
		t.Fatalf("nil VectorDeleter accepted")
	}
}

// TestOrphanCleanup_DeleteError_Surfaces uses a hand-rolled
// VectorDeleter that reports a synthetic error on delete so the
// caller-diagnostic path is exercised. Kept as a whitebox test rather
// than driving the real store into an error state (which is hard to
// engineer for a plain DELETE).
func TestOrphanCleanup_DeleteError_Surfaces(t *testing.T) {
	fake := &failingVectorDeleter{
		active:     testkit.UpgradeFakeModelIDBeta,
		activeOK:   true,
		distinct:   []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta},
		deleteFail: errors.New("simulated"),
	}
	err := OrphanCleanup(context.Background(), fake)
	if err == nil {
		t.Fatalf("delete error not surfaced")
	}
	if fake.deleteCalls != 1 {
		t.Fatalf("expected 1 delete call before halt, got %d", fake.deleteCalls)
	}
}

// failingVectorDeleter is a stub VectorDeleter with programmable
// responses. Kept here (rather than in testkit) because it is a
// package-private test-only concern.
type failingVectorDeleter struct {
	active      string
	activeOK    bool
	distinct    []string
	deleteFail  error
	deleteCalls int
}

func (f *failingVectorDeleter) GetActiveModelID(ctx context.Context) (string, bool, error) {
	return f.active, f.activeOK, nil
}
func (f *failingVectorDeleter) DistinctEmbeddingModelIDs(ctx context.Context) ([]string, error) {
	return append([]string(nil), f.distinct...), nil
}
func (f *failingVectorDeleter) DeleteEmbeddingsByModel(ctx context.Context, modelID string) error {
	f.deleteCalls++
	if f.deleteFail != nil {
		return f.deleteFail
	}
	return nil
}

// -----------------------------------------------------------------------------
// CancelPendingUpgrade — config reverted mid-upgrade (b.8cm)
// -----------------------------------------------------------------------------

// tModelGamma is a third model ID, neither the active (Alpha) model nor
// the Beta upgrade target: an earlier abandoned upgrade's target, or a
// config changed to a third model mid-upgrade.
const tModelGamma = testkit.UpgradeFakeModelIDGamma

// TestCancelPendingUpgrade_ClearsStateAndDeletesNonActiveVectors pins
// the cancellation of an upgrade whose config was reverted to the
// active model: the durable row is cleared, and the abandoned upgrade's
// partial vectors (every model other than the active one) are deleted
// and named, while the active model and its vectors stay byte-identical.
// A second call finds nothing left to do.
func TestCancelPendingUpgrade_ClearsStateAndDeletesNonActiveVectors(t *testing.T) {
	cases := []struct {
		name    string
		partial []string // models holding partial, non-active vectors
	}{
		{"no re-embed batch committed", nil},
		{"partial vectors under the abandoned target", []string{testkit.UpgradeFakeModelIDBeta}},
		{"partial vectors under two abandoned targets", []string{testkit.UpgradeFakeModelIDBeta, tModelGamma}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := openFlipStore(t) // active Alpha, upgrade_state in progress
			data := seedFlipTopicData(t, s)
			topicBefore := snapshotFlipState(t, s).topic
			itemA := seedItemDB(t, s.DB(), "it-a", "a")
			itemB := seedItemDB(t, s.DB(), "it-b", "b")
			seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
			seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemB, 1)
			for i, mid := range tc.partial {
				seedVecUnderModel(t, s, mid, itemA, 2+i)
			}
			alphaBefore := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha)
			state := availability.NewUpgradeStateWriter(s.DB())

			deleted, err := CancelPendingUpgrade(ctx, s, state)
			if err != nil {
				t.Fatalf("CancelPendingUpgrade: %v", err)
			}
			want := slices.Sorted(slices.Values(tc.partial))
			if got := slices.Sorted(slices.Values(deleted)); !slices.Equal(got, want) {
				t.Errorf("deleted models = %q; want %q", got, want)
			}
			got := snapshotFlipState(t, s)
			if !got.ok || got.active != testkit.UpgradeFakeModelIDAlpha {
				t.Errorf("active = (%q, ok=%v); want (%q, true): cancelling never changes the active model",
					got.active, got.ok, testkit.UpgradeFakeModelIDAlpha)
			}
			if got.row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared", got.row)
			}
			for _, mid := range tc.partial {
				if n := countRowsByModel(t, s, mid); n != 0 {
					t.Errorf("%q rows = %d after cancel; want 0", mid, n)
				}
			}
			if after := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDAlpha); !slices.Equal(after, alphaBefore) {
				t.Errorf("active-model rows changed: before=%q after=%q", alphaBefore, after)
			}

			requireFlipTopicData(t, s, data)
			if snapshotFlipState(t, s).topic != topicBefore {
				t.Fatal("SR-2.4: cancel changed Topic model state")
			}
			again, err := CancelPendingUpgrade(ctx, s, state)
			if err != nil || len(again) != 0 {
				t.Errorf("second CancelPendingUpgrade = (%q, %v); want (none, nil)", again, err)
			}
			requireFlipTopicData(t, s, data)
			if snapshotFlipState(t, s).topic != topicBefore {
				t.Fatal("SR-2.4: repeated cancel changed Topic model state")
			}
		})
	}
}

// TestCancelPendingUpgrade_Failures pins the argument guards and the
// crash-safe order (clear the row, then delete), and how the error tells
// the caller which step failed. A failed clear (or a guard) deletes
// nothing and is not ErrAbandonedVectorsNotDeleted: the cancellation did
// not take effect, so serve must stop and the next boot routes back to
// cancel. A failed delete surfaces after the clear and wraps both
// ErrAbandonedVectorsNotDeleted and its cause: the cancellation took
// effect, serve logs it and carries on, and the next normal boot's
// OrphanCleanup finishes the deletion.
func TestCancelPendingUpgrade_Failures(t *testing.T) {
	ctx := context.Background()
	newDeleter := func(deleteFail error) *failingVectorDeleter {
		return &failingVectorDeleter{
			active:     testkit.UpgradeFakeModelIDAlpha,
			activeOK:   true,
			distinct:   []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta},
			deleteFail: deleteFail,
		}
	}

	t.Run("nil arguments", func(t *testing.T) {
		for name, call := range map[string]func() error{
			"nil VectorDeleter": func() error {
				_, err := CancelPendingUpgrade(ctx, nil, &recordingClearer{})
				return err
			},
			"nil UpgradeStateClearer": func() error {
				_, err := CancelPendingUpgrade(ctx, newDeleter(nil), nil)
				return err
			},
		} {
			if err := call(); err == nil || errors.Is(err, ErrAbandonedVectorsNotDeleted) {
				t.Errorf("%s: err = %v; want a guard error that is not ErrAbandonedVectorsNotDeleted", name, err)
			}
		}
	})

	errClear := errors.New("injected clear failure")
	errDelete := errors.New("injected delete failure")
	for _, tc := range []struct {
		name            string
		clearErr        error
		deleteErr       error
		wantErr         error
		wantAbandoned   bool // the error wraps ErrAbandonedVectorsNotDeleted
		wantDeleteCalls int
	}{
		{"clear fails: nothing deleted", errClear, nil, errClear, false, 0},
		{"delete fails: after the clear", nil, errDelete, errDelete, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			del := newDeleter(tc.deleteErr)
			state := &recordingClearer{err: tc.clearErr}
			deleted, err := CancelPendingUpgrade(ctx, del, state)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v; want it to wrap %v", err, tc.wantErr)
			}
			if got := errors.Is(err, ErrAbandonedVectorsNotDeleted); got != tc.wantAbandoned {
				t.Errorf("errors.Is(%v, ErrAbandonedVectorsNotDeleted) = %v; want %v", err, got, tc.wantAbandoned)
			}
			if len(deleted) != 0 {
				t.Errorf("deleted = %q; want none", deleted)
			}
			if state.calls != 1 {
				t.Errorf("Clear calls = %d; want 1", state.calls)
			}
			if del.deleteCalls != tc.wantDeleteCalls {
				t.Errorf("delete calls = %d; want %d", del.deleteCalls, tc.wantDeleteCalls)
			}
		})
	}
}

// recordingClearer is a stub UpgradeStateClearer that counts Clear
// calls and returns err.
type recordingClearer struct {
	err   error
	calls int
}

func (c *recordingClearer) Clear() error {
	c.calls++
	return c.err
}

// -----------------------------------------------------------------------------
// WaitForFlipPauseGate — file-drop test seam
// -----------------------------------------------------------------------------

// TestWaitForFlipPauseGate_EnvUnset_NoOp pins the production default:
// with the env var unset the gate returns immediately.
func TestWaitForFlipPauseGate_EnvUnset_NoOp(t *testing.T) {
	t.Setenv(PauseBeforeFlipEnvVar, "")
	if err := WaitForFlipPauseGate(context.Background()); err != nil {
		t.Fatalf("WaitForFlipPauseGate with unset env: %v", err)
	}
}

// TestWaitForFlipPauseGate_FileExists_Returns pins the fast-path
// branch and the polling branch: after a short delay a goroutine
// creates the file; the gate observes it and returns nil.
func TestWaitForFlipPauseGate_FileExists_Returns(t *testing.T) {
	gate := filepath.Join(t.TempDir(), "flip-gate")
	t.Setenv(PauseBeforeFlipEnvVar, gate)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Enough delay for at least one poll cycle to run.
		time.Sleep(PauseBeforeFlipPollInterval * 2)
		if err := os.WriteFile(gate, []byte("go"), 0o600); err != nil {
			t.Errorf("write gate file: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := WaitForFlipPauseGate(ctx); err != nil {
		t.Fatalf("WaitForFlipPauseGate: %v", err)
	}
	wg.Wait()
}

// TestWaitForFlipPauseGate_CtxCanceled_ReturnsErr pins the cancellation
// path: a ctx that expires before the file is created surfaces the
// context error rather than blocking forever.
func TestWaitForFlipPauseGate_CtxCanceled_ReturnsErr(t *testing.T) {
	gate := filepath.Join(t.TempDir(), "flip-gate-never")
	t.Setenv(PauseBeforeFlipEnvVar, gate)

	ctx, cancel := context.WithTimeout(context.Background(), PauseBeforeFlipPollInterval*3)
	defer cancel()
	err := WaitForFlipPauseGate(ctx)
	if err == nil {
		t.Fatalf("WaitForFlipPauseGate returned nil on expired ctx")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want wrap of DeadlineExceeded", err)
	}
}

// -----------------------------------------------------------------------------
// End-to-end shape: Flip + DeleteSupersededVectors under the whole
// upgrade lifecycle — the "post-flip, superseded rows gone, new rows
// intact" acceptance shape.
// -----------------------------------------------------------------------------

// TestFlip_ThenDeleteSuperseded_ZeroOldRowsNewIntact stitches the two
// primitives together: after the flip the active model is Beta; after
// the deferred deletion pass zero Alpha rows remain and every Beta
// row is byte-identical. Mirrors the acceptance criterion "post-
// deletion: zero old-model rows; new-model rows intact".
func TestFlip_ThenDeleteSuperseded_ZeroOldRowsNewIntact(t *testing.T) {
	s := openFlipStore(t)
	itemA := seedItemDB(t, s.DB(), "it-a", "a")
	itemB := seedItemDB(t, s.DB(), "it-b", "b")
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemA, 0)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDAlpha, itemB, 1)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 2)
	seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemB, 3)

	betaBefore := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDBeta)

	if err := Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta,
	); err != nil {
		t.Fatalf("Flip: %v", err)
	}
	if err := DeleteSupersededVectors(context.Background(), s,
		testkit.UpgradeFakeModelIDAlpha,
	); err != nil {
		t.Fatalf("DeleteSupersededVectors: %v", err)
	}

	if got := countRowsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); got != 0 {
		t.Fatalf("alpha rows post-lifecycle = %d, want 0", got)
	}
	betaAfter := rowKeysByModel(t, s, testkit.UpgradeFakeModelIDBeta)
	if len(betaBefore) != len(betaAfter) {
		t.Fatalf("beta count changed: %d vs %d", len(betaBefore), len(betaAfter))
	}
	for i := range betaBefore {
		if betaBefore[i] != betaAfter[i] {
			t.Fatalf("beta row %d rewritten: %q vs %q", i, betaBefore[i], betaAfter[i])
		}
	}
	got := snapshotFlipState(t, s)
	if got.active != testkit.UpgradeFakeModelIDBeta {
		t.Fatalf("active = %q, want %q", got.active, testkit.UpgradeFakeModelIDBeta)
	}
	if got.row.InProgress {
		t.Fatalf("upgrade_state still in_progress: %+v", got.row)
	}
}
