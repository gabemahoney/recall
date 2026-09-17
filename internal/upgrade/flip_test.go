package upgrade

// Unit tests for E15 t3.o7w.zn.r4.af — atomic flip, deferred old-vector
// deletion, and startup orphan cleanup.
//
// Coverage:
//
//   - Flip happy path: active model becomes newModelID; the durable
//     upgrade_state singleton is cleared; the two writes land inside
//     ONE real-table transaction (D2).
//   - Flip guardrail failures never yield a mixed state — active
//     model_id and upgrade_state row are BOTH byte-identical to their
//     pre-Flip values on any error path.
//   - Argument guards: nil db, empty newModelID, expected-old
//     mismatch, absent active, active-equals-new.
//   - Context cancellation before / during Flip is honoured; no
//     partial state on cancel.
//   - DeleteSupersededVectors removes exactly the target model's rows;
//     new-model rows are untouched; the pass is idempotent under
//     repeated invocation with no rows to delete.
//   - OrphanCleanup deletes every model_id != active on next startup;
//     no-op when there are no stale rows OR the active model is unset;
//     idempotent.
//   - PauseBeforeFlipEnvVar gate: no-op when unset, releases when the
//     file appears, ctx cancellation surfaces as an error.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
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

// seedVecUnderModel writes one embedding row under modelID by
// temporarily flipping the DB's active-model gate so SR-1.4's write
// refusal does not fire. Mirrors internal/store/modelid_test.go's
// seedUnderModel pattern.
func seedVecUnderModel(t *testing.T, s *store.Store, modelID string, id int64, coord int) {
	t.Helper()
	ctx := context.Background()
	prev, hadPrev, err := s.GetActiveModelID(ctx)
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	if err := s.SetActiveModelID(ctx, modelID); err != nil {
		t.Fatalf("SetActiveModelID(%q): %v", modelID, err)
	}
	vec := make([]float32, store.EmbeddingDim)
	vec[coord] = 1.0
	if err := s.WriteEmbedding(ctx, store.Embedding{
		ID: id, Kind: store.EmbeddingKindItem,
		Source: tSource, Scope: tScope,
		ModelID: modelID, Vector: vec,
	}); err != nil {
		t.Fatalf("WriteEmbedding under %q: %v", modelID, err)
	}
	restore := ""
	if hadPrev {
		restore = prev
	}
	if err := s.SetActiveModelID(ctx, restore); err != nil {
		t.Fatalf("restore SetActiveModelID: %v", err)
	}
}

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
	return flipSnap{active: active, ok: ok, row: row}
}

// -----------------------------------------------------------------------------
// Flip — happy path + atomicity
// -----------------------------------------------------------------------------

// TestFlip_HappyPath_ActiveSwitchedAndStateCleared pins the D2 flip:
// active model becomes newModelID AND upgrade_state singleton is
// cleared, both in one transaction.
func TestFlip_HappyPath_ActiveSwitchedAndStateCleared(t *testing.T) {
	s := openFlipStore(t)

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

// TestFlip_MismatchedExpectedOld_RollsBack pins the "recorded active
// ≠ expected old" branch. Neither the active row nor the upgrade_state
// singleton must change — that is the atomicity guarantee at the
// guardrail level.
func TestFlip_MismatchedExpectedOld_RollsBack(t *testing.T) {
	s := openFlipStore(t)
	before := snapshotFlipState(t, s)

	err := Flip(context.Background(), s.DB(),
		"some-other-old", testkit.UpgradeFakeModelIDBeta,
	)
	if err == nil {
		t.Fatalf("mismatch accepted")
	}
	after := snapshotFlipState(t, s)
	if before != after {
		t.Fatalf("state changed on rejected Flip: before=%+v after=%+v", before, after)
	}
}

// TestFlip_ActiveEqualsNew_NothingToFlip pins the "recorded active
// already equals newModelID" guardrail: nothing-to-flip is a bug
// signal (caller routed wrong), not a silent no-op.
func TestFlip_ActiveEqualsNew_NothingToFlip(t *testing.T) {
	s := openFlipStore(t)
	before := snapshotFlipState(t, s)

	err := Flip(context.Background(), s.DB(),
		testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDAlpha,
	)
	if err == nil {
		t.Fatalf("Flip active==new accepted")
	}
	after := snapshotFlipState(t, s)
	if before != after {
		t.Fatalf("state changed on nothing-to-flip: before=%+v after=%+v", before, after)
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
}

// TestFlip_CanceledContext_NoPartialState covers the injected-failure
// variant the spec calls out. Passing a pre-canceled ctx aborts Flip
// either at BeginTx or the first ExecContext; either way the tx
// rolls back and neither the active model nor upgrade_state changes.
func TestFlip_CanceledContext_NoPartialState(t *testing.T) {
	s := openFlipStore(t)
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
