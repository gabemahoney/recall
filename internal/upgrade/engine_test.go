package upgrade

// Unit tests for Run (engine.go) on the paths a changed
// model_config.yaml takes into the engine (b.8cm):
//
//   - The target is already the active model (old == new): nothing to
//     re-embed and nothing to flip. Run succeeds without an Embed call,
//     clears the durable row, keeps the active model and its vectors,
//     and deletes vectors under any other model.
//   - Vectors under a third model, neither active nor the target,
//     beside durable progress (the config was changed to another model
//     mid-upgrade) or with no upgrade row (orphans of an earlier
//     crash): Run deletes them and re-embeds the whole corpus under the
//     target from 0, then flips.
//   - Run refuses, before writing or deleting anything, a run whose old
//     model is not the recorded active one (a wrong-direction routing
//     bug) or that finds no active model recorded: a fatal error, no
//     Embed call, and every vector (the active model's included), the
//     durable row and the active model unchanged.
//
// Each stage is unit-tested on its own in enter_test.go,
// reembed_test.go and flip_test.go, whose fixtures this file reuses;
// the served upgrade lifecycle is covered by test/acceptance.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// engineDeps wires Run's dependencies over s, with emb as the embedder
// and log as the operator log sink.
func engineDeps(s *store.Store, emb Embedder, log io.Writer) EngineDeps {
	return EngineDeps{
		DB:          s.DB(),
		Store:       s,
		Embedder:    emb,
		StateReader: availability.NewUpgradeStateReader(s.DB()),
		StateWriter: availability.NewUpgradeStateWriter(s.DB()),
		Log:         log,
	}
}

// activeModel returns the recorded active model ID ("" when unset).
func activeModel(t *testing.T, s *store.Store) string {
	t.Helper()
	id, _, err := s.GetActiveModelID(context.Background())
	if err != nil {
		t.Fatalf("GetActiveModelID: %v", err)
	}
	return id
}

// TestRun_TargetAlreadyActive_FinishesWithoutReembed pins the engine's
// old == new path: the upgrade's target is the model already active, so
// there is nothing to re-embed (the store refuses upgrade writes under
// the active model) and nothing to flip. Run treats that as a finished
// upgrade: nil error, no Embed call, the durable row cleared, the active
// model and its vectors untouched, and an abandoned target's vectors
// deleted.
func TestRun_TargetAlreadyActive_FinishesWithoutReembed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool // the abandoned Beta target's vectors sit beside the progress
	}{
		{"no partial vectors", false},
		{"abandoned target's partial vectors", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t) // active Alpha
			itemA := seedItemDB(t, s.DB(), "it-a", "a")
			itemB := seedItemDB(t, s.DB(), "it-b", "b")
			seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemA)
			seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemB)
			if tc.partial {
				seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 1)
			}
			if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(1, 2); err != nil {
				t.Fatalf("seed upgrade_state: %v", err)
			}
			concepts, err := testkit.NewFakeConceptTable()
			if err != nil {
				t.Fatalf("NewFakeConceptTable: %v", err)
			}
			emb, err := testkit.NewUpgradeFakeEmbedder(testkit.UpgradeFakeModelIDAlpha, concepts)
			if err != nil {
				t.Fatalf("NewUpgradeFakeEmbedder(alpha): %v", err)
			}

			err = Run(context.Background(), engineDeps(s, emb, io.Discard), Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDAlpha,
			})
			if err != nil {
				t.Fatalf("Run with the target already active: %v; want nil (nothing to flip is a finished upgrade)", err)
			}
			if n := emb.EmbedCalls(); n != 0 {
				t.Errorf("Embed calls = %d; want 0 (nothing to re-embed)", n)
			}
			if row := readStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared", row)
			}
			if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDAlpha {
				t.Errorf("active = %q; want %q", got, testkit.UpgradeFakeModelIDAlpha)
			}
			if n := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); n != 2 {
				t.Errorf("active-model rows = %d; want 2 (untouched)", n)
			}
			if n := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDBeta); n != 0 {
				t.Errorf("abandoned-target rows = %d; want 0", n)
			}
		})
	}
}

// TestRun_ForeignModelVectors_DeletedAndReembeddedFromZero pins stage 0:
// vectors under a model that is neither active (Alpha) nor this run's
// target (Beta) can never become visible. Beside durable progress they
// mean that progress was made toward another target (the config was
// changed to a third model mid-upgrade), so resuming from it would leave
// the first Done entries without a Beta vector after the flip. Run
// cancels that progress and re-embeds every entry under Beta from 0;
// with no upgrade row (orphans of an earlier crash) it just deletes
// them. Either way the flip leaves exactly one Beta row per entry and
// none under Alpha or the third model.
func TestRun_ForeignModelVectors_DeletedAndReembeddedFromZero(t *testing.T) {
	const nItems = 4
	for _, tc := range []struct {
		name          string
		priorDone     int // durable progress beside the foreign vectors; 0 = no upgrade row
		wantCancelLog bool
	}{
		{"config changed to a third model mid-upgrade", 2, true},
		{"orphans of an earlier crash, no upgrade row", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t) // active Alpha
			var texts []string
			var ids []int64
			for i := 0; i < nItems; i++ {
				txt := fmt.Sprintf("engine-item-%d", i)
				id := seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), txt)
				seedOldModelEmbedding(t, s, store.EmbeddingKindItem, id)
				texts = append(texts, txt)
				ids = append(ids, id)
			}
			// The first two entries carry a vector under the third model.
			for i := 0; i < 2; i++ {
				seedVecUnderModel(t, s, tModelGamma, ids[i], i)
			}
			if tc.priorDone > 0 {
				if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(tc.priorDone, nItems); err != nil {
					t.Fatalf("seed upgrade_state: %v", err)
				}
			}
			emb := newBetaEmbedder(t)
			var log bytes.Buffer

			err := Run(context.Background(), engineDeps(s, emb, &log), Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
			})
			if err != nil {
				t.Fatalf("Run: %v\n--- engine log ---\n%s", err, log.String())
			}
			if got := slices.Sorted(slices.Values(emb.CallLog())); !slices.Equal(got, texts) {
				t.Errorf("embedded texts = %q; want every entry exactly once %q (re-embed restarted from 0)", got, texts)
			}
			for model, want := range map[string]int{
				testkit.UpgradeFakeModelIDBeta:  nItems,
				testkit.UpgradeFakeModelIDAlpha: 0,
				tModelGamma:                     0,
			} {
				if n := countEmbeddingsByModel(t, s, model); n != want {
					t.Errorf("%q rows = %d; want %d", model, n, want)
				}
			}
			if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDBeta {
				t.Errorf("active = %q; want %q (flipped)", got, testkit.UpgradeFakeModelIDBeta)
			}
			if row := readStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared by the flip", row)
			}
			if got := strings.Contains(log.String(), "cancelled pending upgrade"); got != tc.wantCancelLog {
				t.Errorf("engine log names a cancelled upgrade = %v; want %v\n--- engine log ---\n%s",
					got, tc.wantCancelLog, log.String())
			}
		})
	}
}

// TestRun_RefusesUnlessOldModelIsActive pins Run's precondition: the
// recorded active model must exist and equal the run's old model. Stage
// 0 treats every vector under neither the old nor the new model as
// foreign and deletes it, so a wrong-direction run (a routing bug) or a
// run with no active model recorded would otherwise delete the live
// index before the flip's own guardrail ever ran. Run must refuse with a
// fatal error (never the non-fatal nothing-to-flip), embed nothing, and
// leave every vector (the active model's and an abandoned target's
// partial ones), the durable row and the active model unchanged.
func TestRun_RefusesUnlessOldModelIsActive(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active string // recorded active model; "" = none recorded
		old    string
	}{
		{"wrong direction: old is a third model", testkit.UpgradeFakeModelIDAlpha, tModelGamma},
		{"wrong direction: old left empty", testkit.UpgradeFakeModelIDAlpha, ""},
		{"no active model recorded", "", testkit.UpgradeFakeModelIDAlpha},
		{"no active model recorded, old left empty", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := openReembedStore(t) // active Alpha while seeding
			itemA := seedItemDB(t, s.DB(), "it-a", "a")
			itemB := seedItemDB(t, s.DB(), "it-b", "b")
			seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemA)
			seedOldModelEmbedding(t, s, store.EmbeddingKindItem, itemB)
			seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, itemA, 1) // the target's partial vector
			if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(1, 2); err != nil {
				t.Fatalf("seed upgrade_state: %v", err)
			}
			if err := s.SetActiveModelID(ctx, tc.active); err != nil {
				t.Fatalf("SetActiveModelID(%q): %v", tc.active, err)
			}
			stateBefore := snapshotFlipState(t, s)
			vecsBefore := map[string][]string{}
			for _, mid := range []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta} {
				vecsBefore[mid] = rowKeysByModel(t, s, mid)
			}
			emb := newBetaEmbedder(t)

			err := Run(ctx, engineDeps(s, emb, io.Discard), Params{
				OldModelID: tc.old,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
			})
			if err == nil || errors.Is(err, ErrNothingToFlip) || !strings.Contains(err.Error(), "refusing to upgrade") {
				t.Fatalf("Run(old=%q, new=%q) with active %q: err = %v; want the fatal precondition refusal",
					tc.old, testkit.UpgradeFakeModelIDBeta, tc.active, err)
			}
			if n := emb.EmbedCalls(); n != 0 {
				t.Errorf("Embed calls = %d; want 0", n)
			}
			for mid, before := range vecsBefore {
				if after := rowKeysByModel(t, s, mid); !slices.Equal(after, before) {
					t.Errorf("%q vectors changed on a refused run: before=%q after=%q", mid, before, after)
				}
			}
			if after := snapshotFlipState(t, s); after != stateBefore {
				t.Errorf("active model / upgrade_state changed on a refused run: before=%+v after=%+v", stateBefore, after)
			}
		})
	}
}
