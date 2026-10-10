package upgrade

// Unit tests for Run (engine.go) on the paths a changed
// model_config.yaml takes into the engine (b.8cm):
//
//   - The target is already the active model (old == new): nothing to
//     re-embed and nothing to flip. Run succeeds without an Embed call
//     (the pre-flip coverage check is skipped too, even beside an entry
//     with no vector), clears the durable row, keeps the active model
//     and its vectors, and deletes vectors under any other model.
//   - A resumed upgrade covers every surviving entry at the flip
//     (b.7qq), whatever changed below the saved progress between the
//     halted run and the resume: items deleted below it (in the item
//     and in the chunk part of the pass), an item edited below it, and
//     items deleted below the position a row saved without a resume
//     key records. The keyed resume re-embeds exactly the entries not
//     yet re-embedded; the coverage check re-embeds an entry whose
//     target vector an edit deleted, or that the positional seek of an
//     unkeyed row skipped, and logs how many.
//   - An item edited and an item deleted while the re-embed loop embeds
//     them (b.kvg): after the flip every surviving entry's only vector
//     is of its current text, and neither the deleted item nor a chunk
//     the edit dissolved keeps one. The loop logs its skips; the
//     coverage check re-embeds the edited item and logs it.
//   - Stage 0, whether the durable progress is this run's own. A row
//     that recorded its target at entry (b.uei) decides it, whatever
//     vectors exist: a recorded target equal to the configured model
//     resumes from Done (another model's leftover vectors are deleted
//     but cost no progress); a recorded third model is cancelled with a
//     log line naming it and the re-embed restarts from 0, with or
//     without its partial vectors. A legacy row that records no target
//     is judged by its vectors: beside a third model's (the config was
//     changed to another model mid-upgrade) it is cancelled the same
//     way, and in a table created before the target was recorded it
//     resumes. With no upgrade row, a third model's vectors (orphans of
//     an earlier crash) are deleted and the corpus re-embedded from 0.
//     Every case flips to the target.
//   - Run refuses, before writing or deleting anything, a run whose old
//     model is not the recorded active one (a wrong-direction routing
//     bug) or that finds no active model recorded: a fatal error, no
//     Embed call, and every vector (the active model's included), the
//     durable row and the active model unchanged.
//   - Stage 5 (b.qob): a superseded-model deletion that fails after the
//     flip committed is logged, not returned. The upgrade is complete,
//     the leftover vectors are never queried, and the next start on
//     the new model deletes them (OrphanCleanup).
//   - The embedder gate (SR-10.5): engineDeps gives every Run a real
//     gate, as serve does. Run hands it to the re-embed loop and the
//     pre-flip coverage check, so a full Run records each Embed call of
//     either stage as one message batch in its own re-embed stretch,
//     the loop's then the check's; the target-already-active path and
//     the refusals record no batch and no stretch.
//
// Each stage is unit-tested on its own in enter_test.go,
// reembed_test.go, coverage_test.go and flip_test.go, which share
// fixtures with this file;
// the served upgrade lifecycle is covered by test/acceptance.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// engineDeps wires Run's dependencies over s, with emb as the embedder,
// log as the operator log sink and a fresh embedder gate, as serve wires
// them (a test that reads the gate's record keeps the returned deps).
func engineDeps(s *store.Store, emb Embedder, log io.Writer) EngineDeps {
	return EngineDeps{
		DB:          s.DB(),
		Store:       s,
		Embedder:    emb,
		StateReader: availability.NewUpgradeStateReader(s.DB()),
		StateWriter: availability.NewUpgradeStateWriter(s.DB()),
		Log:         log,
		EmbedGate:   embedgate.New(embedgate.Options{}),
	}
}

// requireNoGateUse fails t unless g's record is empty: no batch admitted
// and no stretch started.
func requireNoGateUse(t *testing.T, g *embedgate.Gate) {
	t.Helper()
	if rec := testkit.ReadGateRecord(t, g); len(rec.Batches) != 0 || len(rec.Stretches) != 0 {
		t.Errorf("embedder gate record = %d batches %+v, %d stretches %+v; want none",
			len(rec.Batches), rec.Batches, len(rec.Stretches), rec.Stretches)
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

// vectorIDsByModel returns the IDs of the items and of the chunks that
// have a vec0 row under modelID, each ascending. It decodes the row_keys
// (kind:id:model) rowKeysByModel reads from vec0's model_id column,
// rather than going through store.EmbeddingIDsByModel, which the
// coverage check under test uses.
func vectorIDsByModel(t *testing.T, s *store.Store, modelID string) (items, chunks []int64) {
	t.Helper()
	for _, k := range rowKeysByModel(t, s, modelID) {
		parts := strings.SplitN(k, ":", 3)
		if len(parts) != 3 || parts[2] != modelID {
			t.Fatalf("row_key %q under model %q is not kind:id:model", k, modelID)
		}
		id, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			t.Fatalf("row_key %q: id: %v", k, err)
		}
		switch store.EmbeddingKind(parts[0]) {
		case store.EmbeddingKindItem:
			items = append(items, id)
		case store.EmbeddingKindChunk:
			chunks = append(chunks, id)
		default:
			t.Fatalf("row_key %q: unknown kind", k)
		}
	}
	slices.Sort(items)
	slices.Sort(chunks)
	return items, chunks
}

// TestRun_TargetAlreadyActive_FinishesWithoutReembed pins the engine's
// old == new path: the upgrade's target is the model already active, so
// there is nothing to re-embed (the store refuses upgrade writes under
// the active model) and nothing to flip. Run treats that as a finished
// upgrade: nil error, no Embed call, the durable row cleared, the active
// model and its vectors untouched, and an abandoned target's vectors
// deleted. The pre-flip coverage check does not run either: beside an
// entry with no vector under the active model it would embed it and
// have the write refused.
func TestRun_TargetAlreadyActive_FinishesWithoutReembed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool // the abandoned Beta target's vectors sit beside the progress
		bare    bool // an item with no vector under any model sits beside the others
	}{
		{"no partial vectors", false, false},
		{"abandoned target's partial vectors", true, false},
		{"an entry with no vector under the active model", false, true},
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
			if tc.bare {
				seedItemDB(t, s.DB(), "it-c", "c")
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

			deps := engineDeps(s, emb, io.Discard)
			err = Run(context.Background(), deps, Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDAlpha,
			})
			if err != nil {
				t.Fatalf("Run with the target already active: %v; want nil (nothing to flip is a finished upgrade)", err)
			}
			requireNoGateUse(t, deps.EmbedGate)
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

// TestRun_PriorProgress_ResumesOrRestarts pins stage 0: whether the
// durable progress is this run's own, so Run resumes from Done, or was
// made toward another target, so resuming would leave the first Done
// entries without a vector under the configured model (Beta) after the
// flip.
//
// A row that recorded its target at entry (b.uei) is compared with Beta
// directly, not judged by vectors. Progress recorded toward Beta resumes,
// even beside a third model's leftover vector, which is still deleted.
// Progress recorded toward a third model is cancelled with a log line
// naming that model and the re-embed restarts from 0, whether or not
// that model's partial vectors exist (a crash can save progress whose
// batch's vectors are missing).
//
// A legacy row that records no target (written by SetInProgress, or in
// a table created before the target was recorded: an upgrade in flight
// across the version bump) is judged by its vectors, as before b.uei:
// beside a third model's partial vectors (the config was changed to
// that model mid-upgrade) it is cancelled the same way, naming that
// model; beside Beta's own it resumes. With no upgrade row, a third
// model's vectors are orphans of an earlier crash: deleted, with no
// cancel line, and every entry re-embedded.
//
// Every case ends flipped to Beta with exactly one Beta row per entry
// and none under any other model.
func TestRun_PriorProgress_ResumesOrRestarts(t *testing.T) {
	const nItems, priorDone = 4, 2
	recorded := func(target string) func(*testing.T, *store.Store) {
		return func(t *testing.T, s *store.Store) {
			t.Helper()
			if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressFor(target, priorDone, nItems); err != nil {
				t.Fatalf("seed upgrade_state toward %q: %v", target, err)
			}
		}
	}
	legacyRow := func(t *testing.T, s *store.Store) {
		t.Helper()
		if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgress(priorDone, nItems); err != nil {
			t.Fatalf("seed legacy upgrade_state: %v", err)
		}
	}
	preTargetTable := func(t *testing.T, s *store.Store) {
		testkit.SeedLegacyUpgradeState(t, s.DB(), priorDone, nItems)
	}
	for _, tc := range []struct {
		name     string
		seedRow  func(*testing.T, *store.Store) // nil = no upgrade row
		partial  string                         // model holding vectors for the first priorDone entries; "" = none
		leftover string                         // model holding a stray vector for the last entry; "" = none
		resumeAt int                            // index of the first entry re-embedded: priorDone resumes, 0 restarts
		cancelOf string                         // model the cancel line must name; "" = no cancel line
	}{
		{
			name:    "recorded target is the configured model, beside a third model's leftover: resumes",
			seedRow: recorded(testkit.UpgradeFakeModelIDBeta),
			partial: testkit.UpgradeFakeModelIDBeta, leftover: tModelGamma,
			resumeAt: priorDone,
		},
		{
			name:     "recorded target is a third model with no vectors: restarts from 0",
			seedRow:  recorded(tModelGamma),
			cancelOf: tModelGamma,
		},
		{
			name:     "recorded target is a third model with its partial vectors: restarts from 0",
			seedRow:  recorded(tModelGamma),
			partial:  tModelGamma,
			cancelOf: tModelGamma,
		},
		{
			name:     "legacy row beside a third model's partial vectors: restarts from 0",
			seedRow:  legacyRow,
			partial:  tModelGamma,
			cancelOf: tModelGamma,
		},
		{
			name:     "legacy row in a table created before the target was recorded: resumes",
			seedRow:  preTargetTable,
			partial:  testkit.UpgradeFakeModelIDBeta,
			resumeAt: priorDone,
		},
		{
			name:    "no upgrade row, a third model's orphan vectors: deleted, every entry re-embedded",
			partial: tModelGamma,
		},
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
			if tc.partial != "" {
				for i := 0; i < priorDone; i++ {
					seedVecUnderModel(t, s, tc.partial, ids[i], i)
				}
			}
			if tc.leftover != "" {
				seedVecUnderModel(t, s, tc.leftover, ids[nItems-1], nItems-1)
			}
			if tc.seedRow != nil {
				tc.seedRow(t, s)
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
			want := texts[tc.resumeAt:]
			if got := slices.Sorted(slices.Values(emb.CallLog())); !slices.Equal(got, want) {
				t.Errorf("embedded texts = %q; want the entries from index %d on, each once: %q\n--- engine log ---\n%s",
					got, tc.resumeAt, want, log.String())
			}
			if tc.cancelOf == "" {
				if strings.Contains(log.String(), "cancelled pending upgrade") {
					t.Errorf("engine log cancels an upgrade; want none cancelled\n--- engine log ---\n%s", log.String())
				}
			} else {
				line := fmt.Sprintf("cancelled pending upgrade to %q (re-embedded %d of %d)", tc.cancelOf, priorDone, nItems)
				if !strings.Contains(log.String(), line) {
					t.Errorf("engine log lacks %q\n--- engine log ---\n%s", line, log.String())
				}
			}
			for model, n := range map[string]int{
				testkit.UpgradeFakeModelIDBeta:  nItems,
				testkit.UpgradeFakeModelIDAlpha: 0,
				tModelGamma:                     0,
			} {
				if got := countEmbeddingsByModel(t, s, model); got != n {
					t.Errorf("%q rows = %d; want %d", model, got, n)
				}
			}
			if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDBeta {
				t.Errorf("active = %q; want %q (flipped)", got, testkit.UpgradeFakeModelIDBeta)
			}
			if row := readStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared by the flip", row)
			}
		})
	}
}

// engineCorpus is the corpus a resume test seeded: the IDs and texts
// of its items and chunks, in seeding (ascending ID) order, and which
// of them still exist.
type engineCorpus struct {
	items, chunks         []int64
	itemTexts, chunkTexts []string
	itemGone              map[int]bool // by index into items
}

// seedEngineCorpus seeds nItems items and nChunks chunks, each with a
// vector under the active (old) model.
func seedEngineCorpus(t *testing.T, s *store.Store, nItems, nChunks int) *engineCorpus {
	t.Helper()
	c := &engineCorpus{itemGone: map[int]bool{}}
	for i := 0; i < nItems; i++ {
		txt := fmt.Sprintf("engine-resume-item-%d", i)
		id := seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), txt)
		seedOldModelEmbedding(t, s, store.EmbeddingKindItem, id)
		c.items, c.itemTexts = append(c.items, id), append(c.itemTexts, txt)
	}
	for i := 0; i < nChunks; i++ {
		txt := fmt.Sprintf("engine-resume-chunk-%d", i)
		id := seedChunkDB(t, s.DB(), txt)
		seedOldModelEmbedding(t, s, store.EmbeddingKindChunk, id)
		c.chunks, c.chunkTexts = append(c.chunks, id), append(c.chunkTexts, txt)
	}
	return c
}

// deleteItem deletes item i as the delete-propagate worker does during
// the upgrade window: the item and its vectors under every model.
func (c *engineCorpus) deleteItem(t *testing.T, s *store.Store, i int) {
	t.Helper()
	if err := s.PropagateDelete(context.Background(), store.DeletePropagation{ItemID: c.items[i]}); err != nil {
		t.Fatalf("PropagateDelete(item %d): %v", c.items[i], err)
	}
	c.itemGone[i] = true
}

// editItem edits item i as the edit-propagate worker does: new text,
// same ID, its vectors under every model deleted.
func (c *engineCorpus) editItem(t *testing.T, s *store.Store, i int, text string) {
	t.Helper()
	if err := s.PropagateEdit(context.Background(), store.EditPropagation{ItemID: c.items[i], NewText: text}); err != nil {
		t.Fatalf("PropagateEdit(item %d): %v", c.items[i], err)
	}
	c.itemTexts[i] = text
}

// liveItems returns the IDs of the items that still exist.
func (c *engineCorpus) liveItems() []int64 {
	var out []int64
	for i, id := range c.items {
		if !c.itemGone[i] {
			out = append(out, id)
		}
	}
	return out
}

// texts returns the current texts of the items and chunks at the given
// indexes, sorted.
func (c *engineCorpus) texts(items, chunks []int) []string {
	var out []string
	for _, i := range items {
		out = append(out, c.itemTexts[i])
	}
	for _, i := range chunks {
		out = append(out, c.chunkTexts[i])
	}
	slices.Sort(out)
	return out
}

// TestRun_ResumeAfterChangesBelowSavedProgress_CoversEverySurvivor pins
// b.7qq: a resumed upgrade leaves every entry of the pass that still
// exists with a vector under the target when the flip deletes the old
// model's, whatever changed below the saved progress between the runs.
//
// The first run halts after a few batches of 2 (or, for the legacy
// case, a row saved without a resume key stands in for it); entries
// below the saved progress change; a healthy second run finishes the
// upgrade. Afterwards the target's vectors are exactly the surviving
// entries, no old-model vector is left and the target is active.
//
//   - Deletes below the saved progress, in the item part of the pass
//     and in the chunk part: the resume continues after the saved key,
//     re-embeds exactly the entries not yet re-embedded, and recounts
//     done from the survivors (a resume by position skipped the entry
//     after the saved position: item 5, chunk 3). The coverage check
//     finds nothing missing and logs nothing.
//   - An edit below the saved progress deletes the item's vectors and
//     keeps its ID, below the key: the coverage check re-embeds its new
//     text and logs count=1.
//   - A row saved before the resume key existed resumes by position;
//     a delete below that position makes the seek skip one item, which
//     the coverage check re-embeds and logs (count=1).
func TestRun_ResumeAfterChangesBelowSavedProgress_CoversEverySurvivor(t *testing.T) {
	const editedText = "engine-resume-item-edited"
	for _, tc := range []struct {
		name            string
		nItems, nChunks int
		// haltAt is the number of batches the first run commits
		// before its embedder fails; 0 = no first run: the legacy
		// progress below stands in for it.
		haltAt int
		// legacyDone, with haltAt 0: a row recorded toward the target
		// without a resume key, Done = legacyDone, beside the target's
		// vectors for the first legacyDone items.
		legacyDone int
		change     func(t *testing.T, s *store.Store, c *engineCorpus)
		wantResume string // fragment of the second run's resuming line
		// wantItems / wantChunks index the entries the second run
		// embeds; wantCovered is the coverage line's count (0 = none).
		wantItems, wantChunks []int
		wantCovered           int
	}{
		{
			name:   "items deleted below the saved progress",
			nItems: 10, haltAt: 2,
			change:     func(t *testing.T, s *store.Store, c *engineCorpus) { c.deleteItem(t, s, 1) },
			wantResume: "resuming (done=3/9",
			wantItems:  []int{4, 5, 6, 7, 8, 9},
		},
		{
			name:   "an item deleted below the saved progress in the chunk part",
			nItems: 4, nChunks: 6, haltAt: 3,
			// Item 3 is in no seeded chunk (their constituents are
			// [1,2]), so its delete dissolves none.
			change:     func(t *testing.T, s *store.Store, c *engineCorpus) { c.deleteItem(t, s, 3) },
			wantResume: "resuming (done=5/9",
			wantChunks: []int{2, 3, 4, 5},
		},
		{
			name:   "an item edited below the saved progress",
			nItems: 6, haltAt: 2,
			change:     func(t *testing.T, s *store.Store, c *engineCorpus) { c.editItem(t, s, 1, editedText) },
			wantResume: "resuming (done=4/6",
			wantItems:  []int{1, 4, 5}, wantCovered: 1,
		},
		{
			name:   "a row saved without a resume key, an item deleted below its position",
			nItems: 8, legacyDone: 5,
			change:     func(t *testing.T, s *store.Store, c *engineCorpus) { c.deleteItem(t, s, 1) },
			wantResume: "resuming (done=5/7",
			wantItems:  []int{5, 6, 7}, wantCovered: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := openReembedStore(t) // active Alpha
			c := seedEngineCorpus(t, s, tc.nItems, tc.nChunks)
			params := Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				BatchSize:  2,
			}
			var log1, log2 bytes.Buffer
			if tc.haltAt > 0 {
				halting := &controlledEmbedder{delegate: newBetaEmbedder(t), failAt: tc.haltAt}
				if err := Run(ctx, engineDeps(s, halting, &log1), params); !IsHalt(err) {
					t.Fatalf("first run: err = %v; want a HaltError\n--- engine log ---\n%s", err, log1.String())
				}
			} else {
				for i := 0; i < tc.legacyDone; i++ {
					seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, c.items[i], i)
				}
				if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressFor(
					testkit.UpgradeFakeModelIDBeta, tc.legacyDone, tc.nItems+tc.nChunks); err != nil {
					t.Fatalf("seed legacy upgrade_state: %v", err)
				}
			}
			tc.change(t, s, c)

			emb := newBetaEmbedder(t)
			if err := Run(ctx, engineDeps(s, emb, &log2), params); err != nil {
				t.Fatalf("second run: %v\n--- engine log ---\n%s", err, log2.String())
			}
			logs := fmt.Sprintf("--- first run ---\n%s--- second run ---\n%s", log1.String(), log2.String())

			gotItems, gotChunks := vectorIDsByModel(t, s, testkit.UpgradeFakeModelIDBeta)
			if want := c.liveItems(); !slices.Equal(gotItems, want) {
				t.Errorf("items with a target vector = %v; want every surviving item %v\n%s", gotItems, want, logs)
			}
			if !slices.Equal(gotChunks, c.chunks) {
				t.Errorf("chunks with a target vector = %v; want every chunk %v\n%s", gotChunks, c.chunks, logs)
			}
			if n := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); n != 0 {
				t.Errorf("old-model rows = %d; want 0 after the flip", n)
			}
			if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDBeta {
				t.Errorf("active = %q; want %q (flipped)", got, testkit.UpgradeFakeModelIDBeta)
			}
			if row := readStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
				t.Errorf("upgrade_state = %+v; want cleared by the flip", row)
			}

			if !strings.Contains(log2.String(), tc.wantResume) {
				t.Errorf("second run's log lacks %q\n%s", tc.wantResume, logs)
			}
			if tc.wantCovered == 0 {
				if strings.Contains(log2.String(), "coverage check re-embedded") {
					t.Errorf("second run logs a coverage repair; want the resume alone to cover the pass\n%s", logs)
				}
			} else {
				line := fmt.Sprintf("coverage check re-embedded entries that had no vector under %q (count=%d)",
					testkit.UpgradeFakeModelIDBeta, tc.wantCovered)
				if !strings.Contains(log2.String(), line) {
					t.Errorf("second run's log lacks %q\n%s", line, logs)
				}
			}
			want := c.texts(tc.wantItems, tc.wantChunks)
			if got := slices.Sorted(slices.Values(emb.CallLog())); !slices.Equal(got, want) {
				t.Errorf("second run embedded %q; want %q, each once\n%s", got, want, logs)
			}
		})
	}
}

// TestRun_EntryEditedOrDeletedDuringReembed_OnlyCurrentVectorsSurviveFlip
// pins b.kvg through the whole upgrade: after the flip every surviving
// entry's only vector is of its current text, and no vector survives
// for a deleted entry. The race embedder's first call, the re-embed
// loop's one batch (the default batch size holds the pass), edits the
// second item and deletes the fourth after the loop has read their
// text. The loop's write skips both, and the chunks the edit dissolves,
// and the loop logs the four skips; the coverage check then re-embeds
// the edited item from its current text, logs count=1 and skips
// nothing. Without the write's check the edited item kept a vector of
// its old text, which the coverage check took as covered and the flip
// left as its only vector, and the deleted item and the dissolved
// chunks kept orphan vectors under the new active model.
func TestRun_EntryEditedOrDeletedDuringReembed_OnlyCurrentVectorsSurviveFlip(t *testing.T) {
	const edit, del = 1, 3   // indexes of the items the race edits and deletes
	s := openReembedStore(t) // active Alpha
	c := seedEngineCorpus(t, s, 5, 2)
	passTexts := slices.Concat(c.itemTexts, c.chunkTexts) // in enumeration order, before the race
	emb := &raceEmbedder{race: editAndDeleteRace(t, s, c, edit, del)}
	var log bytes.Buffer

	if err := Run(context.Background(), engineDeps(s, emb, &log), Params{
		OldModelID: testkit.UpgradeFakeModelIDAlpha,
		NewModelID: tTarget,
	}); err != nil {
		t.Fatalf("Run: %v\n--- engine log ---\n%s", err, log.String())
	}
	if want := [][]string{passTexts, {raceEditedText}}; !slices.EqualFunc(emb.calls, want, slices.Equal[[]string]) {
		t.Errorf("Embed calls = %q; want %q: the pass in one batch, then the edited item's current text\n--- engine log ---\n%s",
			emb.calls, want, log.String())
	}
	gotItems, gotChunks := vectorIDsByModel(t, s, tTarget)
	if want := c.liveItems(); !slices.Equal(gotItems, want) || len(gotChunks) > 0 {
		t.Errorf("target vectors = items %v chunks %v; want every surviving item %v and no chunk (the edit dissolved them)\n--- engine log ---\n%s",
			gotItems, gotChunks, want, log.String())
	}
	if got := storedItemVector(t, s, c.items[edit], tTarget); !slices.Equal(got, textVector(raceEditedText)) {
		t.Errorf("edited item's vector has its 1 at %d (-1: none); want at %d, the vector of its current text",
			slices.Index(got, 1), slices.Index(textVector(raceEditedText), 1))
	}
	if n := countEmbeddingsByModel(t, s, testkit.UpgradeFakeModelIDAlpha); n != 0 {
		t.Errorf("old-model rows = %d; want 0 after the flip", n)
	}
	if got := activeModel(t, s); got != tTarget {
		t.Errorf("active = %q; want %q (flipped)", got, tTarget)
	}
	for _, line := range []string{
		raceSkipLine("re-embed", 4),
		fmt.Sprintf("coverage check re-embedded entries that had no vector under %q (count=1)", tTarget),
		"flipped",
	} {
		if !strings.Contains(log.String(), line) {
			t.Errorf("engine log lacks %q\n--- engine log ---\n%s", line, log.String())
		}
	}
	if strings.Contains(log.String(), "coverage check skipped") {
		t.Errorf("engine log has the coverage check skipping; it skipped nothing\n--- engine log ---\n%s", log.String())
	}
}

// TestRun_EmbedGate_RecordsEveryReembedBatch pins that Run hands
// EngineDeps.EmbedGate to both stages that embed, the re-embed loop and
// the pre-flip coverage check: every Embed call either makes is one
// admitted message batch of that call's input count, in call order (the
// loop's, then the check's), each inside its own upgrade re-embed
// stretch, one stretch at a time, and every stretch has ended when Run
// returns. In the resume case the coverage check re-embeds the item the
// positional seek skipped, so the gate records the loop's batch and then
// the check's. Nothing waits at the gate, with no Topic-side work.
func TestRun_EmbedGate_RecordsEveryReembedBatch(t *testing.T) {
	for _, tc := range []struct {
		name            string
		nItems, nChunks int
		// legacyDone > 0 seeds a row saved without a resume key at that
		// position, beside the target's vectors for the first legacyDone
		// items, and deletes item 1 below it.
		legacyDone int
		// wantLoop is each loop Embed call's input count; wantCoverage
		// each coverage-check Embed call's, made after the loop's.
		wantLoop, wantCoverage []int
	}{
		{name: "fresh upgrade", nItems: 5, nChunks: 2, wantLoop: []int{2, 2, 2, 1}},
		{
			name:   "resumed upgrade whose coverage check re-embeds a skipped item",
			nItems: 8, legacyDone: 5,
			wantLoop: []int{2}, wantCoverage: []int{1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReembedStore(t) // active Alpha
			c := seedEngineCorpus(t, s, tc.nItems, tc.nChunks)
			if tc.legacyDone > 0 {
				for i := 0; i < tc.legacyDone; i++ {
					seedVecUnderModel(t, s, testkit.UpgradeFakeModelIDBeta, c.items[i], i)
				}
				if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressFor(
					testkit.UpgradeFakeModelIDBeta, tc.legacyDone, tc.nItems+tc.nChunks); err != nil {
					t.Fatalf("seed legacy upgrade_state: %v", err)
				}
				c.deleteItem(t, s, 1)
			}
			sniff := &sizeSniffer{delegate: newBetaEmbedder(t)}
			var log bytes.Buffer
			deps := engineDeps(s, sniff, &log)

			if err := Run(context.Background(), deps, Params{
				OldModelID: testkit.UpgradeFakeModelIDAlpha,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
				BatchSize:  2,
			}); err != nil {
				t.Fatalf("Run: %v\n--- engine log ---\n%s", err, log.String())
			}
			want := slices.Concat(tc.wantLoop, tc.wantCoverage)
			if !slices.Equal(sniff.sizes, want) {
				t.Fatalf("Embed call sizes = %v; want the loop's %v then the coverage check's %v\n--- engine log ---\n%s",
					sniff.sizes, tc.wantLoop, tc.wantCoverage, log.String())
			}

			rec := testkit.ReadGateRecord(t, deps.EmbedGate)
			var inputs []int
			for _, b := range rec.Batches {
				if b.Kind != embedgate.KindMessage {
					t.Errorf("gate batch %d is a %s batch; want every upgrade batch a message batch", b.Seq, b.Kind)
				}
				inputs = append(inputs, b.Inputs)
			}
			if !slices.Equal(inputs, want) {
				t.Fatalf("gate batches' input counts = %v; want the loop's Embed calls %v then the coverage check's %v, in order",
					inputs, tc.wantLoop, tc.wantCoverage)
			}
			if len(rec.Stretches) != len(want) {
				t.Fatalf("gate stretches = %d; want one per Embed call (%d: the loop's %d, the coverage check's %d)",
					len(rec.Stretches), len(want), len(tc.wantLoop), len(tc.wantCoverage))
			}
			for i, b := range rec.Batches {
				st := rec.Stretches[i]
				if st.Producer != embedgate.ProducerUpgradeReembed || st.Open() ||
					st.Start.After(b.Reached) || b.Completed.IsZero() || b.Completed.After(st.End) {
					t.Errorf("gate batch %d (reached %s, completed %s) does not lie inside ended upgrade re-embed stretch %+v",
						b.Seq, b.Reached, b.Completed, st)
				}
				if i > 0 && rec.Stretches[i-1].End.After(st.Start) {
					t.Errorf("stretch %+v starts before the previous one %+v ended", st, rec.Stretches[i-1])
				}
			}
			testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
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

			deps := engineDeps(s, emb, io.Discard)
			err := Run(ctx, deps, Params{
				OldModelID: tc.old,
				NewModelID: testkit.UpgradeFakeModelIDBeta,
			})
			if err == nil || errors.Is(err, ErrNothingToFlip) || !strings.Contains(err.Error(), "refusing to upgrade") {
				t.Fatalf("Run(old=%q, new=%q) with active %q: err = %v; want the fatal precondition refusal",
					tc.old, testkit.UpgradeFakeModelIDBeta, tc.active, err)
			}
			requireNoGateUse(t, deps.EmbedGate)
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

// TestRun_SupersededDeletionFails_UpgradeStillCompletes pins stage 5
// (b.qob). Once Flip has committed, the upgrade is complete, so a
// failure to delete the superseded model's vectors is logged, not
// returned: Run returns nil, so serve reports the upgrade complete
// rather than failed and does not exit non-zero. The active model is the
// target and the durable row is cleared, so the next start routes to
// normal startup, and the superseded rows are left for that start's
// OrphanCleanup, which then deletes them.
//
// On a fresh upgrade nothing deletes a vector before stage 5, so the
// first delete testkit.BlockVectorDeletes refuses is the superseded
// pass. The rows it leaves prove the fault fired.
func TestRun_SupersededDeletionFails_UpgradeStillCompletes(t *testing.T) {
	const nItems = 3
	ctx := context.Background()
	s := openReembedStore(t) // active Alpha
	for i := 0; i < nItems; i++ {
		id := seedItemDB(t, s.DB(), fmt.Sprintf("it-%d", i), fmt.Sprintf("engine-item-%d", i))
		seedOldModelEmbedding(t, s, store.EmbeddingKindItem, id)
	}
	unblock := testkit.BlockVectorDeletes(t, s.DB())
	var log bytes.Buffer

	err := Run(ctx, engineDeps(s, newBetaEmbedder(t), &log), Params{
		OldModelID: testkit.UpgradeFakeModelIDAlpha,
		NewModelID: testkit.UpgradeFakeModelIDBeta,
	})
	if err != nil {
		t.Fatalf("Run with the superseded deletion failing after the flip: %v; want nil (the upgrade is complete)\n--- engine log ---\n%s",
			err, log.String())
	}
	if got := activeModel(t, s); got != testkit.UpgradeFakeModelIDBeta {
		t.Errorf("active = %q; want %q (flipped)", got, testkit.UpgradeFakeModelIDBeta)
	}
	if row := readStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
		t.Errorf("upgrade_state = %+v; want cleared by the flip, so the next start routes to normal", row)
	}
	for model, n := range map[string]int{
		testkit.UpgradeFakeModelIDAlpha: nItems, // the failed deletion left them
		testkit.UpgradeFakeModelIDBeta:  nItems,
	} {
		if got := countEmbeddingsByModel(t, s, model); got != n {
			t.Errorf("after Run, %q rows = %d; want %d", model, got, n)
		}
	}
	for _, want := range []string{
		fmt.Sprintf("upgrade engine: delete superseded-model vectors (model=%q): ", testkit.UpgradeFakeModelIDAlpha),
		"the upgrade is complete",
		// Names the new model, the one whose start deletes the rows.
		fmt.Sprintf("the next start on model %q deletes them", testkit.UpgradeFakeModelIDBeta),
	} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("engine log lacks %q\n--- engine log ---\n%s", want, log.String())
		}
	}
	if strings.Contains(log.String(), "deleted superseded-model vectors") {
		t.Errorf("engine log reports the superseded vectors deleted; the deletion failed\n--- engine log ---\n%s", log.String())
	}

	// The next start's normal route.
	unblock()
	if err := OrphanCleanup(ctx, s); err != nil {
		t.Fatalf("OrphanCleanup: %v", err)
	}
	for model, n := range map[string]int{
		testkit.UpgradeFakeModelIDAlpha: 0,
		testkit.UpgradeFakeModelIDBeta:  nItems,
	} {
		if got := countEmbeddingsByModel(t, s, model); got != n {
			t.Errorf("after OrphanCleanup, %q rows = %d; want %d", model, got, n)
		}
	}
}
