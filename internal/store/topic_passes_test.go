package store_test

// Scope: store batches, persisted last-completed-row progress, partial-row
// crash recovery, bounds, end writes and read-only support readers.
// Worker loops, pausing, resumption over time,
// discard interleavings and embedding races belong in internal/worker;
// Runtime wiring belongs in internal/serve.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func tpassPhase(t *testing.T, s *store.Store, model string, steady bool) {
	t.Helper()
	ctx := context.Background()
	if ok, err := s.StartTopicReembedPhase(ctx, model); err != nil || !ok {
		t.Fatalf("phase start=%t %v", ok, err)
	}
	if steady {
		if ok, err := s.EndTopicReembedPhase(ctx, tpassState(t, s).PhaseNumber); err != nil || !ok {
			t.Fatalf("phase end=%t %v", ok, err)
		}
	}
}

func tpassCount(t *testing.T, dir, model string, want int64) {
	t.Helper()
	n, err := store.TestOnlyTopicVectorCountFromDir(context.Background(), dir, model)
	if err != nil || n != want {
		t.Fatalf("model vector count=%d want %d: %v", n, want, err)
	}
}

func tpassBatch(t *testing.T, s *store.Store, rec *testkit.TopicTxRecorder, stale bool) store.TopicPassBatch {
	t.Helper()
	before := len(rec.Records())
	kind := store.TopicTxVectorPass
	fn := s.RunTopicVectorDeletionBatch
	if stale {
		kind, fn = store.TopicTxStalePass, s.RunTopicStaleVectorBatch
	}
	r, err := fn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var committed []store.TopicTxStats
	for _, tx := range rec.Records()[before:] {
		if tx.Kind != kind {
			t.Fatalf("wrong pass kind %s want %s", tx.Kind, kind)
		}
		if tx.Committed {
			committed = append(committed, tx)
		}
	}
	if len(committed) != 1 || !r.DidWork {
		t.Fatalf("active batch=%+v committed=%d", r, len(committed))
	}
	tx := committed[0]
	if tx.VectorsRemoved >= store.TopicVectorCap || tx.ValueRowsRead >= store.TopicValueReadBound {
		t.Fatalf("pass left no operating headroom: vectors=%d hard-cap=%d reads=%d hard-bound=%d", tx.VectorsRemoved, store.TopicVectorCap, tx.ValueRowsRead, store.TopicValueReadBound)
	}
	if tx.Rows(store.TopicTableVectors) != r.VectorsRemoved || tx.Rows(store.TopicTableValues) != r.RecordsCleared {
		t.Fatalf("counts disagree: result=%+v record=%+v", r, tx)
	}
	if stale && tx.StatementCount(store.TopicTableValues) != 0 {
		t.Fatal("stale pass wrote value rows")
	}
	if !stale && r.RecordsCleared > 0 && tx.StatementCount(store.TopicTableValues) != 1 {
		t.Fatal("deletion did not use one value set UPDATE")
	}
	if tx.Rows(store.TopicTableValueIndex) != 0 || tx.Rows(store.TopicTableKeyIndex) != 0 {
		t.Fatal("pass changed indexes or keys")
	}
	for _, stmt := range tx.Statements {
		if !r.Ended && r.RowsCovered == 0 && stmt.Bookkeeping == store.TopicBookEmbeddingState {
			t.Fatal("unfinished first row rewrote unchanged progress")
		}
		if stmt.Table == store.TopicTableVectors && (stmt.Kind != store.TopicStmtDelete || stmt.Form != store.TopicVectorPointDelete) {
			t.Fatal("pass vector write is not a point delete")
		}
		if stmt.Table == store.TopicTableValues && stmt.Kind != store.TopicStmtUpdate {
			t.Fatal("pass deleted a value row")
		}
	}
	return r
}

func TestTopicPass_DeletionAcrossOwnersAndListedModels(t *testing.T) {
	for _, boundary := range testkit.TopicListedModelBoundaries() {
		t.Run(boundary.Name, func(t *testing.T) {
			dir := t.TempDir()
			s, rec, clock := tpTimedIn(t, dir)
			ctx := context.Background()
			alpha := boundary.Models[0]
			teModel(t, s, alpha)
			count := store.TopicVectorCap + testkit.TopicEmbedSmallPopulation
			populations := map[string][]int64{}
			for _, owner := range []string{tpOwnerA, tpOwnerB} {
				seed := tpDistinct(t, s, owner, tpKeyOne, count)
				populations[owner] = seed.ValueNumbers
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, alpha, seed.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			// The first outcomes are real embedding outcomes, including failed
			// values that retain their recorded vector and first phase.
			for _, owner := range []string{tpOwnerA, tpOwnerB} {
				nums := populations[owner]
				for _, i := range []int{0, 1, 2} {
					c := store.TopicEmbedCandidate{Owner: owner, ValueNumber: nums[i], KeyVersion: teRead(t, s, nums[i]).Version.Int64}
					kind := store.TopicEmbedSuccess
					if i == 1 {
						kind = store.TopicEmbedRefused
					}
					if result := teWrite(t, s, teOutcome(c, alpha, kind)); result.Applied != 1 {
						t.Fatalf("fixture outcome discarded: %+v", result)
					}
				}
			}
			for _, model := range boundary.Models[1:] {
				if err := s.RecordTopicModelAtUpgradeStart(ctx, model); err != nil {
					t.Fatal(err)
				}
				if model != boundary.Models[len(boundary.Models)-1] {
					for owner, nums := range populations {
						if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(owner, model, nums, tpVectorOf)); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			current := boundary.Models[len(boundary.Models)-1]
			total := int64(count * len(populations))
			// Current vectors are protected whether recorded or unrecorded.
			for owner, nums := range populations {
				unrecorded := append(slices.Clone(nums[:2]), nums[3:]...)
				if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(owner, current, unrecorded, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, current, nums[2:3], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
				// An absent listed vector is free and cannot touch the row's
				// protected current record.
				if _, _, err := tpDelete(t, s, []string{store.TopicVectorKey(nums[2], alpha)}); err != nil {
					t.Fatal(err)
				}
				values := testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize)
				if removed := trmRemove(t, s, owner, tpKeyOne, values[len(values)-boundary.DeferredValues:]); removed.RowsDeleted {
					t.Fatal("fixture unexpectedly purged non-live rows")
				}
			}
			tpassPhase(t, s, current, true)
			beforeRows := map[int64]teRow{}
			for _, nums := range populations {
				for _, n := range nums {
					beforeRows[n] = teRead(t, s, n)
				}
			}
			awaiting := map[string]int64{}
			for owner := range populations {
				v, err := s.ReadTopicAwaitingPurge(ctx, owner)
				if err != nil {
					t.Fatal(err)
				}
				awaiting[owner] = v.Count
			}
			var covered, removed, cleared int64
			for {
				batch := tpassBatch(t, s, rec, false)
				covered += batch.RowsCovered
				removed += batch.VectorsRemoved
				cleared += batch.RecordsCleared
				state := tpassState(t, s)
				readonly, err := store.ReadTopicEmbeddingStateFromDir(ctx, dir)
				if err != nil || !reflect.DeepEqual(state, readonly) {
					t.Fatalf("progress read mismatch %+v %+v %v", state, readonly, err)
				}
				for owner, n := range awaiting {
					tpAwaiting(t, s, owner, n)
				}
				tpassMissing(t, dir)
				if batch.Ended {
					if batch.RowsCovered != 0 || state.DeletionPassProgress != nil || len(state.ModelList) != 0 {
						t.Fatalf("final deletion=%+v state=%+v", batch, state)
					}
					break
				}
				if state.DeletionPassProgress == nil || *state.DeletionPassProgress != covered {
					t.Fatalf("whole-row progress=%v covered=%d", state.DeletionPassProgress, covered)
				}
			}
			if covered != total || removed != total*int64(len(boundary.Models)-1)-int64(len(populations)) || cleared != total-int64(len(populations)) {
				t.Fatalf("totals covered=%d removed=%d cleared=%d", covered, removed, cleared)
			}
			for _, model := range boundary.Models[:len(boundary.Models)-1] {
				tpassCount(t, dir, model, 0)
			}
			tpassCount(t, dir, current, total)
			for _, nums := range populations {
				for i, n := range nums {
					got, want := teRead(t, s, n), beforeRows[n]
					if i != 2 {
						want.Model.Valid = false
						want.Model.String = ""
						want.Version.Valid = false
						want.Version.Int64 = 0
						if !want.Failed {
							want.First.Valid = false
							want.First.Int64 = 0
						}
					}
					if got != want {
						t.Fatalf("record clear row%d got=%+v want=%+v", i, got, want)
					}
				}
			}
			// The inactive retry commits nothing, including durable spacing.
			spacing := tpSpacingMS(t, s.DB())
			clock.Advance(store.TopicBatchSpacing)
			if got, err := s.RunTopicVectorDeletionBatch(ctx); err != nil || got != (store.TopicPassBatch{}) || tpSpacingMS(t, s.DB()) != spacing {
				t.Fatalf("idempotent retry=%+v %v", got, err)
			}
			if err := s.RecordTopicModelAtUpgradeStart(ctx, alpha); err != nil {
				t.Fatal(err)
			}
			tpassPhase(t, s, alpha, false)
			clock.Advance(time.Minute)
			work, backlog := teNumbers(teWork(t, s, store.TopicValueReadBound)), teNumbers(teBacklog(t, s, store.TopicValueReadBound))
			for _, nums := range populations {
				if !slices.Contains(work, nums[0]) || slices.Contains(backlog, nums[0]) || !slices.Contains(backlog, nums[1]) {
					t.Fatalf("cleared pending/failed membership work=%v backlog=%v", work, backlog)
				}
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func tpassState(t *testing.T, s *store.Store) store.TopicEmbeddingState {
	t.Helper()
	r, err := s.ReadTopicEmbeddingState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func tpassMissing(t *testing.T, dir string) {
	t.Helper()
	n, err := store.TestOnlyTopicMissingVectorCountFromDir(context.Background(), dir)
	if err != nil || n != 0 {
		t.Fatalf("recorded missing vectors=%d: %v", n, err)
	}
}

// A reachable 251-vector row spans bounded data batches, followed by the
// separate empty end write. NULL progress survives every partial commit.
func TestTopicPass_DeletionSingleRowBeyondVectorCapMakesProgress(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	models := testkit.TopicPassRetainedModels()
	for _, model := range models {
		teModel(t, s, model)
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
	}
	before := tpassState(t, s)
	if len(before.ModelList) != store.TopicVectorCap+1 || before.DeletionPassProgress != nil {
		t.Fatalf("model switches did not reach retained-vector boundary: %+v", before)
	}
	checkReads := tpassPreserveReads(t, s, dir, seed.ValueNumbers, models[len(models)-1])
	checkReads(s)
	var removed int64
	wantState := before
	for removed < int64(len(before.ModelList)) {
		got := tpassBatch(t, s, rec, false)
		if got.VectorsRemoved <= 0 || got.Ended || got.RecordsCleared != 0 {
			t.Fatalf("no bounded data progress after %d deletes: %+v", removed, got)
		}
		removed += got.VectorsRemoved
		wantCovered := int64(0)
		if removed == int64(len(before.ModelList)) {
			wantCovered = 1
			wantState.DeletionPassProgress = &seed.ValueNumbers[0]
		}
		if got.RowsCovered != wantCovered || !reflect.DeepEqual(tpassState(t, s), wantState) {
			t.Fatalf("after %d deletes batch=%+v state=%+v want %+v", removed, got, tpassState(t, s), wantState)
		}
		if got := tpVectorCount(t, s.DB()); got != int64(len(models))-removed {
			t.Fatalf("remaining vectors=%d removed=%d", got, removed)
		}
		checkReads(s)
	}
	if got := tpassBatch(t, s, rec, false); got != (store.TopicPassBatch{DidWork: true, Ended: true}) {
		t.Fatalf("separate final empty batch=%+v", got)
	}
	wantState.ModelList, wantState.DeletionPassProgress = []string{}, nil
	if state := tpassState(t, s); !reflect.DeepEqual(state, wantState) {
		t.Fatalf("final state=%+v want %+v", state, wantState)
	}
	checkReads(s)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// A sparse over-cap model list must filter membership even when the protected
// current key falls inside the obsolete keys' indexed binary range.
func TestTopicPass_SparseListedModelsPreserveInterleavedCurrentVector(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	models := testkit.TopicPassRetainedModels()
	for _, model := range models {
		teModel(t, s, model)
	}
	current := models[len(models)/2]
	teModel(t, s, current)
	obsolete := []string{models[0], models[len(models)-1]}
	for _, model := range obsolete {
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, current, seed.ValueNumbers, tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	before := tpassState(t, s)
	if len(before.ModelList) != store.TopicVectorCap+1 || slices.Contains(before.ModelList, current) {
		t.Fatalf("sparse retained-model fixture=%+v", before)
	}
	checkReads := tpassPreserveReads(t, s, dir, seed.ValueNumbers, current)
	var removed int64
	for removed < int64(len(obsolete)) {
		got := tpassBatch(t, s, rec, false)
		if got.VectorsRemoved <= 0 || got.Ended || got.RecordsCleared != 0 {
			t.Fatalf("sparse oversized-row batch=%+v", got)
		}
		removed += got.VectorsRemoved
		wantState := before
		var covered int64
		if removed == int64(len(obsolete)) {
			covered = 1
			wantState.DeletionPassProgress = &seed.ValueNumbers[0]
		}
		if got.RowsCovered != covered || !reflect.DeepEqual(tpassState(t, s), wantState) {
			t.Fatalf("sparse row progress=%+v batch=%+v want %+v", tpassState(t, s), got, wantState)
		}
		if got := tpVectorCount(t, s.DB()); got != int64(len(obsolete)+len(seed.ValueNumbers))-removed {
			t.Fatalf("sparse pass vector total=%d after %d removals", got, removed)
		}
		checkReads(s)
	}
	if got := tpassBatch(t, s, rec, false); got != (store.TopicPassBatch{DidWork: true, Ended: true}) {
		t.Fatalf("sparse pass final empty batch=%+v", got)
	}
	checkReads(s)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// Expiring the guard cannot strand a row on an absent prefix: at least one
// actual delete must commit, but later existing vectors remain for continuation.
func TestTopicPass_ExpiredHoldStopsAfterActualProgress(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		first, last, admitted int
		removed               int64
		allAbsent             bool
	}{
		{name: "existing keys stop after one", first: 1, last: 3, admitted: 1, removed: 1},
		{name: "absent prefix still reaches an existing key", first: 0, last: 3, admitted: 2, removed: 1},
		{name: "entire absent prefix completes", first: 0, last: 1, admitted: 1},
		{name: "large entirely absent model list completes", last: len(testkit.TopicPassRetainedModels()), admitted: len(testkit.TopicPassRetainedModels()), allAbsent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := tpTimedIn(t, t.TempDir())
			ctx := context.Background()
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
			models := testkit.TopicPassModels(tc.last)
			for _, model := range models[1:] {
				if tc.allAbsent {
					break
				}
				if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			keys := make([]string, 0, tc.last-tc.first)
			for _, model := range models[tc.first:] {
				keys = append(keys, store.TopicVectorKey(seed.ValueNumbers[0], model))
			}
			wantKeys := slices.Clone(keys)
			slices.Sort(wantKeys)
			slices.Reverse(keys) // Model-list order must not change the binary prefix.
			// The fixture spacing clock is fixed; only monotonic elapsed hold
			// may trigger the guard. No real delay or latency assertion.
			stats, err := s.RunTopicTx(ctx, store.TopicTxVectorPass, func(tx *store.TopicTx) error {
				admitted, removed, err := tx.DeletePassVectorsAfterHold(ctx, keys, store.TopicHoldLimit)
				if err == nil && (admitted != tc.admitted || removed != tc.removed) {
					t.Errorf("expired hold admitted=%d removed=%d want %d/%d", admitted, removed, tc.admitted, tc.removed)
				}
				return err
			})
			if err != nil || !stats.Committed || stats.VectorsRemoved != tc.removed {
				t.Fatalf("guard transaction=%+v: %v", stats, err)
			}
			for i, key := range wantKeys {
				_, exists := tpVector(t, s.DB(), key)
				if want := i >= tc.admitted; exists != want {
					t.Fatalf("key %d present=%t want=%t after expired hold", i, exists, want)
				}
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// Capture observable reads and the current vectors once; every committed
// partial boundary, including a newly opened store, must preserve them.
func tpassPreserveReads(t *testing.T, s *store.Store, dir string, guards []int64, current string) func(*store.Store) {
	t.Helper()
	reads := tcuReads(t, s, tpOwnerA)
	knn := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(guards[0]), int64(len(guards)))
	if len(knn.Hits) != len(guards) {
		t.Fatalf("current search fixture=%+v", knn)
	}
	vectors := map[int64][]byte{}
	records := map[int64]teRow{}
	for _, n := range guards {
		vector, exists := tpVector(t, s.DB(), store.TopicVectorKey(n, current))
		if !exists {
			t.Fatal("missing current fixture vector")
		}
		vectors[n], records[n] = vector, teRead(t, s, n)
	}
	return func(s *store.Store) {
		t.Helper()
		for _, n := range guards {
			vector, exists := tpVector(t, s.DB(), store.TopicVectorKey(n, current))
			if !exists || !bytes.Equal(vector, vectors[n]) || teRead(t, s, n) != records[n] {
				t.Fatalf("current vector bytes or record changed for row %d", n)
			}
		}
		if !reflect.DeepEqual(reads, tcuReads(t, s, tpOwnerA)) {
			t.Fatal("pass changed live content, list, usage or owner status")
		}
		if got := tpKNN(t, s, tpOwnerA, tpKeyOne, tpVectorOf(guards[0]), int64(len(guards))); !reflect.DeepEqual(got, knn) {
			t.Fatalf("pass changed current search: %+v want %+v", got, knn)
		}
		tpAwaiting(t, s, tpOwnerA, 0)
		tpassCount(t, dir, current, int64(len(guards)))
		tpassMissing(t, dir)
		readonly, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), dir)
		if err != nil || !reflect.DeepEqual(readonly, tpassState(t, s)) {
			t.Fatalf("read-only progress differs: %+v %v", readonly, err)
		}
	}
}

func TestTopicPass_DeletionCrashMidRowClearsRecordsAtomicallyBeforeLaterRows(t *testing.T) {
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	ctx := context.Background()
	cases := testkit.TopicPassRecordCases
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, len(cases)+testkit.TopicPassGuardRows)
	version := tpInt(t, s.DB(), `SELECT key_version FROM topics WHERE topic_id=?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	guards := []int64{seed.ValueNumbers[0], seed.ValueNumbers[len(seed.ValueNumbers)-1]}
	unfinished := seed.ValueNumbers[1 : len(seed.ValueNumbers)-1]
	models := testkit.TopicPassRetainedModels()
	obsolete, current := models[:len(models)-1], models[len(models)-1]
	for i, model := range models {
		teModel(t, s, model)
		if model == current {
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, guards, tpVectorOf)); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, unfinished, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
		for row, c := range cases {
			if (!c.Late && i != 0) || (c.Late && i != len(obsolete)-1) {
				continue
			}
			n := unfinished[row]
			candidate := store.TopicEmbedCandidate{Owner: tpOwnerA, ValueNumber: n, KeyVersion: version}
			if result := teWrite(t, s, teOutcome(candidate, model, store.TopicEmbedSuccess)); result.Applied != 1 {
				t.Fatalf("%s success fixture=%+v", c.Name, result)
			}
			if c.Failed {
				if result := teWrite(t, s, teOutcome(candidate, model, store.TopicEmbedRefused)); result.Applied != 1 {
					t.Fatalf("%s failed fixture=%+v", c.Name, result)
				}
			}
		}
	}
	beforeState := tpassState(t, s)
	if !slices.Equal(beforeState.ModelList, obsolete) || beforeState.DeletionPassProgress != nil {
		t.Fatalf("model writes did not produce the retained obsolete prefix: %+v", beforeState)
	}
	beforeRows := make([]teRow, len(cases))
	var deletionOrder []string
	for row, n := range unfinished {
		beforeRows[row] = teRead(t, s, n)
		if !beforeRows[row].First.Valid || beforeRows[row].Failed != cases[row].Failed {
			t.Fatalf("%s missing real first outcome: %+v", cases[row].Name, beforeRows[row])
		}
		for _, model := range obsolete {
			deletionOrder = append(deletionOrder, store.TopicVectorKey(n, model))
		}
	}
	checkReads := tpassPreserveReads(t, s, dir, guards, current)
	checkReads(s)
	var removed, covered, cleared int64
	var prior []store.TopicTxStats
	for covered < int64(len(seed.ValueNumbers)) {
		got := tpassBatch(t, s, rec, false)
		if got.VectorsRemoved < 0 || (got.VectorsRemoved == 0 && got.RowsCovered == 0) || got.Ended {
			t.Fatalf("no bounded data progress after %d deletes: %+v", removed, got)
		}
		wantRemoved := got.VectorsRemoved
		completed := (removed + wantRemoved) / int64(len(obsolete))
		wantCovered := completed + 1 // The preceding guard is fully completed.
		if completed == int64(len(cases)) {
			// The elapsed-work guard may leave the final current row for
			// another batch, but cannot visit it before all deletes finish.
			if total := covered + got.RowsCovered; total == wantCovered+1 {
				wantCovered++
			}
		}
		var wantCleared int64
		for row, c := range cases {
			position := row * len(obsolete)
			if c.Late {
				position += len(obsolete) - 1
			}
			if int64(position) >= removed && int64(position) < removed+wantRemoved {
				wantCleared++
			}
		}
		want := store.TopicPassBatch{DidWork: true, RowsCovered: wantCovered - covered, VectorsRemoved: wantRemoved, RecordsCleared: wantCleared}
		if got != want {
			t.Fatalf("after %d deletions batch=%+v want %+v", removed, got, want)
		}
		removed += wantRemoved
		covered, cleared = wantCovered, cleared+wantCleared
		checkBoundary := func() {
			t.Helper()
			wantState := beforeState
			wantState.DeletionPassProgress = &seed.ValueNumbers[covered-1]
			if got := tpassState(t, s); !reflect.DeepEqual(got, wantState) {
				t.Fatalf("after %d deletions progress advanced beyond completed row: %+v want %+v", removed, got, wantState)
			}
			wantKeys := slices.Clone(deletionOrder[removed:])
			wantKeys = append(wantKeys, tpKeys(guards, current)...)
			slices.Sort(wantKeys)
			if got := tpStrings(t, s.DB(), `SELECT vector_key FROM topic_vectors ORDER BY vector_key`); !slices.Equal(got, wantKeys) {
				t.Fatalf("after %d deletions unfinished/later vector set differs: got %d want %d", removed, len(got), len(wantKeys))
			}
			for row, c := range cases {
				wantRow := beforeRows[row]
				position := row * len(obsolete)
				if c.Late {
					position += len(obsolete) - 1
				}
				if int64(position) < removed {
					wantRow.Model.Valid, wantRow.Model.String = false, ""
					wantRow.Version.Valid, wantRow.Version.Int64 = false, 0
					if !c.Failed {
						wantRow.First.Valid, wantRow.First.Int64 = false, 0
					}
				}
				if got := teRead(t, s, unfinished[row]); got != wantRow {
					t.Fatalf("%s after %d deletions: row=%+v want %+v", c.Name, removed, got, wantRow)
				}
			}
			checkReads(s)
			testkit.CheckTopicTxUntagged(t, append(slices.Clone(prior), rec.Records()...))
		}
		checkBoundary()
		if len(prior) == 0 && removed > 0 && removed < int64(len(obsolete)) {
			// Only committed database state reaches the new production handle.
			prior = rec.Records()
			at := clock.Now()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, rec, clock = tpTimedIn(t, dir)
			clock.Set(at)
			checkBoundary()
		}
	}
	if len(prior) == 0 {
		t.Fatal("no unfinished committed row was reopened")
	}
	if removed != int64(len(deletionOrder)) || cleared != int64(len(cases)) || covered != int64(len(seed.ValueNumbers)) {
		t.Fatalf("inexact final totals: removed=%d cleared=%d covered=%d", removed, cleared, covered)
	}
	if got := tpassBatch(t, s, rec, false); got != (store.TopicPassBatch{DidWork: true, Ended: true}) {
		t.Fatalf("separate final empty batch=%+v", got)
	}
	state := tpassState(t, s)
	if len(state.ModelList) != 0 || state.DeletionPassProgress != nil || tpVectorCount(t, s.DB()) != int64(len(guards)) {
		t.Fatalf("final vector/list leak: %+v", state)
	}
	checkReads(s)
	testkit.CheckTopicTxUntagged(t, append(prior, rec.Records()...))
}

func TestTopicPass_StaleAcrossOwnersAndEndResets(t *testing.T) {
	for _, finishStale := range []bool{false, true} {
		t.Run(map[bool]string{false: "deletion preserves note and stale progress", true: "stale clears note and both progress"}[finishStale], func(t *testing.T) {
			dir := t.TempDir()
			s, rec, _ := tpTimedIn(t, dir)
			ctx := context.Background()
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, a)
			count := store.TopicVectorCap + testkit.TopicEmbedSmallPopulation
			populations := map[string][]int64{}
			for _, owner := range []string{tpOwnerA, tpOwnerB} {
				seed := tpDistinct(t, s, owner, tpKeyOne, count)
				populations[owner] = seed.ValueNumbers
				if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(owner, a, seed.ValueNumbers[1:], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			teModel(t, s, b)
			for owner, nums := range populations {
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, b, nums[:len(nums)/2], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.RecordTopicModelAtUpgradeStart(ctx, a); err != nil {
				t.Fatal(err)
			}
			tpassPhase(t, s, a, true)
			for owner, nums := range populations {
				if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, a, nums[:1], tpVectorOf)); err != nil {
					t.Fatal(err)
				}
				values := testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize)
				nonlive := testkit.TopicStoreOneListedDeferredValues
				if r := trmRemove(t, s, owner, tpKeyOne, values[len(values)-nonlive:]); r.RowsDeleted {
					t.Fatal("non-live rows were purged")
				}
			}
			beforeRows := map[int64]teRow{}
			awaiting := map[string]int64{}
			for owner, nums := range populations {
				v, err := s.ReadTopicAwaitingPurge(ctx, owner)
				if err != nil {
					t.Fatal(err)
				}
				awaiting[owner] = v.Count
				for _, n := range nums {
					beforeRows[n] = teRead(t, s, n)
				}
			}
			firstStale := tpassBatch(t, s, rec, true)
			if firstStale.Ended || firstStale.VectorsRemoved == 0 {
				t.Fatalf("stale prefix=%+v", firstStale)
			}
			// Stale batches preserve every field on every value row.
			for n, want := range beforeRows {
				if got := teRead(t, s, n); got != want {
					t.Fatalf("stale wrote row: %+v -> %+v", want, got)
				}
			}
			firstDeletion := tpassBatch(t, s, rec, false)
			if firstDeletion.Ended {
				t.Fatal("deletion fixture fits one batch")
			}
			started := tpassState(t, s)
			if started.DeletionPassProgress == nil || started.StalePassProgress == nil {
				t.Fatal("both pass positions not advanced")
			}
			beforeFinish := started
			var staleRemoved = firstStale.VectorsRemoved
			for {
				batch := tpassBatch(t, s, rec, finishStale)
				if finishStale {
					staleRemoved += batch.VectorsRemoved
				}
				for owner, n := range awaiting {
					tpAwaiting(t, s, owner, n)
				}
				tpassMissing(t, dir)
				if batch.Ended {
					if batch.RowsCovered != 0 || batch.VectorsRemoved != 0 || batch.RecordsCleared != 0 {
						t.Fatalf("final batch covered data %+v", batch)
					}
					break
				}
			}
			got := tpassState(t, s)
			if finishStale {
				if got.StaleVectorModel != "" || got.StalePassProgress != nil || got.DeletionPassProgress != nil || !slices.Equal(got.ModelList, beforeFinish.ModelList) {
					t.Fatalf("stale end reset=%+v", got)
				}
				if staleRemoved != int64((count-1)*len(populations)) {
					t.Fatalf("stale removals=%d", staleRemoved)
				}
				tpassCount(t, dir, a, int64(len(populations)))
			} else {
				if len(got.ModelList) != 0 || got.DeletionPassProgress != nil || got.StaleVectorModel != beforeFinish.StaleVectorModel || !reflect.DeepEqual(got.StalePassProgress, beforeFinish.StalePassProgress) {
					t.Fatalf("deletion end reset=%+v", got)
				}
				tpassCount(t, dir, b, 0)
			}
			for _, nums := range populations {
				if _, exists := tpVector(t, s.DB(), store.TopicVectorKey(nums[0], a)); !exists {
					t.Fatal("recorded current vector lost")
				}
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestTopicPass_StaleEndsWithIdenticalPartitionKNN(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	teModel(t, s, a)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicUpgradeValueCount)
	near := func(int64) []float32 { return tpVectorOf(0) }
	if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers[1:], near)); err != nil {
		t.Fatal(err)
	}
	teModel(t, s, b)
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, b, seed.ValueNumbers[1:], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	tpassPhase(t, s, a, false)
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	before := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, near(0), 1)
	if before.Form != store.TopicKNNInSet || len(before.Hits) != 1 {
		t.Fatalf("before=%+v", before)
	}
	batch := tpassBatch(t, s, rec, true)
	if batch.RowsCovered != int64(len(seed.ValueNumbers)) || batch.VectorsRemoved != int64(len(seed.ValueNumbers)-1) || batch.Ended {
		t.Fatalf("Topic phase stale batch=%+v", batch)
	}
	during := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, near(0), 1)
	if !reflect.DeepEqual(during.Hits, before.Hits) {
		t.Fatal("stale deletion changed recorded KNN")
	}
	if !tpassBatch(t, s, rec, true).Ended {
		t.Fatal("empty batch did not end")
	}
	tpAwaiting(t, s, tpOwnerA, 0)
	after := tpKNN(t, s, tpOwnerA, store.TopicSeedKey{}, near(0), 1)
	if after.Form != store.TopicKNNPartitionOnly || !reflect.DeepEqual(after.Hits, before.Hits) {
		t.Fatalf("partition result=%+v before=%+v", after, before)
	}
	tpassMissing(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicPass_GuardsLeaveDataProgressAndSpacingUntouched(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		for _, stale := range []bool{false, true} {
			for _, active := range []bool{false, true} {
				allowed := active && phase == store.TopicPhaseSteady
				if stale {
					allowed = active && phase != store.TopicPhaseMessageUpgrade
				}
				if allowed {
					continue
				}
				t.Run(fmt.Sprintf("phase=%s stale=%t has-work=%t", phase, stale, active), func(t *testing.T) {
					dir := t.TempDir()
					s, rec, clock := tpTimedIn(t, dir)
					ctx := context.Background()
					a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
					teModel(t, s, a)
					seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
					if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers, tpVectorOf)); err != nil {
						t.Fatal(err)
					}
					if active {
						teModel(t, s, b)
						if stale {
							teModel(t, s, a)
						}
					}
					if phase != store.TopicPhaseSteady {
						model := tpassState(t, s).CurrentModel
						if err := s.RecordTopicModelAtUpgradeStart(ctx, model); err != nil {
							t.Fatal(err)
						}
						if phase == store.TopicPhaseReembed {
							tpassPhase(t, s, model, false)
						}
					}
					// Establish durable spacing independently of the no-op.
					if _, err := tpBatch(ctx, s, store.TopicTxLeaseSweep, nil); err != nil {
						t.Fatal(err)
					}
					before, spacing := tpassState(t, s), tpSpacingMS(t, s.DB())
					data := testkit.ReadTopicDataSnapshot(t, s)
					clock.Advance(store.TopicBatchSpacing)
					start := len(rec.Records())
					fn := s.RunTopicVectorDeletionBatch
					if stale {
						fn = s.RunTopicStaleVectorBatch
					}
					for range testkit.TopicUpgradeNotYetSearchable {
						got, err := fn(ctx)
						if err != nil || got != (store.TopicPassBatch{}) {
							t.Fatalf("guard=%+v %v", got, err)
						}
					}
					if !reflect.DeepEqual(before, tpassState(t, s)) || spacing != tpSpacingMS(t, s.DB()) || !reflect.DeepEqual(data, testkit.ReadTopicDataSnapshot(t, s)) {
						t.Fatal("guard changed durable state")
					}
					for _, tx := range rec.Records()[start:] {
						if tx.Committed || !tx.SpacingEnd.IsZero() {
							t.Fatal("guard committed spacing")
						}
					}
					tpassMissing(t, dir)
					testkit.CheckTopicTxUntagged(t, rec.Records())
				})
			}
		}
	}
}

func TestTopicPass_FailedMutationRollsBackVectorsRecordsProgressAndSpacing(t *testing.T) {
	for _, failure := range []string{"vector delete", "record clear"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			s, rec, clock := tpTimedIn(t, dir)
			ctx := context.Background()
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			teModel(t, s, a)
			seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicUpgradeValueCount)
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, a, seed.ValueNumbers, tpVectorOf)); err != nil {
				t.Fatal(err)
			}
			teModel(t, s, b)
			if _, err := tpBatch(ctx, s, store.TopicTxLeaseSweep, nil); err != nil {
				t.Fatal(err)
			}
			before, data := tpassState(t, s), testkit.ReadTopicDataSnapshot(t, s)
			spacing := tpSpacingMS(t, s.DB())
			clock.Advance(store.TopicBatchSpacing)
			var denied bool
			tpAuthorizer(t, s, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
				if (failure == "vector delete" && action == sqlite3.AUTH_DELETE && table == "topic_vectors") || (failure == "record clear" && action == sqlite3.AUTH_UPDATE && table == "topic_values") {
					denied = true
					return sqlite3.AUTH_DENY
				}
				return sqlite3.AUTH_OK
			})
			got, err := s.RunTopicVectorDeletionBatch(ctx)
			tpAuthorizer(t, s, nil)
			if !denied || err == nil || got != (store.TopicPassBatch{}) {
				t.Fatalf("injected mutation failure=%+v %v denied=%t", got, err, denied)
			}
			if !reflect.DeepEqual(before, tpassState(t, s)) || !reflect.DeepEqual(data, testkit.ReadTopicDataSnapshot(t, s)) || spacing != tpSpacingMS(t, s.DB()) {
				t.Fatal("failed mutation escaped rollback")
			}
			if !tpassBatch(t, s, rec, false).DidWork {
				t.Fatal("rollback could not retry")
			}
			tpassMissing(t, dir)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestTopicPass_ReadersMissingDatabaseAndHeldWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing-state")
	tpassCount(t, missing, testkit.UpgradeFakeModelIDAlpha, 0)
	tpassMissing(t, missing)
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read created missing directory: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	tpassCount(t, dir, testkit.UpgradeFakeModelIDAlpha, 0)
	tpassMissing(t, dir)
	after, err := os.ReadDir(dir)
	if err != nil || len(after) != len(entries) {
		t.Fatal("read created database files")
	}
	s, rec, _ := tpTimedIn(t, dir)
	model := testkit.UpgradeFakeModelIDAlpha
	teModel(t, s, model)
	var numbers []int64
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		seed := tpDistinct(t, s, owner, tpKeyOne, testkit.TopicEmbedSingle)
		numbers = append(numbers, seed.ValueNumbers...)
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, model, seed.ValueNumbers, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
	}
	// An independently missing physical vector is detected across owners.
	if _, _, err := tpDelete(t, s, []string{store.TopicVectorKey(numbers[0], model)}); err != nil {
		t.Fatal(err)
	}
	writer, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, `UPDATE topic_values SET vector_model=NULL,vector_key_version=NULL WHERE value_number=?`, numbers[0]); err != nil {
		t.Fatal(err)
	}
	// The reader observes committed records while the write lock remains held.
	count, err := store.TestOnlyTopicVectorCountFromDir(ctx, dir, model)
	if err != nil || count != int64(len(numbers)-1) {
		t.Fatalf("held-writer vector count=%d %v", count, err)
	}
	missingCount, err := store.TestOnlyTopicMissingVectorCountFromDir(ctx, dir)
	if err != nil || missingCount != 1 {
		t.Fatalf("held-writer committed missing count=%d %v", missingCount, err)
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, numbers[:1], tpVectorOf)); err != nil {
		t.Fatal(err)
	}
	tpassMissing(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicPass_MissingVectorDiagnosticModelsAndLiveness(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		model := testkit.TopicStoreModelWithColons
		teModel(t, s, model)
		seed := tpDistinct(t, s, owner, tpKeyOne, testkit.TopicEmbedSmallPopulation)
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, model, seed.ValueNumbers, tpVectorOf)); err != nil {
			t.Fatal(err)
		}
		var keys []string
		for _, n := range seed.ValueNumbers[:4] {
			keys = append(keys, store.TopicVectorKey(n, model))
		}
		if _, _, err := tpDelete(t, s, keys); err != nil {
			t.Fatal(err)
		}
		// A physical vector under another model cannot satisfy the recorded
		// model, even when that model contains the key separator.
		other := testkit.UpgradeFakeModelIDAlpha
		teModel(t, s, other)
		if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(owner, other, seed.ValueNumbers[:1], tpVectorOf)); err != nil {
			t.Fatal(err)
		}
		for _, update := range []struct {
			sql  string
			args []any
		}{
			{`UPDATE topic_values SET vector_model=? WHERE value_number=?`, []any{model, seed.ValueNumbers[0]}},
			{`UPDATE topic_values SET removed=1 WHERE value_number=?`, []any{seed.ValueNumbers[1]}},
			{`UPDATE topic_values SET collapsed=1 WHERE value_number=?`, []any{seed.ValueNumbers[2]}},
			{`UPDATE topic_values SET vector_model=NULL,vector_key_version=NULL WHERE value_number=?`, []any{seed.ValueNumbers[3]}},
		} {
			if _, err := s.DB().ExecContext(ctx, update.sql, update.args...); err != nil {
				t.Fatal(err)
			}
		}
		if owner == tpOwnerB {
			if _, err := s.DB().ExecContext(ctx, `UPDATE topics SET state='deleted' WHERE topic_id=?`, tpTopicID(t, s, owner, tpKeyOne)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Live, removed, collapsed and deleted-Topic records all count; NULL
	// recorded models and present exact-model vectors do not.
	if got, err := store.TestOnlyTopicMissingVectorCountFromDir(ctx, dir); err != nil || got != 6 {
		t.Fatalf("missing vectors=%d want 6: %v", got, err)
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestTopicPass_LongSparseModelListChargesOnlyExistingVectors(t *testing.T) {
	dir := t.TempDir()
	s, rec, _ := tpTimedIn(t, dir)
	ctx := context.Background()
	models := testkit.TopicPassModels(store.TopicVectorCap + 2)
	seed := tpDistinct(t, s, tpOwnerA, tpKeyOne, testkit.TopicEmbedSingle)
	for i, model := range models {
		teModel(t, s, model)
		if i == 0 || i == len(models)-1 {
			if _, err := s.TestOnlySeedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seed.ValueNumbers, tpVectorOf)); err != nil {
				t.Fatal(err)
			}
		}
	}
	batch := tpassBatch(t, s, rec, false)
	if batch.RowsCovered != int64(len(seed.ValueNumbers)) || batch.VectorsRemoved != 1 || batch.RecordsCleared != 0 || batch.Ended {
		t.Fatalf("sparse list blocked or overcharged: %+v", batch)
	}
	state := tpassState(t, s)
	if state.DeletionPassProgress == nil || *state.DeletionPassProgress != seed.ValueNumbers[0] {
		t.Fatalf("sparse progress=%+v", state)
	}
	if !tpassBatch(t, s, rec, false).Ended || len(tpassState(t, s).ModelList) != 0 {
		t.Fatal("sparse list did not finish")
	}
	tpassCount(t, dir, models[0], 0)
	tpassCount(t, dir, models[len(models)-1], int64(len(seed.ValueNumbers)))
	tpassMissing(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}
