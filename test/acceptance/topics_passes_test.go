package acceptance

// Scope: one served A-to-B upgrade, searches on both surfaces while obsolete
// vectors remain, a confirmed kill mid-deletion and normal restart to completion. Stale and
// cancelled-upgrade passes, individual batch effects and KNN forms are covered
// in process. All children retain the shared Topic transaction recorder.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicsPasses_UpgradeKillAndNormalRestart(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SetEnv(t, testkit.TopicBatchSpacingEnv(testkit.TopicServedBatchSpacing), testkit.TopicReembedCheckEnv(testkit.TopicShortReembedCheck))
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	testkit.SeedUpgradeCorpus(t, d.StateDir, ct, a, testkit.DefaultUpgradeCorpusItems())
	total := testkit.SeedTopicPassUpgrade(t, d.StateDir)
	if got := testkit.TopicVectorCount(t, d.StateDir, a); got != total {
		t.Fatalf("seeded A vectors=%d want %d", got, total)
	}
	if n := testkit.TopicMissingVectorCount(t, d.StateDir); n != 0 {
		t.Fatalf("seed missing records=%d", n)
	}
	tuModel(t, d, b, testkit.UpgradeFakeSeedBeta)
	gate := filepath.Join(t.TempDir(), upgrade.PauseBeforeFlipEnvVar)
	d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+gate)
	d.Start(t)
	request := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(testkit.TopicStoreKeys[0].Written), Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}
	// The message upgrade is held before its flip. Old-model-only values
	// must contribute no semantic candidates under B, on either surface.
	testkit.WaitTopicEmbeddingState(t, d.StateDir, "message upgrade before flip", func(s store.TopicEmbeddingState) bool {
		return s.Phase == store.TopicPhaseMessageUpgrade && s.CurrentModel == b
	})
	old := teSearch(t, d.Serve, request, kvBot(d))
	if len(old.Search.Results) != 0 {
		t.Fatal("old-model vectors ranked during B upgrade")
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var during testkit.TopicResult
	var killed store.TopicEmbeddingState
	t.Run("kill with an unfinished committed prefix", func(t *testing.T) {
		deadline := time.Now().Add(testkit.TopicPassServedUpgradeWait)
		for {
			s := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
			if s.Phase == store.TopicPhaseSteady && s.DeletionPassProgress != nil && *s.DeletionPassProgress > int64(store.TopicVectorCap) && slices.Contains(s.ModelList, a) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("deletion did not reach a partial committed prefix; last snapshot: %+v", s)
			}
			<-time.After(testkit.TopicUpgradePollInterval)
		}
		// Freeze further commits with the existing contention harness while
		// both search surfaces read the durable B snapshot. The lock also
		// makes the kill point independent of CLI startup speed on CI.
		testkit.HoldStoreWriteLock(t, d.StateDir)
		locked := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
		if locked.DeletionPassProgress == nil || !slices.Contains(locked.ModelList, a) {
			t.Fatalf("fixture completed before its lock: %+v", locked)
		}
		during = teSearch(t, d.Serve, request, kvBot(d))
		if len(during.Search.Results) == 0 {
			t.Fatal("B search had no results during deletion")
		}
		if n := testkit.TopicVectorCount(t, d.StateDir, a); n == 0 || n >= total {
			t.Fatalf("kill premise: A vectors=%d of %d", n, total)
		}
		testkit.Kill(t, d.Serve)
		d.Serve = nil
		killed = testkit.TopicEmbeddingSnapshot(t, d.StateDir)
		if !reflect.DeepEqual(killed, locked) {
			t.Fatalf("held kill changed progress: %+v -> %+v", locked, killed)
		}
	})
	if t.Failed() {
		return
	}
	if killed.DeletionPassProgress == nil || !slices.Contains(killed.ModelList, a) {
		t.Fatalf("kill not confirmed mid-pass: %+v", killed)
	}
	path := testkit.TopicTxLogPath(d.CLI.Env)
	if path == "" {
		t.Fatal("missing Topic transaction log")
	}
	before, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatal(err)
	}
	// Check recorded worker work and a gross hold backstop across both launches.
	// Other transaction kinds retain the ordinary hold reporting.
	defer func() {
		all, err := testkit.ReadTopicTxLog(path)
		if err != nil {
			t.Error(err)
			return
		}
		worker, other := -1, -1
		var workerRecords []store.TopicTxStats
		for i, r := range all {
			if r.Kind == store.TopicTxWorker {
				workerRecords = append(workerRecords, r)
				if worker < 0 || r.LockHold > all[worker].LockHold {
					worker = i
				}
			} else if other < 0 || r.LockHold > all[other].LockHold {
				other = i
			}
		}
		for _, i := range []int{worker, other} {
			if i >= 0 {
				r := all[i]
				t.Logf("slowest transaction kind=%s index=%d began=%s hold=%s committed=%t read_rows=%d budget_rows=%d vectors_removed=%d statements=%+v", r.Kind, i, r.Began.Format(time.RFC3339Nano), r.LockHold, r.Committed, r.ValueRowsRead, r.BudgetRows(), r.VectorsRemoved, r.Statements)
			}
		}
		if worker < 0 {
			t.Error("served upgrade recorded no worker_write transactions")
		}
		if err := testkit.CheckTopicWorkerTxBounds(workerRecords); err != nil {
			t.Error(err)
		}
	}()
	var committed int
	for _, r := range before {
		if r.Kind == store.TopicTxVectorPass && r.Committed {
			committed++
		}
	}
	if committed < 2 {
		t.Fatalf("kill record has only %d committed deletion batches", committed)
	}
	testkit.CheckTopicTxUntagged(t, before, testkit.TopicBatchSpacingForEnv(d.Env))
	remaining := testkit.TopicVectorCount(t, d.StateDir, a)
	t.Logf("normal restart: obsolete_vectors=%d deletion_row=%d total_values=%d", remaining, *killed.DeletionPassProgress, total)
	restartStarted := time.Now()
	var restartElapsed time.Duration
	defer func() {
		elapsed := restartElapsed
		if elapsed == 0 {
			elapsed = time.Since(restartStarted)
		}
		left := testkit.TopicVectorCount(t, d.StateDir, a)
		t.Logf("normal restart deletion: elapsed=%s removed=%d remaining=%d vectors_per_second=%.1f", elapsed.Round(time.Millisecond), remaining-left, left, float64(remaining-left)/elapsed.Seconds())
	}()
	d.Start(t)
	resumed := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
	if resumed.PhaseNumber != killed.PhaseNumber || resumed.CurrentModel != b {
		t.Fatalf("normal restart changed model phase: %+v -> %+v", killed, resumed)
	}
	if len(resumed.ModelList) != 0 && (resumed.DeletionPassProgress == nil || *resumed.DeletionPassProgress < *killed.DeletionPassProgress) {
		t.Fatalf("restart reset durable coverage: %+v -> %+v", killed, resumed)
	}
	final := testkit.WaitTopicPassesDone(t, d.StateDir)
	restartElapsed = time.Since(restartStarted)
	if final.DeletionPassProgress != nil || final.StalePassProgress != nil {
		t.Fatalf("completed progress retained: %+v", final)
	}
	after := teSearch(t, d.Serve, request, kvBot(d))
	if !reflect.DeepEqual(during.Search, after.Search) {
		t.Fatalf("B semantic page changed across deletion: during=%+v after=%+v", during.Search, after.Search)
	}
	if n := testkit.TopicVectorCount(t, d.StateDir, a); n != 0 {
		t.Fatalf("obsolete A vectors=%d", n)
	}
	if n := testkit.TopicVectorCount(t, d.StateDir, b); n != total {
		t.Fatalf("current B vectors=%d want %d", n, total)
	}
	if n := testkit.TopicMissingVectorCount(t, d.StateDir); n != 0 {
		t.Fatalf("missing vector records=%d", n)
	}
	d.Stop(t)
	records, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatal(err)
	}
	var resumedBatches int
	for _, r := range records[len(before):] {
		if r.Kind == store.TopicTxEmbeddingState && r.Committed {
			t.Fatal("normal reconciliation rewrote pass state")
		}
		if r.Kind == store.TopicTxVectorPass && r.Committed {
			resumedBatches++
		}
	}
	testkit.CheckTopicTxUntagged(t, records, testkit.TopicBatchSpacingForEnv(d.Env))
	t.Logf("served deletion covered %d values; normal restart committed %d vector-pass batches", total, resumedBatches)
	// An ordinary read after shutdown observes the same final singleton.
	read, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), d.StateDir)
	if err != nil || !reflect.DeepEqual(read, final) {
		t.Fatal(fmt.Sprintf("final shutdown state=%+v error=%v", read, err))
	}
}
