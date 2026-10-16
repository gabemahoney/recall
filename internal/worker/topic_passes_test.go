package worker_test

// Scope: vector-pass scheduling, restart/discard interleavings, embedding and
// cleanup concurrency, retry/logging and cancellation. SR-17.5 placement follows
// Plan Decision 18: loop tests live here. Per-batch semantics and return to the
// partition-only KNN form belong in internal/store/topic_passes_test.go; Runtime
// wiring belongs in internal/serve. Existing clock, logger and embedding fixtures
// are reused unchanged. Strict transaction checks include every batch kind.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

func tpwState(t *testing.T, w *tweWorld) store.TopicEmbeddingState {
	t.Helper()
	s, err := w.s.ReadTopicEmbeddingState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func tpwPhase(t *testing.T, w *tweWorld, model string, steady bool) {
	t.Helper()
	tweUpgrade(t, w, model, true)
	if steady {
		if ok, err := w.s.EndTopicReembedPhase(context.Background(), tpwState(t, w).PhaseNumber); err != nil || !ok {
			t.Fatalf("end phase=%t %v", ok, err)
		}
	}
}

func tpwSeed(t *testing.T, w *tweWorld, count int) map[string][]int64 {
	t.Helper()
	out := map[string][]int64{}
	for _, owner := range []string{tweOwner(), tweOtherOwner()} {
		out[owner] = w.seed(t, owner, tweStrings(testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize))).ValueNumbers
	}
	return out
}

func tpwVectors(t *testing.T, w *tweWorld, rows map[string][]int64, model string, recorded bool) {
	t.Helper()
	for owner, nums := range rows {
		seed := store.TopicVectorSeed{Owner: owner, Model: model, ValueNumbers: nums, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}
		write := w.s.TestOnlySeedUnrecordedTopicVectors
		if recorded {
			write = w.s.TestOnlySeedTopicVectors
		}
		if _, err := write(context.Background(), seed); err != nil {
			t.Fatal(err)
		}
	}
}

func tpwWorker(t *testing.T, w *tweWorld, hold func() bool, log *tcwLog) *worker.TopicPasses {
	t.Helper()
	p, err := worker.NewTopicPasses(worker.TopicPassesOptions{Store: w.s, Clock: w.clock, UpgradeHold: hold, Log: log})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func tpwRound(t *testing.T, p *worker.TopicPasses) store.TopicPassBatch {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	b, err := p.Round(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func tpwDrain(t *testing.T, w *tweWorld, p *worker.TopicPasses, staleOnly bool) {
	t.Helper()
	deadline := time.Now().Add(testkit.ProbeBackstopTimeout)
	for {
		state := tpwState(t, w)
		if state.StaleVectorModel == "" && (staleOnly || len(state.ModelList) == 0) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("synchronous passes did not finish; last snapshot: %+v", state)
		}
		tpwRound(t, p)
	}
}

func tpwStart(t *testing.T, p *worker.TopicPasses) {
	t.Helper()
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
		defer cancel()
		if err := p.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
}

func tpwIdle(t *testing.T, w *tweWorld) {
	t.Helper()
	testkit.WaitTopicCondition(t, "pass worker idle", func() (bool, string) { return w.clock.Sleeping() != 0, fmt.Sprint(w.clock.Sleeps()) })
}

func tpwDone(t *testing.T, w *tweWorld) {
	t.Helper()
	testkit.WaitTopicCondition(t, "both passes complete", func() (bool, string) {
		s := tpwState(t, w)
		return len(s.ModelList) == 0 && s.StaleVectorModel == "", fmt.Sprintf("%+v", s)
	})
}

func tpwCount(t *testing.T, w *tweWorld, model string, want int64) {
	t.Helper()
	n, err := store.TestOnlyTopicVectorCountFromDir(context.Background(), w.dir, model)
	if err != nil || n != want {
		t.Fatalf("vector count=%d want %d: %v", n, want, err)
	}
}

func tpwCheck(t *testing.T, w *tweWorld) {
	t.Helper()
	n, err := store.TestOnlyTopicMissingVectorCountFromDir(context.Background(), w.dir)
	if err != nil || n != 0 {
		t.Fatalf("missing recorded vectors=%d: %v", n, err)
	}
	testkit.CheckTopicTxUntagged(t, w.rec.Records())
}

func tpwKinds(recs []store.TopicTxStats) []store.TopicTxKind {
	var out []store.TopicTxKind
	for _, r := range recs {
		if r.Committed && (r.Kind == store.TopicTxVectorPass || r.Kind == store.TopicTxStalePass) {
			out = append(out, r.Kind)
		}
	}
	return out
}

func TestTopicPasses_DeletionLoopAcrossOwnersAndListedModels(t *testing.T) {
	for _, boundary := range testkit.TopicListedModelBoundaries() {
		t.Run(boundary.Name, func(t *testing.T) {
			w := tweNew(t)
			rows := tpwSeed(t, w, store.TopicVectorCap+testkit.TopicEmbedSingle)
			tpwVectors(t, w, rows, boundary.Models[0], true)
			for _, model := range boundary.Models[1:] {
				tpwPhase(t, w, model, true)
				tpwVectors(t, w, rows, model, true)
			}
			log := &tcwLog{}
			p := tpwWorker(t, w, nil, log)
			tpwStart(t, p)
			tpwDone(t, w)
			tpwIdle(t, w)
			for _, model := range boundary.Models[:len(boundary.Models)-1] {
				tpwCount(t, w, model, 0)
			}
			tpwCount(t, w, boundary.Models[len(boundary.Models)-1], int64(len(rows)*len(rows[tweOwner()])))
			if len(tpwKinds(w.rec.Records())) < testkit.TopicUpgradeValueCount {
				t.Fatal("fixture did not require several batches")
			}
			if got := w.clock.Sleeps(); len(got) != 1 || got[0] != worker.DefaultTopicPassIdleInterval {
				t.Fatalf("productive loop added idle waits: %v", got)
			}
			lines := log.Lines()
			if len(lines) != 2 || !strings.Contains(lines[0], "kind=deletion class=started") || !strings.Contains(lines[1], "kind=deletion class=ended") {
				t.Fatalf("pass lifecycle log=%q", lines)
			}
			tpwCheck(t, w)
		})
	}
}

func TestTopicPasses_HoldPhasesAlternationAndPhaseEndDiscovery(t *testing.T) {
	w := tweNew(t)
	rows := tpwSeed(t, w, store.TopicVectorCap+testkit.TopicEmbedSingle)
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	tpwVectors(t, w, rows, a, true)
	tpwPhase(t, w, b, true)
	tpwVectors(t, w, rows, b, true)
	tpwPhase(t, w, a, false) // A is current again, but every value records B.
	var held atomic.Bool
	held.Store(true)
	log := &tcwLog{}
	p := tpwWorker(t, w, held.Load, log)
	start := len(w.rec.Records())
	if got := tpwRound(t, p); got.DidWork || len(w.rec.Records()) != start {
		t.Fatal("held round touched the store")
	}
	tpwStart(t, p)
	tpwIdle(t, w)
	if len(tpwKinds(w.rec.Records()[start:])) != 0 {
		t.Fatal("held loop ran a pass")
	}
	held.Store(false)
	w.clock.Advance(worker.DefaultTopicPassIdleInterval)
	testkit.WaitTopicCondition(t, "stale pass ends during Topic phase", func() (bool, string) { s := tpwState(t, w); return s.StaleVectorModel == "", fmt.Sprintf("%+v", s) })
	tpwIdle(t, w)
	for _, kind := range tpwKinds(w.rec.Records()[start:]) {
		if kind != store.TopicTxStalePass {
			t.Fatal("deletion ran before phase end")
		}
	}
	if len(tpwState(t, w).ModelList) == 0 {
		t.Fatal("deletion list cleared during Topic phase")
	}
	endStart := len(w.rec.Records())
	if ok, err := w.s.EndTopicReembedPhase(context.Background(), tpwState(t, w).PhaseNumber); err != nil || !ok {
		t.Fatalf("end=%t %v", ok, err)
	}
	w.clock.Advance(worker.DefaultTopicPassIdleInterval)
	tpwDone(t, w)
	tpwIdle(t, w)
	var end, first time.Time
	for _, r := range w.rec.Records()[endStart:] {
		if r.Committed && r.Kind == store.TopicTxPhaseEnd {
			end = r.SpacingEnd
		}
		if r.Committed && r.Kind == store.TopicTxVectorPass && first.IsZero() {
			first = r.Began
		}
	}
	if end.IsZero() || first.IsZero() || first.Before(end) || first.Sub(end) > worker.DefaultTopicPassIdleInterval {
		t.Fatalf("phase-end/discovery order end=%v first=%v", end, first)
	}
	tpwCount(t, w, a, 0)
	tpwCount(t, w, b, 0)
	tpwCheck(t, w)

	// Durable message-upgrade state independently suppresses both passes.
	tpwPhase(t, w, b, true)
	tpwPhase(t, w, a, false)
	if err := w.s.RecordTopicModelAtUpgradeStart(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(w.rec.Records())
	if tpwRound(t, p).DidWork || len(w.rec.Records()) != before {
		t.Fatal("message phase ran a pass")
	}
}

func TestTopicPasses_BothAlternateAndPreserveRecordedCurrentVectors(t *testing.T) {
	w := tweNew(t)
	rows := tpwSeed(t, w, store.TopicVectorCap+testkit.TopicEmbedSingle)
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	tpwVectors(t, w, rows, a, true)
	tpwPhase(t, w, b, true)
	tpwVectors(t, w, rows, b, true)
	tpwPhase(t, w, a, true)
	// Existing A vectors must be replaced by the real embed worker, not inserted twice.
	e := w.worker(t, w.gate, nil)
	for deadline := time.Now().Add(testkit.ProbeBackstopTimeout); ; {
		if time.Now().After(deadline) {
			t.Fatal("embedding did not finish before passes")
		}
		r := tweRound(t, e)
		if r.Inputs == 0 {
			break
		}
	}
	p := tpwWorker(t, w, nil, &tcwLog{})
	start := len(w.rec.Records())
	tpwDrain(t, w, p, false)
	kinds := tpwKinds(w.rec.Records()[start:])
	if len(kinds) < 2 || kinds[0] != store.TopicTxVectorPass || kinds[1] != store.TopicTxStalePass {
		t.Fatalf("both eligible order=%v", kinds)
	}
	tpwCount(t, w, a, int64(len(rows)*len(rows[tweOwner()])))
	tpwCount(t, w, b, 0)
	tpwCheck(t, w)
}

func TestTopicPasses_RestartResumesAndModelWritesDiscardProgress(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale=%t", stale), func(t *testing.T) {
			w := tweNew(t)
			rows := tpwSeed(t, w, store.TopicVectorCap+testkit.TopicEmbedSingle)
			a, b, c := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
			tpwVectors(t, w, rows, a, true)
			tpwPhase(t, w, b, true)
			tpwVectors(t, w, rows, b, true)
			if stale {
				tpwPhase(t, w, a, false)
			}
			p := tpwWorker(t, w, nil, &tcwLog{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w.clock.setHook(func(context.Context) {
				if len(tpwKinds(w.rec.Records())) != 0 {
					cancel()
				}
			})
			if err := p.Start(ctx); err != nil {
				t.Fatal(err)
			}
			testkit.WaitTopicCondition(t, "loop stopped after committed prefix", func() (bool, string) { return ctx.Err() != nil, "no committed pass prefix" })
			if err := p.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			w.clock.setHook(nil)
			before := tpwState(t, w)
			position := before.DeletionPassProgress
			if stale {
				position = before.StalePassProgress
			}
			if position == nil {
				t.Fatal("no durable prefix")
			}
			prior := w.rec.Records()
			at := w.clock.Now()
			if err := w.s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err := store.Open(w.dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close() })
			w.s = s
			w.rec = testkit.RecordTopicTx(t, s)
			w.clock.Advance(at.Sub(w.clock.Now()))
			s.SetClock(w.clock.Now)
			s.SetTopicSleep(w.clock.StoreSleep)
			if !reflect.DeepEqual(before, tpwState(t, w)) {
				t.Fatal("reopen lost progress")
			}
			p = tpwWorker(t, w, nil, &tcwLog{})
			next := tpwRound(t, p)
			after := tpwState(t, w)
			nextPosition := after.DeletionPassProgress
			if stale {
				nextPosition = after.StalePassProgress
			}
			if nextPosition == nil || *nextPosition <= *position || next.RowsCovered == 0 {
				t.Fatalf("restart revisited prefix before=%+v after=%+v batch=%+v", before, after, next)
			}
			// A model switch invalidates coverage. Add a new vector behind the
			// cursor, then require the reset pass to remove it before ending.
			prefix := map[string][]int64{tweOwner(): rows[tweOwner()][:testkit.TopicEmbedSingle]}
			if stale {
				// C records a new vector behind A's prior cursor. Returning to
				// listed B sets a different note and must revisit that prefix.
				tpwPhase(t, w, c, true)
				tpwVectors(t, w, prefix, c, true)
				tpwPhase(t, w, b, false)
			} else {
				tpwPhase(t, w, c, true)
			}
			reset := tpwState(t, w)
			if reset.DeletionPassProgress != nil || reset.StalePassProgress != nil {
				t.Fatal("model write kept progress")
			}
			if stale {
				tpwDrain(t, w, p, true)
				tpwCount(t, w, b, int64(len(rows)*len(rows[tweOwner()])-len(prefix[tweOwner()])))
				if ok, err := w.s.EndTopicReembedPhase(context.Background(), tpwState(t, w).PhaseNumber); err != nil || !ok {
					t.Fatal(err)
				}
			} else {
				// B is newly listed and its early vector must now be deleted.
				if !slices.Contains(reset.ModelList, b) {
					t.Fatal("new obsolete model absent")
				}
			}
			tpwDrain(t, w, p, false)
			tpwCount(t, w, a, 0)
			if !stale {
				tpwCount(t, w, b, 0)
			} else {
				tpwCount(t, w, c, 0)
			}
			tpwCheck(t, w)
			testkit.CheckTopicTxUntagged(t, append(prior, w.rec.Records()...))
		})
	}
}

func TestTopicPasses_EmbedWriteRacesAndCleanupShareSpacing(t *testing.T) {
	for _, passFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("pass first=%t", passFirst), func(t *testing.T) {
			w := tweNew(t)
			rows := tpwSeed(t, w, testkit.TopicEmbedSingle)
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			tpwVectors(t, w, rows, a, true)
			tpwPhase(t, w, b, true)
			tpwVectors(t, w, rows, b, true)
			tpwPhase(t, w, a, true)
			blocked := testkit.NewBlockingEmbedder(w.e.Embedder)
			defer blocked.Release()
			w.e.Embedder = blocked
			e := w.worker(t, embedgate.New(embedgate.Options{}), nil)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := e.Round(ctx); done <- err }()
			testkit.WaitTopicCondition(t, "embed call blocked", func() (bool, string) { return blocked.EmbedCalls() != 0, "no embed call" })
			p := tpwWorker(t, w, nil, &tcwLog{})
			if passFirst {
				tpwRound(t, p)
				tpwRound(t, p)
			} // deletion then stale
			blocked.Release()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("embed round did not finish")
			}
			// Cleanup removes an abandoned stage while both pass kinds and embed
			// outcomes have used the same durable spacing record.
			if err := tcwStageAdd(t, w.s, tweOwner(), testkit.TopicStoreKeys[1], testkit.TopicStoreValues(testkit.TopicEmbedSmallPopulation, testkit.TopicStoreValueMinSize)).Release(ctx); err != nil {
				t.Fatal(err)
			}
			cleanup, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{Store: w.s, Clock: w.clock})
			if err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(testkit.ProbeBackstopTimeout); len(tpwState(t, w).ModelList) != 0 || tpwState(t, w).StaleVectorModel != ""; {
				if time.Now().After(deadline) {
					t.Fatal("passes beside cleanup did not finish")
				}
				tpwRound(t, p)
				if _, err := cleanup.Step(ctx); err != nil {
					t.Fatal(err)
				}
			}
			for deadline := time.Now().Add(testkit.ProbeBackstopTimeout); ; {
				if time.Now().After(deadline) {
					t.Fatal("cleanup did not finish")
				}
				ran, err := cleanup.Step(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if !ran {
					break
				}
			}
			tpwCount(t, w, a, int64(len(rows)))
			tpwCount(t, w, b, 0)
			tpwCheck(t, w)
		})
	}
}

func TestTopicPasses_BusyRetryAlternatesFailuresAndFixedLogs(t *testing.T) {
	w := tweNew(t)
	rows := tpwSeed(t, w, testkit.TopicEmbedSingle)
	tpwVectors(t, w, rows, testkit.UpgradeFakeModelIDAlpha, true)
	tpwPhase(t, w, testkit.UpgradeFakeModelIDBeta, true)
	tpwVectors(t, w, rows, testkit.UpgradeFakeModelIDBeta, true)
	tpwPhase(t, w, testkit.UpgradeFakeModelIDAlpha, true)
	log := &tcwLog{}
	p := tpwWorker(t, w, nil, log)
	parent := t
	t.Run("busy lock", func(t *testing.T) {
		testkit.HoldStoreWriteLock(t, w.dir)
		tpwStart(parent, p)
		for attempt := range testkit.TopicUpgradeValueCount {
			if attempt != 0 {
				w.clock.Advance(worker.DefaultTopicPassIdleInterval)
			}
			testkit.WaitTopicCondition(t, "failed round waits before retry", func() (bool, string) {
				waits := w.clock.Sleeps()
				return len(waits) > attempt && w.clock.Sleeping() != 0, fmt.Sprint(waits)
			})
			if got := w.clock.Sleeps()[attempt]; got != worker.DefaultTopicPassIdleInterval {
				t.Fatalf("failed-round wait=%v", got)
			}
		}
		want := []string{"topic passes: kind=deletion class=batch_failed rows_covered=0 vectors_removed=0 records_cleared=0", "topic passes: kind=stale class=batch_failed rows_covered=0 vectors_removed=0 records_cleared=0"}
		if got := log.Lines(); !reflect.DeepEqual(got, want) {
			t.Fatalf("failure streak/alternation log=%q", got)
		}
	})
	w.clock.Advance(worker.DefaultTopicPassIdleInterval)
	tpwDone(t, w)
	tpwIdle(t, w)
	pattern := regexp.MustCompile(`^topic passes: kind=(deletion|stale|state) class=(started|ended|progress|state_read_failed|batch_failed) rows_covered=[0-9]+ vectors_removed=[0-9]+ records_cleared=[0-9]+$`)
	for _, line := range log.Lines() {
		if !pattern.MatchString(line) {
			t.Fatalf("non-count diagnostic %q", line)
		}
	}
	tpwCheck(t, w)
}

func TestTopicPasses_CleanupPurgesUnvisitedRowsBesideEmbedding(t *testing.T) {
	w := tweNew(t)
	count := store.TopicVectorCap + testkit.TopicEmbedSingle
	rows := tpwSeed(t, w, count)
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	tpwVectors(t, w, rows, a, true)
	tpwPhase(t, w, b, true)
	values := testkit.TopicStoreValues(count, testkit.TopicStoreValueMinSize)
	removed := testkit.TopicStoreOneListedDeferredValues
	out, err := w.s.RemoveTopicValues(context.Background(), store.TopicRemoveRequest{Owner: tweOtherOwner(), FoldedKey: testkit.TopicStoreKeys[0].Folded, Values: values[len(values)-removed:]})
	if err != nil || out.RowsDeleted {
		t.Fatalf("deferred remove=%+v %v", out, err)
	}
	blocked := testkit.NewBlockingEmbedder(w.e.Embedder)
	defer blocked.Release()
	w.e.Embedder = blocked
	e := w.worker(t, w.gate, nil)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := e.Round(ctx); done <- err }()
	testkit.WaitTopicCondition(t, "embed paused before concurrent pass and cleanup", func() (bool, string) { return blocked.EmbedCalls() != 0, "no call" })
	p := tpwWorker(t, w, nil, &tcwLog{})
	tpwRound(t, p)
	position := tpwState(t, w).DeletionPassProgress
	if position == nil || *position >= rows[tweOtherOwner()][len(rows[tweOtherOwner()])-removed] {
		t.Fatal("pass already reached cleanup's rows")
	}
	cleanup, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{Store: w.s, Clock: w.clock})
	if err != nil {
		t.Fatal(err)
	}
	if ran, err := cleanup.Step(ctx); err != nil || !ran {
		t.Fatalf("cleanup did not purge unvisited work: %t %v", ran, err)
	}
	blocked.Release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("embedding did not finish")
	}
	for deadline := time.Now().Add(testkit.ProbeBackstopTimeout); ; {
		if time.Now().After(deadline) {
			t.Fatal("concurrent pass/embedding/cleanup did not finish")
		}
		tpwRound(t, p)
		if _, err := cleanup.Step(ctx); err != nil {
			t.Fatal(err)
		}
		emb := tweRound(t, e)
		if len(tpwState(t, w).ModelList) == 0 && emb.Inputs == 0 {
			break
		}
	}
	tpwCount(t, w, a, 0)
	tpwCount(t, w, b, int64(len(rows)*count-removed))
	tpwCheck(t, w)
}

func TestTopicPasses_StateFailureDedupAndCancellation(t *testing.T) {
	if p, err := worker.NewTopicPasses(worker.TopicPassesOptions{}); p != nil || err == nil {
		t.Fatal("nil store accepted")
	}
	w := tweNew(t)
	log := &tcwLog{}
	p := tpwWorker(t, w, nil, log)
	if err := w.s.Close(); err != nil {
		t.Fatal(err)
	}
	for range testkit.TopicUpgradeValueCount {
		if _, err := p.Round(context.Background()); err == nil {
			t.Fatal("closed store succeeded")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Round(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
	want := []string{"topic passes: kind=state class=state_read_failed rows_covered=0 vectors_removed=0 records_cleared=0"}
	if !reflect.DeepEqual(log.Lines(), want) {
		t.Fatalf("state failure log=%q", log.Lines())
	}
}

func TestTopicPasses_HoldRecheckedAfterSelectionAndBeforeClosedStore(t *testing.T) {
	w := tweNew(t)
	rows := tpwSeed(t, w, testkit.TopicEmbedSingle)
	tpwVectors(t, w, rows, testkit.UpgradeFakeModelIDAlpha, true)
	tpwPhase(t, w, testkit.UpgradeFakeModelIDBeta, true)
	var calls int
	p := tpwWorker(t, w, func() bool { calls++; return calls > 1 }, &tcwLog{})
	before := tpwState(t, w)
	records := len(w.rec.Records())
	if tpwRound(t, p).DidWork || calls != 2 || len(w.rec.Records()) != records || !reflect.DeepEqual(before, tpwState(t, w)) {
		t.Fatal("selection did not recheck hold before its batch")
	}
	if err := w.s.Close(); err != nil {
		t.Fatal(err)
	}
	if b, err := p.Round(context.Background()); err != nil || b.DidWork {
		t.Fatalf("held worker accessed closed store: %+v %v", b, err)
	}
}

func TestTopicPasses_ProgressLogCadenceAndCommittedCounts(t *testing.T) {
	w := tweNew(t)
	count := store.TopicVectorCap * testkit.TopicPassGuardRows
	rows := tpwSeed(t, w, count)
	tpwVectors(t, w, rows, testkit.UpgradeFakeModelIDAlpha, true)
	tpwPhase(t, w, testkit.UpgradeFakeModelIDBeta, true)
	log := &tcwLog{}
	p := tpwWorker(t, w, nil, log)
	first := tpwRound(t, p)
	if len(log.Lines()) != 1 {
		t.Fatal("missing start line")
	}
	second := tpwRound(t, p)
	if len(log.Lines()) != 1 {
		t.Fatal("progress logged before its interval")
	}
	w.clock.Advance(worker.TopicPassLogInterval)
	third := tpwRound(t, p)
	want := fmt.Sprintf("topic passes: kind=deletion class=progress rows_covered=%d vectors_removed=%d records_cleared=%d", first.RowsCovered+second.RowsCovered+third.RowsCovered, first.VectorsRemoved+second.VectorsRemoved+third.VectorsRemoved, first.RecordsCleared+second.RecordsCleared+third.RecordsCleared)
	if got := log.Lines(); len(got) != 2 || got[1] != want {
		t.Fatalf("progress log=%q want %q", got, want)
	}
	tpwDrain(t, w, p, false)
	total := int64(len(rows) * count)
	want = fmt.Sprintf("topic passes: kind=deletion class=ended rows_covered=%d vectors_removed=%d records_cleared=%d", total, total, total)
	if got := log.Lines(); len(got) != 3 || got[2] != want {
		t.Fatalf("completion counters=%q want %q", got, want)
	}
	tpwCheck(t, w)
}

func TestTopicPasses_StopIdleAndInFlightNoPostStopBatch(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		t.Run(fmt.Sprintf("in flight=%t", inFlight), func(t *testing.T) {
			w := tweNew(t)
			log := &tcwLog{}
			p := tpwWorker(t, w, nil, log)
			if err := p.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var releaseOnce sync.Once
			if inFlight {
				rows := tpwSeed(t, w, store.TopicVectorCap+testkit.TopicEmbedSingle)
				tpwVectors(t, w, rows, testkit.UpgradeFakeModelIDAlpha, true)
				tpwPhase(t, w, testkit.UpgradeFakeModelIDBeta, true)
				w.clock.setHook(func(context.Context) { once.Do(func() { close(entered); <-release }) })
			}
			tpwStart(t, p)
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			if err := p.Start(context.Background()); err == nil {
				t.Fatal("duplicate Start accepted")
			}
			if inFlight {
				select {
				case <-entered:
				case <-time.After(testkit.ProbeBackstopTimeout):
					t.Fatal("batch never entered spacing")
				}
			} else {
				tpwIdle(t, w)
			}
			if inFlight {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if err := p.Stop(ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("bounded Stop=%v", err)
				}
				releaseOnce.Do(func() { close(release) })
			}
			if err := p.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			before := w.rec.Records()
			w.clock.Advance(worker.DefaultTopicPassIdleInterval)
			if !reflect.DeepEqual(before, w.rec.Records()) {
				t.Fatal("work survived successful Stop")
			}
			for _, line := range log.Lines() {
				if strings.Contains(line, "failed") {
					t.Fatalf("cancel logged failure: %q", line)
				}
			}
			tpwCheck(t, w)
		})
	}
}

func TestTopicPasses_PartialZeroCoveredRowsContinuesWithoutIdle(t *testing.T) {
	w := tweNew(t)
	rows := map[string][]int64{tweOwner(): w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst}).ValueNumbers}
	models := testkit.TopicPassRetainedModels()
	for _, model := range models {
		if err := w.s.RecordTopicModelAtNormalStart(context.Background(), model); err != nil {
			t.Fatal(err)
		}
		tpwVectors(t, w, rows, model, true)
	}
	log := &tcwLog{}
	p := tpwWorker(t, w, nil, log)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	w.clock.setHook(func(ctx context.Context) {
		if len(tpwKinds(w.rec.Records())) == 1 {
			once.Do(func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	})
	tpwStart(t, p)
	select {
	case <-entered:
	case <-time.After(testkit.ProbeBackstopTimeout):
		t.Fatal("partial work did not immediately attempt its next batch")
	}
	if tpwState(t, w).DeletionPassProgress != nil {
		t.Fatal("partial first row advanced progress")
	}
	if waits := w.clock.Sleeps(); len(waits) != 0 {
		t.Fatalf("partial work idled: %v", waits)
	}
	releaseOnce.Do(func() { close(release) })
	tpwDone(t, w)
	tpwIdle(t, w)
	if waits := w.clock.Sleeps(); len(waits) != 1 {
		t.Fatalf("partial work idled: %v", waits)
	}
	for _, model := range models[:len(models)-1] {
		tpwCount(t, w, model, 0)
	}
	tpwCount(t, w, models[len(models)-1], int64(len(rows)))
	tpwCheck(t, w)
}
