package serve_test

// Scope: the Runtime's Topic background start: StartTopicBackground and ReleaseTopicUpgradeHold in
// runtime.go. In process, over a state directory seeded with work for the
// loop (testkit.SeedTopicBackgroundWork), on the wall clock.
//
// Covered, each case naming what it proves:
//   - the method runs the sweep and the clean-up loop in a serve with no
//     embedder resolved (every serve, with or without an
//     embedder), the sweep's fixed-text line reaching the log sink behind the
//     serve prefix;
//   - OpenRuntime alone starts neither (they start only when the
//     method is called, after routing): after a signal that the runtime's
//     other workers ran, the expired lease and the clean-up are untouched and
//     no Topic transaction was recorded;
//   - Close stops the loop before the store closes (stopped as a
//     runtime worker): a batch in flight when Close is called is let finish,
//     and the log sink shows no failure line from a store closed under it;
//   - the routing decision decides the upgrade hold: an upgrade
//     or resume decision holds clean-up batches, not the sweep, until
//     ReleaseTopicUpgradeHold, and a normal, first-run or cancelled-upgrade
//     decision does not hold them;
//   - a runtime with no open store is refused, and releasing the hold is
//     harmless on a runtime that never held, on none, and twice.
//
// Not here: the hold mechanism, the loop's schedule, its pauses and its
// failure log (internal/worker topic_cleanup_test.go), the batches
// (internal/store), serve.go's wiring and the release after a successful
// upgrade (test/acceptance). The negative checks (nothing ran before the
// method, no batch while held) observe for a bounded window of polls, since a
// thing that did not happen has no signal; the positive checks beside them
// show the same state does run the moment it may. The tests call t.Setenv, so
// they do not run in parallel.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// rtcUnknownTier names no embedder tier, so no embedder resolves.
	rtcUnknownTier = "none"
	// rtcWindow is how long a negative check observes: several batch spacings,
	// far longer than a loop that may run takes to run its first batch.
	rtcWindow = 3 * store.TopicBatchSpacing
	// rtcPoll is how often a window re-reads what it watches.
	rtcPoll = 10 * time.Millisecond
	// The sweep's line in the log sink, behind serve's prefix, around the count.
	rtcSweepPrefix = "recall serve: topic clean-up: abandoned "
	rtcSweepSuffix = " expired lease(s)"
	// rtcFailure is the text every failure line of the worker holds.
	rtcFailure = "failed, retrying"
)

// rtcOpen opens a runtime over dir with both sidecar endpoints closed, a log
// sink and a cancellable runtime context, and closes it at cleanup.
func rtcOpen(t *testing.T, dir string, opts ...serve.RuntimeOption) (*serve.Runtime, *lockedBuffer, context.Context) {
	t.Helper()
	testkit.SetClosedSidecarEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	sink := &lockedBuffer{}
	rt, err := serve.OpenRuntime(ctx, dir, sink, opts...)
	if err != nil {
		t.Fatalf("OpenRuntime: %v", err)
	}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	return rt, sink, ctx
}

func rtcStart(t *testing.T, rt *serve.Runtime, ctx context.Context, kind startup.DecisionKind, sink *lockedBuffer) {
	t.Helper()
	// These fixtures call the post-routing method directly. Reproduce routing's
	// durable active-model precondition whenever an embedder resolved.
	if rt.Embedder != nil {
		if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: kind, ConfigModelID: fake.ModelID}, sink); err != nil {
		t.Fatalf("StartTopicBackground: %v", err)
	}
}

// rtcWaitNoStaging waits until the sweep has abandoned the expired lease's stage.
func rtcWaitNoStaging(t *testing.T, dir string) {
	t.Helper()
	testkit.WaitTopicCondition(t, "no stage staging", func() (bool, string) {
		for _, st := range testkit.TopicStageStates(t, dir) {
			if st.State == store.TopicStageStaging {
				return false, "a stage staging"
			}
		}
		return true, ""
	})
}

// rtcBatches is how many clean-up batches rec holds committed.
func rtcBatches(rec *testkit.TopicTxRecorder) int {
	n := 0
	for _, r := range rec.Records() {
		if (r.Kind == store.TopicTxCleanup || r.Kind == store.TopicTxChunkDeletion || r.Kind == store.TopicTxCompaction) && r.Committed && !r.EarlyAttempt {
			n++
		}
	}
	return n
}

// rtcNoBatchFor polls for rtcWindow and fails if a clean-up batch commits.
func rtcNoBatchFor(t *testing.T, rec *testkit.TopicTxRecorder, what string) {
	t.Helper()
	for deadline := time.Now().Add(rtcWindow); time.Now().Before(deadline); time.Sleep(rtcPoll) {
		if n := rtcBatches(rec); n != 0 {
			t.Fatalf("%d clean-up batches committed %s", n, what)
		}
	}
}

// TestRuntimeTopicBackground_RunsInAServeWithNoEmbedder: with no embedder
// resolved, the method still runs the sweep (the expired lease's stage is
// abandoned, one line in the sink behind the serve prefix) and the clean-up
// (everything outstanding is gone and the state is consistent).
func TestRuntimeTopicBackground_RunsInAServeWithNoEmbedder(t *testing.T) {
	dir := t.TempDir()
	testkit.SeedTopicBackgroundWork(t, dir)
	t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
	rt, sink, ctx := rtcOpen(t, dir)
	if rt.Embedder != nil {
		t.Fatal("premise: no embedder resolved")
	}
	rec := testkit.RecordTopicTx(t, rt.Store)

	rtcStart(t, rt, ctx, startup.KindNormalStartup, sink)
	if model := testkit.TopicCurrentModel(t, dir); model != "" {
		t.Fatalf("runtime without an embedder recorded Topic model %q", model)
	}
	for _, tx := range rec.Records() {
		if tx.Kind == store.TopicTxEmbeddingState {
			t.Fatal("runtime without an embedder reconciled Topic state")
		}
	}

	rtcWaitNoStaging(t, dir)
	testkit.WaitTopicCleanupDone(t, dir)
	testkit.WaitTopicCondition(t, "the sweep's line in the sink", func() (bool, string) {
		return hasLine(sink.String(), rtcSweepPrefix+"1", rtcSweepSuffix), sink.String()
	})
	if rtcBatches(rec) == 0 {
		t.Error("no clean-up batch was recorded")
	}
	testkit.CheckTopicConsistency(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// TestRuntimeTopicBackground_OpenRuntimeAloneStartsNothing: a runtime opened
// and closed without the method leaves the expired lease and the clean-up
// untouched and records no Topic transaction, observed after the runtime's
// chunk worker has run (so the runtime's start-up work was under way).
func TestRuntimeTopicBackground_OpenRuntimeAloneStartsNothing(t *testing.T) {
	path, err := testkit.EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatalf("EnsureFakeConceptTablePath: %v", err)
	}
	dir := t.TempDir()
	testkit.SeedTopicBackgroundWork(t, dir)
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	rteSeed(t, s)
	if err := s.SetActiveModelID(context.Background(), fake.ModelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	if err := s.EnqueuePending(context.Background(), store.PendingWork{Kind: coretype.PendingChunk, PayloadJSON: "not a payload"}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, path)

	rt, sink, _ := rtcOpen(t, dir)
	rec := testkit.RecordTopicTx(t, rt.Store)
	testkit.WaitTopicCondition(t, "the chunk worker's line", func() (bool, string) {
		return hasLine(sink.String(), "recall chunk worker: row ", ": malformed payload, marked failed"), sink.String()
	})

	rtcNoBatchFor(t, rec, "from OpenRuntime alone")
	if counts := testkit.TopicEmbeddingCounts(t, dir); counts.Pending != 1 {
		t.Fatalf("OpenRuntime alone drained live values: %+v", counts)
	}
	if recs := rec.Records(); len(recs) != 0 {
		t.Errorf("%d Topic transactions recorded from OpenRuntime alone, want none", len(recs))
	}
	state, err := rt.Store.ReadTopicEmbeddingState(context.Background())
	if err != nil || state.CurrentModel != "" {
		t.Fatalf("OpenRuntime reconciled Topic state: %+v, %v", state, err)
	}
	staging := false
	for _, st := range testkit.TopicStageStates(t, dir) {
		staging = staging || st.State == store.TopicStageStaging
	}
	if _, outstanding := testkit.TopicCleanupOutstanding(t, dir); !staging || !outstanding {
		t.Errorf("the expired lease's stage staging: %v, clean-up outstanding: %v; want both left untouched", staging, outstanding)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if recs := rec.Records(); len(recs) != 0 {
		t.Errorf("%d Topic transactions recorded by Close, want none", len(recs))
	}
}

// TestRuntimeTopicBackground_CloseLetsTheInFlightWorkEndBeforeTheStoreCloses:
// with the loop held inside its first committed transaction, Close does not
// return until it is let go; the loop then stops without touching the closed
// store, so the sink shows none of the worker's failure lines.
func TestRuntimeTopicBackground_CloseLetsTheInFlightWorkEndBeforeTheStoreCloses(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint("semantic search ", enabled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				testkit.SeedTopicBackgroundWork(t, dir)
				rt, ctx := testkit.NewTopicRuntime(t, dir, func(rt *serve.Runtime) {
					serve.WithSemanticSearch(enabled)(rt)
					serve.SetWorkerStopTimeout(rt, waitBudget)
				})
				sink := &lockedBuffer{}

				synctest.Wait()
				var mu sync.Mutex
				var recs []store.TopicTxStats
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				rt.Store.SetTopicTxObserver(func(r store.TopicTxStats) {
					mu.Lock()
					recs = append(recs, r)
					mu.Unlock()
					if (r.Kind == store.TopicTxCleanup || r.Kind == store.TopicTxChunkDeletion || r.Kind == store.TopicTxCompaction) && r.Committed && !r.EarlyAttempt {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
				})
				var releaseOnce sync.Once
				t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

				rtcStart(t, rt, ctx, startup.KindNormalStartup, sink)
				select {
				case <-entered:
				case <-time.After(waitBudget):
					t.Fatal("the loop committed no transaction")
				}
				db := rt.Store.DB()
				closed := make(chan error, 1)
				go func() { closed <- rt.Close() }()
				synctest.Wait()
				select {
				case err := <-closed:
					t.Fatalf("Close returned %v while a transaction of the loop was in flight", err)
				default:
				}
				// DB.Close can itself wait for a connection: a blocked Close
				// alone does not prove the worker was joined first.
				probeCtx, cancel := context.WithTimeout(t.Context(), waitBudget)
				if err := db.PingContext(probeCtx); err != nil {
					t.Errorf("store closed before the held worker joined: %v", err)
				}
				cancel()
				releaseOnce.Do(func() { close(release) })
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("Close: %v", err)
					}
				case <-time.After(waitBudget):
					t.Fatal("Close did not return once the loop was let go")
				}

				if strings.Contains(sink.String(), rtcFailure) {
					t.Errorf("the log sink shows a worker failure after Close:\n%s", sink.String())
				}
				mu.Lock()
				defer mu.Unlock()
				testkit.CheckTopicTxUntagged(t, recs)
			})
		})
	}
}

// TestRuntimeTopicBackground_TheRoutingDecisionDecidesTheUpgradeHold: an
// upgrade or resume decision holds clean-up batches but not the sweep until
// ReleaseTopicUpgradeHold, after which clean-up completes; a normal, first-run
// or cancelled-upgrade decision does not hold them, and clean-up completes
// unaided.
func TestRuntimeTopicBackground_TheRoutingDecisionDecidesTheUpgradeHold(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind startup.DecisionKind
		held bool
	}{
		{"an upgrade", startup.KindUpgrade, true},
		{"a resumed upgrade", startup.KindResumeUpgrade, true},
		{"a normal start", startup.KindNormalStartup, false},
		{"a first run", startup.KindFirstRunInit, false},
		{"a cancelled upgrade", startup.KindCancelUpgrade, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			testkit.SeedTopicBackgroundWork(t, dir)
			rt, sink, ctx := rtcOpen(t, dir)
			rec := testkit.RecordTopicTx(t, rt.Store)

			rtcStart(t, rt, ctx, tc.kind, sink)
			if tc.held {
				rtcWaitNoStaging(t, dir) // the sweep is not held
				rtcNoBatchFor(t, rec, "while the upgrade hold was set")
				if _, outstanding := testkit.TopicCleanupOutstanding(t, dir); !outstanding {
					t.Fatal("nothing outstanding while held")
				}
				rt.ReleaseTopicUpgradeHold()
			}
			testkit.WaitTopicCleanupDone(t, dir)
			if rtcBatches(rec) == 0 {
				t.Error("no clean-up batch was recorded")
			}
			rt.ReleaseTopicUpgradeHold() // harmless a second time, and when never held
			testkit.CheckTopicConsistency(t, dir)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestRuntimeTopicBackground_ARuntimeWithNoStoreIsRefusedAndReleaseIsHarmless:
// the method refuses a nil runtime and one with no open store; releasing the
// hold on a nil runtime does nothing.
func TestRuntimeTopicBackground_ARuntimeWithNoStoreIsRefusedAndReleaseIsHarmless(t *testing.T) {
	ctx := context.Background()
	for name, rt := range map[string]*serve.Runtime{"a nil runtime": nil, "a runtime with no store": {}} {
		if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, nil); err == nil {
			t.Errorf("%s: StartTopicBackground succeeded, want an error", name)
		}
		rt.ReleaseTopicUpgradeHold()
	}
}
