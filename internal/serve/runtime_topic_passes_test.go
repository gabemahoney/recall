package serve_test

// Scope: Runtime ownership of vector passes, after routing (or with semantic
// search off), on every served startup and before store close. Loop timing,
// pass effects and restart/discard rules live in worker/store tests. These tests
// use t.Setenv for hermetic in-process runtimes and therefore stay serial.

import (
	"context"
	"fmt"
	"reflect"
	"slices"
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

func rtpSeed(t *testing.T, s *store.Store, both bool) {
	t.Helper()
	ctx := context.Background()
	owner := testkit.JSONLPosterID(testkit.JSONLBotOne)
	rows, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: []byte(testkit.TopicAddValueFirst)}}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: a, ValueNumbers: rows.ValueNumbers, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtNormalStart(ctx, b); err != nil {
		t.Fatal(err)
	}
	if both {
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: b, ValueNumbers: rows.ValueNumbers, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}); err != nil {
			t.Fatal(err)
		}
		if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
}

func rtpState(t *testing.T, s *store.Store) store.TopicEmbeddingState {
	t.Helper()
	state, err := s.ReadTopicEmbeddingState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func rtpPasses(rec []store.TopicTxStats) []store.TopicTxStats {
	var out []store.TopicTxStats
	for _, r := range rec {
		if r.Committed && (r.Kind == store.TopicTxVectorPass || r.Kind == store.TopicTxStalePass) {
			out = append(out, r)
		}
	}
	return out
}

func rtpDone(t *testing.T, s *store.Store) {
	t.Helper()
	testkit.WaitTopicCondition(t, "Runtime vector passes finished", func() (bool, string) {
		state := rtpState(t, s)
		return len(state.ModelList) == 0 && state.StaleVectorModel == "", fmt.Sprintf("%+v", state)
	})
}

func TestRuntimeTopicPasses_NormalAndCancelReconcileBeforeFirstBatch(t *testing.T) {
	for _, kind := range []startup.DecisionKind{startup.KindNormalStartup, startup.KindCancelUpgrade} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
			rt, sink, ctx := testkit.OpenTopicRuntime(t, t.TempDir(), serve.WithWorkerStopTimeout(waitBudget))
			rec := testkit.RecordTopicTx(t, rt.Store)
			rtpSeed(t, rt.Store, false)
			model := testkit.UpgradeFakeModelIDGamma
			if kind == startup.KindCancelUpgrade {
				model = testkit.UpgradeFakeModelIDAlpha
				if err := rt.Store.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
					t.Fatal(err)
				}
			}
			ct, err := testkit.NewFakeConceptTable()
			if err != nil {
				t.Fatal(err)
			}
			rt.Embedder, err = testkit.NewUpgradeFakeEmbedder(model, ct)
			if err != nil {
				t.Fatal(err)
			}
			if err := rt.Store.SetActiveModelID(ctx, model); err != nil {
				t.Fatal(err)
			}
			start := len(rec.Records())
			if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: kind, ConfigModelID: model}, sink); err != nil {
				t.Fatal(err)
			}
			rtpDone(t, rt.Store)
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			stateAt, first := -1, -1
			seenStale := false
			for i, r := range rec.Records()[start:] {
				if r.Kind == store.TopicTxEmbeddingState && r.Committed && stateAt < 0 {
					stateAt = i
				}
				if len(rtpPasses([]store.TopicTxStats{r})) != 0 {
					if first < 0 {
						first = i
					}
					seenStale = seenStale || r.Kind == store.TopicTxStalePass
				}
			}
			if stateAt < 0 || first <= stateAt {
				t.Fatalf("reconciliation=%d first pass=%d", stateAt, first)
			}
			if kind == startup.KindCancelUpgrade && !seenStale {
				t.Fatal("cancel did not run stale pass")
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestRuntimeTopicPasses_NoEmbedderAndUpgradeResumeHold(t *testing.T) {
	for _, kind := range []startup.DecisionKind{startup.KindNormalStartup, startup.KindUpgrade, startup.KindResumeUpgrade} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
			dir := t.TempDir()
			testkit.SeedTopicBackgroundWork(t, dir)
			rt, sink, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
			if rt.Embedder != nil {
				t.Fatal("expected no embedder")
			}
			rec := testkit.RecordTopicTx(t, rt.Store)
			rtpSeed(t, rt.Store, true)
			before := rtpState(t, rt.Store)
			start := len(rec.Records())
			if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: kind, ConfigModelID: before.CurrentModel}, sink); err != nil {
				t.Fatal(err)
			}
			if kind != startup.KindNormalStartup {
				// The sweep proves background startup ran while the held passes
				// remain outstanding, without a timing-only negative window.
				rtcWaitNoStaging(t, dir)
				deadline := time.Now().Add(rtcWindow)
				testkit.WaitTopicCondition(t, "pass batches stay held after background startup", func() (bool, string) {
					if got := rtpPasses(rec.Records()[start:]); len(got) != 0 {
						t.Fatalf("held passes=%+v", got)
					}
					return !time.Now().Before(deadline), "observing held pass state"
				})
				if got := rtpState(t, rt.Store); !reflect.DeepEqual(got, before) {
					t.Fatalf("held state changed: %+v", got)
				}
				rt.ReleaseTopicUpgradeHold()
			}
			rtpDone(t, rt.Store)
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			if len(rtpPasses(rec.Records()[start:])) == 0 {
				t.Fatal("no pass without embedder")
			}
			for _, r := range rec.Records()[start:] {
				if r.Kind == store.TopicTxEmbeddingState {
					t.Fatal("no-embedder runtime reconciled")
				}
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestRuntimeTopicPasses_OpenAloneDoesNotStartPasses(t *testing.T) {
	path, err := testkit.EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, path)
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	recSeed := testkit.RecordTopicTx(t, s)
	rtpSeed(t, s, true)
	if err := s.SetActiveModelID(context.Background(), fake.ModelID); err != nil {
		t.Fatal(err)
	}
	if err := s.EnqueuePending(context.Background(), store.PendingWork{Kind: coretype.PendingChunk, PayloadJSON: "not a payload"}); err != nil {
		t.Fatal(err)
	}
	before := rtpState(t, s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	rt, sink, _ := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
	rec := testkit.RecordTopicTx(t, rt.Store)
	testkit.WaitTopicCondition(t, "unrelated Runtime worker ran", func() (bool, string) {
		return hasLine(sink.String(), "recall chunk worker: row ", ": malformed payload, marked failed"), sink.String()
	})
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if len(rtpPasses(rec.Records())) != 0 {
		t.Fatal("OpenRuntime alone ran a pass")
	}
	after, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), dir)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("OpenRuntime changed pass state: %+v %v", after, err)
	}
	testkit.CheckTopicTxUntagged(t, append(recSeed.Records(), rec.Records()...))
}

func TestRuntimeTopicPasses_CloseJoinsBeforeStoreClose(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint("semantic search ", enabled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, ctx := testkit.NewTopicRuntime(t, t.TempDir(), func(rt *serve.Runtime) {
					serve.WithSemanticSearch(enabled)(rt)
					serve.SetWorkerStopTimeout(rt, waitBudget)
				})
				sink := &lockedBuffer{}
				rtpSeed(t, rt.Store, true)
				synctest.Wait()
				var mu sync.Mutex
				var records []store.TopicTxStats
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				var releaseOnce sync.Once
				t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
				rt.Store.SetTopicTxObserver(func(r store.TopicTxStats) {
					mu.Lock()
					records = append(records, r)
					mu.Unlock()
					if len(rtpPasses([]store.TopicTxStats{r})) != 0 {
						once.Do(func() { close(entered); <-release })
					}
				})
				if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, sink); err != nil {
					t.Fatal(err)
				}
				select {
				case <-entered:
				case <-time.After(waitBudget):
					t.Fatal("no pass entered")
				}
				db := rt.Store.DB()
				closed := make(chan error, 1)
				go func() { closed <- rt.Close() }()
				synctest.Wait()
				select {
				case err := <-closed:
					t.Fatalf("Close returned with pass observer held: %v", err)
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
						t.Fatal(err)
					}
				case <-time.After(waitBudget):
					t.Fatal("Close did not join passes")
				}
				mu.Lock()
				before := slices.Clone(records)
				mu.Unlock()
				if err := rt.Close(); err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				defer mu.Unlock()
				if !reflect.DeepEqual(before, records) {
					t.Fatal("pass transaction after Close returned")
				}
				if strings.Contains(sink.String(), "class=state_read_failed") || strings.Contains(sink.String(), "class=batch_failed") {
					t.Fatalf("store closed under pass worker: %s", sink.String())
				}
				testkit.CheckTopicTxUntagged(t, records)
			})
		})
	}
}
