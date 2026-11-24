package serve_test

// Runtime owns Topic embedding, starts
// after reconciliation on its resolved embedder and gate, and joins on Close.

import (
	"context"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func rteSeed(t *testing.T, s *store.Store) {
	t.Helper()
	_, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: testkit.JSONLPosterID(testkit.JSONLBotOne), Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: []byte(testkit.TopicAddValueFirst)}}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeTopicEmbedOwnership(t *testing.T) {
	for _, resolved := range []bool{false, true} {
		t.Run(fmt.Sprint(resolved), func(t *testing.T) {
			testkit.SetClosedSidecarEnv(t)
			t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
			dir := t.TempDir()
			testkit.SeedTopicBackgroundWork(t, dir)
			var backend *testkit.FakeTEIServer
			if resolved {
				backend = testkit.StartFakeTEIServer(t)
				t.Setenv(config.EmbedderEnvVar, config.EmbedderTierTEI)
				t.Setenv(config.TEIEndpointEnvVar, backend.URL)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sink := &lockedBuffer{}
			rt, err := serve.OpenRuntime(ctx, dir, sink)
			if err != nil {
				t.Fatal(err)
			}
			serve.SetWorkerStopTimeout(rt, waitBudget)
			t.Cleanup(func() {
				if err := rt.Close(); err != nil {
					t.Error(err)
				}
			})
			if resolved && rt.Embedder == nil {
				t.Fatal("loopback embedder did not resolve")
			}

			rteSeed(t, rt.Store)
			rec := testkit.RecordTopicTx(t, rt.Store)
			if resolved {
				if err := rt.Store.SetActiveModelID(ctx, backend.ModelID()); err != nil {
					t.Fatal(err)
				}
			}
			if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, sink); err != nil {
				t.Fatal(err)
			}
			if resolved {
				testkit.WaitTopicEmbedded(t, dir)
				testkit.WaitTopicCondition(t, "committed worker record", func() (bool, string) {
					for _, r := range rec.Records() {
						if r.Kind == store.TopicTxWorker && r.Committed {
							return true, ""
						}
					}
					return false, "no worker record"
				})
				modelAt, workerAt := -1, -1
				for i, r := range rec.Records() {
					if r.Kind == store.TopicTxEmbeddingState && r.Committed {
						modelAt = i
					}
					if r.Kind == store.TopicTxWorker && r.Committed && workerAt < 0 {
						workerAt = i
					}
				}
				if modelAt < 0 || workerAt <= modelAt {
					t.Fatalf("model=%d first worker=%d", modelAt, workerAt)
				}
				if len(backend.EmbedRequestLog()) == 0 {
					t.Fatal("resolved loopback embedder received no Topic values")
				}
				for _, r := range backend.EmbedRequestLog() {
					if r.Truncate != testkit.TEITruncateFalse {
						t.Fatal("runtime omitted no-truncation")
					}
				}
				gate := testkit.ReadGateRecord(t, rt.EmbedGate())
				if len(gate.Batches) == 0 {
					t.Fatal("runtime gate has no Topic batch")
				}
				for _, b := range gate.Batches {
					if b.Kind != embedgate.KindTopicWork || b.Completed.IsZero() {
						t.Fatalf("runtime gate batch=%+v", b)
					}
				}
				testkit.CheckGate(t, gate, testkit.GateTopicChecks...)
			} else {
				// Sweep's synchronous log is an ordering signal that startup ran.
				rtcWaitNoStaging(t, dir)
				testkit.WaitTopicCleanupDone(t, dir)
				if got := testkit.TopicEmbeddingCounts(t, dir); got.Pending != 1 {
					t.Fatalf("no embedder pending=%+v", got)
				}
				if state := testkit.TopicEmbeddingSnapshot(t, dir); state.CurrentModel != "" {
					t.Fatal("no embedder changed model")
				}
				for _, r := range rec.Records() {
					if r.Kind == store.TopicTxWorker || r.Kind == store.TopicTxWorkerSelection {
						t.Fatal("no-embedder runtime started embedding")
					}
				}
			}
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			count := len(rec.Records())
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			testkit.TopicEmbeddingCounts(t, dir)
			if len(rec.Records()) != count {
				t.Fatal("Topic transaction after Close")
			}
		})
	}
}

func TestRuntimeTopicEmbedCloseCancelsBeforeStoreClose(t *testing.T) {
	t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
	rt, sink, ctx := testkit.OpenTopicRuntime(t, t.TempDir(), serve.WithWorkerStopTimeout(waitBudget))
	rteSeed(t, rt.Store)
	inner := testkit.TopicSemanticEmbedder(t)
	blocked := testkit.NewBlockingEmbedder(inner)
	defer blocked.Release()
	rt.Embedder = blocked
	if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatal(err)
	}
	rec := testkit.RecordTopicTx(t, rt.Store)
	if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, sink); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicCondition(t, "runtime embed call held", func() (bool, string) { return blocked.EmbedCalls() == 1, "no Topic embed" })
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	for _, r := range rec.Records() {
		if r.Kind == store.TopicTxWorker && r.Committed {
			t.Fatal("canceled runtime embed wrote outcome")
		}
	}
	for _, b := range testkit.ReadGateRecord(t, rt.EmbedGate()).Batches {
		if b.Completed.IsZero() {
			t.Fatal("Close left gate admission open")
		}
	}
}

func TestRuntimeTopicReembedPhaseOwnershipAndClose(t *testing.T) {
	for _, mode := range []string{"resolved", "no embedder", "close during phase"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
			dir := t.TempDir()
			rt, sink, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
			testkit.SeedTopicModelData(t, rt.Store)
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			if err := rt.Store.RecordTopicModelAtNormalStart(ctx, a); err != nil {
				t.Fatal(err)
			}
			if err := rt.Store.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
				t.Fatal(err)
			}
			if _, err := rt.Store.StartTopicReembedPhase(ctx, b); err != nil {
				t.Fatal(err)
			}
			before := testkit.TopicEmbeddingSnapshot(t, dir)
			if mode != "no embedder" {
				ct, err := testkit.NewFakeConceptTable()
				if err != nil {
					t.Fatal(err)
				}
				e, err := testkit.NewUpgradeFakeEmbedder(b, ct)
				if err != nil {
					t.Fatal(err)
				}
				rt.Embedder = e
				if err := rt.Store.SetActiveModelID(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			var block *testkit.BlockingEmbedder
			if mode == "close during phase" {
				block = testkit.NewBlockingEmbedder(rt.Embedder)
				rt.Embedder = block
				defer block.Release()
			}
			rec := testkit.RecordTopicTx(t, rt.Store)
			if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, sink); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "resolved":
				testkit.WaitTopicEmbeddingState(t, dir, "Runtime checker ends reembed phase", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseSteady })
			case "no embedder":
				if rt.Embedder != nil {
					t.Fatal("unknown tier resolved an embedder")
				}
			case "close during phase":
				testkit.WaitTopicCondition(t, "runtime backlog embed held", func() (bool, string) { return block.EmbedCalls() == 1, "no backlog embed call" })
			}
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			if mode != "resolved" {
				if after := testkit.TopicEmbeddingSnapshot(t, dir); after.Phase != before.Phase || after.PhaseNumber != before.PhaseNumber {
					t.Fatalf("unexpected phase change %+v", after)
				}
			}
			if mode == "no embedder" {
				for _, r := range rec.Records() {
					if r.Kind == store.TopicTxPhaseCheck || r.Kind == store.TopicTxPhaseEnd || r.Kind == store.TopicTxWorkerSelection || r.Kind == store.TopicTxWorker {
						t.Fatalf("no embedder started Topic worker: %+v", r)
					}
				}
			}
			count := len(rec.Records())
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			testkit.TopicEmbeddingSnapshot(t, dir)
			if len(rec.Records()) != count {
				t.Fatal("Topic transaction after Close returned")
			}
		})
	}
}
