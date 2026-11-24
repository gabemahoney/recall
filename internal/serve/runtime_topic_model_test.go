package serve_test

// Scope: post-routing model reconciliation before
// cleanup, semantic Catch-Up entry after settlement, and failed-start teardown. OpenRuntime's lack of
// Topic work is checked in runtime_topic_cleanup_test.go.

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestRuntimeTopicModel_ReconcilesBeforeCleanup(t *testing.T) {
	for _, kind := range []startup.DecisionKind{startup.KindNormalStartup, startup.KindFirstRunInit} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			path, err := testkit.EnsureFakeConceptTablePath()
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
			t.Setenv(config.FakeConceptTablePathEnvVar, path)
			dir := t.TempDir()
			testkit.SeedTopicBackgroundWork(t, dir)
			rt, sink, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
			if rt.Embedder == nil {
				t.Fatal("premise: no resolved embedder")
			}
			rec := testkit.RecordTopicTx(t, rt.Store)
			if err := rt.Store.RecordSemanticOffStart(ctx); err != nil {
				t.Fatal(err)
			}
			if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
				t.Fatal(err)
			}
			testkit.StartTopicRuntime(t, rt, ctx, kind, sink)
			state, err := rt.Store.ReadTopicEmbeddingState(ctx)
			want := store.TopicEmbeddingState{CurrentModel: fake.ModelID, Phase: store.TopicPhaseSteady, ModelList: []string{}}
			if err != nil || !reflect.DeepEqual(state, want) {
				t.Fatalf("after start state=%+v, %v; want %+v", state, err, want)
			}
			if !semanticCatchUpSnapshot(t, rt.Store).Record.LastStartOff {
				t.Fatal("Topic settlement entered Catch-Up prematurely")
			}
			if err := rt.StartSemanticCatchUp(ctx, sink); err != nil {
				t.Fatal(err)
			}
			if semanticCatchUpSnapshot(t, rt.Store).Record.LastStartOff {
				t.Fatal("settled startup skipped Catch-Up entry")
			}
			testkit.WaitTopicCleanupDone(t, dir)
			records := rec.Records()
			modelAt, cleanupAt := -1, -1
			for i, r := range records {
				if r.Kind == store.TopicTxEmbeddingState && r.Committed {
					modelAt = i
				}
				if (r.Kind == store.TopicTxCleanup || r.Kind == store.TopicTxChunkDeletion || r.Kind == store.TopicTxCompaction) && r.Committed && !r.EarlyAttempt && cleanupAt < 0 {
					cleanupAt = i
				}
			}
			if modelAt < 0 || cleanupAt < 0 || modelAt >= cleanupAt {
				t.Fatalf("reconciliation record %d must precede first cleanup %d: %+v", modelAt, cleanupAt, records)
			}
		})
	}
}

func TestRuntimeTopicModel_FailureStartsNoTopicWorkAndCloses(t *testing.T) {
	path, err := testkit.EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, path)
	dir := t.TempDir()
	testkit.SeedTopicBackgroundWork(t, dir)
	rt, sink, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
	if rt.Embedder == nil {
		t.Fatal("premise: no resolved embedder")
	}
	rec := testkit.RecordTopicTx(t, rt.Store)
	if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatal(err)
	}
	before, err := rt.Store.ReadTopicEmbeddingState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Store.RecordSemanticOffStart(ctx); err != nil {
		t.Fatal(err)
	}
	// Keep InstallFault's TEMP trigger on the connection reconciliation uses.
	// The live context lets the active-model read succeed; only the Topic
	// state UPDATE fails, after running inside its bookkeeping transaction.
	rt.Store.DB().SetMaxOpenConns(1)
	const faultMessage = "testkit: Topic model state update blocked"
	clear := testkit.InstallFault(t, rt.Store, testkit.FaultSpec{
		Table:   "topic_embedding_state",
		Event:   testkit.FaultEventUpdate,
		When:    testkit.FaultAfter,
		Message: faultMessage,
		Name:    "runtime_topic_model_update_fault",
	})
	err = rt.StartTopicBackground(ctx, startup.Decision{Kind: startup.KindNormalStartup}, sink)
	if err == nil || !strings.Contains(err.Error(), "reconcile Topic model") ||
		!strings.Contains(err.Error(), "record active Topic model") || !strings.Contains(err.Error(), faultMessage) {
		t.Fatalf("failed reconciliation=%v; want the injected Topic state write failure", err)
	}
	clear()
	if !semanticCatchUpSnapshot(t, rt.Store).Record.LastStartOff {
		t.Fatal("failed Topic settlement committed Catch-Up entry")
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if records := rec.Records(); len(records) != 1 || records[0].Kind != store.TopicTxEmbeddingState || records[0].Committed {
		t.Fatalf("failed start transactions=%+v; want only the rolled-back model reconciliation", records)
	}
	state, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), dir)
	if err != nil || !reflect.DeepEqual(state, before) {
		t.Fatalf("failed start state=%+v, %v; want unchanged %+v", state, err, before)
	}
	staging := false
	for _, stage := range testkit.TopicStageStates(t, dir) {
		staging = staging || stage.State == store.TopicStageStaging
	}
	if !staging {
		t.Fatal("failed start ran expired-lease sweep")
	}
	if _, outstanding := testkit.TopicCleanupOutstanding(t, dir); !outstanding {
		t.Fatal("failed start ran cleanup")
	}
}

// routing's incoming model is durable when the Runtime method
// returns, before a caller can launch the message upgrade engine.
func TestRuntimeTopicModel_UpgradeResumeCancelAreCommittedBeforeReturn(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		kind                 startup.DecisionKind
		wantModel, wantPhase string
	}{
		{"upgrade", startup.KindUpgrade, testkit.UpgradeFakeModelIDBeta, store.TopicPhaseMessageUpgrade},
		{"resume", startup.KindResumeUpgrade, testkit.UpgradeFakeModelIDBeta, store.TopicPhaseMessageUpgrade},
		{"cancel", startup.KindCancelUpgrade, testkit.UpgradeFakeModelIDAlpha, store.TopicPhaseSteady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rt, sink, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
			table, err := testkit.NewFakeConceptTable()
			if err != nil {
				t.Fatal(err)
			}
			rt.Embedder, err = testkit.NewUpgradeFakeEmbedder(tc.wantModel, table)
			if err != nil {
				t.Fatal(err)
			}
			rec := testkit.RecordTopicTx(t, rt.Store)
			if err := rt.Store.RecordSemanticOffStart(ctx); err != nil {
				t.Fatal(err)
			}
			if err := rt.Store.SetActiveModelID(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
				t.Fatal(err)
			}
			if err := rt.Store.RecordTopicModelAtNormalStart(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
				t.Fatal(err)
			}
			if tc.kind != startup.KindUpgrade {
				if err := rt.Store.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
					t.Fatal(err)
				}
			}
			if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: tc.kind, ConfigModelID: tc.wantModel}, sink); err != nil {
				t.Fatal(err)
			}
			got, err := rt.Store.ReadTopicEmbeddingState(ctx)
			if err != nil || got.CurrentModel != tc.wantModel || got.Phase != tc.wantPhase {
				t.Fatalf("state immediately on return=%+v, %v; want model %q phase %q", got, err, tc.wantModel, tc.wantPhase)
			}
			if !semanticCatchUpSnapshot(t, rt.Store).Record.LastStartOff {
				t.Fatal("Topic settlement entered Catch-Up prematurely")
			}
			if err := rt.StartSemanticCatchUp(ctx, sink); err != nil {
				t.Fatal(err)
			}
			if semanticCatchUpSnapshot(t, rt.Store).Record.LastStartOff {
				t.Fatal("settled routing skipped Catch-Up entry")
			}
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			count := len(rec.Records())
			// Close is a join boundary. A second close and an ordinary state read
			// must find no remaining Topic worker transactions.
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := store.ReadTopicEmbeddingStateFromDir(context.Background(), dir); err != nil {
				t.Fatal(err)
			}
			if len(rec.Records()) != count {
				t.Fatal("Topic transaction after Close returned")
			}
		})
	}
}
