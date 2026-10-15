package serve_test

// Scope: SR-11.1 and SR-8.4's post-routing model reconciliation before
// cleanup, and Decision 19's failed-start teardown. OpenRuntime's lack of
// Topic work is checked in runtime_topic_cleanup_test.go.

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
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
			rt, sink, ctx := rtcOpen(t, dir)
			if rt.Embedder == nil {
				t.Fatal("premise: no resolved embedder")
			}
			rec := testkit.RecordTopicTx(t, rt.Store)
			if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
				t.Fatal(err)
			}
			rtcStart(t, rt, ctx, kind, sink)
			state, err := rt.Store.ReadTopicEmbeddingState(ctx)
			want := store.TopicEmbeddingState{CurrentModel: fake.ModelID, Phase: store.TopicPhaseSteady, ModelList: []string{}}
			if err != nil || !reflect.DeepEqual(state, want) {
				t.Fatalf("after start state=%+v, %v; want %+v", state, err, want)
			}
			testkit.WaitTopicCleanupDone(t, dir)
			records := rec.Records()
			modelAt, cleanupAt := -1, -1
			for i, r := range records {
				if r.Kind == store.TopicTxEmbeddingState && r.Committed {
					modelAt = i
				}
				if r.Kind == store.TopicTxCleanup && r.Committed && !r.EarlyAttempt && cleanupAt < 0 {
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
	rt, sink, ctx := rtcOpen(t, dir)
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
